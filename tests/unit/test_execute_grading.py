"""Phase 4 open item O1: `execute.py` grades through the one D9 classifier.

Before Phase 4, gate-level `runner/execute.py` graded on its own rules, and two of
them disagreed with `runner/v4_verdicts.py` (ADR-0007, "Consequences"):

1. it folded a case mixing PASS_SUPPORTED and PASS_EXPECTED_REJECTION steps into
   PASS_SUPPORTED, so a case with an expected rejection read as "supported";
2. it graded an expected rejection that SUCCEEDED as FAIL_COMPATIBILITY, where the
   spec calls that capability-ledger drift to verify before grading.

It also issued PASS_EXPECTED_REJECTION for ANY rejection of an expected-negative
step, with no registered type/message (D9 rule 1), and checked "no forbidden
mutation" on rows only. Every Phase 4 suite runs through `execute.py`, so each of
these is pinned here against the real `execute_plan`, with only I/O faked.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.planner.operations import CapabilityEvidence, Registry, bind
from iceberg_compat.planner.workloads import initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]
MERGE_STDERR = (
    "26/12/16 ERROR SparkSQLDriver: Failed in [MERGE INTO wg.t ...]\n"
    "org.apache.spark.SparkRuntimeException: [MERGE_CARDINALITY_VIOLATION] The ON "
    "search condition of the MERGE statement matched a single row from the target "
    "table with multiple rows of the source table. This could result in the target "
    "row being operated on more than once with an update or delete operation and is "
    "not allowed. SQLSTATE: 23K01\n"
    "\tat org.apache.spark.sql.errors.QueryExecutionErrors$.mergeCardinalityViolationError\n"
)


@dataclass
class World:
    """A fake table that only the fake client can change."""

    rows: list[dict]
    pointer: str = "m1.json"
    snapshots: list[int] = field(default_factory=lambda: [1])
    objects: list[str] = field(default_factory=lambda: ["wg/t/data/a.parquet"])
    #: operation SQL prefix -> behaviour
    behaviour: dict = field(default_factory=dict)
    server_lines: int = 0

    def commit(self, rows: list[dict]) -> None:
        self.rows = rows
        self.snapshots = self.snapshots + [max(self.snapshots) + 1]
        self.pointer = f"m{len(self.snapshots)}.json"


def _install(monkeypatch, world: World) -> None:
    def run_sql(container, statements, jars, **kw):
        text = statements.strip()
        if text.startswith("SELECT"):
            return SqlResult(0, "", "", [dict(r) for r in world.rows])
        for prefix, act in world.behaviour.items():
            if prefix in text:
                world.server_lines += 1
                return act(world)
        raise AssertionError(f"unexpected SQL in test: {text[:120]}")

    def capture(ctx, table, namespace):
        return {
            "table": table, "errors": [], "catalog_db_pointer": world.pointer,
            "table_exists": True, "rest_pointer": world.pointer,
            "snapshot_ids": list(world.snapshots), "objects": list(world.objects),
        }

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state", capture)
    monkeypatch.setattr(execute.compose, "logs",
                        lambda c, tail=400: "\n".join(["x"] * world.server_lines))
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")


def ok_insert(world: World) -> SqlResult:
    start = len(world.rows) + 1
    world.commit(world.rows + [{"id": start, "p": "b", "v": start * 10,
                                "note": f"r{start}"}])
    return SqlResult(0, "", "", [])


def rejected(stderr: str, *, mutate: bool = False):
    def act(world: World) -> SqlResult:
        if mutate:
            world.commit(world.rows[1:])
        return SqlResult(1, "", stderr, [])
    return act


def seeded_world() -> tuple[World, object]:
    root = initial_state(2, seeded=True)
    from dataclasses import replace

    rows = [{"id": 1, "p": "a", "v": 10, "note": "x"},
            {"id": 2, "p": "b", "v": 20, "note": "y"}]
    from iceberg_compat.planner.state import TypedMultiset

    table = replace(root.table, rows=TypedMultiset().append(rows))
    table = table.with_snapshot("append", 1)
    return World(rows=rows), root.with_table(table)


def merge_registry() -> v.Registry:
    return er.load(REPO)


def run(monkeypatch, world, root, actions, *, expectations=None, install=True,
        without=()):
    if install:
        _install(monkeypatch, world)
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    from iceberg_compat.planner.operations import PHASE3_ADAPTERS

    adapters = [a for a in PHASE3_ADAPTERS if a.operation_id not in without]
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=tuple(("operation", a) for a in actions),
        root=root, registry=Registry(inventory, adapters), evidence=CapabilityEvidence(),
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2,
        expectations=expectations,
    )


# --- divergence 1: the fold ------------------------------------------------------

def test_mixed_supported_and_expected_rejection_folds_to_expected_rejection(monkeypatch):
    """Was PASS_SUPPORTED. A case with an expected rejection is never 'supported'."""
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert, "MERGE INTO": rejected(MERGE_STDERR)}
    result = run(monkeypatch, world, root, [
        bind("WRITE.insert_values", {"batch": 1, "start_id": 3}),
        bind("MERGE.duplicate_source"),
    ], expectations=merge_registry())
    assert [s.verdict for s in result.steps] == [v.PASS_SUPPORTED, v.PASS_EXPECTED_REJECTION]
    assert result.steps[1].grading["expectation_id"] == "ER-MERGE-001"
    assert result.verdict == v.PASS_EXPECTED_REJECTION


# --- divergence 2: an expected rejection that succeeds ------------------------------

def test_expected_rejection_that_succeeds_unchanged_is_drift_not_fail(monkeypatch):
    """Was FAIL_COMPATIBILITY. The spec calls this ledger drift: BLOCKED until fixed."""
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": lambda w: SqlResult(0, "", "", [])}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry())
    step = result.steps[0]
    assert step.verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert step.grading["drift"] == "EXPECTED_REJECTION_DID_NOT_OCCUR"
    assert result.verdict == v.BLOCKED_CAPABILITY_UNKNOWN


def test_expected_rejection_that_succeeds_and_changes_rows_is_correctness_failure(monkeypatch):
    """The drift rule does not hide wrong data: an ambiguous MERGE that silently
    applied one of two updates changed visible rows, so it is FAIL_CORRECTNESS."""
    world, root = seeded_world()

    def applied(w: World) -> SqlResult:
        w.commit([dict(w.rows[0], note="p2")] + w.rows[1:])
        return SqlResult(0, "", "", [])

    world.behaviour = {"MERGE INTO": applied}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry())
    assert result.steps[0].verdict == v.FAIL_CORRECTNESS


def test_unregistered_expected_negative_success_is_drift(monkeypatch):
    """With no registry entry the planner's claim alone still makes a success drift."""
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": lambda w: SqlResult(0, "", "", [])}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")])
    assert result.steps[0].verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert result.steps[0].grading["drift"] == "KNOWN_UNSUPPORTED_DID_NOT_REJECT"


# --- D9 rule 1: no registry entry, no expected rejection -----------------------------

def test_rejection_without_registry_entry_is_not_expected(monkeypatch):
    """Before O1 any rejection of an expected-negative step was PASS_EXPECTED_REJECTION.
    Without a committed registry entry it is now an unpredicted rejection: BLOCKED."""
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": rejected(MERGE_STDERR)}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")])
    step = result.steps[0]
    assert step.verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert step.grading["expectation_id"] is None
    assert result.verdict != v.PASS_EXPECTED_REJECTION


def test_rejection_with_the_wrong_message_is_not_expected(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": rejected(
        "org.apache.spark.SparkRuntimeException: [SOMETHING_ELSE] nope\n")}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry())
    assert result.steps[0].verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert result.steps[0].grading["drift"] == "EXPECTATION_MISMATCH"


# --- D9 rule 3: no forbidden mutation, from storage, not from rows alone -------------

def test_expected_rejection_that_committed_is_unsafe(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": rejected(MERGE_STDERR, mutate=True)}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry())
    assert result.steps[0].verdict == v.FAIL_UNSAFE_REJECTION
    assert result.steps[0].grading["mutation"]["mutated"] is True


def test_rejection_that_only_moved_the_pointer_is_unsafe(monkeypatch):
    """Rows unchanged but a snapshot was committed: the old row-only check passed this."""
    world, root = seeded_world()

    def sneaky(w: World) -> SqlResult:
        w.commit(list(w.rows))
        return SqlResult(1, "", MERGE_STDERR, [])

    world.behaviour = {"MERGE INTO": sneaky}
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry())
    assert result.steps[0].verdict == v.FAIL_UNSAFE_REJECTION


def test_unestablished_mutation_is_inconclusive_not_pass(monkeypatch):
    """If the after-state cannot be read, a rejection is not graded at all."""
    world, root = seeded_world()
    world.behaviour = {"MERGE INTO": rejected(MERGE_STDERR)}
    states = iter([
        {"errors": [], "catalog_db_pointer": "m1.json", "snapshot_ids": [1],
         "objects": [], "rest_pointer": "m1.json"},
        {"errors": ["catalog database unreadable"], "catalog_db_pointer": None,
         "snapshot_ids": [], "objects": None, "rest_pointer": None},
    ])
    _install(monkeypatch, world)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state",
                        lambda ctx, t, ns: next(states))
    result = run(monkeypatch, world, root, [bind("MERGE.duplicate_source")],
                 expectations=merge_registry(), install=False)
    assert result.steps[0].verdict == v.INCONCLUSIVE_COMMIT


# --- preserved: a rejected step that evidence called SUPPORTED ------------------------

def test_supported_step_rejected_is_still_compatibility_failure(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(
        "org.apache.iceberg.exceptions.BadRequestException: Malformed request\n")}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.FAIL_COMPATIBILITY
    assert result.steps[0].grading["claimed"] == v.CLAIM_SUPPORTED


def test_client_local_rejection_is_labelled_not_server_evidence(monkeypatch):
    world, root = seeded_world()

    def local(w: World) -> SqlResult:
        w.server_lines -= 1  # nothing reached the server
        return SqlResult(1, "", "org.apache.spark.sql.AnalysisException: bad\n", [])

    world.behaviour = {"INSERT INTO": local}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert "NOT evidence about server behaviour" in result.steps[0].reason


def test_wrong_data_after_success_is_correctness_failure(monkeypatch):
    world, root = seeded_world()

    def wrong(w: World) -> SqlResult:
        w.commit(w.rows + [{"id": 3, "p": "b", "v": 31, "note": "r3"}])
        return SqlResult(0, "", "", [])

    world.behaviour = {"INSERT INTO": wrong}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.FAIL_CORRECTNESS
    assert result.verdict == v.FAIL_CORRECTNESS


# --- a partial case never folds to a pass ----------------------------------------

def test_no_adapter_step_is_not_run_and_the_case_is_not_a_pass(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    # SNAP.rollback_id gained an adapter in Batch C; the registry here is built
    # without it, so the step is still one with NO adapter (the property tested).
    result = run(monkeypatch, world, root, [
        bind("WRITE.insert_values", {"batch": 1, "start_id": 3}),
        bind("SNAP.rollback_id"),
    ], without=("SNAP.rollback_id",))
    assert result.steps[1].verdict == v.NOT_RUN
    assert "NO_ADAPTER" in result.steps[1].reason
    assert result.verdict == v.NOT_RUN


def test_fold_not_run_outranks_passes():
    assert v.fold([v.PASS_SUPPORTED, v.NOT_RUN]) == v.NOT_RUN
    assert v.fold([v.PASS_SUPPORTED, v.PASS_EXPECTED_REJECTION]) == v.PASS_EXPECTED_REJECTION
    assert v.fold([v.BLOCKED_CAPABILITY_UNKNOWN, v.NOT_RUN]) == v.BLOCKED_CAPABILITY_UNKNOWN
    assert v.fold([v.FAIL_COMPATIBILITY, v.NOT_RUN]) == v.FAIL_COMPATIBILITY


def test_execution_records_registry_provenance(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert "expectation_registry" in result.as_dict()


# --- the V4 lane is unchanged ---------------------------------------------------------

def test_v4_grading_without_a_claim_is_unchanged():
    """claimed=None is the V4 path: an unpredicted rejection stays BLOCKED, never
    FAIL_COMPATIBILITY, exactly as before O1."""
    out = v.classify_step(
        operation="update_copy_on_write", client="1.12.0", server="1.12.0",
        succeeded=False, messages=["java.lang.IllegalStateException: boom"],
        registry=v.Registry(), mutation={"mutated": False},
    )
    assert out["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN
    assert "claimed" not in out
    with pytest.raises(ValueError):
        v.classify_step(operation="x", client="a", server="b", succeeded=True,
                        messages=[], registry=v.Registry())


def test_unknown_claim_is_refused():
    with pytest.raises(ValueError):
        v.classify_step(operation="x", client="a", server="b", succeeded=True,
                        messages=[], registry=v.Registry(), data_correct=True,
                        claimed="maybe")


# --- RL-0025: the request-boundary count must not saturate ----------------------------

def test_request_boundary_is_observed_on_a_long_server_log(monkeypatch):
    """With more than 400 log lines, a fixed --tail 400 window counted 400 before and
    400 after, so every request read as client-local. The whole log is counted now."""
    calls = []

    def logs(container, tail=200):
        calls.append(tail)
        lines = 12000 + len(calls)  # long, and one line longer each call
        if tail != "all":
            lines = min(lines, int(tail))
        return "\n".join(["x"] * lines)

    monkeypatch.setattr(execute.compose, "logs", logs)
    ctx = StackContext(project="t", rest_url="http://x")
    before = len(execute.compose.logs(ctx.rest_container, tail=execute.REQUEST_LOG_TAIL).splitlines())
    evidence = execute._observe_request_boundary(ctx, before)
    assert evidence["request_observed_at_server"] is True
    assert set(calls) == {"all"}
