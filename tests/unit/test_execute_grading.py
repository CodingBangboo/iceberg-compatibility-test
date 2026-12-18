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

def _measured(monkeypatch):
    """The capability decision carries measured evidence (a PASS of this exact cell)."""
    from dataclasses import replace as dc_replace
    original = execute.resolve_capability
    monkeypatch.setattr(execute, "resolve_capability",
                        lambda *a, **k: dc_replace(original(*a, **k), basis="measured"))


def test_supported_step_rejected_is_still_compatibility_failure(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(
        "org.apache.iceberg.exceptions.BadRequestException: Malformed request\n")}
    _measured(monkeypatch)
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.FAIL_COMPATIBILITY
    assert result.steps[0].grading["claimed"] == v.CLAIM_SUPPORTED
    assert result.steps[0].grading["claim_basis"] == "measured"


def test_rejection_under_a_documentation_claim_is_not_attributed(monkeypatch):
    """RL-0104 (auditor F-01; run-p4e-dev-stream1 was a harness adapter bug graded
    FAIL_COMPATIBILITY): without a measured baseline the rejection is BLOCKED."""
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(
        "org.apache.spark.sql.catalyst.parser.ParseException: [PARSE_SYNTAX_ERROR] "
        "Syntax error at or near 'VALUES'\n")}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert result.steps[0].grading["observed"] == "REJECTED_UNDER_UNMEASURED_CLAIM"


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


# --- RL-0029: a client timeout is that step's INCONCLUSIVE_INFRA, not a crash ----------

def test_timeout_is_inconclusive_infra_and_the_case_completes(monkeypatch):
    import subprocess as sp

    world, root = seeded_world()

    def hang(w: World):
        raise sp.TimeoutExpired(cmd="spark-sql", timeout=420)

    world.behaviour = {"INSERT INTO": hang}
    result = run(monkeypatch, world, root, [
        bind("WRITE.insert_values", {"batch": 1, "start_id": 3}),
        bind("READ.scan"),
    ])
    assert result.steps[0].verdict == v.INCONCLUSIVE_INFRA
    assert "may still be running" in result.steps[0].reason
    assert result.steps[0].grading["timeout_s"] == 420
    assert result.steps[1].verdict == v.NOT_RUN
    assert result.verdict == v.INCONCLUSIVE_INFRA


def test_cli_keeps_running_the_next_case_after_a_timeout(monkeypatch, tmp_path):
    """Second layer: a timeout outside the operation (e.g. root preparation) fails
    only that case."""
    import argparse
    import subprocess as sp
    from types import SimpleNamespace

    from iceberg_compat import cli

    calls = []

    def entry(n):
        workload = SimpleNamespace(describe=lambda: f"w{n}", provenance=("atomic",),
                                   actions=(bind("READ.scan"),))
        obligation = SimpleNamespace(candidate_id=f"C{n}", case_id=f"K{n}", mode="atomic")
        return {"kind": "atomic", "obligation": obligation, "schedule": (), "root": None,
                "workload": workload, "registry": None, "evidence": None,
                "capability_tier": "probe", "capability_evidence": {}}

    def prepare(ctx, root, jars, table_format):
        calls.append("prepare")
        if len(calls) == 1:
            raise sp.TimeoutExpired(cmd="spark-sql", timeout=420)
        return {"prepared": True}

    monkeypatch.setattr(cli.planner, "load_inputs", lambda repo: None)
    monkeypatch.setattr(cli.planner, "representative_plans", lambda *a, **k: [entry(1), entry(2)])
    monkeypatch.setattr(cli.executor, "prepare_root", prepare)
    monkeypatch.setattr(cli.executor, "execute_plan", lambda ctx, **k: execute.ExecutionResult(
        case_id=k["case_id"], candidate_id=k["candidate_id"], mode=k["mode"],
        client="1.12.0", server="1.12.0", initial_format=2, verdict=v.PASS_SUPPORTED))
    monkeypatch.setattr(cli.expected_rejections, "load_for_run",
                        lambda repo: (v.Registry(), {"registry_committed_at_head": True}))
    monkeypatch.setattr(cli.capability_files, "run_provenance", lambda repo, rec: {})
    monkeypatch.setattr(cli, "REPO", tmp_path)
    args = argparse.Namespace(
        client="1.12.0", server="1.12.0", upgrade_to_server=None, format=2,
        capability_policy="observe", operation=None, kind=None, run_id="r",
        project="p", rest_url="http://x", jars_dir=tmp_path, mutate=False)
    cli.cmd_execute(args)
    assert calls == ["prepare", "prepare"], "the second case still ran"
    records = sorted((tmp_path / "artifacts/r/execution").glob("*.json"))
    verdicts = sorted(json.loads(p.read_text())["verdict"] for p in records)
    assert verdicts == [v.INCONCLUSIVE_INFRA, v.PASS_SUPPORTED]


# --- RL-0036: a server's HTTP answer in the client error is server evidence ----------

JETTY_400 = (
    "org.apache.iceberg.exceptions.BadRequestException: Malformed request: "
    '{"message":"Suspicious Path Character","code":400}\n'
)


def test_a_jetty_400_is_not_labelled_client_local(monkeypatch):
    world, root = seeded_world()

    def jetty(w: World) -> SqlResult:
        w.server_lines -= 1  # Jetty rejected it before the REST app logged anything
        return SqlResult(1, "", JETTY_400, [])

    world.behaviour = {"INSERT INTO": jetty}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    step = result.steps[0]
    assert step.request_evidence["request_observed_at_server"] is True
    assert "Malformed request" in step.request_evidence["server_response_in_client_error"]
    assert "client-local" not in step.reason


def test_a_genuinely_client_local_rejection_keeps_its_label(monkeypatch):
    world, root = seeded_world()

    def local(w: World) -> SqlResult:
        w.server_lines -= 1
        return SqlResult(1, "", "[UNRESOLVED_COLUMN] A column cannot be resolved\n", [])

    world.behaviour = {"INSERT INTO": local}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].request_evidence["request_observed_at_server"] is False
    assert "client-local" in result.steps[0].reason


def test_supported_step_rejected_while_the_catalog_is_down_is_infra(monkeypatch):
    """RL-0092: the same rejection as above, but the catalog no longer answers after
    the step: an environment failure, never FAIL_COMPATIBILITY."""
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(
        "org.apache.iceberg.exceptions.BadRequestException: Malformed request\n")}
    monkeypatch.setattr(execute, "_catalog_answers", lambda url: False)
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.INCONCLUSIVE_INFRA
    assert result.steps[0].grading["infra"]["catalog_config_answered"] is False


def test_supported_step_killed_by_the_oom_killer_is_infra(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": lambda w: SqlResult(137, "", "Killed\n", [])}
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == v.INCONCLUSIVE_INFRA
    assert "137" in result.steps[0].grading["infra"]["signature"]


# RL-0093: oracle reads that fail or come back empty -------------------------------

def _patch_selects(monkeypatch, world, answer):
    """After _install: every SELECT returns ``answer(world, text)``."""
    def run_sql(container, statements, jars, **kw):
        text = statements.strip()
        if text.startswith("SELECT"):
            return answer(world, text)
        for prefix, act in world.behaviour.items():
            if prefix in text:
                world.server_lines += 1
                return act(world)
        raise AssertionError(f"unexpected SQL in test: {text[:120]}")
    monkeypatch.setattr(execute.spark, "run_sql", run_sql)


def test_a_read_step_answering_nothing_is_not_rescued_by_a_harness_reread(monkeypatch):
    world, root = seeded_world()
    _install(monkeypatch, world)
    # The client under test answers the scan with no rows (the table has 2); a fresh
    # re-read by the harness would see both. Before RL-0093 that re-read was graded.
    calls = {"n": 0}

    def answer(w, t):
        calls["n"] += 1
        return SqlResult(0, "", "", [] if calls["n"] == 1 else [dict(r) for r in w.rows])
    _patch_selects(monkeypatch, world, answer)
    result = run(monkeypatch, world, root, [bind("READ.scan", {})], install=False)
    assert result.steps[0].verdict == v.FAIL_CORRECTNESS


def test_failed_follow_up_read_without_an_iceberg_answer_is_infra(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    _install(monkeypatch, world)
    _patch_selects(monkeypatch, world, lambda w, t: SqlResult(
        1, "", "Exception in thread main java.lang.IllegalStateException: no driver\n", []))
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})], install=False)
    assert result.steps[0].verdict == v.INCONCLUSIVE_INFRA
    assert result.steps[0].oracle["follow_up_read_failed"] is True


def test_an_iceberg_error_reading_the_written_table_stays_a_correctness_failure(
        monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    _install(monkeypatch, world)
    _patch_selects(monkeypatch, world, lambda w, t: SqlResult(
        1, "", "org.apache.iceberg.exceptions.NotFoundException: File does not exist: "
               "s3://warehouse/wg/t/data/x.parquet\n", []))
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})], install=False)
    assert result.steps[0].verdict == v.FAIL_CORRECTNESS
    assert result.steps[0].actual_rows[0]["__read_failed__"] is True


def test_missing_fixture_table_is_blocked_fixture_not_an_operation_verdict(monkeypatch):
    """RL-0105: the catalog database does not hold the table the model says exists."""
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(
        "org.apache.spark.sql.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] wg.t\n")}
    _install(monkeypatch, world)
    real_capture = execute.reconciliation.capture_commit_state
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state",
                        lambda ctx, t, ns: dict(real_capture(ctx, t, ns),
                                                table_exists=False,
                                                catalog_db_pointer=None))
    _measured(monkeypatch)
    result = run(monkeypatch, world, root,
                 [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})], install=False)
    assert result.steps[0].verdict == v.BLOCKED_FIXTURE
    assert world.server_lines == 0  # the operation never ran


def test_a_read_the_client_cannot_perform_is_graded_when_nothing_changed(monkeypatch):
    """RL-0119: the S8-F11 shape. The read-back fails like the read itself, but the
    authoritative state is unchanged (ABORTED), so the rejection is graded."""
    world, root = seeded_world()
    _install(monkeypatch, world)
    _patch_selects(monkeypatch, world, lambda w, t: SqlResult(
        1, "", "java.lang.UnsupportedOperationException: Custom types are not yet "
               "supported\n", []))
    _measured(monkeypatch)
    result = run(monkeypatch, world, root, [bind("READ.scan", {})], install=False)
    assert result.steps[0].verdict == v.FAIL_COMPATIBILITY
    assert result.steps[0].grading["mutation"]["rows_unreadable"]
