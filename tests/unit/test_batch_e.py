"""Phase 4 Batch E: VIEW, STREAM, MIG, CAT (special surfaces).

Pinned here, with I/O faked:

* the executor hooks (RL-E-001): fixture work happens before the commit-state capture
  and the request-boundary baseline; a family oracle can only make a verdict LESS
  favourable; a rejection hook can only add mutation evidence;
* the request-boundary defect (RL-E-002): a capped log window read every step as
  client-local once the server log held more than 400 lines;
* the Spark error-class summary (RL-E-004);
* every family oracle: a positive control, a negative control, and the family
  MUTATION test (``mutate=True`` must flip a matching oracle to a mismatch);
* the registered expectations match the exact text the pinned runtimes print;
* the session catalog is a fixture producer, never a census axis (A-P4-2, RL-0019);
* the search-lane opt-out keeps the bounded DFS unchanged (RL-E-003);
* every one of the 45 Batch E operations has an adapter or a disposition with
  evidence (P4-02).
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from iceberg_compat.adapters import registry as adapter_registry
from iceberg_compat.adapters.base import Applicability, BaseAdapter, Capability, CapabilityDecision
from iceberg_compat.adapters.families import _special as sp
from iceberg_compat.adapters.families import cat, mig, stream, view
from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.planner.operations import CapabilityEvidence, Registry, bind
from iceberg_compat.planner.releases import census_from_lock
from iceberg_compat.planner.workloads import Policy, explore, initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]
CTX = StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                   server_release="1.12.0")
BATCH_E = ("VIEW", "STREAM", "MIG", "CAT")


def _inventory() -> list[dict]:
    return json.loads((REPO / "spec/phase1/operations.json").read_text())


def _ledger() -> dict:
    return json.loads((REPO / "spec/reconciliation/batches/batch-e-ledger.json").read_text())


# =====================================================================================
# Executor hooks (RL-E-001) and the request-boundary fix (RL-E-002)
# =====================================================================================

class _HookAdapter(sp.SurfaceAdapter):
    """A SurfaceAdapter with scripted family methods, under a real inventory id, so the
    real mapping onto the executor hooks (Batch C's prepare_runtime / run_statements /
    verify_runtime, Batch E's verify_rejection) is what gets exercised."""

    operation_id = "VIEW.create"
    doc_evidence = "test claim"

    def __init__(self, calls, *, run_ok=True, oracle=True, rejection="absent", fixture_ok=True):
        self.calls, self.run_ok, self.oracle = calls, run_ok, oracle
        self.rejection, self.fixture_ok = rejection, fixture_ok

    def prepare_surface(self, ctx, state, args, jars):
        self.calls.append("prepare")
        if not self.fixture_ok:
            raise sp.FixtureInvalid(self.operation_id, {"why": "scripted"})
        return {"fixture": "validated"}

    def surface_statements(self, state, args, actor):
        return ["-- surface"]

    def run_surface(self, ctx, state, args, statements, jars, prepared=None):
        self.calls.append(("run", prepared))
        return sp.SurfaceResult(0 if self.run_ok else 1, "", "" if self.run_ok else
                                "java.lang.IllegalStateException: refused\n", [], {})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False):
        self.calls.append(("verify", prepared))
        return {"match": self.oracle and not mutate, "checks": {}}

    def __getattr__(self, name):
        if name == "check_rejection" and self.__dict__.get("rejection") != "absent":
            def check(ctx, state, args, run, jars, prepared=None):
                self.calls.append("check_rejection")
                return {"mutated": self.rejection}
            return check
        raise AttributeError(name)


def _run_hooked(monkeypatch, adapter):
    calls = adapter.calls
    root = initial_state(2, seeded=True)
    rows = root.table.rows.as_dicts()

    def run_sql(container, statements, jars, **kw):
        return SqlResult(0, "", "", [dict(r) for r in rows])

    def capture(ctx, table, namespace):
        calls.append("capture")
        return {"table": table, "errors": [], "catalog_db_pointer": "m1", "table_exists": True,
                "rest_pointer": "m1", "snapshot_ids": [1, 2], "objects": ["a"]}

    counter = {"n": 0}

    def logs(container, tail=400):
        calls.append("logs")
        counter["n"] += 1
        return "\n".join("x" for _ in range(500 + counter["n"]))

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state", capture)
    monkeypatch.setattr(execute.compose, "logs", logs)
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")
    registry = Registry([o["operation_id"] for o in _inventory()], adapters=[adapter])
    return execute.execute_plan(
        CTX, candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", bind("VIEW.create")),), root=root, registry=registry,
        evidence=CapabilityEvidence(), jars_dir=Path("/x"), repo=REPO, initial_format=2)


def test_fixture_is_prepared_before_capture_and_log_baseline(monkeypatch):
    adapter = _HookAdapter([])
    _run_hooked(monkeypatch, adapter)
    order = [c if isinstance(c, str) else c[0] for c in adapter.calls]
    assert order.index("prepare") < order.index("capture") < order.index("logs") < order.index("run")
    # The runtime prepared by prepare_runtime reaches the runner and the oracle.
    assert ("run", {"fixture": "validated"}) in adapter.calls
    assert ("verify", {"fixture": "validated"}) in adapter.calls


def test_invalid_fixture_blocks_the_step_and_the_operation_never_runs(monkeypatch):
    adapter = _HookAdapter([], fixture_ok=False)
    result = _run_hooked(monkeypatch, adapter)
    assert result.steps[0].verdict == "BLOCKED_FIXTURE"
    assert not any(isinstance(c, tuple) and c[0] == "run" for c in adapter.calls)


def test_family_oracle_match_passes_and_is_recorded(monkeypatch):
    result = _run_hooked(monkeypatch, _HookAdapter([]))
    step = result.steps[0]
    assert step.verdict == v.PASS_SUPPORTED
    assert step.grading["state_oracle"]["passed"] is True


def test_family_oracle_mismatch_fails_although_table_rows_match(monkeypatch):
    """The table read-back matches the model; only the family oracle disagrees."""
    result = _run_hooked(monkeypatch, _HookAdapter([], oracle=False))
    assert result.steps[0].comparison["match"] is True
    assert result.steps[0].verdict == v.FAIL_CORRECTNESS


def test_rejection_hook_mutation_is_unsafe_even_if_table_unchanged(monkeypatch):
    """RL-E-001 (verify_rejection, Batch E's opt-in extension)."""
    result = _run_hooked(monkeypatch, _HookAdapter([], run_ok=False, rejection=True))
    assert result.steps[0].verdict == v.FAIL_UNSAFE_REJECTION
    assert result.steps[0].grading["mutation"]["family_oracle"] == {"mutated": True}


def test_rejection_hook_unknown_makes_no_mutation_unestablished(monkeypatch):
    result = _run_hooked(monkeypatch, _HookAdapter([], run_ok=False, rejection=None))
    assert result.steps[0].verdict == v.INCONCLUSIVE_COMMIT


def test_rejection_hook_clean_result_leaves_grading_unchanged(monkeypatch):
    """No mutation from the hook: the same verdict as an adapter without the hook."""
    with_hook = _run_hooked(monkeypatch, _HookAdapter([], run_ok=False, rejection=False))
    without = _run_hooked(monkeypatch, _HookAdapter([], run_ok=False))
    assert with_hook.steps[0].verdict == without.steps[0].verdict
    assert "family_oracle" not in without.steps[0].grading["mutation"]
    assert with_hook.steps[0].grading["mutation"]["mutated"] is False


def test_spark_error_class_line_is_kept_in_the_summary():
    """RL-E-004: spark-sql prints an analysis-time SparkThrowable as one bare line."""
    stderr = ("26/12/16 WARN x: noise\n[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or "
              "function parameter with name `no_such_column` cannot be resolved. Did you "
              "mean one of the following? [`note`, `id`, `p`, `v`].; line 1 pos 7;\n"
              "a [bracket] in a log line\n")
    summary = v.exception_summary(stderr)
    assert summary == [stderr.splitlines()[1]]


# =====================================================================================
# Registered expectations match the text the pinned runtimes actually print
# =====================================================================================

OBSERVED = {
    "STREAM.read_overwrite_reject": (
        "java.lang.IllegalStateException: Cannot process overwrite snapshot: "
        "3436796421187469754, to ignore overwrites, set streaming-skip-overwrite-snapshots=true"),
    "STREAM.read_delete_reject": (
        "java.lang.IllegalStateException: Cannot process delete snapshot: 42, to ignore "
        "deletes, set streaming-skip-delete-snapshots=true"),
    "MIG.add_files_duplicate": (
        "java.lang.IllegalStateException: Cannot complete import because data files to be "
        "imported already exist within the target table: file:/tmp/p4e/src/part-0.parquet"),
    "VIEW.invalid_replace": (
        "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name "
        "`no_such_column` cannot be resolved. Did you mean one of the following? [`id`]."),
}


@pytest.mark.parametrize("operation", sorted(OBSERVED))
def test_registered_expectation_matches_the_runtime_text(operation):
    registry = er.load(REPO)
    expectation = registry.find(client="1.10.1", server="1.12.0", operation=operation,
                                table_format=2)
    assert expectation is not None
    assert expectation.matches(v.exception_summary(OBSERVED[operation]))
    # Negative control: a different refusal of the same operation is not expected.
    assert not expectation.matches(["java.lang.IllegalStateException: something else"])


def test_delete_reject_is_not_expected_below_its_format_floor():
    registry = er.load(REPO)
    assert registry.find(client="any", server="any", operation="STREAM.read_delete_reject",
                         table_format=1) is None


# =====================================================================================
# Family oracles: positive control, negative control, mutation
# =====================================================================================

def _state():
    return replace(initial_state(2, seeded=True), client_pin="1.12.0", server_pin="1.12.0")


def _view_metadata(sql, columns=("id", "v"), properties=None, versions=1, uuid="u1"):
    fields = [{"id": i + 1, "name": c, "type": "int", "required": False}
              for i, c in enumerate(columns)]
    return {
        "view-uuid": uuid, "format-version": 1, "location": "s3://warehouse/wg/v",
        "current-version-id": versions, "properties": properties or {},
        "versions": [{"version-id": i + 1, "schema-id": 0, "representations": [
            {"type": "sql", "sql": sql, "dialect": "spark"}]} for i in range(versions)],
        "version-log": [{"version-id": i + 1} for i in range(versions)],
        "schemas": [{"schema-id": 0, "fields": fields}],
    }


class TestViewOracle:
    def _patch(self, monkeypatch, metadata, rows, exists=True, kind="VIEW"):
        entry = {"readable": True, "exists": exists, "iceberg_type": kind,
                 "metadata_location": "s3://warehouse/wg/v/metadata/1.gz.metadata.json",
                 "previous_metadata_location": None, "metadata": metadata}
        monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: entry)
        monkeypatch.setattr(sp, "catalog_entry", lambda ctx, ns, name: entry)
        monkeypatch.setattr(sp, "run_sql", lambda ctx, jars, st, **kw: SqlResult(0, "", "", rows))

    def test_create_positive_negative_and_mutation(self, monkeypatch):
        adapter = view.ViewOp("VIEW.create")
        state = _state()
        sql = view.FILTER_A.format(fq="wg.t")
        rows = [{"id": 1, "v": 10}, {"id": 2, "v": 20}]
        run = sp.SurfaceResult(0, "", "", [], {})
        self._patch(monkeypatch, _view_metadata(sql), rows)
        assert adapter.verify_success(CTX, state, {}, run, "cp")["match"] is True
        # mutation: the oracle's own expectation is corrupted and must be caught
        assert adapter.verify_success(CTX, state, {}, run, "cp", mutate=True)["match"] is False
        # negative controls: a different stored SQL, and wrong rows
        self._patch(monkeypatch, _view_metadata("SELECT id, v FROM wg.t"), rows)
        assert adapter.verify_success(CTX, state, {}, run, "cp")["match"] is False
        self._patch(monkeypatch, _view_metadata(sql), rows[:1])
        assert adapter.verify_success(CTX, state, {}, run, "cp")["match"] is False

    def test_replace_requires_same_identity_and_a_second_version(self, monkeypatch):
        adapter = view.ViewOp("VIEW.replace")
        state = _state()
        sql = view.FILTER_B.format(fq="wg.t")
        rows = [{"id": 3, "v": 30}, {"id": 4, "v": 40}]
        prepared = {"fixture": {"pointer": None, "view_uuid": "u1", "versions": 1}}
        run = sp.SurfaceResult(0, "", "", [], {})
        self._patch(monkeypatch, _view_metadata(sql, versions=2), rows)
        assert adapter.verify_success(CTX, state, {}, run, "cp", prepared)["match"] is True
        self._patch(monkeypatch, _view_metadata(sql, versions=1), rows)
        assert adapter.verify_success(CTX, state, {}, run, "cp", prepared)["match"] is False
        self._patch(monkeypatch, _view_metadata(sql, versions=2, uuid="other"), rows)
        assert adapter.verify_success(CTX, state, {}, run, "cp", prepared)["match"] is False

    def test_drop_needs_the_row_gone(self, monkeypatch):
        adapter = view.ViewOp("VIEW.drop")
        run = sp.SurfaceResult(0, "", "", [], {})
        self._patch(monkeypatch, None, [], exists=False)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp")["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", mutate=True)["match"] is False
        self._patch(monkeypatch, _view_metadata("x"), [], exists=True)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp")["match"] is False

    def test_show_must_equal_the_catalog_db_exactly(self, monkeypatch):
        adapter = view.ViewOp("VIEW.show")
        self._patch(monkeypatch, _view_metadata("x"), [])
        monkeypatch.setattr(sp, "catalog_names", lambda ctx, ns: {
            "readable": True, "tables": ["t"], "views": ["p4e_show", "v2"]})
        listed = sp.SurfaceResult(0, "", "", [], {"operation_stdout_rows": [
            ["wg", "p4e_show", "false"], ["wg", "v2", "false"]]})
        assert adapter.verify_success(CTX, _state(), {}, listed, "cp")["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, listed, "cp", mutate=True)["match"] is False
        duplicated = sp.SurfaceResult(0, "", "", [], {"operation_stdout_rows": [
            ["wg", "p4e_show", "false"], ["wg", "v2", "false"], ["wg", "v2", "false"]]})
        assert adapter.verify_success(CTX, _state(), {}, duplicated, "cp")["match"] is False

    def test_invalid_replace_rejection_checks_the_old_view(self, monkeypatch):
        adapter = view.ViewOp("VIEW.invalid_replace")
        assert adapter.structural_precondition(_state(), {}).applicability is \
            Applicability.EXPECTED_NEGATIVE
        meta = _view_metadata(view.FILTER_A.format(fq="wg.t"))
        self._patch(monkeypatch, meta, [{"id": 1, "v": 10}, {"id": 2, "v": 20}])
        prepared = {"fixture": {"pointer": "s3://warehouse/wg/v/metadata/1.gz.metadata.json",
                                "versions": 1}}
        out = adapter.check_rejection(CTX, _state(), {}, None, "cp", prepared)
        assert out["mutated"] is False
        moved = dict(prepared["fixture"], pointer="s3://elsewhere")
        assert adapter.check_rejection(CTX, _state(), {}, None, "cp",
                                        {"fixture": moved})["mutated"] is True


def _stream_metadata(epochs, records, query="q1", operation="append", extra_ops=()):
    snaps = [{"snapshot-id": 100 + i, "summary": {
        "operation": operation, stream.QUERY_ID: query, stream.EPOCH_ID: str(e),
        "added-records": str(r)}} for i, (e, r) in enumerate(zip(epochs, records))]
    snaps += [{"snapshot-id": 900 + i, "summary": {"operation": op}}
              for i, op in enumerate(extra_ops)]
    return {"snapshots": snaps, "partition-specs": [{"fields": []}]}


class TestStreamOracle:
    def _patch(self, monkeypatch, metadata, rows):
        entry = {"readable": True, "exists": True, "metadata_location": "m", "metadata": metadata}
        monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: entry)
        monkeypatch.setattr(sp, "run_sql", lambda ctx, jars, st, **kw: SqlResult(0, "", "", rows))

    def test_restart_epochs_exactly_once(self, monkeypatch):
        adapter = stream.StreamOp("STREAM.restart_checkpoint")
        rows = [r for b in stream.RESTART_FILES for r in b]
        run = sp.SurfaceResult(0, "", "", [], {})
        sizes = [len(b) for b in stream.RESTART_FILES]
        self._patch(monkeypatch, _stream_metadata([0, 1, 2], sizes), rows)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {}, mutate=True)["match"] is False
        # duplicate epoch (a replayed micro-batch committed twice)
        self._patch(monkeypatch, _stream_metadata([0, 1, 1], sizes), rows)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is False
        # gap (a lost epoch)
        self._patch(monkeypatch, _stream_metadata([0, 2], sizes[:2]), rows)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is False
        # two query ids: the restart did not resume the checkpoint
        meta = _stream_metadata([0, 1, 2], sizes)
        meta["snapshots"][2]["summary"][stream.QUERY_ID] = "q2"
        self._patch(monkeypatch, meta, rows)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is False

    def test_complete_mode_needs_overwrite_commits_and_final_aggregate(self, monkeypatch):
        adapter = stream.StreamOp("STREAM.write_complete")
        expected = adapter._expected_sink_rows()
        assert sorted(expected, key=lambda r: r["p"]) == [
            {"p": "a", "n": 2, "total": 4040}, {"p": "b", "n": 1, "total": 2020},
            {"p": "c", "n": 1, "total": 2040}]
        run = sp.SurfaceResult(0, "", "", [], {})
        self._patch(monkeypatch, _stream_metadata([0, 1], [2, 3], operation="overwrite"),
                    expected)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is True
        self._patch(monkeypatch, _stream_metadata([0, 1], [2, 3], operation="append"), expected)
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", {})["match"] is False

    def test_read_oracle_exact_rows_and_rate(self, monkeypatch):
        adapter = stream.StreamOp("STREAM.read_rate")
        batches = [{"batch_id": i, "rows": list(rows)} for i, rows in enumerate(stream.APPENDS)]
        good = sp.SurfaceResult(0, "", "", [], {"events": [
            {"event": "phase_done", "action": "stream_read", "batches": batches}]})
        assert adapter.verify_success(CTX, _state(), {}, good, "cp", {})["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, good, "cp", {}, mutate=True)["match"] is False
        merged = [{"batch_id": 0, "rows": [r for b in stream.APPENDS for r in b]}]
        one_batch = sp.SurfaceResult(0, "", "", [], {"events": [
            {"event": "phase_done", "action": "stream_read", "batches": merged}]})
        assert adapter.verify_success(CTX, _state(), {}, one_batch, "cp", {})["match"] is False

    def test_refused_read_with_wrong_rows_is_unsafe(self, monkeypatch):
        adapter = stream.StreamOp("STREAM.read_overwrite_reject")
        monkeypatch.setattr(sp, "catalog_entry", lambda ctx, ns, name: {
            "readable": True, "exists": True, "metadata_location": "p1"})
        ok = sp.SurfaceResult(1, "", "", [], {"events": [{
            "event": "phase_failed", "action": "stream_read",
            "batches": [{"batch_id": 0, "rows": list(stream.APPENDS[0])}]}]})
        assert adapter.check_rejection(CTX, _state(), {}, ok, "cp",
                                        {"fixture": {"pointer": "p1"}})["mutated"] is False
        leaked = sp.SurfaceResult(1, "", "", [], {"events": [{
            "event": "phase_failed", "action": "stream_read",
            "batches": [{"batch_id": 0, "rows": [stream.OVERWRITE_ROW]}]}]})
        assert adapter.check_rejection(CTX, _state(), {}, leaked, "cp",
                                        {"fixture": {"pointer": "p1"}})["mutated"] is True

    def test_upgrade_is_not_applicable_on_the_floor_client(self):
        adapter = stream.StreamOp("STREAM.upgrade_checkpoint")
        floor = replace(_state(), client_pin="1.10.1")
        assert adapter.structural_precondition(floor, {}).applicability is \
            Applicability.NOT_APPLICABLE
        assert adapter.structural_precondition(_state(), {}).is_applicable

    def test_append_into_base_is_modelled(self):
        adapter = stream.StreamOp("STREAM.write_append")
        before = _state()
        after = adapter.expected_effect(before, {}, "success").state
        assert len(after.table.rows) == len(before.table.rows) + 4
        assert len(after.table.snapshot_history) == len(before.table.snapshot_history) + 2


class TestMigOracle:
    def _patch(self, monkeypatch, summary, rows, listed=(), local=None, props=None):
        meta = {"current-snapshot-id": 1, "properties": props or {"gc.enabled": "false"},
                "snapshots": [{"snapshot-id": 1, "summary": summary}]}
        entry = {"readable": True, "exists": True, "iceberg_type": "TABLE",
                 "metadata_location": "m", "metadata": meta}
        monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: entry)
        monkeypatch.setattr(sp, "list_prefix", lambda ctx, prefix: list(listed))
        monkeypatch.setattr(sp, "run_sql", lambda ctx, jars, st, **kw: SqlResult(0, "", "", rows))
        monkeypatch.setattr(mig.MigOp, "_local_files", lambda self, ctx, p: local or ["f1", "f2"])

    def test_snapshot_references_in_place(self, monkeypatch):
        adapter = mig.MigOp("MIG.snapshot")
        prepared = {"run": "r", "fixture": {"source_files": ["f1", "f2"]},
                    "fixture_producer": "session catalog"}
        summary = {"added-data-files": "2", "added-records": "3"}
        self._patch(monkeypatch, summary, mig._source_rows())
        run = sp.SurfaceResult(0, "", "", [], {})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared)["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared,
                                      mutate=True)["match"] is False
        # negative controls: data copied into the target; gc left enabled
        self._patch(monkeypatch, summary, mig._source_rows(),
                    listed=["wg/p4e_snapshot/data/x.parquet"])
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared)["match"] is False
        self._patch(monkeypatch, summary, mig._source_rows(), props={"gc.enabled": "true"})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared)["match"] is False

    def test_fixture_producer_is_labelled(self):
        assert "fixture producer" in mig.__doc__.lower()
        assert "never a system under test" in mig.__doc__.lower()


class TestCatOracle:
    def test_pagination_exact_listing(self, monkeypatch):
        adapter = cat.Pagination()
        tables = adapter.tables()
        monkeypatch.setattr(sp, "catalog_names", lambda ctx, ns: {"readable": True,
                                                                   "tables": tables})
        rows = [[cat.Pagination.NS, t, "false"] for t in tables]
        run = sp.SurfaceResult(0, "", "", [], {"rows": rows})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp")["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", mutate=True)["match"] is False
        dup = sp.SurfaceResult(0, "", "", [], {"rows": rows + rows[:1]})
        assert adapter.verify_success(CTX, _state(), {}, dup, "cp")["match"] is False
        short = sp.SurfaceResult(0, "", "", [], {"rows": rows[:2]})
        assert adapter.verify_success(CTX, _state(), {}, short, "cp")["match"] is False

    def test_purge_must_not_touch_the_neighbour(self, monkeypatch):
        adapter = cat.PurgeOwner()
        neighbour = ["wg/p4e_purge_owner_neighbour/data/a", "wg/p4e_purge_owner_neighbour/m"]

        def listing(ctx, prefix):
            return neighbour if "neighbour" in prefix else []
        monkeypatch.setattr(sp, "list_prefix", listing)
        monkeypatch.setattr(sp, "catalog_entry", lambda ctx, ns, name: (
            {"exists": True, "metadata_location": "n1"} if "neighbour" in name
            else {"exists": False}))
        prepared = {"neighbour_objects": neighbour, "neighbour_pointer": "n1",
                    "target_objects": ["x"]}
        run = sp.SurfaceResult(0, "", "", [], {})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared)["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", prepared,
                                      mutate=True)["match"] is False
        collateral = dict(prepared, neighbour_objects=neighbour + ["wg/p4e_purge_owner_neighbour/z"])
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", collateral)["match"] is False

    def test_gate9_cases_are_reused_not_reimplemented(self):
        from iceberg_compat.runner import failures
        assert cat.CommitUnknown.cases == (failures.case_unknown_commit,)
        assert cat.CommitConflict.cases == (failures.case_non_conflicting,
                                            failures.case_conflicting)

    def test_gate9_verdict_mutation(self):
        adapter = cat.CommitUnknown()
        case = {"key": "k", "verdict": "PASS_SUPPORTED",
                "assertions": {"a": {"passed": True}}}
        run = sp.SurfaceResult(0, "", "", [], {"cases": [case]})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp")["match"] is True
        assert adapter.verify_success(CTX, _state(), {}, run, "cp", mutate=True)["match"] is False
        failed = dict(case, assertions={"a": {"passed": False}})
        run = sp.SurfaceResult(0, "", "", [], {"cases": [failed]})
        assert adapter.verify_success(CTX, _state(), {}, run, "cp")["match"] is False


# =====================================================================================
# Guards
# =====================================================================================

class TestSessionCatalogIsAFixtureProducer:
    """A-P4-2 / RL-0019: the session catalog that holds MIG's import source is a fixture
    producer. If it ever became an axis the 16/64/96/384 census would silently change."""

    def test_census_is_unchanged(self, repo_root):
        lock = json.loads((repo_root / "resolved-lock.json").read_text())
        census = census_from_lock(lock)
        assert (census["release_pairs"], census["configuration_format_cells"],
                census["directed_edges"], census["edge_format_cells"]) == (16, 64, 96, 384)
        assert len(census["clients"]) == 4 and len(census["servers"]) == 4

    def test_session_catalog_is_absent_from_every_axis(self, repo_root):
        lock = json.loads((repo_root / "resolved-lock.json").read_text())
        scope = json.loads((repo_root / "spec/scope.json").read_text())
        assert scope["independent_version_axes"] == [
            "iceberg_client_release", "iceberg_catalog_server_release"]
        for axis in lock["axes"].values():
            blob = json.dumps(axis).lower()
            assert "spark_catalog" not in blob and "session" not in blob

    def test_no_capability_evidence_is_keyed_by_the_session_catalog(self, repo_root):
        data = json.loads((repo_root / "spec/capability/mig.json").read_text())
        for entry in data["entries"]:
            assert "spark_catalog" not in json.dumps(entry["key"])

    def test_every_mig_artifact_labels_it_a_fixture_producer(self):
        ledger = _ledger()
        mig_rows = [o for o in ledger["operations"] if o["operation_id"].startswith("MIG.")]
        assert mig_rows and all("fixture producer" in json.dumps(o).lower()
                                for o in mig_rows if o.get("uses_session_catalog"))
        assert "fixture producer" in json.dumps(
            json.loads((REPO / "spec/expected_rejections/mig.json").read_text())).lower()


def test_batch_e_adapters_are_searchable_and_bound_only_where_they_read_the_table():
    """D19 (replaces RL-E-003's exclusion): VIEW and STREAM.write_append name the
    table's base columns, so they carry the base-column contract; the operations on
    their own objects are valid in any state that has the table."""
    from iceberg_compat.adapters.contracts import contract_class
    from iceberg_compat.adapters.families._evolution import add_column_to_rows
    from iceberg_compat.planner.state import SchemaField
    from dataclasses import replace
    root = initial_state(2, seeded=True)
    table = root.table
    schema = replace(table.schema, fields=table.schema.fields
                     + (SchemaField(table.schema.next_field_id, "extra", "string"),),
                     next_field_id=table.schema.next_field_id + 1)
    evolved = root.with_table(replace(table, schema=schema,
                                      rows=add_column_to_rows(table.rows, "extra")))
    for adapter in adapter_registry.discover():
        if adapter.operation_id.split(".")[0] not in BATCH_E:
            continue
        assert not hasattr(adapter, "search_excluded")
        assert adapter.model_contract(root, {}) is None, adapter.operation_id
        bound = adapter.operation_id.startswith("VIEW.") or adapter.operation_id == "STREAM.write_append"
        got = contract_class(adapter.model_contract(evolved, {}))
        assert got == ("SCHEMA_BINDING" if bound else None), adapter.operation_id


def test_every_batch_e_operation_has_an_adapter_or_a_disposition():
    """P4-02 for VIEW, STREAM, MIG, CAT: 45 operations, none silently omitted."""
    mine = [o["operation_id"] for o in _inventory() if o["category"] in BATCH_E]
    assert len(mine) == 45
    ready = {a.operation_id for a in adapter_registry.discover()}
    rows = {o["operation_id"]: o for o in _ledger()["operations"]}
    assert sorted(rows) == sorted(mine)
    allowed = {"NO_ADAPTER", "KNOWN_UNSUPPORTED", "BLOCKED_FIXTURE", "BLOCKED_ARTIFACT",
               "NOT_APPLICABLE", "UNKNOWN"}
    for op in mine:
        row = rows[op]
        if op in ready:
            assert row["status"] == "ADAPTER", op
        else:
            assert row["status"] in allowed and row["status"] != "NO_ADAPTER", op
            assert row.get("evidence"), f"{op}: a disposition needs evidence"


def test_batch_e_ledger_uses_the_correction_ledger_columns():
    ledger = _ledger()
    columns = [c.strip() for c in json.loads(
        (REPO / "spec/reconciliation/correction_ledger.json").read_text())["columns"]
        .split("(")[0].split(",")]
    for entry in ledger["entries"]:
        assert entry["id"].startswith("RL-E-")
        for column in columns:
            assert column in entry, (entry["id"], column)


# =====================================================================================
# RL-E-004 does not move any committed V4 verdict
# =====================================================================================

def test_exception_summary_change_regrades_every_committed_v4_case_identically():
    """Raw stderr is not retained in the V4 ledger, so the check runs on what was
    recorded: the new summary of each recorded summary is that summary unchanged, and
    classify_step on it gives the recorded rejection class and verdict inputs."""
    ledger = json.loads((REPO / "v4" / "V4-R05-experimental-ledger.json").read_text())
    registry = v.load_registry(REPO)
    checked = 0
    for case in ledger["cases"]:
        for name, step in (case.get("steps") or {}).items():
            recorded = step.get("exception_summary")
            if recorded is None:
                continue
            again = v.exception_summary("\n".join(recorded))
            assert again == recorded, (case["case_id"], name)
            assert v.classify_rejection(again) == step["rejection_class"], (case["case_id"], name)
            if step.get("operation"):
                kw = dict(operation=step["operation"], client="any", server="any",
                          succeeded=False, registry=registry, mutation=step.get("mutation"),
                          reconciliation=step.get("reconciliation"), table_format=4)
                assert (v.classify_step(messages=recorded, **kw)["verdict"]
                        == v.classify_step(messages=again, **kw)["verdict"])
            checked += 1
    assert checked == 9  # every committed V4 step that recorded a rejection summary


def test_error_class_lines_are_only_appended():
    """The marker-line prefix of any summary is unchanged; appended lines carry no
    rejection-class marker."""
    stderr = "\n".join(
        [f"ERROR line {i} Cannot x" for i in range(15)]
        + ["[TASK_WRITE_FAILED] Task failed while writing rows", "[A.B] second"])
    new = v.exception_summary(stderr)
    assert new[:12] == [f"ERROR line {i} Cannot x" for i in range(12)]
    assert new[12:] == ["[TASK_WRITE_FAILED] Task failed while writing rows", "[A.B] second"]
    assert v.classify_rejection(new[12:]) == v.classify_rejection([])


def test_non_duplicate_import_rejection_checks_pointer_not_imported_rows(monkeypatch):
    """RL-E-013: an empty import target that a refused import left untouched is not a
    mutation; a moved pointer is (run-p4e-smoke-blocked measured exactly that move)."""
    adapter = mig.MigOp("MIG.add_files_filter")
    fixture = {"fixture": {"pointer": "m0", "snapshot_ids": []}}
    entry = {"readable": True, "exists": True, "metadata_location": "m0",
             "metadata": {"snapshots": [], "properties": {}}}
    monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: entry)
    assert adapter.check_rejection(CTX, _state(), {}, None, "cp", fixture)["mutated"] is False
    moved = dict(entry, metadata_location="m1")
    monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: moved)
    assert adapter.check_rejection(CTX, _state(), {}, None, "cp", fixture)["mutated"] is True
