"""Phase 4 Step 4, Batch A (core data plane): adapters, oracles, framework hooks.

Three groups, all with I/O faked (no Docker):

1. **Framework hooks** in `runner/execute.py` (``ADAPTER_HOOKS``) and the atomic
   probe selection in `planner/plan.representative_plans(operations=...)`. Each hook
   can only add evidence or a precondition; an adapter without hooks runs exactly as
   in Phase 3. (The request-boundary counter fix is ai_main's, RL-0025.)
2. **Inventory accounting** (P4-02) for TABLE, NS, WRITE, READ, DELETE, UPDATE and
   MERGE: every operation has an adapter or a disposition with evidence, and each
   adapter's bindings, fixture model, effect and format floor are consistent.
3. **Oracles, per family**: a positive control (a world that did what the model
   says passes), a negative control (a world that did not is caught) and a mutation
   test (a deliberately wrong spec is caught), against a fake catalog DB / object
   store / client.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest

from iceberg_compat.adapters import registry
from iceberg_compat.adapters.base import Applicability, Capability, CapabilityEvidence
from iceberg_compat.adapters.families import _dataplane as dp
from iceberg_compat.adapters.families import (
    delete as delete_family,
    merge as merge_family,
    ns as ns_family,
    read as read_family,
    table as table_family,
    update as update_family,
    write as write_family,
)
from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner.operations import BaseAdapter, Registry, bind
from iceberg_compat.planner.workloads import BASE_COMMIT_BATCHES, initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.attest import compare_rows
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]
BATCH_A = ("TABLE", "NS", "WRITE", "READ", "DELETE", "UPDATE", "MERGE")
FAMILIES = {"TABLE": table_family, "NS": ns_family, "WRITE": write_family,
            "READ": read_family, "DELETE": delete_family, "UPDATE": update_family,
            "MERGE": merge_family}


def _inventory() -> list[dict]:
    return json.loads((REPO / "spec/phase1/operations.json").read_text())


def _adapters() -> dict[str, BaseAdapter]:
    return {a.operation_id: a for a in registry.discover()}


# ============================================================================
# 1. Framework hooks
# ============================================================================

@dataclass
class World:
    rows: list[dict]
    pointer: str = "m1.json"
    snapshots: list[int] = field(default_factory=lambda: [1])
    objects: list[str] = field(default_factory=lambda: ["wg/t/data/a.parquet"])
    log_lines: int = 0
    log_window: int | None = None  # emulate `docker logs --tail N`
    sql_seen: list[str] = field(default_factory=list)
    op_result: SqlResult = field(default_factory=lambda: SqlResult(0, "", "", []))


def _install(monkeypatch, world: World) -> None:
    def run_sql(container, statements, jars, **kw):
        world.sql_seen.append(statements)
        if statements.strip().startswith("SELECT"):
            return SqlResult(0, "", "", [dict(r) for r in world.rows])
        world.log_lines += 1
        return world.op_result

    def capture(ctx, table, namespace):
        return {"table": table, "errors": [], "catalog_db_pointer": world.pointer,
                "table_exists": True, "rest_pointer": world.pointer,
                "snapshot_ids": list(world.snapshots), "objects": list(world.objects)}

    def logs(container, tail=400):
        lines = ["x"] * world.log_lines
        if tail != "all":
            lines = lines[-int(tail):]
        return "\n".join(lines)

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state", capture)
    monkeypatch.setattr(execute.compose, "logs", logs)
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")


def _root():
    root = initial_state(2, seeded=True)
    return root


def _run(adapter, root, args=None, *, expectations=None, mutate=False):
    reg = Registry([o["operation_id"] for o in _inventory()], adapters=[adapter])
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", bind(adapter.operation_id, args or {})),),
        root=root, registry=reg, evidence=CapabilityEvidence(),
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2,
        expectations=expectations, inject_wrong_expectation=mutate,
    )


class Hooked(BaseAdapter):
    """A minimal adapter exercising every hook, with switchable outcomes."""

    operation_id = "WRITE.insert_select"
    minimum_format = 1

    def __init__(self, *, prepared=True, expected=None, actual=None, established=True,
                 reject_checks=None, negative=False):
        self.prepared, self.expected, self.actual = prepared, expected, actual
        self.established, self.reject_checks, self.negative = established, reject_checks, negative
        self.calls: list[str] = []

    def structural_precondition(self, state, args):
        if self.negative:
            return dp.Decision(Applicability.EXPECTED_NEGATIVE, "negative")
        return dp.Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence):
        return dp.CapabilityDecision(Capability.SUPPORTED, "test")

    def expected_effect(self, state, args, outcome):
        if outcome == "expected_rejection":
            return dp.Effect(state, outcome="expected_rejection")
        return dp.Effect(None if self.negative else state, unknown=self.negative)

    # The executor's ONE hook vocabulary (RL-0038). Batch A's own adapter reaches it
    # through the shim in _dataplane.py; this fake speaks it directly.
    def compile(self, state, args, actor):
        statements = ["INSERT INTO wg.t VALUES ({{n}})"]
        runtime = args.get("_runtime")
        if runtime is not None:
            self.calls.append("bind")
            statements = [s.replace("{{n}}", str(runtime["bindings"]["n"]))
                          for s in statements]
        return statements

    def prepare_runtime(self, ctx, state, args, classpath):
        self.calls.append("prepare")
        fixture = {"prepared": self.prepared, "reason": "fake", "bindings": {"n": 7}}
        return {"ok": self.prepared, "state": state, "runtime": fixture,
                "evidence": fixture, "reason": "fake"}

    def observe_success(self, ctx, before, after, args, run, jars, fixture):
        self.calls.append("observe")
        return {"expected": self.expected, "actual": self.actual,
                "evidence": {"source": "fake"}, "established": self.established}

    def verify_rejection(self, ctx, state, args, run, prepared):
        self.calls.append("observe_rejection")
        checks = self.reject_checks or []
        mutated = (True if any(c.get("passed") is False for c in checks)
                   else None if any(c.get("passed") is None for c in checks) else False)
        return {"mutated": mutated, "adapter_checks": checks}


def test_hooks_absent_leave_the_phase3_record_unchanged(monkeypatch):
    world = World(rows=[dict(r) for b in BASE_COMMIT_BATCHES for r in b])
    _install(monkeypatch, world)
    adapter = _adapters()["READ.scan"]
    result = _run(adapter, _root())
    step = result.steps[0].as_dict()
    assert result.verdict == v.PASS_SUPPORTED
    assert "fixture" not in step and "oracle" not in step


def test_fixture_that_fails_validation_blocks_the_step(monkeypatch):
    world = World(rows=[])
    _install(monkeypatch, world)
    adapter = Hooked(prepared=False)
    result = _run(adapter, _root())
    assert result.steps[0].verdict == "BLOCKED_FIXTURE"
    assert result.verdict == "BLOCKED_FIXTURE"
    assert world.sql_seen == [], "nothing may run on an invalid fixture"


def test_bound_statement_and_hook_oracle_pass(monkeypatch):
    world = World(rows=[])
    _install(monkeypatch, world)
    facts = [{"fact": "f", "value": "1"}]
    adapter = Hooked(expected=facts, actual=list(facts))
    result = _run(adapter, _root())
    assert result.verdict == v.PASS_SUPPORTED
    assert "INSERT INTO wg.t VALUES (7);" in world.sql_seen[0]
    assert adapter.calls == ["prepare", "bind", "observe"]
    assert result.steps[0].oracle == {"source": "fake"}


def test_hook_oracle_mismatch_is_a_correctness_failure(monkeypatch):
    _install(monkeypatch, World(rows=[]))
    adapter = Hooked(expected=[{"fact": "f", "value": "1"}], actual=[{"fact": "f", "value": "2"}])
    assert _run(adapter, _root()).verdict == v.FAIL_CORRECTNESS


def test_unestablished_oracle_is_never_a_pass(monkeypatch):
    _install(monkeypatch, World(rows=[]))
    facts = [{"fact": "f", "value": "1"}]
    adapter = Hooked(expected=facts, actual=list(facts), established=False)
    assert _run(adapter, _root()).steps[0].verdict == "INCONCLUSIVE_INFRA"


def test_mutation_is_detected_even_with_an_empty_expectation(monkeypatch):
    """WG-13 through the hook path: the injected wrong expectation is never vacuous."""
    _install(monkeypatch, World(rows=[]))
    adapter = Hooked(expected=[], actual=[])
    assert _run(adapter, _root()).verdict == v.PASS_SUPPORTED
    _install(monkeypatch, World(rows=[]))
    assert _run(Hooked(expected=[], actual=[]), _root(), mutate=True).verdict == v.FAIL_CORRECTNESS


@pytest.mark.parametrize("checks, verdict", [
    ([{"name": "other table", "passed": False}], v.FAIL_UNSAFE_REJECTION),
    ([{"name": "other table", "passed": None}], v.INCONCLUSIVE_COMMIT),
])
def test_rejection_checks_can_only_make_a_rejection_less_favourable(monkeypatch, checks, verdict):
    world = World(rows=[dict(r) for b in BASE_COMMIT_BATCHES for r in b])
    world.op_result = SqlResult(1, "", "java.lang.IllegalStateException: boom\n", [])
    _install(monkeypatch, world)
    adapter = Hooked(negative=True, reject_checks=checks)
    result = _run(adapter, _root())
    assert result.steps[0].verdict == verdict
    assert result.steps[0].grading["mutation"]["family_oracle"]["adapter_checks"] == checks \
        if verdict == v.FAIL_UNSAFE_REJECTION else True




@pytest.mark.slow
def test_atomic_probe_selection_by_operation():
    inputs = planner.load_inputs(REPO)
    selected = planner.representative_plans(
        inputs, client="1.12.0", server="1.12.0", table_format=2,
        operations=("TABLE.create_empty", "NS.create", "DELETE.row_mor", "NOPE.x"))
    by_op = {e["workload"].actions[0].operation_id: e for e in selected}
    assert set(by_op) == {"TABLE.create_empty", "NS.create", "DELETE.row_mor"}
    assert all(e["kind"] == "atomic" and e["obligation"].mode == "atomic" for e in selected)
    create = by_op["TABLE.create_empty"]
    assert create["workload"].root_fixture == "namespace"
    assert not create["root"].table.exists and create["root"].table.namespace_exists
    assert create["workload"].actions[0].arg_dict == {"format_version": 2}
    assert by_op["NS.create"]["workload"].actions[0].arg_dict == {"namespace": "ba_ns_create"}
    # Default selection is unchanged when no operation is asked for.
    default = planner.representative_plans(inputs, client="1.12.0", server="1.12.0",
                                           table_format=2)
    assert [e["kind"] for e in default][0] == "atomic"
    assert default[0]["workload"].provenance == ("curated",)


@pytest.mark.slow
def test_format_floor_blocks_an_atomic_probe_below_it():
    inputs = planner.load_inputs(REPO)
    selected = planner.representative_plans(
        inputs, client="1.12.0", server="1.12.0", table_format=1,
        operations=("DELETE.deletion_vector", "DELETE.row_mor"))
    ops = {e["workload"].actions[0].operation_id: e for e in selected}
    # Below the floor the plan is a safe-negative (KNOWN_UNSUPPORTED), not dropped.
    for op in ("DELETE.deletion_vector", "DELETE.row_mor"):
        assert op in ops


# ============================================================================
# 2. Inventory accounting (P4-02)
# ============================================================================

def test_every_batch_a_operation_has_an_adapter_or_a_disposition():
    adapters = _adapters()
    dispositions = {d.operation_id: d for f in FAMILIES.values() for d in f.DISPOSITIONS}
    ours = [o for o in _inventory() if o["category"] in BATCH_A]
    assert len(ours) == 140
    for op in ours:
        oid = op["operation_id"]
        assert (oid in adapters) != (oid in dispositions), oid
    assert len([o for o in ours if o["operation_id"] in adapters]) == 138
    assert set(dispositions) == {"MERGE.df", "READ.path_df"}


def test_adapter_format_floors_match_the_inventory():
    adapters = _adapters()
    for op in _inventory():
        adapter = adapters.get(op["operation_id"])
        if adapter is None or op["category"] not in BATCH_A:
            continue
        floor = op["format_constraint"]["minimum_candidate"]
        if adapter.minimum_format is not None:
            assert adapter.minimum_format == floor, op["operation_id"]


def _probe_state(adapter, fmt=2):
    return planner.atomic_root_state(getattr(adapter, "atomic_root", "base"), fmt)


@pytest.mark.parametrize("fmt", [1, 2, 3])
def test_every_adapter_binds_compiles_and_models(fmt):
    adapters = _adapters()
    for op in _inventory():
        if op["category"] not in BATCH_A or op["operation_id"] not in adapters:
            continue
        adapter = adapters[op["operation_id"]]
        state = _probe_state(adapter, fmt)
        bindings = (adapter.atomic_bindings(state) if hasattr(adapter, "atomic_bindings")
                    else list(adapter.parameter_domain(state, None)))
        assert bindings, op["operation_id"]
        for args in bindings:
            decision = adapter.structural_precondition(state, args)
            assert decision.applicability in (Applicability.APPLICABLE,
                                              Applicability.EXPECTED_NEGATIVE), op["operation_id"]
            statements = adapter.compile(state, args, "A")
            assert statements and all(isinstance(s, str) and s for s in statements)
            if decision.is_expected_negative:
                assert op["expected"]["when_supported"] in ("reject",
                                                            "contract_dependent_safe_outcome")
                # Phase 3's MergeDuplicateSource (unchanged) models a success as "no
                # change"; every Batch A negative has no success model at all.
                if op["operation_id"] != "MERGE.duplicate_source":
                    assert adapter.expected_effect(state, args, "success").is_unknown
            else:
                assert not adapter.expected_effect(state, args, "success").is_unknown, \
                    op["operation_id"]
            rejection = adapter.expected_effect(state, args, "expected_rejection")
            assert rejection.state is not None


def test_reject_contracts_are_negative_variants():
    """Every inventory 'reject' operation in Batch A is a structural negative."""
    adapters = _adapters()
    for op in _inventory():
        if op["category"] in BATCH_A and op["expected"]["when_supported"] == "reject":
            adapter = adapters[op["operation_id"]]
            state = _probe_state(adapter)
            args = (adapter.atomic_bindings(state) if hasattr(adapter, "atomic_bindings")
                    else [{}])[0]
            assert adapter.structural_precondition(state, args).is_expected_negative, \
                op["operation_id"]


def test_batch_a_adapters_are_eligible_for_the_search():
    """D19 (replaces RL-A-010's exclusion): every Batch A adapter takes part in the
    search; where its model does not hold it says why, per state."""
    from iceberg_compat.planner.operations import CapabilityEvidence, Registry
    from iceberg_compat.planner.workloads import Policy, explore
    adapters = _adapters()
    batch_a = {oid for oid in adapters if oid.split(".")[0] in BATCH_A}
    assert not any(hasattr(adapters[oid], "search_excluded") for oid in batch_a)
    _, ledger = explore(initial_state(2, seeded=True),
                        Registry([o["operation_id"] for o in _inventory()]),
                        Policy(max_semantic_operations=1, search_mode="exhaustive"),
                        CapabilityEvidence())
    expanded = {e["action"].split("(")[0] for e in ledger.expansions}
    # From the base root every Batch A operation with a binding there is considered
    # (READ.snapshot_id_sql binds only to an existing ref; the base root has none).
    root = initial_state(2, seeded=True)
    bindable = {oid for oid in batch_a if list(adapters[oid].parameter_domain(root, Policy()))}
    assert bindable == batch_a - {"READ.snapshot_id_sql"}
    assert bindable <= expanded


def test_v4_is_outside_the_documentation_claims():
    adapters = _adapters()
    state = initial_state(4, seeded=True)
    adapter = adapters["WRITE.insert_select"]
    decision = adapter.capability(state, {}, CapabilityEvidence())
    assert decision.capability is Capability.UNKNOWN


def test_read_first_batch_constants_match_the_base_root():
    assert read_family.FIRST_BATCH == [dict(r) for r in BASE_COMMIT_BATCHES[0]]
    assert read_family.SECOND_BATCH == [dict(r) for r in BASE_COMMIT_BATCHES[1]]


def test_iceberg_bucket_matches_the_spec_test_vectors():
    """Iceberg spec, Appendix B: hash(34) = 2017239379, hash('iceberg') = 1210000089."""
    import struct
    assert read_family._murmur3_32(struct.pack("<q", 34)) == 2017239379
    assert read_family._murmur3_32("iceberg".encode()) == 1210000089
    assert read_family.iceberg_truncate(-1, 10) == -10
    assert read_family.iceberg_truncate("abcdef", 3) == "abc"
    assert read_family.iceberg_bucket(None, 16) is None


# ============================================================================
# 3. Oracles: positive control, negative control, mutation test per family
# ============================================================================

class FakeProbe:
    """Catalog DB + object store + client, as dictionaries."""

    def __init__(self, *, tables=None, namespaces=None, meta=None, objects=None, reads=None):
        self.tables_ = tables or {}            # (ns, name) -> pointer
        self.namespaces_ = namespaces or {}    # ns -> props
        self.meta = meta or {}                 # pointer -> metadata dict
        self.objects_ = objects or []
        self.reads = reads or {}               # source -> rows
        self.ctx = StackContext(project="t", client_release="1.12.0")

    def sql(self, statements):
        rows = []
        for statement in statements:
            m = re.search(r"'__q', '([^']+)'.* FROM (.+)$", statement)
            tag, source = m.group(1), m.group(2).strip()
            for r in self.reads.get(source, []):
                rows.append({"__q": tag, "__r": r})
        return SqlResult(0, "", "", rows)

    def namespaces(self):
        return set(self.namespaces_) | {ns for ns, _ in self.tables_}

    def ns_properties(self, name):
        return self.namespaces_.get(name)

    def tables(self, ns):
        return {t for n, t in self.tables_ if n == ns}

    def table_names(self, ns):  # the fake catalog holds no views
        return self.tables(ns)

    def pointer(self, ns, table):
        return self.tables_.get((ns, table))

    def metadata(self, ns, table):
        p = self.pointer(ns, table)
        return self.meta.get(p) if p else None

    def metadata_at(self, location):
        return self.meta[location]

    def objects(self, prefix):
        return sorted(k for k in self.objects_ if k.startswith(prefix))

    def rest_namespaces(self):
        return sorted(self.namespaces())


def _observe(adapter, probe, before, *, args=None, run=None, fixture=None):
    after = adapter.expected_effect(before, args or {}, "success").state
    obs = dp.Observed()
    op = dp.OpContext(probe, adapter.fixture_state(before, args or {}), after, args or {},
                      run or SqlResult(0, "", "", []), fixture or {})
    for oracle in adapter.spec.oracles:
        oracle(op, obs)
    return compare_rows(obs.expected, obs.actual)


def _meta(*, current=2, summary=None, snapshots=(1, 2), fmt=2, props=None, refs=None):
    return {"format-version": fmt, "current-snapshot-id": current, "table-uuid": "u1",
            "location": "s3://warehouse/wg/t", "properties": props or {},
            "refs": refs or {"main": {"snapshot-id": current, "type": "branch"}},
            "snapshots": [{"snapshot-id": s, "summary": (summary or {}) if s == current else {}}
                          for s in snapshots],
            "schemas": [], "current-schema-id": 0}


def _rows_after(adapter, before, args=None):
    return adapter.expected_effect(before, args or {}, "success").state.table.rows.as_dicts()


def _single(state):
    return dp.model_single_file(state, {})


# --- WRITE -----------------------------------------------------------------------

def test_write_oracle_controls_and_mutation():
    adapter = _adapters()["WRITE.file_avro"]
    before = initial_state(2, seeded=True)
    rows = _rows_after(adapter, before)
    captured = {"target": {"pointer": "m1", "current": 1, "objects": ["wg/t/data/old.parquet"]}}

    def probe(new_files, read_rows):
        return FakeProbe(tables={("wg", "t"): "m2"}, meta={"m2": _meta(summary={"operation": "append"})},
                         objects=["wg/t/data/old.parquet", *new_files],
                         reads={"wg.t": read_rows})
    good = probe(["wg/t/data/n-00001.avro"], rows)
    assert _observe(adapter, good, before, fixture={"captured": captured})["match"]
    # negative control: the writer ignored write.format.default
    bad = probe(["wg/t/data/n-00001.parquet"], rows)
    assert not _observe(adapter, bad, before, fixture={"captured": captured})["match"]
    # negative control: a row was lost
    lost = probe(["wg/t/data/n-00001.avro"], rows[1:])
    assert not _observe(adapter, lost, before, fixture={"captured": captured})["match"]
    # mutation: a spec whose model forgets one appended row is caught
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, effect=write_family.appended(write_family.NEW_ROWS[:1])))
    assert not _observe(mutated, good, before, fixture={"captured": captured})["match"]


# --- DELETE (merge-on-read physical representation) --------------------------------

@pytest.mark.parametrize("fmt, artifact", [(2, "wg/t/data/x-00001-deletes.parquet"),
                                           (3, "wg/t/data/x-00001-deletes.puffin")])
def test_delete_mor_oracle_controls_and_mutation(fmt, artifact):
    adapter = _adapters()["DELETE.row_mor"]
    before = _single(initial_state(fmt, seeded=True))
    args = {"column": "p", "value": "b"}
    rows = _rows_after(adapter, initial_state(fmt, seeded=True), args)
    captured = {"target": {"pointer": "m1", "current": 1, "objects": ["wg/t/data/d.parquet"]}}

    def probe(new, deleted="0", read=rows):
        return FakeProbe(tables={("wg", "t"): "m2"},
                         meta={"m2": _meta(fmt=fmt, summary={"deleted-data-files": deleted})},
                         objects=["wg/t/data/d.parquet", *new], reads={"wg.t": read})
    assert _observe(adapter, probe([artifact]), before, args=args,
                    fixture={"captured": captured})["match"]
    # negative: a copy-on-write rewrite (F-03 regression) instead of a delete artifact
    cow = probe(["wg/t/data/n.parquet"], deleted="1")
    assert not _observe(adapter, cow, before, args=args, fixture={"captured": captured})["match"]
    # negative: the wrong representation for the format (position delete on V3, DV on V2)
    other = artifact.replace(".puffin", ".x") if fmt == 3 else artifact.replace(".parquet", ".puffin")
    wrong = probe([other.replace(".x", "-deletes.parquet")] if fmt == 3 else [other])
    assert not _observe(adapter, wrong, before, args=args, fixture={"captured": captured})["match"]
    # mutation: a spec that expects copy-on-write is caught by the real MoR artifacts
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, oracles=(dp.main_rows(), dp.physical("cow"))))
    assert not _observe(mutated, probe([artifact]), before, args=args,
                        fixture={"captured": captured})["match"]


# --- UPDATE ------------------------------------------------------------------------

def test_update_cow_oracle_controls_and_mutation():
    adapter = _adapters()["UPDATE.cow"]
    before = _single(initial_state(2, seeded=True))
    rows = _rows_after(adapter, initial_state(2, seeded=True))
    assert {r["id"]: r["v"] for r in rows}[2] == 21
    captured = {"target": {"pointer": "m1", "current": 1, "objects": ["wg/t/data/d.parquet"]}}
    good = FakeProbe(tables={("wg", "t"): "m2"}, meta={"m2": _meta(summary={"deleted-data-files": "1"})},
                     objects=["wg/t/data/d.parquet", "wg/t/data/n.parquet"], reads={"wg.t": rows})
    assert _observe(adapter, good, before, fixture={"captured": captured})["match"]
    stale = FakeProbe(tables={("wg", "t"): "m2"}, meta={"m2": _meta(summary={"deleted-data-files": "1"})},
                      objects=["wg/t/data/d.parquet", "wg/t/data/n.parquet"],
                      reads={"wg.t": rows_of_base()})
    assert not _observe(adapter, stale, before, fixture={"captured": captured})["match"]
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, effect=update_family.updated(
        lambda r: r["id"] == 3, {"v": 31})))
    assert not _observe(mutated, good, before, fixture={"captured": captured})["match"]


def rows_of_base():
    return [dict(r) for b in BASE_COMMIT_BATCHES for r in b]


# --- MERGE -------------------------------------------------------------------------

def test_merge_combined_oracle_controls_and_mutation():
    adapter = _adapters()["MERGE.combined"]
    before = initial_state(2, seeded=True)
    rows = _rows_after(adapter, before)
    assert sorted(r["id"] for r in rows) == [1, 3, 4, 7]
    good = FakeProbe(reads={"wg.t": rows})
    assert _observe(adapter, good, before)["match"]
    # negative control: the source row matched by both clauses was applied twice
    twice = FakeProbe(reads={"wg.t": rows + [dict(rows[-1])]})
    assert not _observe(adapter, twice, before)["match"]
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, effect=merge_family.model(lambda r: r)))
    assert not _observe(mutated, good, before)["match"]


# --- READ --------------------------------------------------------------------------

def test_read_own_output_controls_and_mutation():
    adapter = _adapters()["READ.filter"]
    before = initial_state(2, seeded=True)
    want = [r for r in rows_of_base() if r["id"] in (2, 3)]
    fixture = {"captured": {"target": {"pointer": "m1"}}}
    probe = FakeProbe(tables={("wg", "t"): "m1"})
    assert _observe(adapter, probe, before, run=SqlResult(0, "", "", want), fixture=fixture)["match"]
    # negative: the filter returned an extra row
    extra = want + [rows_of_base()[0]]
    assert not _observe(adapter, probe, before, run=SqlResult(0, "", "", extra),
                        fixture=fixture)["match"]
    # negative: the read committed something
    moved = FakeProbe(tables={("wg", "t"): "m2"})
    assert not _observe(adapter, moved, before, run=SqlResult(0, "", "", want),
                        fixture=fixture)["match"]
    # mutation: a spec expecting the wrong filter is caught
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, oracles=(
        dp.own_rows(lambda op: [r for r in dp.rows_of(op.after) if r["id"] == 2]), dp.no_commit)))
    assert not _observe(mutated, probe, before, run=SqlResult(0, "", "", want),
                        fixture=fixture)["match"]


def test_system_functions_expectation_is_spec_derived():
    expected = read_family._system_functions_expected(None)
    by_k = {r["k"]: r for r in expected}
    assert by_k[34]["bk"] == (2017239379 & 0x7FFFFFFF) % 16
    assert by_k[None]["bk"] is None and by_k[None]["tk"] is None
    assert by_k[1]["y"] == 2024 - 1970


# --- TABLE -------------------------------------------------------------------------

def test_table_rename_oracle_controls_and_mutation():
    adapter = _adapters()["TABLE.rename"]
    before = initial_state(2, seeded=True)
    rows = rows_of_base()
    captured = {"target": {"pointer": "m1", "uuid": "u1"}}
    good = FakeProbe(tables={("wg", "ba_renamed"): "m1"}, meta={"m1": _meta()},
                     reads={"wg.ba_renamed": rows})
    assert _observe(adapter, good, before, fixture={"captured": captured})["match"]
    # negative: a copy, not a rename (old name still there)
    copied = FakeProbe(tables={("wg", "ba_renamed"): "m1", ("wg", "t"): "m1"},
                       meta={"m1": _meta()}, reads={"wg.ba_renamed": rows})
    assert not _observe(adapter, copied, before, fixture={"captured": captured})["match"]
    # negative: re-created rather than renamed (new UUID)
    recreated = FakeProbe(tables={("wg", "ba_renamed"): "m9"},
                          meta={"m9": dict(_meta(), **{"table-uuid": "u2"})},
                          reads={"wg.ba_renamed": rows})
    assert not _observe(adapter, recreated, before, fixture={"captured": captured})["match"]
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, effect=lambda s, a: s))
    assert not _observe(mutated, good, before, fixture={"captured": captured})["match"]


def test_table_rejection_checks_see_the_other_table():
    adapter = _adapters()["TABLE.rename_conflict"]
    state = initial_state(2, seeded=True)
    fixture = {"captured": {"aux:ba_other": {"pointer": "o1"}}}
    op = dp.OpContext(FakeProbe(tables={("wg", "ba_other"): "o1"}), state, state, {}, None, fixture)
    assert all(c["passed"] for check in adapter.spec.reject_checks for c in check(op))
    op = dp.OpContext(FakeProbe(tables={("wg", "ba_other"): "o2"}), state, state, {}, None, fixture)
    assert not any(c["passed"] for check in adapter.spec.reject_checks for c in check(op))


def test_table_parsers():
    text = [["id", "int", ""], ["p", "string", ""], ["", "", ""],
            ["# Metadata Columns", ""], ["_spec_id", "int"],
            ["# Detailed Table Information", ""], ["Location", "s3://warehouse/wg/t"],
            ["Table Properties", "[current-snapshot-id=5,format=iceberg/parquet,format-version=2]"]]
    parsed = table_family.parse_describe(text)
    assert {"col": "id", "type": "int"} in parsed and {"location": "s3://warehouse/wg/t"} in parsed
    assert {"current-snapshot-id": "5"} in parsed and {"format-version": "2"} in parsed
    assert {"col": "_spec_id", "type": "int"} not in parsed
    assert table_family.parse_show_tables([["wg", "t", "false"]]) == [{"table": "t"}]


# --- NS ----------------------------------------------------------------------------

def test_ns_oracle_controls_and_mutation():
    adapter = _adapters()["NS.set"]
    state = initial_state(2, seeded=True)
    good = FakeProbe(namespaces={"ba_ns_set": {"exists": "true", "owner": "root",
                                               "ba.k1": "new", "ba.k2": "v2", "ba.k3": "v3"}})
    assert _observe(adapter, good, state)["match"]
    # negative: the SET dropped an unrelated key
    lost = FakeProbe(namespaces={"ba_ns_set": {"ba.k1": "new", "ba.k3": "v3"}})
    assert not _observe(adapter, lost, state)["match"]
    mutated = dp.DataPlaneAdapter(replace(adapter.spec, oracles=(
        ns_family.present("ba_ns_set", {"ba.k1": "v1", "ba.k2": "v2", "ba.k3": "v3"}),)))
    assert not _observe(mutated, good, state)["match"]


def test_ns_parsers():
    described = ns_family.parse_describe_ns([
        ["Catalog Name", "ic"], ["Namespace Name", "ba_ns_load"],
        ["Properties", "((ba.k1,v1), (ba.k2,v2), (owner,root))"]])
    assert described == [{"name": "ba_ns_load"},
                         {"properties": (("ba.k1", "v1"), ("ba.k2", "v2"))}]
    assert ns_family.parse_exists([["Catalog Name", "ic"], ["Namespace Name", "x"]]) == [
        {"known_exists": True}, {"absent_listed": False}]


def test_ns_rejection_check_detects_changed_properties():
    adapter = _adapters()["NS.create_duplicate"]
    state = initial_state(2, seeded=True)
    fixture = {"captured": {"props:ba_ns_dup": {"ba.k1": "v1", "owner": "root"}}}
    same = FakeProbe(namespaces={"ba_ns_dup": {"ba.k1": "v1", "owner": "root", "exists": "true"}})
    changed = FakeProbe(namespaces={"ba_ns_dup": {"ba.k1": "zz"}})
    op = lambda p: dp.OpContext(p, state, state, {}, None, fixture)  # noqa: E731
    assert all(c["passed"] for chk in adapter.spec.reject_checks for c in chk(op(same)))
    assert not all(c["passed"] for chk in adapter.spec.reject_checks for c in chk(op(changed)))


# ============================================================================
# 4. Registered expectations are scoped to Batch A operations and committed format
# ============================================================================

def test_batch_a_expected_rejections_load_with_independent_basis():
    from iceberg_compat.runner import expected_rejections as er
    registry_ = er.load(REPO)
    ours = [e for e in registry_.expectations
            if e.operations[0].split(".")[0] in BATCH_A]
    assert ours, "Batch A registers at least ER-MERGE-001"
    for expectation in ours:
        assert expectation.basis_class in v.ALLOWED_BASIS
        assert expectation.exception and expectation.message


def test_purge_oracle_judges_only_referenced_files():
    """RL-A-014 regression. MEASURED in run-p4a-smoke: the first purge oracle compared
    the whole table prefix, which also holds orphans of earlier cases' plain DROPs (the
    root is rebuilt under the same prefix), and graded FAIL_CORRECTNESS on files the
    purged table never referenced."""
    adapter = _adapters()["TABLE.purge"]
    before = initial_state(2, seeded=True)
    referenced = ["wg/t/data/live-1.parquet", "wg/t/data/live-2.parquet"]
    orphan = "wg/t/data/old-case-orphan.parquet"
    fixture = {"captured": {"referenced_data": referenced,
                            "target": {"objects": referenced + [orphan]}}}
    purged = FakeProbe(objects=[orphan])
    assert _observe(adapter, purged, before, fixture=fixture)["match"]
    # negative control: a referenced file survived the purge
    kept = FakeProbe(objects=[orphan, referenced[0]])
    assert not _observe(adapter, kept, before, fixture=fixture)["match"]
    # mutation: no referenced files captured is never a vacuous pass
    empty = {"captured": {"referenced_data": [], "target": {"objects": [orphan]}}}
    assert not _observe(adapter, purged, before, fixture=empty)["match"]
