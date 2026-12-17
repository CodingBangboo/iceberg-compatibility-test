"""Phase 4 Step 6: the Stateful suite generator, root recipes, evidence keying
(RL-0069), safe-negative admission (A-P4-11), export completeness and the audit."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from iceberg_compat.adapters.base import Capability, CapabilityDecision, CapabilityEvidence, CapabilityKey
from iceberg_compat.adapters.capability import resolve
from iceberg_compat.planner import atomic_suite, roots
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner import stateful_suite as S
from iceberg_compat.planner.admission import validate_stepwise
from iceberg_compat.planner.operations import Registry, bind
from iceberg_compat.planner.releases import compile_schedule
from iceberg_compat.planner.workloads import initial_state

REPO = Path(__file__).resolve().parents[2]
INVENTORY = [o["operation_id"] for o in json.loads(
    (REPO / "spec/phase1/operations.json").read_text())]


@pytest.fixture(scope="module")
def registry():
    return Registry(INVENTORY)


@pytest.fixture(scope="module")
def ctx():
    return S.build_context(REPO, planner.load_inputs(REPO), selected=6,
                           clients=("1.12.0",), servers=("1.12.0",), formats=(1, 2, 3))


@pytest.fixture(scope="module")
def records(ctx):
    return list(S.iter_obligations(ctx))


# --- root recipes ----------------------------------------------------------------

def test_recipes_build_and_respect_their_format_floor(registry):
    for name in roots.RECIPES:
        for fmt in (1, 2, 3, 4):
            recipe = roots.RECIPES[name]
            ok = ((recipe.formats is None or fmt in recipe.formats)
                  and (recipe.minimum_format is None or fmt >= recipe.minimum_format))
            if ok:
                state, steps = roots.build(name, fmt, registry)
                assert len(steps) == len(recipe.steps)
            else:
                with pytest.raises(roots.RecipeError):
                    roots.build(name, fmt, registry)
    # A table created at V3+ cannot hold position deletes; V1 cannot either.
    assert roots.RECIPES["position_deleted"].formats == (2,)
    typed, _ = roots.build("typed", 2, registry)
    assert {"c_dec", "c_flt", "c_long", "c_bin", "c_tz", "c_ntz"} <= set(
        typed.table.schema.names())


def test_fixture_steps_never_count_as_coverage(ctx):
    from iceberg_compat.planner.coverage_search import coverage_of
    from iceberg_compat.planner.workloads import Workload

    prefix = tuple(bind(op, args) for op, args in roots.RECIPES["typed"].steps)
    w = Workload(actions=prefix + (bind("READ.scan"),), initial_format=2,
                 root_fixture="typed", fixture_steps=len(prefix))
    cov = coverage_of([w], {"READ.scan", "SCHEMA.add_optional"})
    assert cov["operations_covered"] == 1
    assert "SCHEMA.add_optional" in cov["operations_uncovered"]


# --- RL-0069: evidence keyed by the format at the operation ------------------------

def _measured(op, fmt):
    return CapabilityEvidence({CapabilityKey(op, "1.12.0", "1.12.0", fmt): CapabilityDecision(
        Capability.SUPPORTED, "measured", basis="measured")})


def test_a_create_is_keyed_by_the_format_it_creates(registry):
    adapter = registry.get("FORMAT.create_v1")
    state = initial_state(2, seeded=False)
    from dataclasses import replace
    state = replace(state.with_table(replace(state.table, namespace_exists=True)),
                    client_pin="1.12.0", server_pin="1.12.0")
    args = list(adapter.parameter_domain(state, None) or [{"format_version": 1}])[0]
    args = dict(args, format_version=1)
    decision = resolve(adapter, state, args, _measured("FORMAT.create_v1", 1), "measured")
    assert decision.capability is Capability.SUPPORTED


def _payload(op, graded_format, initial_format=2):
    return {"mode": "atomic", "verdict": "PASS_SUPPORTED", "client": "1.12.0",
            "server": "1.12.0", "initial_format": initial_format, "mutation_test": False,
            "expectation_registry": {"registry_committed_at_head": True},
            "capability_evidence": {"committed_at_head": True},
            "root_preparation": {"prepared": True},
            "steps": [{"kind": "operation", "verdict": "PASS_SUPPORTED", "label": op,
                       "comparison": {"match": True},
                       "request_evidence": {"request_observed_at_server": True},
                       "grading": {"operation": op, "table_format": graded_format}}]}


def test_the_recorder_keys_by_the_format_at_the_operation():
    from iceberg_compat.adapters.capability_recorder import candidate_entry

    ns = candidate_entry(_payload("NS.create", 2), "a.json", "run-x", "sha")
    assert ns["key"]["table_format"] is None, "format-independent: any format"
    up = candidate_entry(_payload("FORMAT.v2_delete_after_upgrade", 2, initial_format=1),
                         "b.json", "run-x", "sha")
    assert up["key"]["table_format"] == 2, "the V1 cell's operation acts at V2"


# --- A-P4-11 ------------------------------------------------------------------------

def test_a_safe_negative_step_is_not_pending_in_the_measured_tier(registry):
    schedule = compile_schedule((bind("SCHEMA.add_duplicate", {"name": "p"}),), (), ())
    result = validate_stepwise(schedule, initial_state(2, seeded=True), registry,
                               CapabilityEvidence(), client="1.12.0", server="1.12.0",
                               tier="measured")
    assert result.steps[0].status == "EXPECTED_NEGATIVE"
    assert not result.pending


# --- the generator ----------------------------------------------------------------

def test_every_obligation_is_a_test_or_has_a_category(records):
    cats = {r["category"] for r in records}
    assert cats <= {"test", "inapplicable", "other_lane", "technically_blocked",
                    "implementation_gap"}
    for r in records:
        if r["category"] != "test":
            assert r["blockers"] and r["actions"] is None
        else:
            assert r["actions"] and r["workload_identity"]
    assert len({r["candidate_id"] for r in records}) == len(records)


def test_generation_is_deterministic(ctx, records):
    again = list(S.iter_obligations(ctx))
    assert [r["candidate_id"] for r in again] == [r["candidate_id"] for r in records]
    assert again == records


def test_replay_rebuilds_and_refuses_a_stale_line(ctx, records):
    r = next(r for r in records if r["category"] == "test" and r["source"] == "search")
    assert S.specify(ctx, r)["obligation"].candidate_id == r["candidate_id"]
    with pytest.raises(S.ReplayMismatch):
        S.specify(ctx, dict(r, status="ADMITTED", case_id="CASE.tampered"))


def test_revalidation_keeps_the_candidate_identity(ctx, records):
    for r in records[:20]:
        assert S.revalidate_record(ctx, r)["candidate_id"] == r["candidate_id"]


def test_pending_tests_link_to_atomic_candidates(records):
    pending = [r for r in records if r["status"] == "BLOCKED_PENDING_ATOMIC_EVIDENCE"]
    assert pending
    for r in pending:
        for key in r["pending_atomic_evidence"]:
            assert key["atomic_candidates"], (r["candidate_id"], key)


def test_every_exported_slice_test_is_complete(ctx, records):
    sys.path.insert(0, str(REPO / "scripts"))
    import stateful_completeness as C

    refs = atomic_suite.export_refs(REPO)
    for r in records:
        if r["category"] != "test" or "NOT_APPLICABLE" in (r.get("step_statuses") or []):
            continue
        out = S.export_record(ctx, r, refs)
        assert C.problems(out) == [], (r["candidate_id"], C.problems(out))
        assert out["test"]["steps"][0]["role"] in (
            "fixture_production" if r["fixture_steps"] else "workload",)


def test_selection_is_stratified_and_deterministic(records):
    first = S.representative_selection(records)
    assert first == S.representative_selection(list(reversed(records)))
    strata = {name for r in first for name in r["strata"]}
    # Every pattern the eligible pool offers gets a test (the full suite offers all six).
    offered = {name for name, _fmt, pred in S.STRATA if name.startswith("pattern:")
               and any(pred(r) for r in records if r["category"] == "test"
                       and r["client"] == "1.12.0" and r["server"] == "1.12.0"
                       and r["lane"] == "adopted" and S._only_last_negative(r))}
    assert offered and offered <= strata


def test_a_ref_read_after_a_schema_change_is_not_predicted(registry):
    """RL-0070 (run-s6-stateful, ST.e582c1cde52668a4e9e4): a ref at main's current
    snapshot, then ADD COLUMN; time travel to the ref reads the snapshot's schema, so
    the current columns are not the prediction. It was graded FAIL_COMPATIBILITY from
    measured atomic evidence: a harness defect, not an Iceberg result."""
    from dataclasses import replace

    state = replace(initial_state(3, seeded=True), client_pin="1.12.0", server_pin="1.12.0")
    steps = [("REF.branch_retention", {"fixture": "history", "min_snapshots": 2,
                                       "name": "b_ret", "retain_days": 7, "snapshot_days": 3}),
             ("SCHEMA.add_first", {"name": "c_first", "type": "string"})]
    for op, args in steps:
        adapter = registry.get(op)
        assert adapter.model_contract(state, args) is None
        state = adapter.expected_effect(state, args, "success").state
    read = registry.get("READ.snapshot_id_sql")
    assert read.model_contract(state, {"ref": "b_ret"}).startswith("ROWS_AT_SNAPSHOT")


def test_maintenance_recipes_and_disabled_merge_need_the_base_columns(registry):
    """RL-0073 (run-s6-stateful2): recipe fixtures insert base rows by position, and the
    disabled schema merge's registered rejection holds only on the exact base schema."""
    from dataclasses import replace

    base = replace(initial_state(2, seeded=True), client_pin="1.12.0", server_pin="1.12.0")
    added = registry.get("SCHEMA.add_first").expected_effect(
        base, {"name": "c_first", "type": "string"}, "success").state
    for op in ("MAINT.rewrite_mor", "MAINT.expire_branch"):
        adapter = registry.get(op)
        args = list(adapter.parameter_domain(base, None) or [{}])[0]
        assert adapter.model_contract(base, args) is None, op
        assert adapter.model_contract(added, args).startswith("SCHEMA_BINDING"), op
    merge = registry.get("SCHEMA.schema_merge_disabled")
    assert merge.model_contract(base, {}) is None
    typed, _ = roots.build("typed", 2, registry)
    assert merge.model_contract(typed, {}).startswith("SCHEMA_BINDING")
    assert registry.get("SCHEMA.schema_merge_add").model_contract(typed, {}) is None
