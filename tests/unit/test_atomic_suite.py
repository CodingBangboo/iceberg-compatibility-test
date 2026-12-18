"""Phase 4 Step 5 (gate P4-03): the full Atomic suite generator.

Full generation takes a few seconds (no search), so these are not marked slow.
"""

from __future__ import annotations

import importlib.util
import json
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

from iceberg_compat.planner import atomic_recipes, atomic_suite as A, plan

REPO = Path(__file__).resolve().parents[2]
SUMMARY = REPO / "reports" / "atomic_suite.json"


@pytest.fixture(scope="module")
def ctx():
    return A.build_context(REPO, plan.load_inputs(REPO))


@pytest.fixture(scope="module")
def records(ctx):
    return list(A.iter_obligations(ctx))


def test_census_is_recomputed_from_the_lock(ctx):
    census = A._census(ctx)
    assert census["stable_release_pairs"] == 16
    assert census["stable_pair_format_cells"] == 64
    assert census["adopted_pair_format_cells"] == 48
    assert census["diagonal_pairs"] == 4
    assert census["client_older_pairs"] == census["client_newer_pairs"] == 6
    # stable/main and main/main: 4 + 4 + 1
    assert census["experimental_main_pairs"] == 9


def test_every_inventory_operation_in_every_cell_of_its_scope(ctx, records):
    """Nothing is dropped before admission: each stable pair has every operation in
    every format cell of its scope, admitted or not."""
    inventory = set(ctx.inputs.inventory_ids)
    cells = defaultdict(set)
    for r in records:
        cells[(r["client"], r["server"])].add((r["operation_id"], r["initial_format"]))
    for pair_kind, client, server in ctx.pairs:
        expected = set()
        for op in inventory:
            if A.scope_of(ctx, op) == A.SCOPE_FORMAT_INDEPENDENT:
                expected.add((op, None))
            else:
                expected.update((op, f) for f in ctx.inputs.formats)
        # Step 8 (V4-R03): the V4 operation variants have format-4 cells and no others.
        expected.update((op, ctx.v4_variant_cells.get(op, 4)) for op in ctx.v4_variant_ids)
        assert cells[(client, server)] == expected, (client, server)
    assert ctx.v4_variant_ids, "the V4 variant registry is loaded"
    assert not any(r.get("v4_variant")
                   and r["initial_format"] != ctx.v4_variant_cells.get(r["operation_id"], 4)
                   for r in records)
    assert not any(r.get("v4_variant") and r["lane"] == A.LANE_ADOPTED for r in records)


def test_format_independent_operations_are_not_multiplied_by_format(ctx, records):
    fi = {op for op in ctx.inputs.inventory_ids
          if A.scope_of(ctx, op) == A.SCOPE_FORMAT_INDEPENDENT}
    # NS (14), VIEW except VIEW.query (12), CAT.config_defaults and CAT.pagination.
    assert len(fi) == 28
    assert {op.split(".")[0] for op in fi} == {"NS", "VIEW", "CAT"}
    assert "VIEW.query" not in fi
    for r in records:
        if r["operation_id"] in fi:
            assert r["initial_format"] is None and r["scope"] == A.SCOPE_FORMAT_INDEPENDENT
        else:
            assert r["initial_format"] in (1, 2, 3, 4) and r["scope"] == A.SCOPE_TABLE


def test_lanes_are_kept_apart(ctx, records):
    main = ctx.main_release
    for r in records:
        on_main = main in (r["client"], r["server"])
        if on_main:
            assert r["lane"] == A.LANE_MAIN
        elif r["initial_format"] == 4 or r.get("v4_variant"):
            # A V4 variant is experimental in any cell (an upgrade into V4 starts at V3).
            assert r["lane"] == A.LANE_V4
        else:
            assert r["lane"] == A.LANE_ADOPTED


def test_identities_are_unique_and_admitted_cases_are_pinned(records):
    ids = Counter(r["candidate_id"] for r in records)
    assert not [i for i, n in ids.items() if n > 1]
    for r in records:
        if r["status"] in A.ADMITTED_STATUSES:
            assert r["case_id"] and r["case_id"].startswith(f"CASE.{r['candidate_id']}.")
        else:
            assert r["case_id"] is None


def test_operations_without_an_adapter_keep_their_disposition(ctx, records):
    dispositioned = set(ctx.dispositions)
    assert dispositioned and not dispositioned & set(ctx.registry.adapters)
    for r in records:
        if r["operation_id"] in dispositioned:
            assert r["status"] not in A.ADMITTED_STATUSES
            assert r["reason"] and r["disposition_source"]
            assert r["binding"] is None and r["fixture"] is None


def test_probe_admission_only_for_unknown_capability(records):
    for r in records:
        if r["status"] == A.S_PROBE:
            assert r["capability"] == "UNKNOWN"
        if r["status"] == A.S_ADMITTED:
            assert r["capability"] == "SUPPORTED"


def test_every_adapter_is_admitted_somewhere_in_the_adopted_lane(ctx, records):
    admitted = {r["operation_id"] for r in records
                if r["lane"] == A.LANE_ADOPTED and r["status"] in A.ADMITTED_STATUSES}
    # The V4 operation variants (Step 8, V4-R03) have no adopted-lane cells by design.
    # Step 9 (RL-0116): add_files that must write import manifests is technically
    # blocked by the environment in EVERY cell -- still an obligation in each, with
    # the measured reason, never silently removed.
    from iceberg_compat.adapters.families.mig import MigOp
    blocked = set(MigOp.STAGING_MANIFEST_OPS)
    assert admitted == set(ctx.registry.adapters) - set(ctx.v4_variant_ids) - blocked
    for r in records:
        if r["lane"] == A.LANE_ADOPTED and r["operation_id"] in blocked:
            assert r["status"] not in A.ADMITTED_STATUSES and r["reason"]


def test_not_applicable_cells_carry_a_reason(records):
    for r in records:
        if r["status"] == A.S_NOT_APPLICABLE:
            assert r["reason"]
    by = {(r["operation_id"], r["initial_format"]): r for r in records
          if r["client"] == r["server"] == "1.12.0"}
    assert by[("FORMAT.create_v1", 2)]["status"] == A.S_NOT_APPLICABLE
    assert by[("FORMAT.create_v1", 1)]["status"] in A.ADMITTED_STATUSES
    assert by[("FORMAT.upgrade_1_2", 3)]["status"] == A.S_NOT_APPLICABLE


def test_recipe_fixtures_are_recorded_not_counted(records):
    r = next(r for r in records if r["operation_id"] == "TYPE.decimal"
             and r["initial_format"] == 2 and r["client"] == r["server"] == "1.12.0")
    assert r["fixture"]["root"] == "base"
    assert [s["operation_id"] for s in r["fixture"]["setup"]] == ["SCHEMA.add_optional"]
    # Setup operations are never obligations of their own in this cell's count.
    assert r["bindings_total"] == 1


def test_stream_is_deterministic_and_matches_the_committed_summary(ctx):
    digest, lines = A.checksum(ctx)
    again = A.checksum(A.build_context(REPO, plan.load_inputs(REPO)))
    assert (digest, lines) == again
    committed = json.loads(SUMMARY.read_text())
    assert (digest, lines) == (committed["sha256"], committed["lines"]), (
        "reports/atomic_suite.json is stale: run "
        "`iceberg-compat atomic-suite generate --write-summary`")


def test_committed_summary_counts_are_current(ctx, records, tmp_path):
    committed = json.loads(SUMMARY.read_text())
    assert committed["summary"] == json.loads(json.dumps(A.summarise(iter(records))))
    assert committed["census"] == A._census(ctx)


def test_manifest_lines_replay_to_the_same_identity(ctx, records):
    admitted = [r for r in records if r["status"] in A.ADMITTED_STATUSES]
    # A deterministic sample across families, formats and lanes.
    sample = admitted[:: max(1, len(admitted) // 60)]
    for r in sample:
        built = A.materialize(ctx, r)
        assert built["record"] == r
        assert built["schedule"][0][1].operation_id == r["operation_id"]


def test_a_stale_line_is_refused(ctx, records):
    r = next(r for r in records if r["status"] == A.S_ADMITTED)
    with pytest.raises(A.ReplayMismatch):
        A.materialize(ctx, dict(r, case_id="CASE.tampered"))
    with pytest.raises(A.ReplayMismatch):
        A.materialize(ctx, dict(r, binding_index=10_000))
    blocked = next(r for r in records if r["status"] == A.S_NOT_APPLICABLE)
    with pytest.raises(ValueError):
        A.materialize(ctx, blocked)


def test_evidence_changes_admission_not_registration(ctx):
    """Capability evidence decides admission; it never removes an obligation."""
    from iceberg_compat.planner.operations import (
        Capability, CapabilityDecision, CapabilityEvidence, CapabilityKey)

    op = "WRITE.insert_values"
    evidence = ctx.evidence.copy()
    evidence.set(CapabilityKey(op), CapabilityDecision(Capability.BLOCKED_FIXTURE, "test"))
    blocked = replace(ctx, evidence=evidence, _templates={})
    # A pair with no measured entry: a broad entry loses to a more specific measured one.
    rows = [A.obligation(blocked, t, "stable", "1.10.2", "1.11.0")
            for t in A.templates(blocked, op, 2)]
    assert rows and all(r["status"] == "BLOCKED_FIXTURE" for r in rows)
    base = [A.obligation(ctx, t, "stable", "1.10.2", "1.11.0") for t in A.templates(ctx, op, 2)]
    assert [r["candidate_id"] for r in rows] == [r["candidate_id"] for r in base]
    assert isinstance(CapabilityEvidence(), CapabilityEvidence)


def test_representative_selection_is_deterministic_and_stratified(records):
    kwargs = dict(seed="s", server="1.12.0", clients=("1.12.0", "1.10.1"), formats=(1, 2, 3))
    one = A.representative_selection(records, **kwargs)
    assert one == A.representative_selection(records, **kwargs)
    families = [r["family"] for r in one]
    assert len(families) == len(set(families)) == 21
    assert {r["client"] for r in one} == {"1.12.0", "1.10.1"}
    assert {r["initial_format"] for r in one} >= {1, 2, 3}
    assert all(r["status"] in A.ADMITTED_STATUSES and r["server"] == "1.12.0" for r in one)


def test_recipes_agree_with_batch_b_driver():
    """The recipes were copied from scripts/batch_b_execute.py; they must not drift."""
    spec = importlib.util.spec_from_file_location(
        "batch_b_execute", REPO / "scripts" / "batch_b_execute.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for op, recipe in atomic_recipes.RECIPES.items():
        case = module.CASES[op]
        assert case["root"] == recipe.root, op
        assert tuple(case["setup"]) == tuple(recipe.setup), op
        (case_op, case_args), = case["ops"]
        assert case_op == op
        if recipe.args is None or recipe.args == atomic_recipes.FORMAT:
            assert case_args == recipe.args, op
        else:
            assert case_args == recipe.args, op
        if recipe.formats is not None:
            assert tuple(case["formats"]) == recipe.formats, op


def test_fixture_format_floor_cells_are_not_applicable(records):
    """RL-0052: a cell below its fixture's format floor is not a rejection test."""
    fixtures = json.loads((REPO / "spec" / "phase1" / "fixtures.json").read_text())
    for fixture, basis in A.FIXTURE_FLOOR_BASIS.items():
        assert basis in fixtures[fixture], fixture
    by = {(r["operation_id"], r["initial_format"]): r for r in records
          if r["client"] == r["server"] == "1.12.0"}
    for op, fmt in (("DELETE.deletion_vector", 2), ("DELETE.position_read", 1),
                    ("MAINT.rewrite_position_deletes", 1), ("FORMAT.v3_geo", 2)):
        assert by[(op, fmt)]["status"] == A.S_NOT_APPLICABLE, op
    assert by[("DELETE.deletion_vector", 3)]["status"] in A.ADMITTED_STATUSES
    # Genuine format-floor negatives on a producible fixture are kept.
    for op in ("DELETE.row_mor", "UPDATE.mor", "MERGE.mor"):
        assert by[(op, 1)]["status"] == A.S_NEGATIVE, op
