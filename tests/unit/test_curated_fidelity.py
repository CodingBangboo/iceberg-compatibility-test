"""RL-0009: a curated interaction compiles only if the compiled history can exercise
its declared intent. Before Phase 4 three did not, yet counted as compiled."""

from __future__ import annotations

import json

import pytest

from iceberg_compat.planner.operations import Registry
from iceberg_compat.planner.workloads import Policy, load_curated


@pytest.fixture(scope="module")
def loaded(repo_root):
    ops = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    interactions = json.loads((repo_root / "spec/phase2/interactions.json").read_text())
    workloads, rejections = load_curated(interactions, Registry(ops), Policy())
    return interactions, workloads, {r["interaction_id"]: r for r in rejections}


def _classes(rejection) -> set[str]:
    return {b["class"] for b in rejection["blockers"]}


def test_nothing_is_dropped(loaded):
    interactions, workloads, rejections = loaded
    compiled = {w.origin_ids[0] for w in workloads}
    assert compiled | set(rejections) == {i["interaction_id"] for i in interactions}
    assert not compiled & set(rejections)
    assert len(interactions) == 44


def test_only_faithful_interactions_compile(loaded):
    """Step 6: declared fixtures compile through planner/roots.py recipes (production
    steps before the history), or, when the history is empty and the target produces
    exactly the declared fixture inside its own step, as that one step. Each kind is
    checked for intent in the tests below."""
    _, workloads, _ = loaded
    assert sorted(w.origin_ids[0] for w in workloads) == [
        "INT.branch_expiration", "INT.branch_fast_forward", "INT.branch_merge",
        "INT.cdc_after_upgrade", "INT.checkpoint_client", "INT.checkpoint_server",
        "INT.compact_delete", "INT.delete_append", "INT.delete_manifest_filter",
        "INT.equality_newer", "INT.failed_merge", "INT.format_v3", "INT.int_promotion",
        "INT.manifest_delete", "INT.mixed_merge", "INT.orphan_after_failure",
        "INT.partition_merge",
        "INT.purge_new_server", "INT.replace_atomic", "INT.rollback_after_new_write",
        "INT.rollback_snapshot", "INT.schema_drop_readd", "INT.tag_expiration",
        "INT.view_replace"]


def test_recipe_compiled_interactions_start_with_their_fixture_steps(loaded):
    from iceberg_compat.planner import roots

    interactions, workloads, _ = loaded
    declared = {i["interaction_id"]: i for i in interactions}
    for w in workloads:
        record = declared[w.origin_ids[0]]
        recipe = roots.RECIPES.get(record["fixture_id"])
        if "fixture_in_target_step" in w.provenance or recipe is None or not recipe.steps:
            continue
        assert w.root_fixture == record["fixture_id"]
        assert w.fixture_steps == len(recipe.steps)
        assert [a.operation_id for a in w.actions[:w.fixture_steps]] == [
            op for op, _ in recipe.steps]
        assert [a.operation_id for a in w.actions[w.fixture_steps:]] == (
            list(record.get("history") or []) + [record["target_operation_id"]])


def test_inherited_fixture_is_only_used_after_the_history_built_it(loaded):
    """INT.partition_merge: the partitioned recipe plus PART.replace and an append give
    two spec generations; MERGE.partition_evolved then runs on THAT state (binding
    fixture=inherited) instead of building its own fixture on an unpartitioned table."""
    _, workloads, _ = loaded
    w = next(w for w in workloads if w.origin_ids == ("INT.partition_merge",))
    assert [a.operation_id for a in w.actions] == [
        "PART.add_identity", "WRITE.insert_values", "PART.replace", "WRITE.insert_values",
        "MERGE.partition_evolved"]
    assert w.actions[-1].arg_dict == {"fixture": "inherited"}
    assert all(a.arg_dict.get("fixture") != "inherited" for a in w.actions[:-1])


def test_in_step_fixtures_only_with_an_empty_history(loaded):
    """A target that builds its fixture itself compiles alone only when nothing was
    declared before it: otherwise its fixture would be produced AFTER the history and
    invert the interaction (e.g. a tag taken after the rename it should precede)."""
    from iceberg_compat.planner.operations import Registry
    from iceberg_compat.planner.workloads import own_fixture_ids

    interactions, workloads, rejections = loaded
    declared = {i["interaction_id"]: i for i in interactions}
    ops = Registry([w.actions[0].operation_id for w in workloads])
    for w in workloads:
        if "fixture_in_target_step" not in w.provenance:
            continue
        record = declared[w.origin_ids[0]]
        assert not record.get("history") and len(w.actions) == 1
        assert record["fixture_id"] in own_fixture_ids(ops.get(w.actions[0].operation_id))
    assert "INT.tag_schema" in rejections and "INT.branch_schema" in rejections


def test_schema_rename_read_is_retained_by_its_target_contract(loaded):
    """D19 (RL-0045). The target READ.metadata_projection builds its own evolved_schema
    fixture (RENAME COLUMN v TO value, ADD COLUMN extra) after the history has already
    renamed v, so it would fail as BLOCKED_FIXTURE rather than test the interaction.
    Its base-column contract now says so; the interaction is retained, not dropped."""
    _, _, rejections = loaded
    rejection = rejections["INT.schema_rename_read"]
    assert _classes(rejection) == {"MODEL_CONTRACT"}
    assert rejection["blockers"][0]["detail"].startswith("SCHEMA_BINDING:")
    assert rejection["validated_prefix"] == ["SCHEMA.rename_top(from=v,to=value)"]


def test_int_promotion_compiles_with_its_beyond_int_values(loaded):
    from iceberg_compat.adapters.families.schema import PromoteType
    from iceberg_compat.planner.workloads import initial_state

    _, workloads, _ = loaded
    workload = next(w for w in workloads if w.origin_ids == ("INT.int_promotion",))
    assert [a.operation_id for a in workload.actions] == [
        "SCHEMA.promote_int", "WRITE.insert_values"]
    effect = PromoteType("SCHEMA.promote_int", "v").expected_effect(
        initial_state(2, seeded=True), workload.actions[0].arg_dict, "success")
    values = {r["v"] for r in effect.state.table.rows.as_dicts()}
    assert {2147483648, -2147483649} <= values and {10, 20, 30, 40} <= values


def test_unmodelled_fixture_blocks_compilation(loaded, repo_root):
    """INT.delete_append needs a position-deleted table; from base it tests nothing.
    Step 6: it compiles from the position_deleted recipe (a real MoR delete first), and
    only at V2: a table created at V1 or V3+ cannot hold position deletes."""
    interactions, workloads, rejections = loaded
    w = next(w for w in workloads if w.origin_ids == ("INT.delete_append",))
    assert [a.operation_id for a in w.actions] == ["DELETE.row_mor", "WRITE.insert_values"]
    assert w.fixture_steps == 1 and w.root_fixture == "position_deleted"
    ops = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    for fmt in (1, 3):
        _, rej = load_curated(interactions, Registry(ops), Policy(), table_format=fmt)
        by_id = {r["interaction_id"]: r for r in rej}
        assert _classes(by_id["INT.delete_append"]) == {"FIXTURE_FORMAT"}
    assert "FIXTURE_NOT_MODELLED" in _classes(rejections["INT.nested_rename"])
    assert _classes(rejections["INT.import_rename"]) == {"FIXTURE_UNPRODUCIBLE"}


def test_concurrency_is_not_compiled_as_one_actor(loaded):
    """INT.append_nonconflicting is two concurrent appends, not one insert."""
    _, _, rejections = loaded
    assert "LANE_REQUIRED" in _classes(rejections["INT.append_nonconflicting"])


def test_every_blocker_is_listed_not_only_the_first(loaded):
    _, _, rejections = loaded
    # INT.nested_rename used to show both; D20 added the nested adapters, so its only
    # remaining blocker is the unmodelled stateful fixture. INT.credential_refresh
    # still has two independent blockers.
    assert _classes(rejections["INT.nested_rename"]) == {"FIXTURE_NOT_MODELLED"}
    assert {"LANE_REQUIRED", "NO_ADAPTER"} <= _classes(rejections["INT.credential_refresh"])


def test_declared_parameters_must_be_bindable(repo_root):
    """INT.partition_rename declares rename p -> p_new; the adapter's own domain
    binds v -> value. Without an explicit map that difference would be silent.

    Since Phase 4 Batch B the real rename adapter HAS a map, so the guard is pinned
    with an adapter that lacks one (the guard itself is unchanged)."""
    from iceberg_compat.adapters.families.schema import RenameColumn
    from iceberg_compat.planner.operations import PHASE3_ADAPTERS

    class Unmapped(RenameColumn):
        declared_parameter_map = None

    ops = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    interactions = json.loads((repo_root / "spec/phase2/interactions.json").read_text())
    adapters = [Unmapped() if a.operation_id == "SCHEMA.rename_top" else a
                for a in PHASE3_ADAPTERS]
    _, rejections = load_curated(interactions, Registry(ops, adapters), Policy())
    by_id = {r["interaction_id"]: r for r in rejections}
    assert "PARAMETERS_NOT_BINDABLE" in _classes(by_id["INT.partition_rename"])


def test_declared_parameters_are_bound_through_the_map(loaded):
    """With the map, INT.partition_rename is no longer PARAMETERS_NOT_BINDABLE, and the
    map binds exactly the declared column (p -> p_new), not the adapter's own domain.
    Since the Batch A merge READ.partition_filter has an adapter, so the 'partitioned'
    fixture recipe is the only remaining blocker (Step 6)."""
    from iceberg_compat.adapters.families.schema import RenameColumn

    _, _, rejections = loaded
    # Step 6: the partitioned recipe now exists; the remaining blocker is the target's
    # base-column contract after the rename (field-id re-binding not modelled).
    assert _classes(rejections["INT.partition_rename"]) == {"MODEL_CONTRACT"}
    mapping = RenameColumn.declared_parameter_map
    assert {mapping[k]: v for k, v in {"column": "p", "new_name": "p_new"}.items()} == {
        "from": "p", "to": "p_new"}
