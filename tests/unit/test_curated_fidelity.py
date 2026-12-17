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
    """Phase 4 Batch B adds two, each checked for intent below: INT.schema_drop_readd
    (drop_readd asserts the new field id and NULL for old rows) and INT.int_promotion
    (promote_int itself writes values beyond the int range, which the follow-up read of
    the target insert must return with every old value).

    The Batch A merge adds two more, also checked for intent: INT.purge_new_server
    (base fixture; TABLE.purge's oracle asserts only the files the table referenced are
    removed) and INT.schema_rename_read, which D19 withdrew again: see
    `test_schema_rename_read_is_retained_by_its_target_contract`."""
    _, workloads, _ = loaded
    assert sorted(w.origin_ids[0] for w in workloads) == [
        "INT.failed_merge", "INT.int_promotion", "INT.purge_new_server",
        "INT.rollback_after_new_write", "INT.schema_drop_readd"]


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


def test_unmodelled_fixture_blocks_compilation(loaded):
    """INT.delete_append needs a position-deleted table; from base it tests nothing."""
    _, _, rejections = loaded
    assert "FIXTURE_NOT_MODELLED" in _classes(rejections["INT.delete_append"])
    assert "FIXTURE_NOT_MODELLED" in _classes(rejections["INT.import_rename"])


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
    assert _classes(rejections["INT.partition_rename"]) == {"FIXTURE_NOT_MODELLED"}
    mapping = RenameColumn.declared_parameter_map
    assert {mapping[k]: v for k, v in {"column": "p", "new_name": "p_new"}.items()} == {
        "from": "p", "to": "p_new"}
