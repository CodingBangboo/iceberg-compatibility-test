"""D19: per-state model contracts and the model defects the review of the 171
previously excluded adapters found. Each defect test fails against the pre-D19 code.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace

import pytest

from iceberg_compat.adapters.contracts import contract_class
from iceberg_compat.adapters.families import _evolution as evo
from iceberg_compat.planner.operations import PHASE3_ADAPTERS
from iceberg_compat.planner.workloads import Policy, initial_state

ADAPTERS = {a.operation_id: a for a in PHASE3_ADAPTERS}


def _effect(op: str, state, args=None):
    adapter = ADAPTERS[op]
    args = args if args is not None else (list(adapter.parameter_domain(state, Policy())) or [{}])[0]
    return adapter.expected_effect(state, args, "success").state


def _rows(state):
    return Counter(tuple(sorted(r.items())) for r in state.table.rows.as_dicts())


@pytest.mark.parametrize("fmt", [1, 2, 3, 4])
def test_no_contract_prunes_an_adapter_at_its_atomic_root(fmt):
    """Atomic probes and `execute --operation` are unaffected by D19."""
    root = initial_state(fmt, seeded=True)
    for adapter in PHASE3_ADAPTERS:
        bindings = (adapter.atomic_bindings(root) if hasattr(adapter, "atomic_bindings")
                    else list(adapter.parameter_domain(root, Policy())))
        for args in bindings:
            violation = adapter.model_contract(root, args)
            if violation and violation.startswith("FIXTURE_FORMAT") and fmt < 2:
                # RL-0078: a delete-file fixture cannot exist below V2; the atomic
                # suite registers exactly these cells NOT_APPLICABLE (RL-0052,
                # atomic_suite.FIXTURE_FORMAT_FLOORS), so no atomic probe is lost.
                continue
            assert violation is None, adapter.operation_id


def test_no_admitted_model_raises_one_step_from_the_roots():
    """Wherever a contract admits a step, its model and compile must not raise."""
    for root in (initial_state(2, seeded=True), initial_state(3, seeded=True)):
        states = [root]
        for adapter in PHASE3_ADAPTERS:
            for args in adapter.parameter_domain(root, Policy()):
                if (adapter.structural_precondition(root, args).is_applicable
                        and not adapter.model_contract(root, args)
                        and not adapter.successor_limitation(root, args)):
                    after = adapter.expected_effect(root, args, "success").state
                    if after is not None:
                        states.append(after)
        for state in states:
            for adapter in PHASE3_ADAPTERS:
                for args in adapter.parameter_domain(state, Policy()):
                    decision = adapter.structural_precondition(state, args)
                    if not decision.is_applicable or adapter.model_contract(state, args):
                        continue
                    adapter.expected_effect(state, args, "success")


def _renamed_p(state):
    return state.with_table(replace(state.table,
                                    schema=state.table.schema.rename("p", "p_src"),
                                    rows=state.table.rows.rename_column("p", "p_src")))


def test_schema_binding_is_load_bearing():
    """Negative control: without its contract, the model raises in the state the
    contract excludes (the RL-0041 KeyError, or the fixture model finding no column)."""
    renamed = _renamed_p(initial_state(2, seeded=True))
    adapter = ADAPTERS["WRITE.dynamic_overwrite"]
    assert contract_class(adapter.model_contract(renamed, {})) == "SCHEMA_BINDING"
    with pytest.raises((KeyError, ValueError)):
        adapter.expected_effect(renamed, {}, "success")


def test_merge_not_matched_follows_the_key_not_the_root():
    """Defect: MERGE.insert appended row 7 unconditionally and never row 2."""
    root = initial_state(2, seeded=True)
    once = _effect("MERGE.insert", root, {})
    assert [r["id"] for r in once.table.rows.as_dicts()].count(7) == 1  # base root unchanged
    twice = _effect("MERGE.insert", once, {})
    assert [r["id"] for r in twice.table.rows.as_dicts()].count(7) == 1  # matched now
    without_2 = _effect("MERGE.delete", root, {})  # deletes id 2
    again = _effect("MERGE.insert", without_2, {})
    assert {"id": 2, "p": "a", "v": 200, "note": "upd"} in again.table.rows.as_dicts()


def test_merge_conditional_insert_and_existing_deletes_follow_the_key():
    root = initial_state(2, seeded=True)
    first = _effect("MERGE.conditional_insert", root, {})
    assert [r["id"] for r in first.table.rows.as_dicts()].count(7) == 1
    assert 8 not in [r["id"] for r in first.table.rows.as_dicts()]
    second = _effect("MERGE.conditional_insert", first, {})
    assert [r["id"] for r in second.table.rows.as_dicts()].count(7) == 1


def test_multi_spec_overwrite_keeps_earlier_rows_of_the_same_value():
    """Defect: the model dropped every p='a' row with id >= 5, which at the base root
    is only the fixture's row, but after an earlier append it is not."""
    root = initial_state(2, seeded=True)
    appended = _effect("WRITE.append_df", root, {})  # adds (6, 'a', 60, None) in spec 0
    after = _effect("WRITE.multi_spec_overwrite", appended, {})
    rows = after.table.rows.as_dicts()
    assert {"id": 6, "p": "a", "v": 60, "note": None} in rows
    assert {"id": 5, "p": "a", "v": 50, "note": "e5"} not in rows  # the fixture's row
    base = _effect("WRITE.multi_spec_overwrite", root, {})
    assert sorted(r["id"] for r in base.table.rows.as_dicts()) == [1, 2, 3, 4, 6, 94]


def test_data_plane_partition_fixtures_keep_the_evolution_state_consistent():
    """Defect: the fixture moved only `PartitionModel`, so a later PART/SCHEMA oracle
    in the same history asserted default spec id 0."""
    after = _effect("WRITE.dynamic_overwrite", initial_state(2, seeded=True), {})
    table = evo.evo(after.table)
    assert table.default_spec_id == 1
    assert evo.current_spec(table) == (("p", "identity", 2, 1000),)
    assert after.table.partition_spec.fields == (("p", "identity"),)
    # A second partitioning fixture is pruned rather than predicted wrongly.
    assert contract_class(ADAPTERS["WRITE.dynamic_overwrite"].model_contract(after, {})) \
        == "PARTITION_LAYOUT"


def test_ref_read_is_predicted_only_while_the_ref_is_current():
    """Defect (Phase 3 READ.snapshot_id_sql): rows at a ref were predicted as the
    current rows, wrong once main moved on after the tag."""
    root = initial_state(2, seeded=True)
    tagged = _effect("REF.tag_create", root)
    reader = ADAPTERS["READ.snapshot_id_sql"]
    ref = list(reader.parameter_domain(tagged, Policy()))[0]
    assert reader.model_contract(tagged, ref) is None
    moved = _effect("WRITE.insert_values", tagged)
    assert contract_class(reader.model_contract(moved, ref)) == "ROWS_AT_SNAPSHOT"


def test_physical_oracles_need_a_row_change():
    """A copy-on-write delete that matches nothing would fail its rewrite check for
    a reason that is not a compatibility result."""
    root = initial_state(2, seeded=True)
    cow = ADAPTERS["DELETE.row_cow"]
    args = list(cow.parameter_domain(root, Policy()))[0]
    assert cow.model_contract(root, args) is None
    deleted = cow.expected_effect(root, args, "success").state
    assert contract_class(cow.model_contract(deleted, args)) == "NO_PHYSICAL_CHANGE"


def test_a_fixed_ref_name_cannot_be_created_twice():
    root = initial_state(2, seeded=True)
    branched = _effect("WRITE.branch_insert", root, {})
    assert contract_class(ADAPTERS["UPDATE.branch"].model_contract(branched, {})) == "NAME_IN_USE"


def test_successor_limits_are_declared_where_the_model_stops():
    root = initial_state(2, seeded=True)
    limited = {op for op, a in ADAPTERS.items() if a.successor_limitation(root, {})}
    assert limited == {"TABLE.rename", "TABLE.rename_cross_namespace", "TABLE.location",
                       "TABLE.rtas", "TABLE.create_or_replace_existing",
                       "WRITE.df_replace", "WRITE.df_create_or_replace",
                       # Step 9, RL-0097: a branch write moves a ref the model does
                       # not track (BRANCH_HEAD_UNTRACKED).
                       "WRITE.branch_insert", "WRITE.branch_df", "WRITE.branch_wap",
                       "DELETE.branch", "MERGE.branch", "UPDATE.branch"}
