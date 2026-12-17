"""D19: no blanket exclusion; per-state model contracts; a budgeted, reported search.

Supersedes the D17 tests in this file (an explicit `search_excluded` flag). The user
decision (2026-12-16): limiting the number of generated histories is approved,
excluding operation types from the search is not.
"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from iceberg_compat.adapters.contracts import (
    CONTRACT_CLASSES,
    SUCCESSOR_CLASSES,
    contract_class,
)
from iceberg_compat.planner import coverage_search as cs
from iceberg_compat.planner import patterns as pat
from iceberg_compat.planner.operations import PHASE3_ADAPTERS, Registry
from iceberg_compat.planner.workloads import Policy, initial_state


def _registry(repo_root) -> Registry:
    inventory = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    return Registry(inventory)


SMALL = Policy(max_semantic_operations=4, pattern_target=1, saturation_patience=10)


def test_no_adapter_carries_a_search_exclusion_flag():
    # 318 after Step 4; +13 by D20 Step 5 gap closure (nested, typed-key, V3, UUID).
    assert len(PHASE3_ADAPTERS) == 331
    assert not [a.operation_id for a in PHASE3_ADAPTERS if hasattr(a, "search_excluded")]


def test_every_contract_and_successor_reason_is_classified():
    """A pruned step is always attributed to a declared limitation of the harness."""
    root = initial_state(2, seeded=True)
    for adapter in PHASE3_ADAPTERS:
        for args in adapter.parameter_domain(root, Policy()):
            for text in (adapter.model_contract(root, args),
                         adapter.successor_limitation(root, args)):
                if text:
                    assert contract_class(text) in set(CONTRACT_CLASSES) | set(SUCCESSOR_CLASSES)


def test_the_search_is_deterministic_and_respects_its_history_budget(repo_root):
    registry = _registry(repo_root)
    runs = [cs.search(initial_state(2, seeded=True), registry, SMALL, root_fixture="base",
                      max_histories=30, max_evaluations=10**7) for _ in range(2)]
    (a, sa, _), (b, _, _) = runs
    assert [h.actions for h in a] == [h.actions for h in b]
    assert len(a) == 30 and sa.stop_reason == "history_budget"


def test_the_evaluation_budget_and_the_deadline_stop_the_search(repo_root):
    registry = _registry(repo_root)
    _, stats, _ = cs.search(initial_state(2, seeded=True), registry, SMALL,
                            root_fixture="base", max_histories=10**6, max_evaluations=5000)
    assert stats.stop_reason == "evaluation_budget"
    deadline = cs.Deadline(0.0)
    _, stats, _ = cs.search(initial_state(2, seeded=True), registry, SMALL,
                            root_fixture="base", max_histories=10**6,
                            max_evaluations=10**9, deadline=deadline)
    assert stats.stop_reason == "hard_timeout" and deadline.hit_at == "base"


def test_previously_excluded_families_appear_in_generated_histories(repo_root):
    """The 171 adapters D17 excluded are explored, not only atomically probed."""
    registry = _registry(repo_root)
    kept, stats, goals = cs.search(initial_state(2, seeded=True), registry, SMALL,
                                   root_fixture="base", max_histories=400,
                                   max_evaluations=10**7)
    families = {op.split(".")[0] for op in goals.operations}
    assert {"VIEW", "STREAM", "MIG", "CAT", "MERGE", "UPDATE", "WRITE", "TABLE"} <= families
    assert not stats.model_errors
    # Patterns are predicates over model-derived step classes, satisfied by real histories.
    assert set(goals.pattern_counts) == set(pat.PATTERN_IDS)


def test_a_contract_violation_is_pruned_and_recorded_never_expanded(repo_root):
    """After a rename of `p`, Batch A's MERGE (which names `p`) is pruned with
    SCHEMA_BINDING. Before D19 its model raised KeyError('p') in that state."""
    registry = _registry(repo_root)
    merge = registry.get("MERGE.update")
    root = initial_state(2, seeded=True)
    renamed = root.with_table(replace(root.table,
                                      schema=root.table.schema.rename("p", "p_src"),
                                      rows=root.table.rows.rename_column("p", "p_src")))
    assert contract_class(merge.model_contract(renamed, {})) == "SCHEMA_BINDING"
    evaluator = cs._Evaluator(registry, Policy(), cs.SearchStats())
    viable = {c.operation_id for c in evaluator.candidates(renamed)}
    assert "MERGE.update" not in viable
    assert evaluator.stats.contract_pruned[("MERGE.update", "SCHEMA_BINDING")] == 1


def test_a_step_whose_successor_is_not_modelled_ends_the_history(repo_root):
    registry = _registry(repo_root)
    kept, stats, _ = cs.search(initial_state(2, seeded=True), registry, SMALL,
                               root_fixture="base", max_histories=400,
                               max_evaluations=10**7)
    limited = {a.operation_id for a in PHASE3_ADAPTERS
               if a.successor_limitation(initial_state(2, seeded=True), {})}
    assert limited  # e.g. TABLE.rename, TABLE.rtas, WRITE.df_replace
    for history in kept:
        for action in history.actions[:-1]:
            assert action.operation_id not in limited


def test_selection_prefers_coverage_and_is_reported_separately(repo_root):
    from iceberg_compat.planner import plan as planner
    inputs = planner.load_inputs(repo_root, execution_subset=1)
    inputs = replace(inputs, formats=(2,))
    policy = replace(SMALL, max_semantic_operations=4, histories_per_selected=10)
    ledger, _ = planner.generate(inputs, policy=policy, max_workloads=3,
                                 max_transitions_for_paths=1)
    record = ledger.as_dict()["search_coverage"]
    assert record["eligible_operations"] == 331  # every READY adapter (D19)
    fmt = record["by_format"]["2"]
    assert fmt["selected"]["histories"] == 3
    assert fmt["explored"]["histories"] >= fmt["selected"]["histories"]
    assert fmt["explored"]["operations_covered"] >= fmt["selected"]["operations_covered"]
    # The history budget is proportionate to the selection: 10 per selected workload.
    assert all(s["budget"]["max_histories"] == 30 for s in fmt["searches"])
    assert any("D19 search" in note for note in ledger.as_dict()["notes"])


@pytest.mark.parametrize("bad", ["exhaustively", ""])
def test_an_unknown_search_mode_is_refused(repo_root, bad):
    from iceberg_compat.planner import plan as planner
    inputs = replace(planner.load_inputs(repo_root, execution_subset=1), formats=(2,))
    with pytest.raises(ValueError):
        planner.generate(inputs, policy=replace(SMALL, search_mode=bad), max_workloads=1,
                         max_transitions_for_paths=1)
