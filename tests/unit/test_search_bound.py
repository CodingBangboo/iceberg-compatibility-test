"""D17: a declared search bound, an explicit flag, and reported as such."""

from __future__ import annotations

from iceberg_compat.adapters.families import _special
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner.operations import PHASE3_ADAPTERS, Registry
from iceberg_compat.planner.workloads import Policy, explore, initial_state


def test_excluded_adapters_still_bind_for_atomic_generation():
    """The old workaround (empty parameter_domain) also starved atomic generation."""
    excluded = [a for a in PHASE3_ADAPTERS if a.search_excluded]
    assert excluded, "Batch E's surface adapters are search-excluded"
    root = initial_state(2, seeded=True)
    for adapter in excluded:
        if isinstance(adapter, _special.SurfaceAdapter):
            assert list(adapter.parameter_domain(root, Policy())) == [{}]


def test_search_never_expands_an_excluded_adapter(repo_root):
    import json
    inventory = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    registry = Registry(inventory)
    excluded = {a.operation_id for a in registry.ready_adapters() if a.search_excluded}
    emitted, ledger = explore(initial_state(2, seeded=True), registry,
                              Policy(max_semantic_operations=1), _evidence())
    expanded = {e["action"].split("(")[0] for e in ledger.expansions}
    assert not expanded & excluded


def _evidence():
    from iceberg_compat.planner.operations import CapabilityEvidence
    return CapabilityEvidence()


def test_the_bound_is_reported_in_the_coverage_ledger(repo_root):
    inputs = planner.load_inputs(repo_root, execution_subset=2)
    ledger, _ = planner.generate(inputs, policy=Policy(max_semantic_operations=1,
                                                       max_binary_transitions=1),
                                 max_workloads=1, max_transitions_for_paths=1)
    record = ledger.as_dict()
    assert record["search_excluded"]
    assert any("D17 coverage bound" in note for note in record["notes"])
