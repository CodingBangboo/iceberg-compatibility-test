"""The status page must not become a progress-inflation device."""

from __future__ import annotations

import json

from iceberg_compat.reports import status


def test_executed_obligations_are_zero_without_a_run_ledger(repo_root):
    """Nothing has been executed, so the page must say zero."""
    assert not (repo_root / "artifacts" / "coverage-ledger.json").exists()
    assert status.collect(repo_root)["executed_obligations"] == 0


def test_derived_counts_match_the_specification(repo_root, spec_dir):
    """Our arithmetic must agree with the contract's declared raw counts.

    workload_transition_contract.json fixes these independently, so this is a real
    cross-check of the derivation rather than a restatement of it.
    """
    declared = json.loads(
        (spec_dir / "phase2" / "workload_transition_contract.json").read_text()
    )["raw_stable_counts"]
    derived = status.collect(repo_root)["obligations"]
    assert derived["configuration_cells"] == declared["configuration_format"] == 64
    assert derived["directed_edges"] == declared["directed_binary_edges"] == 96
    assert derived["edges_per_direction"] == declared["edges_per_direction"] == 24
    assert derived["edge_format_cells"] == declared["binary_edge_format"] == 384


def test_inventory_counts_match_the_package_validator(repo_root):
    """The same totals validate_package.py asserts: 342 ops, 37 fixtures, 17
    templates, 44 interactions, 1412 scenario seeds."""
    inventory = status.collect(repo_root)["inventory"]
    assert inventory["operations"] == 342
    assert inventory["fixtures"] == 37
    assert inventory["templates"] == 17
    assert inventory["interactions"] == 44
    assert inventory["scenario_seeds"] == 1412


def test_declared_gate_evidence_exists(repo_root):
    """A declared gate status must not outlive the evidence it points at."""
    unverified = [
        g["gate"]
        for g in status.collect(repo_root)["gates"]
        if g["evidence"] and not g["evidence_present"]
    ]
    assert not unverified, f"gates citing missing evidence: {unverified}"


def test_page_states_that_no_compatibility_result_exists(repo_root):
    page = status.render_markdown(repo_root)
    assert "No compatibility result exists" in page
    assert "DECLARED" in page


def test_v4_is_never_rendered_as_a_pass(repo_root):
    # `"BLOCKED" in v4["gate"]` used to stand in for this. It was a stringly proxy
    # that broke the moment the artifacts resolved; the invariant is the flag.
    v4 = status.collect(repo_root)["v4"]
    assert v4["is_pass"] is False
    assert v4["lane"] == "experimental"
