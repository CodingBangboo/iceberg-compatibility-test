"""D13 (user, 2026-12-16): UNKNOWN operations may run as atomic capability probes.

A probe is never a claim. It is admitted only in the probe tier (atomic cases), only
as the last operation, only on a format the adapter has standing for, and only with
a success model to verify against. It is graded with no prior claim: a correct
success is PASS_SUPPORTED (recordable evidence); an unregistered rejection stays
BLOCKED_CAPABILITY_UNKNOWN and never becomes an expected rejection.
"""

from __future__ import annotations

import json
from pathlib import Path

from iceberg_compat.adapters import capability
from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.planner import admission
from iceberg_compat.planner.operations import CapabilityEvidence, Registry, bind
from iceberg_compat.planner.releases import compile_schedule
from iceberg_compat.planner.workloads import initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.state import StackContext

from ._emulated_overwrite import registry_with_emulation
from .test_execute_grading import World, _install, seeded_world

REPO = Path(__file__).resolve().parents[2]
INVENTORY = [o["operation_id"] for o in json.loads(
    (REPO / "spec/phase1/operations.json").read_text())]
OVERWRITE = bind("WRITE.conditional_overwrite")  # adapter defers to evidence: UNKNOWN


def _admit(actions, tier, table_format=2):
    root = initial_state(table_format, seeded=True)
    from dataclasses import replace
    from iceberg_compat.planner.state import TypedMultiset
    rows = [{"id": 1, "p": "b", "v": 10, "note": "x"}]
    root = root.with_table(replace(root.table, rows=TypedMultiset().append(rows)))
    return admission.validate_stepwise(
        compile_schedule(tuple(actions), (), ()), root, registry_with_emulation(INVENTORY),
        CapabilityEvidence(), client="1.12.0", server="1.12.0", tier=tier)


def test_unknown_last_operation_is_admitted_as_a_probe_only_in_the_probe_tier():
    probe = _admit([OVERWRITE], capability.PROBE)
    assert probe.admitted and probe.steps[-1].status == admission.ADMITTED_AS_PROBE
    observe = _admit([OVERWRITE], capability.OBSERVE)
    assert not observe.admitted
    assert observe.steps[-1].status == admission.BLOCKED_CAPABILITY_UNKNOWN


def test_a_probe_is_never_built_upon():
    """An UNKNOWN step followed by another operation stays blocked."""
    result = _admit([OVERWRITE, bind("READ.scan")], capability.PROBE)
    assert not result.admitted
    assert result.steps[0].status == admission.BLOCKED_CAPABILITY_UNKNOWN


def test_no_probe_outside_the_adapters_evidenced_formats():
    result = _admit([OVERWRITE], capability.PROBE, table_format=99)
    assert not result.admitted


def test_atomic_cases_are_probes_under_every_policy_and_stateful_are_not():
    for policy in capability.POLICIES:
        assert capability.tier_for(policy, "atomic") == capability.PROBE
        assert capability.tier_for(policy, "stateful") != capability.PROBE
        assert capability.tier_for(policy, "dynamic") != capability.PROBE


def _probe_run(monkeypatch, behaviour):
    world, root = seeded_world()
    world.behaviour = {"DELETE FROM": behaviour}
    _install(monkeypatch, world)
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", OVERWRITE),), root=root,
        registry=registry_with_emulation(INVENTORY), evidence=CapabilityEvidence(),
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2,
        capability_tier=capability.PROBE,
    )


def test_probe_success_with_correct_rows_is_supported_with_no_prior_claim(monkeypatch):
    def overwrite(w: World) -> SqlResult:
        w.commit([r for r in w.rows if r["p"] != "b"]
                 + [{"id": 90, "p": "b", "v": 900, "note": "overwritten"}])
        return SqlResult(0, "", "", [])

    result = _probe_run(monkeypatch, overwrite)
    step = result.steps[0]
    assert step.verdict == v.PASS_SUPPORTED
    assert "claimed" not in step.grading


def test_probe_success_with_wrong_rows_is_a_correctness_failure(monkeypatch):
    def wrong(w: World) -> SqlResult:
        w.commit(list(w.rows))
        return SqlResult(0, "", "", [])

    assert _probe_run(monkeypatch, wrong).steps[0].verdict == v.FAIL_CORRECTNESS


def test_probe_rejection_is_blocked_never_an_expected_rejection(monkeypatch):
    def refused(w: World) -> SqlResult:
        return SqlResult(1, "", "java.lang.UnsupportedOperationException: nope\n", [])

    step = _probe_run(monkeypatch, refused).steps[0]
    assert step.verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert step.verdict != v.FAIL_COMPATIBILITY  # no support was ever claimed


def test_without_the_probe_tier_the_same_step_is_not_executed(monkeypatch):
    world, root = seeded_world()
    _install(monkeypatch, world)
    result = execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", OVERWRITE),), root=root,
        registry=registry_with_emulation(INVENTORY), evidence=CapabilityEvidence(),
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2,
        capability_tier=capability.OBSERVE,
    )
    assert result.steps[0].verdict == v.BLOCKED_CAPABILITY_UNKNOWN
    assert result.steps[0].sql == []  # nothing ran
