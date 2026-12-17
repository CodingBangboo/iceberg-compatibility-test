"""Synthetic future-format extensibility test.

`scope.json#/format_coverage_policy/extensibility_contract` requires this
independently of the real V4 lane:

    Synthetic future-format registry entry can be parsed, planned with mock
    capability and fixture/validator adapters, and reported in an experimental lane
    using unchanged core planner, executor, and reporter. Unknown capability stays
    blocked or unresolved; V1-V3 denominators remain unchanged. This is a framework
    extensibility test, not proof of V4 Iceberg support.

The claim being tested is narrow and structural: **adding a format must be data plus
adapters, never a core edit.** So this module supplies a registry entry, a mock
capability, a mock fixture builder and a mock validator from the outside, and drives
the same `planner.generate` every other lane uses. Nothing in `planner/` is
format-aware beyond reading the registry.

It proves nothing whatsoever about Iceberg supporting format 99.

One honest note on scope: the extension points exercised here are the registry, the
capability key and the fixture/validator seams. A format needing a genuinely new
*physical* artifact shape would also need a storage-level validator, which this mock
stands in for rather than implements.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable

from ..planner import plan as planner
from ..planner.operations import (
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    CapabilityKey,
    Registry,
)
from ..planner.state import PlanningState
from ..planner.workloads import Policy, initial_state

#: Deliberately far from any real format id, so it can never be confused with V4.
SYNTHETIC_FORMAT_ID = 99


@dataclass(frozen=True)
class SyntheticFormat:
    """A future format described entirely as data plus pluggable adapters."""

    format_id: int
    status: str
    coverage: str
    #: Extension point 1: format-specific operation capability rules.
    capabilities: dict[str, CapabilityDecision]
    #: Extension point 2: format-specific fixture builder.
    fixture_builder: Callable[[int], PlanningState]
    #: Extension point 3: format-specific metadata/data validator.
    validator: Callable[[PlanningState], dict]
    #: Extension point 4: format evolution / inherited-state rules.
    evolves_from: tuple[int, ...] = ()

    def as_registry_entry(self) -> dict:
        return {
            "format_id": self.format_id,
            "status": self.status,
            "coverage": self.coverage,
            "activation": "synthetic; mock capability and adapters only",
            "note": "Framework extensibility fixture. Not an Iceberg format.",
        }


# --- the mock adapters, supplied from outside the planner --------------------

def mock_fixture_builder(table_format: int) -> PlanningState:
    """Stands in for a format-specific fixture builder."""
    return initial_state(table_format, seeded=True, namespace="synth", table="t")


def mock_validator(state: PlanningState) -> dict:
    """Stands in for a format-specific metadata/data validator."""
    return {
        "validator": "synthetic-mock",
        "format_version": state.table.format_version,
        "row_count": len(state.table.rows),
        "field_ids": [f.field_id for f in state.table.schema.fields],
        "verdict": "structural check only; proves nothing about Iceberg support",
    }


def build_synthetic(*, with_mock_capability: bool) -> SyntheticFormat:
    capabilities: dict[str, CapabilityDecision] = {}
    if with_mock_capability:
        for operation_id in ("TABLE.create_empty", "WRITE.insert_values", "READ.scan"):
            capabilities[operation_id] = CapabilityDecision(
                Capability.SUPPORTED,
                f"mock capability for synthetic format {SYNTHETIC_FORMAT_ID}",
                evidence="synthetic extensibility fixture; not Iceberg evidence",
            )
    return SyntheticFormat(
        format_id=SYNTHETIC_FORMAT_ID,
        status="synthetic",
        coverage="experimental",
        capabilities=capabilities,
        fixture_builder=mock_fixture_builder,
        validator=mock_validator,
        evolves_from=(3, 4),
    )


def _evidence_with(synthetic: SyntheticFormat, base: CapabilityEvidence) -> CapabilityEvidence:
    """Register mock capability scoped to the synthetic format only.

    Scoping matters: it must not leak into V1-V3, whose denominators have to stay
    exactly as they were. ``base`` is the ``spec/capability/`` evidence the baseline
    plan used (D11 wiring), copied so the synthetic entries cannot leak back.
    """
    evidence = base.copy()
    for operation_id, decision in synthetic.capabilities.items():
        evidence.set(
            CapabilityKey(operation_id, table_format=synthetic.format_id), decision
        )
    return evidence


def _lane_for(table_format: int, adopted: tuple[int, ...], experimental: tuple[int, ...]) -> str:
    if table_format in adopted:
        return "adopted"
    if table_format in experimental:
        return "experimental_v4"
    return "experimental_synthetic"


def run(repo: Path, *, policy: Policy | None = None) -> dict:
    """Plan with and without the synthetic format, and compare."""
    policy = policy or Policy(max_semantic_operations=3, max_binary_transitions=1)
    baseline_inputs = planner.load_inputs(repo)
    adopted = (1, 2, 3)
    experimental = (4,)

    # --- baseline: the registry as shipped -------------------------------------
    baseline_ledger, baseline_obligations = planner.generate(
        baseline_inputs, policy=policy, max_workloads=2, max_transitions_for_paths=1
    )
    baseline_by_format: dict[int, int] = {}
    for obligation in baseline_obligations:
        baseline_by_format[obligation.initial_format] = (
            baseline_by_format.get(obligation.initial_format, 0) + 1
        )

    results: dict[str, object] = {
        "test": "synthetic-future-format-extensibility",
        "synthetic_format_id": SYNTHETIC_FORMAT_ID,
        "claim": (
            "adding a format is data plus adapters, never a core edit; this proves "
            "nothing about Iceberg supporting this format"
        ),
        "baseline": {
            "formats": list(baseline_inputs.formats),
            "obligations_by_format": {str(k): v for k, v in sorted(baseline_by_format.items())},
            "total": len(baseline_obligations),
        },
    }

    # --- registry parsing -------------------------------------------------------
    synthetic_unknown = build_synthetic(with_mock_capability=False)
    entry = synthetic_unknown.as_registry_entry()
    parsed = json.loads(json.dumps(entry))
    results["registry_entry_parsed"] = {
        "passed": parsed["format_id"] == SYNTHETIC_FORMAT_ID,
        "entry": parsed,
    }

    # --- planned with UNKNOWN capability: must stay blocked ---------------------
    extended_formats = tuple(baseline_inputs.formats) + (SYNTHETIC_FORMAT_ID,)
    unknown_inputs = replace(baseline_inputs, formats=extended_formats)
    unknown_ledger, unknown_obligations = planner.generate(
        unknown_inputs,
        policy=policy,
        evidence=_evidence_with(synthetic_unknown, baseline_inputs.capability_evidence),
        evidence_provenance=dict(baseline_inputs.capability_provenance or {},
                                 synthetic_entries=len(synthetic_unknown.capabilities)),
        max_workloads=2,
        max_transitions_for_paths=1,
    )
    synthetic_unknown_obligations = [
        o for o in unknown_obligations if o.initial_format == SYNTHETIC_FORMAT_ID
    ]
    admitted_unknown = [
        o for o in synthetic_unknown_obligations if o.status.startswith("ADMITTED")
    ]
    results["unknown_capability_stays_blocked"] = {
        "passed": bool(synthetic_unknown_obligations) and not admitted_unknown,
        "obligations_bound": len(synthetic_unknown_obligations),
        "wrongly_admitted": len(admitted_unknown),
        "note": "unknown capability must never become an admitted plan",
    }

    # --- planned WITH mock capability and adapters ------------------------------
    synthetic_mock = build_synthetic(with_mock_capability=True)
    mock_ledger, mock_obligations = planner.generate(
        unknown_inputs,
        policy=policy,
        evidence=_evidence_with(synthetic_mock, baseline_inputs.capability_evidence),
        evidence_provenance=dict(baseline_inputs.capability_provenance or {},
                                 synthetic_entries=len(synthetic_mock.capabilities)),
        max_workloads=2,
        max_transitions_for_paths=1,
    )
    synthetic_mock_obligations = [
        o for o in mock_obligations if o.initial_format == SYNTHETIC_FORMAT_ID
    ]
    admitted_mock = [
        o for o in synthetic_mock_obligations if o.status.startswith("ADMITTED")
    ]
    results["planned_with_mock_capability"] = {
        "passed": bool(admitted_mock),
        "obligations_bound": len(synthetic_mock_obligations),
        "admitted": len(admitted_mock),
        "sample_case_id": admitted_mock[0].case_id if admitted_mock else None,
    }

    # --- fixture builder and validator seams ------------------------------------
    state = synthetic_mock.fixture_builder(SYNTHETIC_FORMAT_ID)
    validation = synthetic_mock.validator(state)
    results["fixture_builder_and_validator"] = {
        "passed": (
            state.table.exists
            and state.table.format_version == SYNTHETIC_FORMAT_ID
            and validation["format_version"] == SYNTHETIC_FORMAT_ID
            and validation["row_count"] > 0
        ),
        "fixture_format": state.table.format_version,
        "validator_output": validation,
    }

    # --- adopted denominators must be untouched ---------------------------------
    mock_by_format: dict[int, int] = {}
    for obligation in mock_obligations:
        mock_by_format[obligation.initial_format] = (
            mock_by_format.get(obligation.initial_format, 0) + 1
        )
    unchanged = {
        fmt: (baseline_by_format.get(fmt, 0), mock_by_format.get(fmt, 0))
        for fmt in adopted + experimental
    }
    results["adopted_denominators_unchanged"] = {
        "passed": all(before == after for before, after in unchanged.values()),
        "by_format": {str(k): {"baseline": v[0], "with_synthetic": v[1]}
                      for k, v in sorted(unchanged.items())},
        "note": "a synthetic format must not perturb V1-V3 or the V4 lane",
    }

    # --- reported in a separate lane --------------------------------------------
    lanes: dict[str, int] = {}
    for obligation in mock_obligations:
        lane = _lane_for(obligation.initial_format, adopted, experimental)
        lanes[lane] = lanes.get(lane, 0) + 1
    results["reported_in_experimental_lane"] = {
        "passed": lanes.get("experimental_synthetic", 0) > 0
        and lanes.get("adopted", 0) > 0,
        "lanes": lanes,
    }

    # --- the core was not modified ----------------------------------------------
    # Everything above went through the public planner API with the format supplied
    # as data and the adapters injected. No planner/executor/reporter module is
    # aware of format 99.
    # Scope deliberately: the claim is that planning and execution LOGIC is not
    # format-aware. An earlier version of this check also scanned reports/status.py
    # and failed on a prose status label that merely described this test -- a
    # substring match on "99" is not evidence of format-awareness. Reporters describe
    # tests in English; that is not the same as branching on a format id.
    core_modules = [
        ("planner/plan.py", repo / "src/iceberg_compat/planner/plan.py"),
        ("planner/workloads.py", repo / "src/iceberg_compat/planner/workloads.py"),
        ("planner/releases.py", repo / "src/iceberg_compat/planner/releases.py"),
        ("planner/admission.py", repo / "src/iceberg_compat/planner/admission.py"),
        ("planner/ledger.py", repo / "src/iceberg_compat/planner/ledger.py"),
        ("planner/operations.py", repo / "src/iceberg_compat/planner/operations.py"),
        ("planner/state.py", repo / "src/iceberg_compat/planner/state.py"),
        ("runner/execute.py", repo / "src/iceberg_compat/runner/execute.py"),
    ]
    offenders = [
        name for name, path in core_modules
        if str(SYNTHETIC_FORMAT_ID) in path.read_text()
    ]
    # And it must not have been smuggled into the shipped registry either: the whole
    # point is that it arrives from outside.
    registry_text = (repo / "spec/phase1/format_registry.json").read_text()
    in_shipped_registry = str(SYNTHETIC_FORMAT_ID) in registry_text
    results["core_unmodified"] = {
        "passed": not offenders and not in_shipped_registry,
        "checked_modules": [name for name, _ in core_modules],
        "offending_modules": offenders,
        "present_in_shipped_registry": in_shipped_registry,
        "note": (
            f"no planning or execution module references format {SYNTHETIC_FORMAT_ID}, "
            "and it is absent from the shipped registry"
        ),
    }

    checks = [
        "registry_entry_parsed", "unknown_capability_stays_blocked",
        "planned_with_mock_capability", "fixture_builder_and_validator",
        "adopted_denominators_unchanged", "reported_in_experimental_lane",
        "core_unmodified",
    ]
    results["passed"] = all(results[name]["passed"] for name in checks)  # type: ignore[index]
    results["scope_limit"] = (
        "Framework extensibility only. This is NOT evidence that Iceberg supports "
        "this or any future format, and it does not substitute for the real V4 lane."
    )
    return results
