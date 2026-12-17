"""Stepwise revalidation after version binding and interleaving.

A workload that was valid under its original fixed pins is **not** assumed valid
after a transition. The schedule is replayed from the initial state, and at each step
the operation is checked against the state it actually reaches and the pins effective
at that moment (addendum section 6.3).

Suffix handling is the part that protects the findings: a blocked, unknown or
rejected step makes the remaining operations unexecuted, never silently successful.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from ..adapters.capability import MEASURED, OBSERVE, probe_admissible, resolve
from .operations import Capability, CapabilityEvidence, Registry
from .releases import Transition
from .state import PlanningState


@dataclass
class StepDecision:
    index: int
    kind: str  # operation | transition
    label: str
    status: str
    reason: str = ""
    capability: str | None = None
    #: Snapshot of the two format fields, which must never be conflated.
    initial_format: int | None = None
    current_format: int | None = None
    client_pin: str | None = None
    server_pin: str | None = None

    def as_dict(self) -> dict:
        return dict(self.__dict__)


# Step statuses. Distinct from runtime verdicts, which stay in correctness_verdicts.json.
ADMITTED = "ADMITTED"
EXPECTED_NEGATIVE = "EXPECTED_NEGATIVE"
BLOCKED_CAPABILITY_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
KNOWN_UNSUPPORTED = "KNOWN_UNSUPPORTED"
NOT_APPLICABLE = "NOT_APPLICABLE"
NO_ADAPTER = "NO_ADAPTER"
NOT_RUN_BLOCKED_PREFIX = "NOT_RUN_BLOCKED_PREFIX"
#: An UNKNOWN-capability operation admitted as an atomic capability probe (D13). Not
#: a claim of support: the run decides, graded with no prior claim.
ADMITTED_AS_PROBE = "ADMITTED_AS_PROBE"
TRANSITION_APPLIED = "TRANSITION_APPLIED"
TRANSITION_GUARDED = "TRANSITION_GUARDED"
#: D20: the step's only obstacle is D11's measured-only rule: the adapter's claim is
#: SUPPORTED and its effect is modelled, but no measured record exists for this exact
#: operation x client x server x format. The plan is fully specified and registered;
#: it becomes admissible when the atomic obligations named in ``pending`` pass and are
#: recorded (`capability-record`), then `revalidate` admits it. Admission keeps
#: modelling the success path through such a step, so every pending step is named.
BLOCKED_PENDING_ATOMIC_EVIDENCE = "BLOCKED_PENDING_ATOMIC_EVIDENCE"


BLOCKING_STEP_STATUSES = frozenset({
    BLOCKED_CAPABILITY_UNKNOWN,
    BLOCKED_PENDING_ATOMIC_EVIDENCE,
    KNOWN_UNSUPPORTED,
    NOT_APPLICABLE,
    NO_ADAPTER,
    NOT_RUN_BLOCKED_PREFIX,
})


@dataclass
class AdmissionResult:
    admitted: bool
    steps: list[StepDecision] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    final_state: PlanningState | None = None
    #: Verification obligations the executor must satisfy, in order.
    verification_points: list[dict] = field(default_factory=list)
    #: D20: the measured-evidence keys this plan waits for, one per pending step.
    pending: list[dict] = field(default_factory=list)

    @property
    def pending_only(self) -> bool:
        """Blocked, and every blocking step is pending atomic evidence (D20)."""
        return (not self.admitted and bool(self.pending) and all(
            s.status not in BLOCKING_STEP_STATUSES or s.status == BLOCKED_PENDING_ATOMIC_EVIDENCE
            for s in self.steps))

    @property
    def blocked_at(self) -> int | None:
        for step in self.steps:
            if step.status in BLOCKING_STEP_STATUSES:
                return step.index
        return None

    def as_dict(self) -> dict:
        return {
            "admitted": self.admitted,
            "steps": [s.as_dict() for s in self.steps],
            "reasons": self.reasons,
            "blocked_at_step": self.blocked_at,
            "pending_atomic_evidence": self.pending,
            "verification_points": self.verification_points,
        }


def tier_for_step(tier: str, structural) -> str:
    """A-P4-11: the tier a step's capability is resolved in (see validate_stepwise)."""
    return OBSERVE if structural.is_expected_negative and tier == MEASURED else tier


def validate_stepwise(
    schedule: tuple[tuple[str, object], ...],
    root: PlanningState,
    registry: Registry,
    evidence: CapabilityEvidence,
    *,
    client: str,
    server: str,
    session_mode: str = "fresh",
    tier: str = OBSERVE,
) -> AdmissionResult:
    """Replay a compiled schedule and classify every step.

    ``tier`` is the capability tier this obligation is admitted under (``observe`` or
    ``measured``, `adapters.capability.resolve`, D11). The default keeps Phase 3
    behaviour.
    """
    state = replace(root, client_pin=client, server_pin=server, session_mode=session_mode)
    result = AdmissionResult(admitted=True)
    suffix_blocked = False

    for index, (kind, item) in enumerate(schedule, start=1):
        if kind == "transition":
            transition: Transition = item  # type: ignore[assignment]
            if suffix_blocked:
                result.steps.append(
                    StepDecision(index, "transition", transition.describe(),
                                 NOT_RUN_BLOCKED_PREFIX,
                                 "a blocked prefix cannot be followed by an executed transition")
                )
                continue

            # The binary changes; the table format does NOT, in either direction.
            format_before = state.table.format_version
            if transition.component == "client":
                state = replace(state, client_pin=transition.to_pin,
                                # A client binary replacement is a new process/session.
                                session_mode="fresh")
            else:
                state = replace(state, server_pin=transition.to_pin)
            assert state.table.format_version == format_before, (
                "a binary transition must never change the table format"
            )

            guarded = transition.direction.endswith("rollback")
            result.steps.append(
                StepDecision(
                    index, "transition", transition.describe(),
                    TRANSITION_GUARDED if guarded else TRANSITION_APPLIED,
                    reason=(
                        "rollback requires an isolated guard and must not restore an "
                        "older database or warehouse"
                        if guarded else ""
                    ),
                    initial_format=state.initial_format,
                    current_format=state.table.format_version,
                    client_pin=state.client_pin,
                    server_pin=state.server_pin,
                )
            )
            # Persistence must be proven before the next mutation, not after.
            result.verification_points.append(
                {
                    "after_step": index,
                    "requirement": "verify state before next mutation",
                    "checks": [
                        "catalog db identity", "warehouse identity", "table uuid",
                        "namespace properties", "snapshot history", "current format",
                    ],
                }
            )
            continue

        action = item
        label = action.describe()  # type: ignore[union-attr]
        if suffix_blocked:
            result.steps.append(
                StepDecision(index, "operation", label, NOT_RUN_BLOCKED_PREFIX,
                             "dependent suffix of a blocked step")
            )
            continue

        adapter = registry.get(action.operation_id)  # type: ignore[union-attr]
        if adapter is None:
            result.steps.append(
                StepDecision(index, "operation", label, NO_ADAPTER,
                             "adapter not implemented in Phase 3 (Phase 4 gap, "
                             "not an unsupported Iceberg feature)")
            )
            result.admitted = False
            result.reasons.append(f"step {index}: no adapter for {action.operation_id}")
            suffix_blocked = True
            continue

        args = action.arg_dict  # type: ignore[union-attr]
        structural = adapter.structural_precondition(state, args)
        if structural.applicability.value == "NOT_APPLICABLE":
            result.steps.append(
                StepDecision(index, "operation", label, NOT_APPLICABLE, structural.reason)
            )
            result.admitted = False
            result.reasons.append(f"step {index}: {structural.reason}")
            suffix_blocked = True
            continue
        if structural.is_unknown:
            result.steps.append(
                StepDecision(index, "operation", label, BLOCKED_CAPABILITY_UNKNOWN,
                             structural.reason)
            )
            result.admitted = False
            result.reasons.append(f"step {index}: unknown applicability")
            suffix_blocked = True
            continue

        # A-P4-11: D11's measured-only rule governs claims of SUPPORT. A structural
        # expected-negative step claims none: its contract is a safe rejection, graded
        # only through the D9 registry (an unregistered rejection is never a pass), and
        # capability-record never records rejections, so no atomic run could unblock
        # it. Such a step is resolved in the observe tier, in admission and execution.
        capability = resolve(adapter, state, args, evidence,
                             tier_for_step(tier, structural))
        outcome = "expected_rejection" if structural.is_expected_negative else "success"

        if capability.capability is Capability.KNOWN_UNSUPPORTED:
            # Evidence-backed unsupported becomes a safe-negative obligation, which is
            # a legitimate test. Unknown never does.
            effect = adapter.expected_effect(state, args, "expected_rejection")
            result.steps.append(
                StepDecision(index, "operation", label, EXPECTED_NEGATIVE,
                             f"known unsupported: {capability.reason}",
                             capability=capability.capability.value,
                             initial_format=state.initial_format,
                             current_format=state.table.format_version,
                             client_pin=state.client_pin, server_pin=state.server_pin)
            )
            if effect.state is not None:
                state = effect.state
            continue

        last_operation = not any(k == "operation" for k, _ in schedule[index:])
        if probe_admissible(capability, tier, last_operation=last_operation, adapter=adapter,
                            state=state, evidence=evidence):
            effect = adapter.expected_effect(state, args, "success")
            if effect.state is not None and not effect.is_unknown:
                # A probe needs a success model to verify against; without one a
                # success could not be graded PASS, so it stays blocked below.
                state = effect.state
                result.steps.append(
                    StepDecision(index, "operation", label, ADMITTED_AS_PROBE,
                                 f"atomic capability probe (D13): {capability.reason}",
                                 capability=capability.capability.value,
                                 initial_format=state.initial_format,
                                 current_format=state.table.format_version,
                                 client_pin=state.client_pin, server_pin=state.server_pin)
                )
                continue

        if capability.is_blocking and capability.pending_measurement:
            # D20: blocked for execution, but fully specified. Keep modelling the
            # success path (the claim is SUPPORTED, only its measurement is missing)
            # so later pending steps are named too; a genuine unknown later still
            # blocks the suffix as before.
            effect = adapter.expected_effect(state, args, outcome)
            if effect.state is not None and not effect.is_unknown:
                keyed = getattr(adapter, "evidence_state", lambda st, a: st)(state, args)
                key = {"operation_id": action.operation_id,  # type: ignore[union-attr]
                       "client": state.client_pin, "server": state.server_pin,
                       "table_format": (None if getattr(adapter, "format_independent", False)
                                        else keyed.table.format_version),
                       "step": index}
                result.pending.append(key)
                result.steps.append(
                    StepDecision(index, "operation", label, BLOCKED_PENDING_ATOMIC_EVIDENCE,
                                 capability.reason, capability=capability.capability.value,
                                 initial_format=state.initial_format,
                                 current_format=state.table.format_version,
                                 client_pin=state.client_pin, server_pin=state.server_pin)
                )
                result.admitted = False
                result.reasons.append(f"step {index}: pending atomic evidence: "
                                      f"{capability.reason}")
                state = effect.state
                continue

        if capability.is_blocking:
            result.steps.append(
                StepDecision(index, "operation", label, BLOCKED_CAPABILITY_UNKNOWN,
                             capability.reason, capability=capability.capability.value,
                             initial_format=state.initial_format,
                             current_format=state.table.format_version,
                             client_pin=state.client_pin, server_pin=state.server_pin)
            )
            result.admitted = False
            result.reasons.append(f"step {index}: {capability.reason}")
            suffix_blocked = True
            continue

        effect = adapter.expected_effect(state, args, outcome)
        if effect.is_unknown or effect.state is None:
            result.steps.append(
                StepDecision(index, "operation", label, BLOCKED_CAPABILITY_UNKNOWN,
                             effect.reason or "effect unknown")
            )
            result.admitted = False
            result.reasons.append(f"step {index}: effect unknown")
            suffix_blocked = True
            continue

        state = effect.state
        result.steps.append(
            StepDecision(
                index, "operation", label,
                EXPECTED_NEGATIVE if outcome == "expected_rejection" else ADMITTED,
                reason=capability.reason,
                capability=capability.capability.value,
                initial_format=state.initial_format,
                current_format=state.table.format_version,
                client_pin=state.client_pin, server_pin=state.server_pin,
            )
        )

    result.final_state = state
    if suffix_blocked:
        result.admitted = False
    return result
