"""Obligations, stable identities and the coverage ledger.

Two identities, deliberately separate (addendum section 8):

* **candidate_id** -- registered *before* capability admission, so a blocked
  obligation still has a stable name and cannot vanish from the denominator;
* **case_id** -- only minted once the plan is admitted and exact pins are resolved.
  Nullable by design: "no final ID until pins and ordered plan are resolved".

Identity excludes timestamps, container names and credentials, and includes the
ordered plan, placements, session mode and policy version -- so a different history
or placement is a different case even when the endpoint pins match.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass, field

from ..model.pins import canonical_json
from .releases import Transition

#: Execution modes from workload_transition_contract.json#/modes.
ATOMIC = "atomic"
STATEFUL = "stateful"
DYNAMIC = "dynamic"


def _digest(payload: dict) -> str:
    return hashlib.sha256(canonical_json(payload).encode()).hexdigest()


@dataclass(frozen=True)
class Obligation:
    candidate_id: str
    mode: str
    client: str
    server: str
    initial_format: int
    workload_identity: str
    operations: tuple[str, ...]
    path: tuple[str, ...] = ()
    placements: tuple[int, ...] = ()
    provenance: tuple[str, ...] = ()
    origin_ids: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    session_mode: str = "fresh"
    status: str = "REGISTERED"
    reasons: tuple[str, ...] = ()
    case_id: str | None = None
    step_decisions: tuple[dict, ...] = ()
    verification_points: tuple[dict, ...] = ()
    #: D20: per pending step, the measured-evidence key it waits for and the atomic
    #: candidate IDs whose recorded pass would supply it.
    pending_atomic_evidence: tuple[dict, ...] = ()

    def as_dict(self) -> dict:
        return {
            "candidate_id": self.candidate_id,
            "case_id": self.case_id,
            "mode": self.mode,
            "client": self.client,
            "server": self.server,
            "initial_format": self.initial_format,
            "workload_identity": self.workload_identity,
            "operations": list(self.operations),
            "path": list(self.path),
            "placements": list(self.placements),
            "provenance": list(self.provenance),
            "origin_ids": list(self.origin_ids),
            "tags": list(self.tags),
            "session_mode": self.session_mode,
            "status": self.status,
            "reasons": list(self.reasons),
            "step_decisions": list(self.step_decisions),
            "verification_points": list(self.verification_points),
            "pending_atomic_evidence": list(self.pending_atomic_evidence),
        }


def candidate_identity(
    *,
    mode: str,
    client: str,
    server: str,
    initial_format: int,
    workload_identity: str,
    path: tuple[str, ...],
    placements: tuple[int, ...],
    session_mode: str,
    policy_version: str,
) -> str:
    """Stable pre-admission identity.

    Includes placements and path order, so moving a transition to a different
    boundary yields a different obligation (WG-14).
    """
    payload = {
        "mode": mode,
        "client": client,
        "server": server,
        "initial_format": initial_format,
        "workload": workload_identity,
        "path": list(path),
        "placements": list(placements),
        "session_mode": session_mode,
        "policy_version": policy_version,
    }
    prefix = {ATOMIC: "AT", STATEFUL: "ST", DYNAMIC: "DY"}.get(mode, "OB")
    return f"{prefix}.{_digest(payload)[:20]}"


def case_identity(candidate_id: str, resolved_pins: dict) -> str:
    """Admitted identity, bound to exact artifact digests."""
    return f"CASE.{candidate_id}.{_digest({'pins': resolved_pins})[:12]}"


@dataclass
class CoverageLedger:
    """Raw, admitted, blocked, not-applicable, not-run and executed, kept distinct."""

    obligations: list[Obligation] = field(default_factory=list)
    #: Every inventory operation, including those with no adapter.
    operation_readiness: dict[str, str] = field(default_factory=dict)
    configurations: list[tuple[str, str, int]] = field(default_factory=list)
    edges: list[Transition] = field(default_factory=list)
    generation_counts: dict[str, int] = field(default_factory=dict)
    curated_rejections: list[dict] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    #: Which capability evidence planned this ledger: ``spec/capability/`` per-file
    #: sha256 and entry counts, the admission policy and its tiers (D11).
    capability_evidence: dict | None = None
    #: D19 (replaces D17's `search_excluded` list): the generated-history search's
    #: policy and budget, and per initial format its per-root search records and the
    #: coverage of the EXPLORED histories and of the SELECTED ones, with every unmet
    #: goal. A declared bound, never presented as full stateful coverage.
    search_coverage: dict = field(default_factory=dict)

    def add(self, obligation: Obligation) -> None:
        self.obligations.append(obligation)

    def by_status(self) -> dict[str, int]:
        return dict(Counter(o.status for o in self.obligations))

    def by_mode(self) -> dict[str, int]:
        return dict(Counter(o.mode for o in self.obligations))

    def by_direction(self) -> dict[str, int]:
        counts: Counter = Counter()
        for obligation in self.obligations:
            for leg in obligation.path:
                counts[leg.split("[")[0]] += 1
        return dict(counts)

    def by_format(self) -> dict[int, int]:
        return dict(Counter(o.initial_format for o in self.obligations))

    def by_provenance(self) -> dict[str, int]:
        counts: Counter = Counter()
        for obligation in self.obligations:
            for provenance in obligation.provenance:
                counts[provenance] += 1
        return dict(counts)

    def operations_covered(self) -> set[str]:
        covered: set[str] = set()
        for obligation in self.obligations:
            covered.update(obligation.operations)
        return covered

    def summary(self) -> dict:
        admitted = [o for o in self.obligations if o.status == "ADMITTED"]
        readiness = Counter(self.operation_readiness.values())
        return {
            "inventory_operations": len(self.operation_readiness),
            "operation_readiness": dict(readiness),
            "operations_appearing_in_obligations": len(self.operations_covered()),
            "configuration_cells": len(self.configurations),
            "directed_edges": len(self.edges),
            "raw_obligations": len(self.obligations),
            "by_status": self.by_status(),
            "by_mode": self.by_mode(),
            "by_direction": self.by_direction(),
            "by_initial_format": {str(k): v for k, v in sorted(self.by_format().items())},
            "by_provenance": self.by_provenance(),
            "admitted": len(admitted),
            "with_case_id": sum(1 for o in admitted if o.case_id),
            # Hard zero until a runtime ledger exists. Planning is not execution.
            "executed": 0,
            "passed": 0,
            "generation": dict(self.generation_counts),
            "curated_rejections": len(self.curated_rejections),
        }

    def as_dict(self) -> dict:
        return {
            "summary": self.summary(),
            "operation_readiness": dict(sorted(self.operation_readiness.items())),
            "configurations": [
                {"client": c, "server": s, "initial_format": f}
                for c, s, f in self.configurations
            ],
            "directed_edges": [
                {
                    "direction": e.direction,
                    "source": e.source.describe(),
                    "target": e.target.describe(),
                    "adjacent": e.adjacent,
                }
                for e in self.edges
            ],
            "obligations": [o.as_dict() for o in self.obligations],
            "curated_rejections": self.curated_rejections,
            "capability_evidence": self.capability_evidence,
            "search_coverage": self.search_coverage,
            "notes": self.notes
            + [
                "Counts are registered obligations, not executed tests and not results.",
                "An operation with NO_ADAPTER is a Phase 4 implementation gap, never "
                "an unsupported Iceberg feature.",
            ],
        }
