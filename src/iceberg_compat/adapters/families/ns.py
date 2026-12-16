"""NS family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New NS.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/ns.json``.
"""

from __future__ import annotations

from dataclasses import replace

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect

FAMILY = "NS"


class CreateNamespace(BaseAdapter):
    operation_id = "NS.create"

    def structural_precondition(self, state, args) -> Decision:
        if state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace already exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "namespace creation is a baseline catalog operation",
            evidence="observed in gate 2 attestation on all four release pairs",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state.with_table(replace(state.table, namespace_exists=True)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"CREATE NAMESPACE IF NOT EXISTS {state.namespace}"]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    CreateNamespace(),
)
