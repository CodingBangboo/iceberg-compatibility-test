"""REF family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New REF.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/ref.json``.
"""

from __future__ import annotations

from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "REF"


class CreateTag(BaseAdapter):
    """Gate 7 (part 1 of branch/tag time travel): create a tag."""

    operation_id = "REF.tag_create"
    minimum_format = 1
    tags = ("historical_state",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"name": "audit"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not state.table.snapshot_history:
            return Decision(Applicability.NOT_APPLICABLE, "no snapshot to tag")
        if any(name == args.get("name") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, "tag already exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "tags are documented Spark DDL from 1.4.0",
            evidence="feature_evolution.csv historical 1.4.0 DDL branch/tag creation",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        current = state.table.current_snapshot
        assert current is not None
        return Effect(state.with_table(state.table.add_ref(args["name"], current.token)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} CREATE TAG `{args['name']}`"]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    CreateTag(),
)
