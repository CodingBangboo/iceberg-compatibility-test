"""FORMAT family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New FORMAT.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/format.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "FORMAT"


class UpgradeFormat(BaseAdapter):
    """Format evolution: explicit V2 -> V3.

    Format advances ONLY on an explicit, expected-successful upgrade. A binary
    replacement never moves it, in either direction (WG-11).
    """

    operation_id = "FORMAT.upgrade_2_3"
    tags = ("format_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        current = state.table.format_version
        if current is None:
            return []
        return [{"to": current + 1}] if current + 1 in policy.registered_formats else []

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        current = state.table.format_version
        target = int(args.get("to", 0))
        if current is None:
            return Decision(Applicability.UNKNOWN, "current format unknown")
        if target <= current:
            return Decision(
                Applicability.NOT_APPLICABLE,
                f"downgrade or no-op: V{current} -> V{target}; format downgrade is a "
                "negative case, never an upgrade route",
            )
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        target = int(args.get("to", 0))
        if target >= 4:
            return CapabilityDecision(
                Capability.UNKNOWN,
                "V4 is a draft format; per-release feature support is unaudited",
                evidence="phase2/v4_experimental_requirements.json; G08/G17 open",
            )
        return CapabilityDecision(
            Capability.SUPPORTED, f"explicit upgrade to V{target} is documented",
            evidence="https://iceberg.apache.org/spec/#format-versioning",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        target = int(args["to"])
        # The CURRENT format moves; initial_format must not.
        return Effect(state.with_table(replace(state.table, format_version=target)))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES "
            f"('format-version'='{int(args['to'])}')"
        ]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    UpgradeFormat(),
)
