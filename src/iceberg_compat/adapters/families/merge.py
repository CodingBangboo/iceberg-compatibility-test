"""MERGE family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New MERGE.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/merge.json``.
"""

from __future__ import annotations

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "MERGE"


class MergeDuplicateSource(BaseAdapter):
    """Gate 7: MERGE duplicate-match rejection -- a safe-negative case.

    Deck slide 6 lists this as 'Expected safe rejection'. It is modelled as an
    EXPECTED_NEGATIVE edge: the assertion is that the state is unchanged and no
    partial commit occurred, never that the statement succeeded.
    """

    operation_id = "MERGE.duplicate_source"
    minimum_format = 1
    tags = ("data_evolution",)

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists or len(state.table.rows) == 0:
            return Decision(Applicability.NOT_APPLICABLE, "needs an existing populated table")
        return Decision(
            Applicability.EXPECTED_NEGATIVE,
            "ambiguous multiple source rows matching one target row must be rejected",
        )

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            "rejection behaviour itself is the documented contract",
            evidence="deck slide 6; SCENARIO_SPECIFICATION.md MERGE oracle table",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        # Only ever a rejection; state must be untouched.
        return Effect(state, outcome="expected_rejection",
                      reason="duplicate source match must not commit")

    def compile(self, state, args, actor) -> list[str]:
        fq = _fq(state)
        return [
            f"MERGE INTO {fq} t USING ("
            f"SELECT 1 AS id, 'x' AS note UNION ALL SELECT 1 AS id, 'y' AS note"
            f") s ON t.id = s.id "
            f"WHEN MATCHED THEN UPDATE SET t.note = s.note"
        ]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "expect": "rejection with no committed change",
            "rows_must_equal": before.table.rows.as_dicts(),
            "snapshot_count_must_equal": len(before.table.snapshot_history),
            "forbidden": "any new committed snapshot",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    MergeDuplicateSource(),
)
