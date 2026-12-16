"""MAINT family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New MAINT.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/maint.json``.
"""

from __future__ import annotations

from ..base import Applicability, BaseAdapter, CapabilityDecision, Decision, Effect, _fq

FAMILY = "MAINT"


class RewriteDataFiles(BaseAdapter):
    """Gate 7: maintenance. Logical rows must be unchanged; physical layout may not."""

    operation_id = "MAINT.rewrite_binpack"
    minimum_format = 1
    tags = ("maintenance",)

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if len(state.table.snapshot_history) < 2:
            return Decision(Applicability.NOT_APPLICABLE, "needs at least two snapshots to compact")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return evidence.lookup(self.operation_id, state)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        # Rows identical, new snapshot: the assertion is exact row preservation.
        table = state.table.with_snapshot("compact", len(state.table.snapshot_history) + 1)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"CALL system.rewrite_data_files(table => '{_fq(state)}', "
            f"options => map('min-input-files','2'))"
        ]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows_must_equal_exactly": before.table.rows.as_dicts(),
            "note": "logical result preserved while physical layout changes",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    RewriteDataFiles(),
)
