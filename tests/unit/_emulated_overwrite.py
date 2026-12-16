"""Test-only fixture: Phase 3's emulation of WRITE.conditional_overwrite (D16).

The inventory's operation is the DataFrame ``overwrite(condition)``, one commit; its
real adapter is registered in ``adapters/families/write.py``. This class is the Phase 3
emulation (DELETE then INSERT, two commits), moved here verbatim so tests that need a
SQL-executable operation with UNKNOWN capability (WG-07, the D13 probe tests) keep
their fixture. It is never registered for real planning.
"""

from __future__ import annotations

from dataclasses import replace

from iceberg_compat.adapters.base import (
    Applicability,
    BaseAdapter,
    CapabilityDecision,
    Decision,
    Effect,
    _fq,
    _literal,
)
from iceberg_compat.planner.operations import PHASE3_ADAPTERS, Registry


class ConditionalOverwrite(BaseAdapter):
    """Phase 3 emulation (test-only since D16): DELETE then INSERT."""

    operation_id = "WRITE.conditional_overwrite"
    minimum_format = 1
    tags = ("data_evolution",)

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if len(state.table.rows) == 0:
            return Decision(Applicability.NOT_APPLICABLE, "no rows to overwrite")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return evidence.lookup(self.operation_id, state)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = state.table
        # Replace rows where p='b' with a single known row.
        kept = table.rows.delete_where("p", "b")
        names = table.schema.names()
        new_row = {k: {"id": 90, "p": "b", "v": 900, "note": "overwritten"}.get(k) for k in names}
        table = replace(table, rows=kept.append([new_row]))
        table = table.with_snapshot("overwrite", len(table.snapshot_history) + 1)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        names = state.table.schema.names()
        row = {"id": 90, "p": "b", "v": 900, "note": "overwritten"}
        values = "(" + ", ".join(_literal(row.get(k)) for k in names) + ")"
        return [
            f"DELETE FROM {_fq(state)} WHERE p = 'b'",
            f"INSERT INTO {_fq(state)} VALUES {values}",
        ]


def registry_with_emulation(inventory) -> Registry:
    """The real registry with the emulation in place of the DataFrame adapter."""
    adapters = [a for a in PHASE3_ADAPTERS if a.operation_id != ConditionalOverwrite.operation_id]
    return Registry(inventory, adapters + [ConditionalOverwrite()])
