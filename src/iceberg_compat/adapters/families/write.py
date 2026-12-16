"""WRITE family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New WRITE.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/write.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq, _literal

FAMILY = "WRITE"


class InsertValues(BaseAdapter):
    """Gate 7: append."""

    operation_id = "WRITE.insert_values"
    minimum_format = 1
    tags = ("data_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        base = len(state.table.rows) + 1
        return [{"batch": 1, "start_id": base}]

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "append is supported on all in-scope formats",
            evidence="observed end-to-end in gate 2 and gate 3",
        )

    def _rows(self, state, args) -> list[dict]:
        start = int(args.get("start_id", len(state.table.rows) + 1))
        names = state.table.schema.names()
        row = {"id": start, "p": "b", "v": start * 10, "note": f"r{start}"}
        return [{k: row.get(k) for k in names}]

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = state.table
        table = replace(table, rows=table.rows.append(self._rows(state, args)))
        table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        rows = self._rows(state, args)
        values = ", ".join(
            "(" + ", ".join(_literal(r[k]) for k in state.table.schema.names()) + ")"
            for r in rows
        )
        return [f"INSERT INTO {_fq(state)} VALUES {values}"]


class ConditionalOverwrite(BaseAdapter):
    """Gate 7: conditional overwrite."""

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


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    InsertValues(),
    ConditionalOverwrite(),
)
