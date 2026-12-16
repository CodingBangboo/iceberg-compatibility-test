"""DELETE family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New DELETE.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/delete.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ...planner.state import ArtifactExpectation
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq, _literal

FAMILY = "DELETE"


class DeleteRowsCow(BaseAdapter):
    """Gate 7: delete semantics (copy-on-write)."""

    operation_id = "DELETE.row_cow"
    minimum_format = 1
    tags = ("data_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"column": "p", "value": "b"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if len(state.table.rows) == 0:
            return Decision(Applicability.NOT_APPLICABLE, "no rows to delete")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "copy-on-write delete is supported from V1",
            evidence="https://iceberg.apache.org/docs/latest/spark-writes/",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = replace(
            state.table, rows=state.table.rows.delete_where(args["column"], args["value"])
        )
        table = table.with_snapshot("delete", len(table.snapshot_history) + 1)
        # CoW rewrites data files; it must NOT produce delete artifacts.
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')",
            f"DELETE FROM {_fq(state)} WHERE {args['column']} = {_literal(args['value'])}",
        ]


class DeleteRowsMor(DeleteRowsCow):
    """Gate 7/8: delete semantics (merge-on-read) -- expects delete artifacts."""

    operation_id = "DELETE.row_mor"
    minimum_format = 2
    tags = ("data_evolution",)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = replace(
            state.table, rows=state.table.rows.delete_where(args["column"], args["value"])
        )
        table = table.with_snapshot("delete", len(table.snapshot_history) + 1)
        current = state.table.format_version or 2
        # V3 prohibits NEW position delete files; deletion vectors are used instead
        # (feature_evolution.csv CAP-V3-POSITION).
        kind = "deletion_vector" if current >= 3 else "position_delete"
        table = replace(
            table,
            artifact_expectations=table.artifact_expectations
            + (ArtifactExpectation(kind, f"merge-on-read delete on V{current}"),),
        )
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
            f"DELETE FROM {_fq(state)} WHERE {args['column']} = {_literal(args['value'])}",
        ]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    DeleteRowsCow(),
    DeleteRowsMor(),
)
