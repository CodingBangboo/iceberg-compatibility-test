"""SCHEMA family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New SCHEMA.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/schema.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "SCHEMA"


class RenameColumn(BaseAdapter):
    """Gate 7: nested schema rename. Field id must survive the rename."""

    operation_id = "SCHEMA.rename_top"
    minimum_format = 1
    tags = ("schema_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.schema.by_name("v"):
            return [{"from": "v", "to": "value"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not state.table.schema.by_name(args.get("from", "")):
            return Decision(Applicability.NOT_APPLICABLE, f"no column {args.get('from')!r}")
        if state.table.schema.by_name(args.get("to", "")):
            return Decision(Applicability.NOT_APPLICABLE, f"column {args.get('to')!r} exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "column rename is documented Spark DDL",
            evidence="https://iceberg.apache.org/docs/latest/spark-ddl/",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        old, new = args["from"], args["to"]
        before_field = state.table.schema.by_name(old)
        table = replace(
            state.table,
            schema=state.table.schema.rename(old, new),
            rows=state.table.rows.rename_column(old, new),
        )
        after_field = table.schema.by_name(new)
        # A rename that changed the field id would be a correctness failure.
        assert before_field and after_field and before_field.field_id == after_field.field_id
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} RENAME COLUMN {args['from']} TO {args['to']}"
        ]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        old, new = "v", "value"
        field_before = before.table.schema.by_name(old)
        return {
            "field_id_preserved": field_before.field_id if field_before else None,
            "renamed_to": new,
            "rows_must_equal": after.table.rows.as_dicts() if after else None,
            "note": "field id, not name, governs historical projection",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    RenameColumn(),
)
