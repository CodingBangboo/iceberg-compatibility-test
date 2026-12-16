"""PART family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New PART.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/part.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "PART"


class AddPartitionField(BaseAdapter):
    """Gate 7: partition evolution. Old and new specs must stay readable."""

    operation_id = "PART.add_identity"
    minimum_format = 1
    tags = ("partition_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"source": "p", "transform": "identity"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if args.get("source") not in state.table.schema.names():
            return Decision(Applicability.NOT_APPLICABLE, "partition source column absent")
        if any(f[0] == args.get("source") for f in state.table.partition_spec.fields):
            return Decision(Applicability.NOT_APPLICABLE, "already partitioned by that source")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "partition evolution is documented Spark DDL",
            evidence="https://iceberg.apache.org/docs/latest/spark-ddl/",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        spec = state.table.partition_spec.evolve(args["source"], args["transform"])
        # Rows are unchanged: a partition transform is not a visible column.
        return Effect(state.with_table(replace(state.table, partition_spec=spec)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ADD PARTITION FIELD {args['source']}"]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows_unchanged": before.table.rows.as_dicts(),
            "historical_spec_ids_retained": list(after.table.partition_spec.historical_spec_ids)
            if after else None,
            "note": "files under the old spec must remain readable",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    AddPartitionField(),
)
