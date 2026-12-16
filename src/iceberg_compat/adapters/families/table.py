"""TABLE family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New TABLE.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/table.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ...planner.state import SchemaModel, TableState, TypedMultiset
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "TABLE"


class CreateTable(BaseAdapter):
    operation_id = "TABLE.create_empty"
    tags = ("data_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"format_version": f} for f in policy.initial_formats]

    def structural_precondition(self, state, args) -> Decision:
        if state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table already exists")
        if not state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace does not exist")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        requested = int(args.get("format_version", 2))
        if requested >= 5:
            return CapabilityDecision(
                Capability.UNKNOWN,
                f"format V{requested} is not in the registry",
            )
        return CapabilityDecision(
            Capability.SUPPORTED,
            f"all in-scope stable releases declare SUPPORTED_TABLE_FORMAT_VERSION=4",
            evidence="MEASURED: TableMetadata.java at tags 1.10.1/1.10.2/1.11.0/1.12.0",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        fmt = int(args.get("format_version", 2))
        schema = (
            SchemaModel()
            .add("id", "int", required=True)
            .add("p", "string")
            .add("v", "int")
            .add("note", "string")
        )
        table = TableState(
            exists=True,
            namespace_exists=True,
            logical_table_id=f"{state.namespace}.{state.table_name}",
            format_version=fmt,
            schema=schema,
            rows=TypedMultiset(),
        )
        # initial_format is set once here and never moved again; the current format
        # may evolve, but the obligation is bound to where it started.
        return Effect(replace(state.with_table(table), initial_format=fmt))

    def compile(self, state, args, actor) -> list[str]:
        fmt = int(args.get("format_version", 2))
        return [
            f"CREATE TABLE {_fq(state)} (id INT NOT NULL, p STRING, v INT, note STRING) "
            f"USING iceberg TBLPROPERTIES ('format-version'='{fmt}')"
        ]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    CreateTable(),
)
