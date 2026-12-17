"""SORT family adapters (Phase 4 Step 4, Batch B).

Iceberg SQL extensions ``ALTER TABLE ... WRITE [LOCALLY] ORDERED BY | DISTRIBUTED BY
PARTITION | UNORDERED``. The effect model is source-verified at apache-iceberg-1.10.1
and 1.12.0 (spark/v3.5/spark-extensions):

* IcebergSqlExtensionsAstBuilder.visitSetWriteDistributionAndOrdering: DISTRIBUTED BY
  PARTITION -> ``write.distribution-mode=hash``; UNORDERED -> ``none``; LOCALLY
  ORDERED -> the property is left untouched; ORDERED -> ``range``;
* visitOrderField: default direction ASC; default null order NULLS_FIRST for ASC and
  NULLS_LAST for DESC;
* SetWriteDistributionAndOrderingExec: one transaction replaces the sort order and
  sets the property;
* TableMetadata.Builder.reuseOrCreateNewSortOrderId: unsorted is always order 0, an
  identical order reuses its id, otherwise one more than the highest.

Oracle: ``default-sort-order-id``, every retained order id, the current order's
fields (source id, transform, direction, null order) and the property, from
metadata.json; rows unchanged (a sort order is metadata, not a rewrite). Fixture
``sorted`` = base after ``SORT.global``; ``partitioned`` = base after a PART add.
"""

from __future__ import annotations

from typing import Iterable

from ..base import Applicability, Decision, Effect, _fq
from ._evolution import (
    EvolutionAdapter,
    current_spec,
    evo,
    field_id,
    needs_table,
    partition_tracked,
    set_property,
    set_sort_order,
)

FAMILY = "SORT"
MODE = "write.distribution-mode"


def _order_sql(order: list[tuple[str, str, str | None]]) -> str:
    parts = []
    for column, direction, nulls in order:
        part = f"{column} {direction.upper()}"
        if nulls:
            part += f" NULLS {nulls.upper()}"
        parts.append(part)
    return ", ".join(parts)


def _parse(spec: str) -> list[tuple[str, str, str | None]]:
    """``"v:desc:last,id:asc"`` -> [(column, direction, explicit null order or None)]."""
    out = []
    for item in spec.split(","):
        bits = item.split(":")
        out.append((bits[0], bits[1] if len(bits) > 1 else "asc",
                    bits[2] if len(bits) > 2 else None))
    return out


def _sort_fields(state, order) -> tuple:
    fields = []
    for column, direction, nulls in order:
        null_order = nulls or ("first" if direction == "asc" else "last")
        fields.append((field_id(state.table, column), "identity", direction,
                       f"nulls-{null_order}"))
    return tuple(fields)


def _has_order(state) -> bool:
    return evo(state.table).default_sort_order_id != 0


def _partitioned(state) -> bool:
    return partition_tracked(state.table) and any(
        t != "void" for _n, t, _s, _f in current_spec(state.table))


class SetWriteOrder(EvolutionAdapter):
    """One parameterised adapter for global / local / null_order / replace / combined /
    partition_distribution / clear: they differ in clause, precondition and the
    distribution-mode effect only."""

    tags = ("sort_order",)
    claim_reason = "write order / distribution is documented Iceberg Spark SQL DDL"

    def __init__(self, operation_id: str, *, clause: str, default_order: str | None,
                 mode: str | None, needs_sorted: bool = False,
                 needs_partitioned: bool = False):
        self.operation_id = operation_id
        self.clause = clause            # ordered | locally | distributed | distributed_locally | unordered
        self.default_order = default_order
        self.mode = mode                # property value set, or None = untouched
        self.needs_sorted = needs_sorted
        self.needs_partitioned = needs_partitioned

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        if self.structural_precondition(state, self._args()).is_applicable:
            return [self._args()]
        return []

    def _args(self) -> dict:
        return {"order": self.default_order} if self.default_order else {}

    def extra_atomic_bindings(self, state) -> list[dict]:
        """D20 parameter map. SORT.null_order's inventory behaviour is "Set ascending/
        descending and null order": the first binding sets desc+nulls-first and
        asc+nulls-last; this one sets the other two combinations, so all four
        (direction x null order) are exercised."""
        if self.operation_id != "SORT.null_order" or not state.table.exists:
            return []
        return [{"order": "v:asc:first,id:desc:last"}]

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if self.needs_sorted and not _has_order(state):
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'sorted': no sort order set")
        if self.needs_partitioned and not _partitioned(state):
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'partitioned': unpartitioned")
        if self.default_order is not None:
            order = _parse(args.get("order", ""))
            for column, direction, nulls in order:
                if not state.table.schema.by_name(column):
                    return Decision(Applicability.NOT_APPLICABLE, f"no column {column!r}")
                if direction not in ("asc", "desc") or nulls not in (None, "first", "last"):
                    return Decision(Applicability.NOT_APPLICABLE, "bad order spec")
            if self.needs_sorted and _sort_fields(state, order) == dict(
                    evo(state.table).sort_orders).get(evo(state.table).default_sort_order_id):
                return Decision(Applicability.NOT_APPLICABLE, "that order is already current")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        order = _sort_fields(state, _parse(args["order"])) if self.default_order else ()
        table = set_sort_order(state.table, order)
        if self.mode is not None:
            table = set_property(table, MODE, self.mode)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        fq = _fq(state)
        if self.clause == "unordered":
            return [f"ALTER TABLE {fq} WRITE UNORDERED"]
        if self.clause == "distributed":
            return [f"ALTER TABLE {fq} WRITE DISTRIBUTED BY PARTITION"]
        order = _order_sql(_parse(args["order"]))
        if self.clause == "locally":
            return [f"ALTER TABLE {fq} WRITE LOCALLY ORDERED BY {order}"]
        if self.clause == "distributed_locally":
            return [f"ALTER TABLE {fq} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {order}"]
        return [f"ALTER TABLE {fq} WRITE ORDERED BY {order}"]

    def extra_after_facts(self, before, after, args) -> dict:
        facts: dict = {"snapshot_count_delta": 0}
        if self.mode is None:
            # LOCALLY ORDERED leaves the property as it was.
            facts["properties"] = {MODE: dict(evo(before.table).properties).get(MODE)}
        return facts


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    SetWriteOrder("SORT.global", clause="ordered", default_order="id", mode="range"),
    SetWriteOrder("SORT.local", clause="locally", default_order="id", mode=None),
    SetWriteOrder("SORT.null_order", clause="ordered", default_order="v:desc:first,id:asc:last",
                  mode="range"),
    SetWriteOrder("SORT.replace", clause="ordered", default_order="v:desc", mode="range",
                  needs_sorted=True),
    SetWriteOrder("SORT.clear", clause="unordered", default_order=None, mode="none",
                  needs_sorted=True),
    SetWriteOrder("SORT.partition_distribution", clause="distributed", default_order=None,
                  mode="hash", needs_partitioned=True),
    SetWriteOrder("SORT.combined", clause="distributed_locally", default_order="id",
                  mode="hash", needs_partitioned=True),
)
