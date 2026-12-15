"""Operation adapters: the semantic interface the planner consumes.

Three concepts are kept strictly separate, per the addendum section 4. Conflating
them is the main way a framework like this starts lying:

1. **Structural applicability** -- does this make semantic sense in this state?
   INSERT needs a table. A deliberately invalid operation is an explicit negative
   variant, never an admitted success.
2. **Version capability** -- can this client, server and table format actually do it?
   Evidence-backed supported / known-unsupported / unknown.
3. **Expected outcome and effect** -- success, safe rejection, or unresolved.

``UNKNOWN`` is never promoted to "expected rejection" and never advances a predicted
success path. That rule is enforced in `expected_effect` and tested in WG-07/WG-10.

Operation IDs are the real ones from `spec/phase1/operations.json`. An operation with
no adapter is a Phase 4 implementation gap, recorded as `NO_ADAPTER` -- explicitly not
an unsupported Iceberg feature.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
from typing import Callable, Iterable, Protocol

from .state import (
    ArtifactExpectation,
    PlanningState,
    SchemaModel,
    TableState,
    TypedMultiset,
)


class Applicability(str, Enum):
    APPLICABLE = "APPLICABLE"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    UNKNOWN = "UNKNOWN"
    #: Structurally invalid on purpose: a safe-negative test with its own oracle.
    EXPECTED_NEGATIVE = "EXPECTED_NEGATIVE"


class Capability(str, Enum):
    SUPPORTED = "SUPPORTED"
    KNOWN_UNSUPPORTED = "KNOWN_UNSUPPORTED"
    UNKNOWN = "UNKNOWN"
    BLOCKED_ARTIFACT = "BLOCKED_ARTIFACT"
    BLOCKED_FIXTURE = "BLOCKED_FIXTURE"
    #: Adapter not implemented yet. A Phase 4 gap, not a compatibility statement.
    NO_ADAPTER = "NO_ADAPTER"


@dataclass(frozen=True)
class Decision:
    applicability: Applicability
    reason: str = ""

    @property
    def is_applicable(self) -> bool:
        return self.applicability is Applicability.APPLICABLE

    @property
    def is_unknown(self) -> bool:
        return self.applicability is Applicability.UNKNOWN

    @property
    def is_expected_negative(self) -> bool:
        return self.applicability is Applicability.EXPECTED_NEGATIVE


@dataclass(frozen=True)
class CapabilityDecision:
    capability: Capability
    reason: str = ""
    evidence: str = ""

    @property
    def is_supported(self) -> bool:
        return self.capability is Capability.SUPPORTED

    @property
    def is_blocking(self) -> bool:
        return self.capability in {
            Capability.UNKNOWN,
            Capability.BLOCKED_ARTIFACT,
            Capability.BLOCKED_FIXTURE,
            Capability.NO_ADAPTER,
        }


@dataclass(frozen=True)
class Effect:
    """Predicted state after the operation, or an explicit unresolved marker."""

    state: PlanningState | None
    outcome: str = "success"  # success | expected_rejection
    unknown: bool = False
    reason: str = ""

    @property
    def is_unknown(self) -> bool:
        return self.unknown or self.state is None


@dataclass(frozen=True)
class BoundAction:
    """One operation with concrete, canonically ordered arguments."""

    operation_id: str
    args: tuple[tuple[str, object], ...] = ()
    actor: str = "A"

    @property
    def arg_dict(self) -> dict:
        return dict(self.args)

    def describe(self) -> str:
        if not self.args:
            return self.operation_id
        rendered = ",".join(f"{k}={v}" for k, v in self.args)
        return f"{self.operation_id}({rendered})"


def bind(operation_id: str, args: dict | None = None, actor: str = "A") -> BoundAction:
    return BoundAction(operation_id, tuple(sorted((args or {}).items())), actor)


class OperationAdapter(Protocol):
    operation_id: str

    def parameter_domain(self, state: PlanningState, policy) -> Iterable[dict]: ...
    def structural_precondition(self, state: PlanningState, args: dict) -> Decision: ...
    def capability(self, state: PlanningState, args: dict, evidence) -> CapabilityDecision: ...
    def expected_effect(self, state: PlanningState, args: dict, outcome: str) -> Effect: ...
    def compile(self, state: PlanningState, args: dict, actor: str) -> list[str]: ...
    def independent_oracle(self, before: PlanningState, after: PlanningState, outcome: str) -> dict: ...


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _fq(state: PlanningState) -> str:
    return f"{state.namespace}.{state.table_name}"


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


class BaseAdapter:
    """Default behaviour. Subclasses override only what differs.

    The default capability is UNKNOWN, not SUPPORTED: an adapter must *claim*
    support with a reason, so a new adapter cannot accidentally assert capability
    it has no evidence for.
    """

    operation_id = "BASE"
    #: Minimum table format this operation needs, from the inventory where known.
    minimum_format: int | None = None
    #: Formats this adapter actually has evidence for. Outside this set its
    #: `declare_capability` claim does NOT apply and the decision falls back to the
    #: evidence ledger, which defaults to UNKNOWN.
    #:
    #: This exists because the synthetic-format test caught adapters claiming
    #: "supported on all in-scope formats" for a format nobody had ever tested. An
    #: adapter must not be able to vouch for a format it has never seen.
    evidenced_formats: tuple[int, ...] | None = (1, 2, 3, 4)
    #: Pattern tags this operation contributes to (addendum section 5.1).
    tags: tuple[str, ...] = ()

    def parameter_domain(self, state: PlanningState, policy) -> Iterable[dict]:
        return [{}]

    def structural_precondition(self, state: PlanningState, args: dict) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        return Decision(Applicability.APPLICABLE)

    def capability(self, state: PlanningState, args: dict, evidence) -> CapabilityDecision:
        """Template method. Subclasses override `declare_capability`, not this.

        The format floor is enforced here so it cannot be bypassed. An earlier
        version let a subclass override `capability` wholesale and silently claim
        support for a V2-only operation on a V1 table; a WG-07 test caught it.
        """
        current = state.table.format_version
        if self.minimum_format is not None and current is not None:
            if current < self.minimum_format:
                return CapabilityDecision(
                    Capability.KNOWN_UNSUPPORTED,
                    f"requires table format >= {self.minimum_format}, table is V{current}",
                    evidence="spec/phase1/operations.json format_constraint",
                )
        if (
            self.evidenced_formats is not None
            and current is not None
            and current not in self.evidenced_formats
        ):
            # Outside the evidenced range the adapter has no standing to claim
            # anything; defer to the ledger, which is UNKNOWN unless told otherwise.
            return evidence.lookup(self.operation_id, state)
        return self.declare_capability(state, args, evidence)

    def declare_capability(
        self, state: PlanningState, args: dict, evidence
    ) -> CapabilityDecision:
        """Default: UNKNOWN. An adapter must claim support explicitly, with a reason."""
        return evidence.lookup(self.operation_id, state)

    def expected_effect(self, state: PlanningState, args: dict, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            # Safe rejection: state is unchanged. Asserting "no forbidden committed
            # change" is the whole point of the negative lane.
            return Effect(state, outcome="expected_rejection")
        return Effect(None, unknown=True, reason=f"{self.operation_id} has no effect model")

    def compile(self, state: PlanningState, args: dict, actor: str) -> list[str]:
        raise NotImplementedError(self.operation_id)

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows": after.table.rows.as_dicts() if after and after.table else None,
            "format_version": after.table.format_version if after else None,
            "schema_field_ids": [f.field_id for f in after.table.schema.fields] if after else None,
            "snapshot_count": len(after.table.snapshot_history) if after else None,
        }


# ---------------------------------------------------------------------------
# Setup operations
# ---------------------------------------------------------------------------

class CreateNamespace(BaseAdapter):
    operation_id = "NS.create"

    def structural_precondition(self, state, args) -> Decision:
        if state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace already exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "namespace creation is a baseline catalog operation",
            evidence="observed in gate 2 attestation on all four release pairs",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state.with_table(replace(state.table, namespace_exists=True)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"CREATE NAMESPACE IF NOT EXISTS {state.namespace}"]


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


# ---------------------------------------------------------------------------
# The eight Gate 7 representative behaviours
# ---------------------------------------------------------------------------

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


class CreateTag(BaseAdapter):
    """Gate 7 (part 1 of branch/tag time travel): create a tag."""

    operation_id = "REF.tag_create"
    minimum_format = 1
    tags = ("historical_state",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"name": "audit"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not state.table.snapshot_history:
            return Decision(Applicability.NOT_APPLICABLE, "no snapshot to tag")
        if any(name == args.get("name") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, "tag already exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "tags are documented Spark DDL from 1.4.0",
            evidence="feature_evolution.csv historical 1.4.0 DDL branch/tag creation",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        current = state.table.current_snapshot
        assert current is not None
        return Effect(state.with_table(state.table.add_ref(args["name"], current.token)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} CREATE TAG `{args['name']}`"]


class ReadTaggedSnapshot(BaseAdapter):
    """Gate 7 (part 2): time travel to a tag.

    The tagged snapshot must still show the content it had when tagged, even after
    later writes -- which is the actual property worth asserting.
    """

    operation_id = "READ.snapshot_id_sql"
    minimum_format = 1
    tags = ("historical_state",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"ref": name} for name, _ in state.table.refs if name != "main"]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not any(name == args.get("ref") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, f"no ref {args.get('ref')!r}")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "tag-qualified read is documented Spark SQL",
            evidence="https://iceberg.apache.org/docs/latest/spark-queries/",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        # A read does not change state. It can create a loop in the state graph,
        # which is why the search bounds depth rather than deduplicating by state.
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..adapters.spark import json_row

        fq = _fq(state)
        names = state.table.schema.names()
        # VERSION AS OF, not the table.tag_<name> suffix form. MEASURED: the suffix
        # form is rejected by the Apache REST fixture's Jetty layer with
        # "Suspicious Path Character" before Iceberg ever sees the request.
        return [f"SELECT {json_row(*names)} FROM {fq} VERSION AS OF '{args['ref']}'"]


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


class ReadScan(BaseAdapter):
    operation_id = "READ.scan"
    minimum_format = 1
    tags = ("data_evolution",)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "full scan is the baseline read",
            evidence="observed end-to-end in gate 2",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..adapters.spark import json_row

        return [f"SELECT {json_row(*state.table.schema.names())} FROM {_fq(state)}"]


#: Adapters implemented in Phase 3. Everything else in the inventory is NO_ADAPTER.
PHASE3_ADAPTERS: tuple[BaseAdapter, ...] = (
    CreateNamespace(),
    CreateTable(),
    InsertValues(),
    ConditionalOverwrite(),
    MergeDuplicateSource(),
    RenameColumn(),
    AddPartitionField(),
    CreateTag(),
    ReadTaggedSnapshot(),
    DeleteRowsCow(),
    DeleteRowsMor(),
    RewriteDataFiles(),
    UpgradeFormat(),
    ReadScan(),
)


@dataclass(frozen=True)
class CapabilityKey:
    """Evidence is keyed by more than the operation.

    handover section 3 specifies
    ``CapabilityKey = {operation_id, actor_pin, server_pin, format, feature_mode,
    backend}``. ``None`` means "any", so a single entry can cover a whole release or
    a whole format while a more specific entry still wins.
    """

    operation_id: str
    client: str | None = None
    server: str | None = None
    table_format: int | None = None

    def specificity(self) -> int:
        return sum(
            1 for value in (self.client, self.server, self.table_format)
            if value is not None
        )

    def matches(self, operation_id: str, state: PlanningState) -> bool:
        if self.operation_id != operation_id:
            return False
        if self.client is not None and self.client != state.client_pin:
            return False
        if self.server is not None and self.server != state.server_pin:
            return False
        if self.table_format is not None and self.table_format != state.table.format_version:
            return False
        return True


class CapabilityEvidence:
    """Capability lookup with an explicit default of UNKNOWN.

    The default matters: "we have no evidence" must never read as "supported", and
    must never be converted into "expected rejection"
    (`correctness_verdicts.json#/support_rule`).

    Entries may be keyed by a bare operation id (meaning "any binding") or by a
    `CapabilityKey` that pins client, server and/or table format. The most specific
    matching entry wins, which is what lets a new table format supply mock capability
    without touching the planner.
    """

    def __init__(
        self, overrides: dict[str | CapabilityKey, CapabilityDecision] | None = None
    ) -> None:
        self._overrides: dict[CapabilityKey, CapabilityDecision] = {}
        for key, decision in (overrides or {}).items():
            self.set(key, decision)

    def set(
        self, key: str | CapabilityKey, decision: CapabilityDecision
    ) -> None:
        if isinstance(key, str):
            key = CapabilityKey(key)
        self._overrides[key] = decision

    def lookup(self, operation_id: str, state: PlanningState) -> CapabilityDecision:
        matches = [
            (key, decision) for key, decision in self._overrides.items()
            if key.matches(operation_id, state)
        ]
        if matches:
            key, decision = max(matches, key=lambda pair: pair[0].specificity())
            return decision
        return CapabilityDecision(
            Capability.UNKNOWN,
            f"no capability evidence recorded for {operation_id} "
            f"at client={state.client_pin} server={state.server_pin} "
            f"format=V{state.table.format_version}",
            evidence="research gap G02: per-release capability audit is open",
        )


class Registry:
    """Operation registry over the full inventory.

    Every inventory operation stays visible even without an adapter (WG-01), so the
    coverage ledger shows real denominators rather than only what we have built.
    """

    def __init__(
        self,
        inventory_ids: Iterable[str],
        adapters: Iterable[BaseAdapter] = PHASE3_ADAPTERS,
    ) -> None:
        self.inventory_ids = tuple(sorted(inventory_ids))
        self._adapters = {a.operation_id: a for a in adapters}

    @property
    def adapters(self) -> dict[str, BaseAdapter]:
        return dict(self._adapters)

    def ready_adapters(self) -> list[BaseAdapter]:
        """Canonically ordered, so traversal is deterministic."""
        return [self._adapters[k] for k in sorted(self._adapters)]

    def get(self, operation_id: str) -> BaseAdapter | None:
        return self._adapters.get(operation_id)

    def readiness(self) -> dict[str, str]:
        """operation_id -> READY | NO_ADAPTER, for every inventory operation."""
        report = {op: "NO_ADAPTER" for op in self.inventory_ids}
        for op in self._adapters:
            report[op] = "READY"
        return report

    def unknown_to_inventory(self) -> list[str]:
        """Adapters whose id is not in the inventory -- a spec/code drift signal."""
        return sorted(set(self._adapters) - set(self.inventory_ids))
