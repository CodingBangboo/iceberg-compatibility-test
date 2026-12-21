"""SCHEMA family adapters.

Phase 3 provided ``SCHEMA.rename_top`` (moved verbatim in Step 3). Phase 4 Step 4
Batch B adds the rest of the family that the pinned Spark SQL client can express on
the modelled fixtures, each with:

* typed parameters (`parameter_domain` for the bounded search; any binding is
  validated by `structural_precondition`, so curated / explicit bindings work);
* an effect model over `EvoTableState` (field ids, order, types, nullability, docs,
  identifier fields) and the exact expected rows;
* an independent metadata oracle (`metadata_expectation`, graded by
  `oracles/metadata_facts` from the metadata.json the JDBC catalog row points to),
  including the pre-state check that validates the fixture before use.

Structurally invalid variants (``add_duplicate``, ``rename_conflict``,
``narrow_int``, ``change_decimal_scale``, ``tighten_required``,
``identifier_optional``) are EXPECTED_NEGATIVE: their success has no model, so a
success is capability drift, and a rejection is PASS_EXPECTED_REJECTION only through
``spec/expected_rejections/schema.json`` (D9/D10).

Operations without an adapter here carry an explicit disposition in
``spec/reconciliation/batches/batch-b-dispositions.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq
from ._evolution import (
    EvolutionAdapter,
    add_column_to_rows,
    append_rows,
    decimal_parts,
    drop_column_from_rows,
    evo,
    negative_effect,
    needs_table,
    schema_with_fields,
    set_property,
    spark_type,
    with_schema,
)
from ...planner.state import SchemaField
from ._dataplane import DataPlaneAdapter
from ._nested import KEY_SPECS, NESTED_SPECS

FAMILY = "SCHEMA"


def _in_use(table, name: str) -> str | None:
    """Why a column cannot be dropped/narrowed freely: identifier, partition or sort source."""
    ext = evo(table)
    fid = table.schema.by_name(name).field_id if table.schema.by_name(name) else None
    if fid is None:
        return None
    if fid in ext.identifier_ids:
        return "identifier field"
    from ._evolution import all_specs
    for _sid, spec in all_specs(ext).items():
        if any(s == fid for _n, _t, s, _f in spec):
            return "partition source (current or historical spec)"
    if any(s == fid for _oid, order in ext.sort_orders for s, *_ in order):
        return "sort order source"
    return None


class RenameColumn(EvolutionAdapter):
    """Gate 7: top-level rename. The field id must survive the rename.

    Batch B: generalised to any top-level column (the curated interactions bind
    ``v -> value`` and ``p -> p_new``), with ``declared_parameter_map`` so the curated
    loader binds the declared parameters instead of rejecting them (RL-0009), and a
    metadata oracle (field id unchanged, partition source id unchanged).
    """

    operation_id = "SCHEMA.rename_top"
    minimum_format = 1
    tags = ("schema_evolution",)
    #: interactions.json history_steps parameters -> adapter arguments.
    declared_parameter_map = {"column": "from", "new_name": "to"}

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.schema.by_name("v") and not state.table.schema.by_name("value"):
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
        # Keep the cosmetic PartitionModel names in step; the partition field itself
        # keeps its name and source id (SchemaUpdate never touches partition specs).
        if any(src == old for src, _t in table.partition_spec.fields):
            table = replace(table, partition_spec=replace(
                table.partition_spec,
                fields=tuple((new if s == old else s, t) for s, t in table.partition_spec.fields)))
        after_field = table.schema.by_name(new)
        # A rename that changed the field id would be a correctness failure.
        assert before_field and after_field and before_field.field_id == after_field.field_id
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} RENAME COLUMN {args['from']} TO {args['to']}"
        ]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        # Batch B: no longer hard-codes v -> value; the metadata oracle is
        # `metadata_expectation`.
        renamed = [
            (b.name, a.name, b.field_id) for b, a in zip(
                before.table.schema.fields, after.table.schema.fields)
            if b.field_id == a.field_id and b.name != a.name
        ] if after else []
        return {
            "field_id_preserved": renamed[0][2] if renamed else None,
            "renamed_to": renamed[0][1] if renamed else None,
            "rows_must_equal": after.table.rows.as_dicts() if after else None,
            "note": "field id, not name, governs historical projection",
        }


class AddColumn(EvolutionAdapter):
    """``SCHEMA.add_optional`` / ``add_first`` / ``add_after``: one optional column.

    New field id = last-column-id + 1, unique; old rows read NULL.
    ``type`` binds any primitive the model knows (``string`` by default); typed
    bindings are how the TYPE family and the type-promotion operations get their
    typed columns from the base fixture.
    """

    tags = ("schema_evolution",)
    position: str | None = None  # None (append) | "first" | "after"
    default_name = "c_add"

    def __init__(self, operation_id: str, position: str | None, default_name: str):
        self.operation_id = operation_id
        self.position = position
        self.default_name = default_name

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or state.table.schema.by_name(self.default_name):
            return []
        args = {"name": self.default_name, "type": "string"}
        if self.position == "after":
            args["after"] = "id"
        return [args]

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        name = args.get("name", "")
        if not name or state.table.schema.by_name(name):
            return Decision(Applicability.NOT_APPLICABLE, f"column {name!r} exists or unnamed")
        try:
            spark_type(args.get("type", "string"))
        except KeyError:
            return Decision(Applicability.NOT_APPLICABLE, f"type {args.get('type')!r} not modelled")
        if self.position == "after" and not state.table.schema.by_name(args.get("after", "")):
            return Decision(Applicability.NOT_APPLICABLE, f"no column {args.get('after')!r}")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema
        new = SchemaField(schema.next_field_id, args["name"], args.get("type", "string"), False)
        fields = list(schema.fields)
        if self.position == "first":
            fields.insert(0, new)
        elif self.position == "after":
            index = [f.name for f in fields].index(args["after"])
            fields.insert(index + 1, new)
        else:
            fields.append(new)
        schema = schema_with_fields(schema, tuple(fields), next_id=schema.next_field_id + 1)
        rows = add_column_to_rows(state.table.rows, args["name"], None)
        return Effect(with_schema(state, schema, rows))

    def compile(self, state, args, actor) -> list[str]:
        clause = f"{args['name']} {spark_type(args.get('type', 'string'))}"
        if self.position == "first":
            clause += " FIRST"
        elif self.position == "after":
            clause += f" AFTER {args['after']}"
        return [f"ALTER TABLE {_fq(state)} ADD COLUMN {clause}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"schemas_added": 1}


class AddMultiple(EvolutionAdapter):
    """``SCHEMA.add_multiple``: several columns in ONE visible schema change."""

    operation_id = "SCHEMA.add_multiple"
    tags = ("schema_evolution",)
    COLUMNS = (("c_m1", "string"), ("c_m2", "int"))

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or any(state.table.schema.by_name(n) for n, _ in self.COLUMNS):
            return []
        return [{"columns": "c_m1:string,c_m2:int"}]

    def _columns(self, args) -> list[tuple[str, str]]:
        return [tuple(part.split(":")) for part in args.get("columns", "").split(",") if part]

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        columns = self._columns(args)
        names = [n for n, _ in columns]
        if len(columns) < 2 or len(set(names)) != len(names):
            return Decision(Applicability.NOT_APPLICABLE, "needs two or more distinct columns")
        if any(state.table.schema.by_name(n) for n in names):
            return Decision(Applicability.NOT_APPLICABLE, "a column already exists")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema
        rows = state.table.rows
        fields = list(schema.fields)
        next_id = schema.next_field_id
        for name, type_ in self._columns(args):
            fields.append(SchemaField(next_id, name, type_, False))
            next_id += 1
            rows = add_column_to_rows(rows, name, None)
        return Effect(with_schema(state, schema_with_fields(schema, tuple(fields), next_id=next_id),
                                  rows))

    def compile(self, state, args, actor) -> list[str]:
        cols = ", ".join(f"{n} {spark_type(t)}" for n, t in self._columns(args))
        return [f"ALTER TABLE {_fq(state)} ADD COLUMNS ({cols})"]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"schemas_added": 1}


class AddDuplicate(EvolutionAdapter):
    """``SCHEMA.add_duplicate``: ADD COLUMN with an existing name. Safe negative."""

    operation_id = "SCHEMA.add_duplicate"
    tags = ("schema_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"name": "p"}] if state.table.exists and state.table.schema.by_name("p") else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not state.table.schema.by_name(args.get("name", "")):
            return Decision(Applicability.NOT_APPLICABLE, "no existing column to duplicate")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        f"column {args['name']!r} already exists: reject, schema unchanged")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "adding a duplicate column has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ADD COLUMN {args['name']} STRING"]


class DropColumn(EvolutionAdapter):
    """``SCHEMA.drop_top``: the dropped id leaves the current schema; values gone."""

    operation_id = "SCHEMA.drop_top"
    tags = ("schema_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"name": "note"}] if state.table.exists and state.table.schema.by_name("note") else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        name = args.get("name", "")
        if not state.table.schema.by_name(name):
            return Decision(Applicability.NOT_APPLICABLE, f"no column {name!r}")
        if len(state.table.schema.fields) <= 1:
            return Decision(Applicability.NOT_APPLICABLE, "cannot drop the last column")
        used = _in_use(state.table, name)
        if used:
            return Decision(Applicability.NOT_APPLICABLE, f"{name!r} is a {used}")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema.drop(args["name"])
        rows = drop_column_from_rows(state.table.rows, args["name"])
        return Effect(with_schema(state, schema, rows))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} DROP COLUMN {args['name']}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"field_ids_absent": [before.table.schema.by_name(args["name"]).field_id]}


class DropReadd(DropColumn):
    """``SCHEMA.drop_readd``: drop then re-add the same name. New id; no resurrection."""

    operation_id = "SCHEMA.drop_readd"

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        old = state.table.schema.by_name(args["name"])
        schema = state.table.schema.drop(args["name"])
        # Re-added optional, at the end, with a NEW id (next_field_id is monotonic).
        schema = schema.add(args["name"], old.type, required=False)
        rows = add_column_to_rows(drop_column_from_rows(state.table.rows, args["name"]),
                                  args["name"], None)
        return Effect(with_schema(state, schema, rows))

    def compile(self, state, args, actor) -> list[str]:
        old = state.table.schema.by_name(args["name"])
        return [
            f"ALTER TABLE {_fq(state)} DROP COLUMN {args['name']}",
            f"ALTER TABLE {_fq(state)} ADD COLUMN {args['name']} {spark_type(old.type)}",
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        dropped = before.table.schema.by_name(args["name"]).field_id
        # RL-0154: the drop may reuse an earlier schema; the oracle decides from the
        # observed metadata. The re-add always adds one (its field id is new).
        return {"field_ids_absent": [dropped],
                "schemas_added_drop_then_add": {"dropped_ids": [dropped], "added": 1}}


class RenameConflict(EvolutionAdapter):
    """``SCHEMA.rename_conflict``: rename onto an existing name. Safe negative."""

    operation_id = "SCHEMA.rename_conflict"
    tags = ("schema_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        schema = state.table.schema
        if state.table.exists and schema.by_name("p") and schema.by_name("v"):
            return [{"from": "p", "to": "v"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        schema = state.table.schema
        if not schema.by_name(args.get("from", "")) or not schema.by_name(args.get("to", "")):
            return Decision(Applicability.NOT_APPLICABLE, "both columns must exist")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        f"{args['to']!r} already exists: reject, schema unchanged")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "a conflicting rename has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} RENAME COLUMN {args['from']} TO {args['to']}"]


#: Allowed promotions (Iceberg spec, "Schema Evolution": int -> long, float -> double,
#: decimal(P,S) -> decimal(P',S) with P' > P). Each is a separate inventory operation.
def _promoted(type_: str, op: str) -> str | None:
    if op == "SCHEMA.promote_int" and type_ == "int":
        return "long"
    if op == "SCHEMA.promote_float" and type_ == "float":
        return "double"
    if op == "SCHEMA.promote_decimal":
        parts = decimal_parts(type_)
        if parts and parts[0] + 3 <= 38:
            return f"decimal({parts[0] + 3},{parts[1]})"
    return None


#: Values only the WIDER type can hold, written after the promotion: the inventory
#: assertion is "old AND new boundary values correct" (promote_int / promote_float),
#: and INT.int_promotion's intent is "read values beyond int range and all old
#: values". Predicted in Spark 3.5.10 to_json form (long and double are JSON numbers;
#: decimal a JSON number with digits exact in binary64).
_WIDE_VALUES = {
    "SCHEMA.promote_int": [("2147483648", 2147483648), ("-2147483649", -2147483649)],
    "SCHEMA.promote_float": [("CAST('1.0000000000000002' AS DOUBLE)", 1.0000000000000002)],
}


def _wide_decimal(target: str) -> list[tuple[str, object]]:
    precision, scale = decimal_parts(target)
    digits = "9" * (precision - scale)
    text = f"{digits}.{'9' * scale}" if scale else digits
    return [(f"CAST('{text}' AS DECIMAL({precision},{scale}))", float(text))]


class PromoteType(EvolutionAdapter):
    """``SCHEMA.promote_int`` / ``promote_float`` / ``promote_decimal``.

    ID unchanged, type widened, every old value unchanged, then boundary values only
    the wider type can hold are written and must read back exactly. The typed source
    column comes from ``SCHEMA.add_optional(type=...)`` when the base fixture lacks
    one (``promote_int`` uses the base fixture's ``v INT``).
    """

    tags = ("schema_evolution", "type_evolution")
    domain_column: str | None = None

    def __init__(self, operation_id: str, domain_column: str | None):
        self.operation_id = operation_id
        self.domain_column = domain_column

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        for f in state.table.schema.fields:
            if _promoted(f.type, self.operation_id) and (
                    self.domain_column is None or f.name == self.domain_column):
                return [{"column": f.name}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or not _promoted(field.type, self.operation_id):
            return Decision(Applicability.NOT_APPLICABLE,
                            f"no column {args.get('column')!r} of a type {self.operation_id} widens")
        if not state.table.schema.by_name("id") or any(
                f.required for f in state.table.schema.fields if f.name != "id"):
            return Decision(Applicability.NOT_APPLICABLE, "needs the base id column")
        return Decision(Applicability.APPLICABLE)

    def _wide(self, target: str) -> list[tuple[str, object]]:
        if self.operation_id == "SCHEMA.promote_decimal":
            return _wide_decimal(target)
        return _WIDE_VALUES[self.operation_id]

    def _rows(self, state, args, target) -> list[tuple[dict, dict]]:
        start = 2000 + len(state.table.rows)
        out = []
        for offset, (literal, predicted) in enumerate(self._wide(target)):
            sql_row, model_row = {}, {}
            for f in state.table.schema.fields:
                if f.name == args["column"]:
                    sql_row[f.name], model_row[f.name] = literal, predicted
                elif f.name == "id":
                    sql_row[f.name], model_row[f.name] = str(start + offset), start + offset
                else:
                    sql_row[f.name], model_row[f.name] = "NULL", None
            out.append((sql_row, model_row))
        return out

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema
        target = _promoted(schema.by_name(args["column"]).type, self.operation_id)
        fields = tuple(replace(f, type=target) if f.name == args["column"] else f
                       for f in schema.fields)
        promoted = with_schema(state, schema_with_fields(schema, fields))
        return Effect(append_rows(promoted, [m for _s, m in self._rows(state, args, target)]))

    def compile(self, state, args, actor) -> list[str]:
        target = _promoted(state.table.schema.by_name(args["column"]).type, self.operation_id)
        names = state.table.schema.names()
        values = ", ".join("(" + ", ".join(s[n] for n in names) + ")"
                           for s, _m in self._rows(state, args, target))
        return [
            f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} TYPE {spark_type(target)}",
            f"INSERT INTO {_fq(state)} ({', '.join(names)}) VALUES {values}",
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"schemas_added": 1, "snapshot_count_delta": 1}


class IllegalTypeChange(EvolutionAdapter):
    """``SCHEMA.narrow_int`` (long -> int) / ``change_decimal_scale``. Safe negatives."""

    tags = ("schema_evolution", "type_evolution", "negative")

    def __init__(self, operation_id: str):
        self.operation_id = operation_id

    def _target(self, type_: str) -> str | None:
        if self.operation_id == "SCHEMA.narrow_int":
            return "int" if type_ == "long" else None
        parts = decimal_parts(type_)
        if parts and parts[1] + 1 <= parts[0]:
            return f"decimal({parts[0]},{parts[1] + 1})"
        return None

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        for f in state.table.schema.fields:
            if self._target(f.type):
                return [{"column": f.name}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or not self._target(field.type):
            return Decision(Applicability.NOT_APPLICABLE, "no column of the source type")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        f"{field.type} -> {self._target(field.type)} is not an allowed "
                        "promotion: reject without changing the field id or rows")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "an illegal type change has no success model")

    def compile(self, state, args, actor) -> list[str]:
        target = self._target(state.table.schema.by_name(args["column"]).type)
        return [f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} TYPE {spark_type(target)}"]


class RelaxRequired(EvolutionAdapter):
    """``SCHEMA.relax_required``: DROP NOT NULL. Id stable; field becomes optional."""

    operation_id = "SCHEMA.relax_required"
    tags = ("schema_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        for f in state.table.schema.fields:
            if f.required and f.field_id not in evo(state.table).identifier_ids:
                return [{"column": f.name}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or not field.required:
            return Decision(Applicability.NOT_APPLICABLE, "no required column of that name")
        if field.field_id in evo(state.table).identifier_ids:
            return Decision(Applicability.NOT_APPLICABLE,
                            "an identifier field must stay required (Schema.validateIdentifierField)")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema
        fields = tuple(replace(f, required=False) if f.name == args["column"] else f
                       for f in schema.fields)
        return Effect(with_schema(state, schema_with_fields(schema, fields)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} DROP NOT NULL"]


class TightenRequired(EvolutionAdapter):
    """``SCHEMA.tighten_required``: SET NOT NULL on an optional column.

    Inventory outcome ``contract_dependent_safe_outcome``. Spark 3.5.10 refuses it in
    analysis (CheckAnalysis.scala 1499-1503, ``_LEGACY_ERROR_TEMP_2330``) before
    Iceberg is called. Modelled as a safe negative; it is NOT registered as an
    expected rejection, because the spark-sql CLI prints a legacy error class with no
    type token at all (SparkThrowableHelper.scala 55), so "type AND message" cannot
    both be matched. Its rejection therefore grades BLOCKED, and says why.
    """

    operation_id = "SCHEMA.tighten_required"
    tags = ("schema_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.exists and state.table.schema.by_name("note") and \
                not state.table.schema.by_name("note").required:
            return [{"column": "note"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or field.required:
            return Decision(Applicability.NOT_APPLICABLE, "no optional column of that name")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        "optional -> required is incompatible: reject, no metadata change")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "optional->required has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} SET NOT NULL"]


class Reorder(EvolutionAdapter):
    """``SCHEMA.reorder_first`` / ``reorder_after``: order changes, ids and values do not."""

    tags = ("schema_evolution",)

    def __init__(self, operation_id: str, position: str):
        self.operation_id = operation_id
        self.position = position

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or not state.table.schema.by_name("note"):
            return []
        if self.position == "first":
            return [{"column": "note"}]
        return [{"column": "note", "after": "id"}] if state.table.schema.by_name("id") else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        names = state.table.schema.names()
        column = args.get("column", "")
        if column not in names:
            return Decision(Applicability.NOT_APPLICABLE, f"no column {column!r}")
        if self.position == "after":
            after = args.get("after", "")
            if after not in names or after == column:
                return Decision(Applicability.NOT_APPLICABLE, f"no other column {after!r}")
            if names.index(column) == names.index(after) + 1:
                return Decision(Applicability.NOT_APPLICABLE, "already in that position")
        elif names[0] == column:
            return Decision(Applicability.NOT_APPLICABLE, "already first")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = state.table.schema
        moving = schema.by_name(args["column"])
        rest = [f for f in schema.fields if f.name != args["column"]]
        if self.position == "first":
            fields = [moving] + rest
        else:
            index = [f.name for f in rest].index(args["after"])
            fields = rest[: index + 1] + [moving] + rest[index + 1:]
        return Effect(with_schema(state, schema_with_fields(schema, tuple(fields))))

    def compile(self, state, args, actor) -> list[str]:
        where = "FIRST" if self.position == "first" else f"AFTER {args['after']}"
        return [f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} {where}"]


class Comment(EvolutionAdapter):
    """``SCHEMA.comment``: the doc round-trips in metadata; id and schema identity kept."""

    operation_id = "SCHEMA.comment"
    tags = ("schema_evolution",)
    TEXT = "batch-b comment"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.exists and state.table.schema.by_name("v"):
            return [{"column": "v", "comment": self.TEXT}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not state.table.schema.by_name(args.get("column", "")):
            return Decision(Applicability.NOT_APPLICABLE, f"no column {args.get('column')!r}")
        if "'" in args.get("comment", "") or not args.get("comment"):
            return Decision(Applicability.NOT_APPLICABLE, "comment must be non-empty, no quotes")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = evo(state.table)
        fid = table.schema.by_name(args["column"]).field_id
        docs = dict(table.docs)
        docs[fid] = args["comment"]
        table = replace(table, docs=tuple(sorted(docs.items())),
                        schema=schema_with_fields(table.schema, table.schema.fields))
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ALTER COLUMN {args['column']} "
                f"COMMENT '{args['comment']}'"]


class SetIdentifier(EvolutionAdapter):
    """``SCHEMA.identifier_single``: identifier ids = {id of the required column}.

    An identifier is metadata for upserts, NOT a uniqueness constraint: the rows are
    unchanged and duplicates stay legal (SCENARIO_SPECIFICATION.md section 3).
    Iceberg SQL extensions: ``SET IDENTIFIER FIELDS``.
    """

    operation_id = "SCHEMA.identifier_single"
    tags = ("schema_evolution",)
    claim_reason = "SET IDENTIFIER FIELDS is documented Iceberg Spark SQL extension DDL"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        field = state.table.schema.by_name("id")
        if field and field.required and not evo(state.table).identifier_ids:
            return [{"column": "id"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or not field.required:
            return Decision(Applicability.NOT_APPLICABLE, "identifier needs a required column")
        if field.type in ("float", "double"):
            return Decision(Applicability.NOT_APPLICABLE, "float/double cannot be an identifier")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = evo(state.table)
        fid = table.schema.by_name(args["column"]).field_id
        table = replace(table, identifier_ids=(fid,),
                        schema=schema_with_fields(table.schema, table.schema.fields))
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} SET IDENTIFIER FIELDS {args['column']}"]


class DropIdentifier(EvolutionAdapter):
    """``SCHEMA.identifier_drop``: designation removed; column and values remain.

    Fixture ``identifier`` = the base fixture after ``SCHEMA.identifier_single``.
    """

    operation_id = "SCHEMA.identifier_drop"
    tags = ("schema_evolution",)
    claim_reason = "DROP IDENTIFIER FIELDS is documented Iceberg Spark SQL extension DDL"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists:
            return []
        ids = evo(state.table).identifier_ids
        if ids:
            names = [f.name for f in state.table.schema.fields if f.field_id in ids]
            return [{"column": names[0]}] if names else []
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or field.field_id not in evo(state.table).identifier_ids:
            return Decision(Applicability.NOT_APPLICABLE, "column is not an identifier field")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = evo(state.table)
        fid = table.schema.by_name(args["column"]).field_id
        table = replace(table, identifier_ids=tuple(i for i in table.identifier_ids if i != fid),
                        schema=schema_with_fields(table.schema, table.schema.fields))
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} DROP IDENTIFIER FIELDS {args['column']}"]


class IdentifierOptional(EvolutionAdapter):
    """``SCHEMA.identifier_optional``: an optional column as identifier. Safe negative."""

    operation_id = "SCHEMA.identifier_optional"
    tags = ("schema_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        field = state.table.schema.by_name("p") if state.table.exists else None
        return [{"column": "p"}] if field and not field.required else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or field.required:
            return Decision(Applicability.NOT_APPLICABLE, "no optional column of that name")
        if field.type in ("float", "double") or field.type.startswith(("struct", "list", "map")):
            return Decision(Applicability.NOT_APPLICABLE,
                            "an earlier identifier check would fire first; not this variant")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        "an optional field cannot be an identifier: reject, ids unchanged")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "an optional identifier has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} SET IDENTIFIER FIELDS {args['column']}"]


# ---------------------------------------------------------------------------
# Schema merge on write (DataFrame API). Harness gap closed after Step 4: these were
# NO_ADAPTER because the executor ran spark-sql only; the DataFrame route Batch A
# added (`run_statements` -> `_dataplane.run_pyspark`, the same pinned Spark runtime
# and jars) is what they use.
# ---------------------------------------------------------------------------

#: Iceberg docs, Spark writes, "Schema Merge", verbatim at tag apache-iceberg-1.10.1
#: (docs/docs/spark-writes.md lines 355-379): a source column absent from the table is
#: added and "Column values are set to NULL in all the rows already present"; a table
#: column absent from the source "is set to NULL when inserting"; the table needs
#: ``write.spark.accept-any-schema``=true and the writer the ``mergeSchema`` option.
MERGE_DOC = ("https://iceberg.apache.org/docs/1.10.1/spark-writes/#schema-merge "
             "(docs/docs/spark-writes.md 355-379 at apache-iceberg-1.10.1)")
ACCEPT_ANY_SCHEMA = "write.spark.accept-any-schema"
MERGE_ADD_ROW = {"id": 5, "p": "c", "v": 50, "note": "m5", "extra": "e5"}
MERGE_MISSING_ROW = {"id": 6, "p": "c", "v": 60}


def _py_schema(columns: list[tuple[str, str, bool]]) -> str:
    """A PySpark StructType literal; (name, iceberg primitive, nullable)."""
    py = {"int": "IntegerType()", "string": "StringType()", "long": "LongType()"}
    return ("StructType([" + ", ".join(
        f"StructField({name!r}, {py[type_]}, {nullable})" for name, type_, nullable in columns)
        + "])")


class SchemaMerge(EvolutionAdapter):
    """``SCHEMA.schema_merge_add`` / ``schema_merge_missing`` / ``schema_merge_disabled``.

    * **add**: a DataFrame with one extra column ``extra`` appended with
      ``mergeSchema``; new field id = last-column-id + 1, old rows NULL, the new row
      populated (inventory: "New field ID; old rows null; new rows populated").
    * **missing**: a DataFrame without the optional column ``note``; the new row's
      ``note`` is NULL, existing rows unchanged, no field added.
    * **disabled**: the extra column WITHOUT schema merge (the base table does not
      accept any schema, and no ``mergeSchema`` option). Structural EXPECTED_NEGATIVE:
      "Reject without changing table". PASS_EXPECTED_REJECTION only through
      ER-SCHEMA-006 (Spark's arity guard, registered from source before any run).

    The table property is a FIXTURE, produced and validated before the commit-state
    capture (`prepare_runtime`): setting it is not the operation under test, and a
    property commit inside the program would make a failed write look like a partial
    mutation. Its model (`set_property`) is applied idempotently in `expected_effect`,
    so planning (pre-fixture state) and execution (prepared state) agree.
    """

    tags = ("schema_evolution",)
    minimum_format = 1
    claim_reason = "documented Spark DataFrame schema merge (write.spark.accept-any-schema + mergeSchema)"
    claim_evidence = MERGE_DOC

    def __init__(self, operation_id: str, kind: str) -> None:
        self.operation_id = operation_id
        self.kind = kind

    # -- planning -------------------------------------------------------------
    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{}]

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        schema = state.table.schema
        if [f.name for f in schema.fields][:4] != ["id", "p", "v", "note"]:
            return Decision(Applicability.NOT_APPLICABLE,
                            "the DataFrame is built for the base columns id, p, v, note")
        if self.kind in ("add", "disabled") and schema.by_name("extra"):
            return Decision(Applicability.NOT_APPLICABLE, "column 'extra' already exists")
        if self.kind == "missing" and schema.by_name("note").required:
            return Decision(Applicability.NOT_APPLICABLE, "'note' is required: not a missing OPTIONAL column")
        if self.kind == "disabled":
            if dict(getattr(state.table, "properties", ()) or ()).get(ACCEPT_ANY_SCHEMA) == "true":
                return Decision(Applicability.NOT_APPLICABLE,
                                "the table accepts any schema: merge is not disabled")
            return Decision(Applicability.EXPECTED_NEGATIVE,
                            "an extra source column without schema merge: reject, table unchanged")
        return Decision(Applicability.APPLICABLE)

    def model_contract(self, state, args) -> str | None:
        """D19: the DataFrame is built with the base types (id INT NOT NULL, p, v,
        note); after a type change its write would mean something else."""
        from .. import contracts
        # RL-0073: the disabled case is a registered rejection (ER-SCHEMA-006, too many
        # data columns) only when the table has EXACTLY the base columns; with extra
        # table columns Spark fails differently (CANNOT_FIND_DATA, run-s6-stateful2).
        return contracts.base_schema_violation(state, prefix=self.kind != "disabled")

    def _with_fixture(self, state):
        if self.kind == "disabled":
            return state
        table = state.table
        from ._evolution import evo
        if dict(evo(table).properties).get(ACCEPT_ANY_SCHEMA) == "true":
            return state
        return state.with_table(set_property(table, ACCEPT_ANY_SCHEMA, "true"))

    def expected_effect(self, state, args, outcome: str) -> Effect:
        state = self._with_fixture(state)
        if self.kind == "disabled":
            return negative_effect(state, outcome,
                                   "writing an extra column without schema merge has no success model")
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        if self.kind == "add":
            schema = state.table.schema
            new = SchemaField(schema.next_field_id, "extra", "string", False)
            schema = schema_with_fields(schema, schema.fields + (new,),
                                        next_id=schema.next_field_id + 1)
            rows = add_column_to_rows(state.table.rows, "extra", None)
            state = with_schema(state, schema, rows)
            # Phase 4.5 (RL-0140): the table may carry optional columns beyond the base
            # four (added by earlier steps); the DataFrame does not write them, so the
            # new row holds NULL there. Projected onto the merged schema, like "missing".
            row = {name: MERGE_ADD_ROW.get(name) for name in schema.names()}
            return Effect(append_rows(state, [row]))
        row = {name: MERGE_MISSING_ROW.get(name) for name in state.table.schema.names()}
        return Effect(append_rows(state, [row]))

    # -- execution ------------------------------------------------------------
    def _columns(self) -> list[tuple[str, str, bool]]:
        base = [("id", "int", False), ("p", "string", True), ("v", "int", True)]
        if self.kind == "missing":
            return base
        return base + [("note", "string", True), ("extra", "string", True)]

    def _row(self) -> tuple:
        if self.kind == "missing":
            return tuple(MERGE_MISSING_ROW[c] for c, _t, _n in self._columns())
        return tuple(MERGE_ADD_ROW[c] for c, _t, _n in self._columns())

    def compile(self, state, args, actor) -> list[str]:
        writer = f"df.writeTo('{_fq(state)}')"
        if self.kind != "disabled":
            writer += ".option('mergeSchema', 'true')"
        return [
            "from pyspark.sql.types import LongType",
            f"df = spark.createDataFrame([{self._row()!r}], {_py_schema(self._columns())})",
            writer + ".append()",
        ]

    def run_statements(self, ctx, statements: list[str], jars):
        from ._dataplane import run_pyspark

        return run_pyspark(ctx, statements, jars)

    def prepare_runtime(self, ctx, state, args, classpath) -> dict:
        """Produce (add/missing) or confirm absent (disabled) the table property, and
        validate it from metadata.json read through the catalog DB pointer."""
        from ...oracles import metadata_facts
        from .. import spark

        evidence: dict = {"fixture": f"{ACCEPT_ANY_SCHEMA}="
                          + ("absent" if self.kind == "disabled" else "true")}
        if self.kind != "disabled":
            sql = (f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES "
                   f"('{ACCEPT_ANY_SCHEMA}'='true')")
            run = spark.run_sql(ctx.spark_container, sql + ";", classpath)
            evidence["sql"] = [sql]
            if not run.ok:
                return {"ok": False, "evidence": evidence,
                        "reason": "fixture SQL failed: setting the schema-merge property"}
        captured = metadata_facts.capture(ctx, state.namespace, state.table_name)
        props = ((captured or {}).get("observed") or {}).get("properties")
        evidence["observed_property"] = None if props is None else props.get(ACCEPT_ANY_SCHEMA)
        want = None if self.kind == "disabled" else "true"
        if props is None or props.get(ACCEPT_ANY_SCHEMA) != want:
            return {"ok": False, "evidence": evidence,
                    "reason": f"fixture validation failed: {ACCEPT_ANY_SCHEMA} is "
                              f"{evidence['observed_property']!r}, expected {want!r} "
                              "(metadata.json)"}
        return {"ok": True, "state": self._with_fixture(state), "runtime": {},
                "evidence": evidence}

    def extra_after_facts(self, before, after, args) -> dict:
        if self.kind == "add":
            return {"schemas_added": 1, "snapshot_count_delta": 1}
        return {"snapshot_count_delta": 1}


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    RenameColumn(),
    AddColumn("SCHEMA.add_optional", None, "c_add"),
    AddColumn("SCHEMA.add_first", "first", "c_first"),
    AddColumn("SCHEMA.add_after", "after", "c_after"),
    AddMultiple(),
    AddDuplicate(),
    DropColumn(),
    DropReadd(),
    RenameConflict(),
    PromoteType("SCHEMA.promote_int", "v"),
    PromoteType("SCHEMA.promote_float", None),
    PromoteType("SCHEMA.promote_decimal", None),
    IllegalTypeChange("SCHEMA.narrow_int"),
    IllegalTypeChange("SCHEMA.change_decimal_scale"),
    RelaxRequired(),
    TightenRequired(),
    Reorder("SCHEMA.reorder_first", "first"),
    Reorder("SCHEMA.reorder_after", "after"),
    Comment(),
    SetIdentifier(),
    DropIdentifier(),
    IdentifierOptional(),
    SchemaMerge("SCHEMA.schema_merge_add", "add"),
    SchemaMerge("SCHEMA.schema_merge_missing", "missing"),
    SchemaMerge("SCHEMA.schema_merge_disabled", "disabled"),
    # D20 gap closure: nested-schema and typed-key adapters (families/_nested.py).
    *(DataPlaneAdapter(spec) for spec in NESTED_SPECS + KEY_SPECS),
)
