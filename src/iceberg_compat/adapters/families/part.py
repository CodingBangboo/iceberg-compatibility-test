"""PART family adapters.

Phase 3 provided ``PART.add_identity`` (moved verbatim in Step 3). Phase 4 Step 4
Batch B covers the whole family. Oracles, all independent of the client under test:

* **spec ids and field ids** from metadata.json (via the JDBC catalog row): the new
  spec, the retained historical specs, partition field ids from 1000, Iceberg's reuse
  of an identical spec id (TableMetadata.Builder.reuseOrCreateNewSpecId) and V2+
  field-id recycling (BaseUpdatePartitionSpec.recycleOrCreatePartitionField), and V1's
  ``void`` replacement of a dropped field (BaseUpdatePartitionSpec.apply, 1.10.1-1.12.0);
* **partition values** of written rows, computed here from the Iceberg spec's
  transform definitions (Murmur3 x86-32 for bucket, floor-truncation for negative
  ints, UTC year/month/day/hour) and compared with the partition directories of the
  data files the step added, from an object listing (PartitionSpec.partitionToPath);
* **exact rows**, and for multi-spec reads a predicate split whose two halves must
  reunite to exactly the model with no row lost or duplicated.

The ``partitioned`` fixture is the base fixture after an ADD PARTITION FIELD;
``evolved_partition`` is that plus an append under the new spec. Both are reached
through these adapters and validated against metadata.json before use.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Iterable

from ...planner.state import PartitionModel, SchemaModel, TableState, TypedMultiset
from ..base import Applicability, Decision, Effect, _fq, _literal
from ._evolution import (
    EvoTableState,
    EvolutionAdapter,
    all_specs,
    append_rows,
    current_spec,
    evo,
    field_id,
    json_binary,
    json_timestamp_ntz,
    json_timestamp_utc,
    needs_table,
    negative_effect,
    new_partition_field,
    partition_path,
    set_spec,
)

FAMILY = "PART"


def _transform_sql(transform: str, column: str) -> str:
    if transform == "identity":
        return column
    if transform.startswith("bucket["):
        return f"bucket({transform[7:-1]}, {column})"
    if transform.startswith("truncate["):
        return f"truncate({transform[9:-1]}, {column})"
    return f"{transform}s({column})"  # year -> years(ts) ...


def _default_create_name(column: str, transform: str) -> str:
    """PartitionSpec.Builder defaults, used by CREATE TABLE ... PARTITIONED BY
    (Spark3Util.toPartitionSpec): identity=column, bucket/truncate = column_bucket /
    column_trunc, time = column_year ... (PartitionSpec.java 1.10.1-1.12.0)."""
    if transform == "identity":
        return column
    if transform.startswith("bucket["):
        return f"{column}_bucket"
    if transform.startswith("truncate["):
        return f"{column}_trunc"
    return f"{column}_{transform}"


def _default_add_name(column: str, transform: str) -> str:
    """BaseUpdatePartitionSpec.PartitionNameGenerator, used by ADD PARTITION FIELD:
    bucket -> column_bucket_N, truncate -> column_trunc_W (lines 523-561 at every
    stable tag). Note the difference from `_default_create_name`."""
    if transform == "identity":
        return column
    if transform.startswith("bucket["):
        return f"{column}_bucket_{transform[7:-1]}"
    if transform.startswith("truncate["):
        return f"{column}_trunc_{transform[9:-1]}"
    return f"{column}_{transform}"


# ---------------------------------------------------------------------------
# CREATE TABLE ... PARTITIONED BY
# ---------------------------------------------------------------------------

#: Boundary rows for the create operations: the transform's interesting edges
#: (epoch and pre-epoch instants, hour/day/month/year rollovers, negative ints for
#: truncate, several bucket values). ``ts`` is a TIMESTAMP (Iceberg timestamptz).
_CREATE_ROWS = (
    {"id": 1, "p": "a", "v": -1, "note": "x",
     "ts": datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc)},
    {"id": 2, "p": "ab", "v": 0, "note": None,
     "ts": datetime(1970, 1, 1, 0, 0, 0, tzinfo=timezone.utc)},
    {"id": 3, "p": "abc", "v": 9, "note": "z",
     "ts": datetime(2024, 2, 29, 23, 0, 0, tzinfo=timezone.utc)},
    {"id": 34, "p": "iceberg", "v": -10, "note": "w",
     "ts": datetime(2024, 12, 31, 23, 59, 59, tzinfo=timezone.utc)},
)

#: operation -> (source column, transform)
CREATE_CASES = {
    "PART.create_identity": ("p", "identity"),
    "PART.create_year": ("ts", "year"),
    "PART.create_month": ("ts", "month"),
    "PART.create_day": ("ts", "day"),
    "PART.create_hour": ("ts", "hour"),
    "PART.create_bucket": ("id", "bucket[4]"),
    "PART.create_truncate": ("v", "truncate[10]"),
}


def _create_schema() -> SchemaModel:
    return (SchemaModel().add("id", "int", required=True).add("p", "string")
            .add("v", "int").add("note", "string").add("ts", "timestamptz"))


def _create_sql_value(column: str, value) -> str:
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}+00:00'"
    return _literal(value)


#: D20 parameter map: the meaningful source types of each create transform. The Iceberg
#: spec's partition-transform table gives each transform's source types and defines
#: the result per type (Appendix B hashes each type differently; truncate is defined
#: separately for integers, decimals, strings and binary; the time transforms read a
#: date, a timestamp's local fields or a timestamptz's UTC fields). One binding per
#: spec-distinct type Spark SQL can express; the first entry of each tuple is the
#: original Step 4 binding (no ``source_type`` key, candidate IDs unchanged). Excluded
#: and why: identity of timestamp/timestamptz (its human partition string is not
#: modelled here), uuid/fixed/time (Spark 3.5 has no such type).
CREATE_SOURCE_TYPES = {
    "PART.create_identity": ("int", "long", "decimal", "date"),
    "PART.create_bucket": ("long", "decimal", "date", "timestamp_ntz", "timestamptz",
                           "string", "binary"),
    "PART.create_truncate": ("long", "decimal", "string", "binary"),
    "PART.create_year": ("date", "timestamp_ntz"),
    "PART.create_month": ("date", "timestamp_ntz"),
    "PART.create_day": ("date", "timestamp_ntz"),
    "PART.create_hour": ("timestamp_ntz",),
}

#: source_type -> (Spark DDL type, Iceberg type, raw values for ids 1..4).
TYPED_SOURCES = {
    "int": ("INT", "int", (-10, 0, 9, 34)),
    "long": ("BIGINT", "long", (-1, 0, 34, 2 ** 40)),
    "decimal": ("DECIMAL(9,2)", "decimal(9,2)",
                (Decimal("-10.25"), Decimal("0.00"), Decimal("14.20"), Decimal("99.99"))),
    "date": ("DATE", "date", (date(1969, 12, 31), date(1970, 1, 1), date(2024, 2, 29),
                              date(2024, 12, 31))),
    "timestamp_ntz": ("TIMESTAMP_NTZ", "timestamp",
                      (datetime(1969, 12, 31, 23, 59, 59), datetime(1970, 1, 1, 0, 0, 0),
                       datetime(2024, 2, 29, 23, 0, 0), datetime(2024, 12, 31, 23, 59, 59))),
    "timestamptz": ("TIMESTAMP", "timestamptz", tuple(r["ts"] for r in _CREATE_ROWS)),
    "string": ("STRING", "string", ("a", "ab", "abcd", "iceberg")),
    "binary": ("BINARY", "binary", (b"\x00\x01\x02\x03", b"ice", b"", b"iceberg")),
}

#: Transform per (operation, source type) when the default width says nothing for the
#: type (truncate[10] of a short string keeps it whole: a width that truncates).
_TRANSFORM_FOR = {("PART.create_truncate", "string"): "truncate[3]",
                  ("PART.create_truncate", "binary"): "truncate[3]"}


def _typed_sql(type_name: str, value) -> str:
    if value is None:
        return "NULL"
    if type_name == "decimal":
        return f"CAST('{value}' AS DECIMAL(9,2))"
    if type_name == "date":
        return f"DATE '{value.isoformat()}'"
    if type_name == "timestamp_ntz":
        return f"TIMESTAMP_NTZ '{value.strftime('%Y-%m-%d %H:%M:%S')}'"
    if type_name == "timestamptz":
        return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}+00:00'"
    if type_name == "binary":
        return "X'" + bytes(value).hex().upper() + "'"
    if type_name == "long":
        return f"{value}L"
    return _literal(value)


def _typed_json(type_name: str, value):
    """How a fresh Spark read returns the value through to_json (the row oracle)."""
    if value is None:
        return None
    if type_name == "decimal":
        return float(value)
    if type_name == "date":
        return value.isoformat()
    if type_name == "timestamp_ntz":
        return json_timestamp_ntz(value)
    if type_name == "timestamptz":
        return json_timestamp_utc(value)
    if type_name == "binary":
        return json_binary(bytes(value))
    return value


class CreatePartitioned(EvolutionAdapter):
    """``PART.create_*``: CREATE TABLE PARTITIONED BY one transform, then write the
    transform's boundary rows. Asserts spec 0 with the expected field, the exact rows,
    and that every new data file lies under the partition value computed here.
    Fixture ``namespace``: a namespace with no table.

    D20: besides the original binding, one binding per spec-distinct source type
    (`CREATE_SOURCE_TYPES`): the transform then applies to an added column ``src``."""

    tags = ("partition_evolution",)
    claim_reason = "partitioned CREATE TABLE is documented Spark DDL"

    def __init__(self, operation_id: str):
        self.operation_id = operation_id
        self.source, self.transform = CREATE_CASES[operation_id]

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        # One search binding (V2); explicit bindings cover V1 and V3.
        if state.table.exists or not state.table.namespace_exists:
            return []
        return [{"format_version": 2}]

    def extra_atomic_bindings(self, state) -> list[dict]:
        """D20 parameter map: the typed-source bindings (the atomic suite adds the
        cell's ``format_version``)."""
        if state.table.exists or not state.table.namespace_exists:
            return []
        return [{"source_type": t} for t in CREATE_SOURCE_TYPES.get(self.operation_id, ())]

    # -- the binding's shape ---------------------------------------------------------
    def _case(self, args: dict) -> tuple[str, str, str | None]:
        """(source column, transform, source_type or None for the original binding)."""
        typed = args.get("source_type")
        if typed is None:
            return self.source, self.transform, None
        transform = _TRANSFORM_FOR.get((self.operation_id, typed), self.transform)
        return "src", transform, typed

    def _rows_raw(self, args: dict) -> list[dict]:
        _source, _transform, typed = self._case(args)
        if typed is None:
            return [dict(r) for r in _CREATE_ROWS]
        values = TYPED_SOURCES[typed][2]
        return [dict(r, src=v) for r, v in zip(_CREATE_ROWS, values)]

    def _schema(self, args: dict) -> SchemaModel:
        schema = _create_schema()
        typed = args.get("source_type")
        if typed is not None:
            schema = schema.add("src", TYPED_SOURCES[typed][1])
        return schema

    def structural_precondition(self, state, args) -> Decision:
        if state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table already exists")
        if not state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace does not exist")
        # D20: no format restriction here. V4 is a reporting lane (atomic_suite
        # LANE_EXPERIMENTAL_V4), not an applicability rule; outside
        # `evidenced_formats` the adapter has no claim and the V4 cell is a specified
        # test blocked on capability evidence, never NOT_APPLICABLE.
        if int(args.get("format_version", 0)) < 1:
            return Decision(Applicability.NOT_APPLICABLE, "no table format bound")
        typed = args.get("source_type")
        if typed is not None and typed not in CREATE_SOURCE_TYPES.get(self.operation_id, ()):
            return Decision(Applicability.NOT_APPLICABLE,
                            f"{typed} is not a source type of this transform in the "
                            "parameter map")
        return Decision(Applicability.APPLICABLE)

    def _model_rows(self, args: dict | None = None) -> list[dict]:
        args = args or {}
        typed = args.get("source_type")
        out = []
        for r in self._rows_raw(args):
            m = dict(r, ts=json_timestamp_utc(r["ts"]))
            if typed is not None:
                m["src"] = _typed_json(typed, r["src"])
            out.append(m)
        return out

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        fmt = int(args["format_version"])
        source, transform, _typed = self._case(args)
        schema = self._schema(args)
        source_id = schema.by_name(source).field_id
        name = _default_create_name(source, transform)
        pfield = (name, transform, source_id, 1000)
        table = EvoTableState(
            exists=True, namespace_exists=True,
            logical_table_id=f"{state.namespace}.{state.table_name}",
            format_version=fmt, schema=schema, rows=TypedMultiset(),
            partition_spec=PartitionModel(fields=((source, transform),), spec_id=0),
            specs=((0, (pfield,)),), default_spec_id=0, last_partition_id=1000,
            spec_marker=0,
        )
        created = replace(state.with_table(table), initial_format=fmt)
        return Effect(append_rows(created, self._model_rows(args)))

    def compile(self, state, args, actor) -> list[str]:
        fmt = int(args["format_version"])
        fq = _fq(state)
        source, transform, typed = self._case(args)
        names = ["id", "p", "v", "note", "ts"]
        ddl = "id INT NOT NULL, p STRING, v INT, note STRING, ts TIMESTAMP"
        if typed is not None:
            names.append("src")
            ddl += f", src {TYPED_SOURCES[typed][0]}"
        rows = self._rows_raw(args)

        def value_sql(c, r):
            if c == "src":
                return _typed_sql(typed, r[c])
            return _create_sql_value(c, r[c])
        values = ", ".join("(" + ", ".join(value_sql(c, r) for c in names) + ")" for r in rows)
        return [
            f"CREATE TABLE {fq} ({ddl}) "
            f"USING iceberg PARTITIONED BY ({_transform_sql(transform, source)}) "
            f"TBLPROPERTIES ('format-version'='{fmt}')",
            f"INSERT INTO {fq} VALUES {values}",
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        source, transform, _typed = self._case(args)
        name = _default_create_name(source, transform)
        expected_dirs = sorted({
            "/data/" + partition_path(name, transform, r[source]) + "/"
            for r in self._rows_raw(args)})
        return {"new_data_files_under": expected_dirs,
                "new_data_file_count_min": len(expected_dirs)}


class InvalidTransform(EvolutionAdapter):
    """``PART.invalid_transform``: ``years(p)`` on a STRING. Must reject with no
    partial table (the catalog row stays absent). Safe negative."""

    operation_id = "PART.invalid_transform"
    tags = ("partition_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.exists or not state.table.namespace_exists:
            return []
        return [{"transform": "year", "source": "p", "format_version": 2}]

    def structural_precondition(self, state, args) -> Decision:
        if state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table already exists")
        if not state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace does not exist")
        if args.get("transform") != "year" or args.get("source") != "p":
            return Decision(Applicability.NOT_APPLICABLE, "only the registered variant")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        "year transform on a string source: reject, no table created")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "an invalid transform has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"CREATE TABLE {_fq(state)} (id INT NOT NULL, p STRING, v INT, note STRING) "
            f"USING iceberg PARTITIONED BY (years(p)) "
            f"TBLPROPERTIES ('format-version'='{int(args.get('format_version', 2))}')"
        ]


# ---------------------------------------------------------------------------
# ALTER TABLE ... ADD / DROP / REPLACE PARTITION FIELD
# ---------------------------------------------------------------------------

def _spec_has(table, source_id: int, transform: str) -> bool:
    return any(s == source_id and t == transform for _n, t, s, _f in current_spec(table))


class AddPartitionField(EvolutionAdapter):
    """Gate 7: partition evolution. Old and new specs must stay readable.

    Batch B generalises the Phase 3 adapter (``source`` + ``transform``, optional
    ``name``) and adds the spec-id oracle. ``PART.add_bucket`` and ``PART.add_named``
    are the same DDL with a bucket transform / an explicit ``AS name``.
    """

    operation_id = "PART.add_identity"
    minimum_format = 1
    tags = ("partition_evolution",)
    claim_reason = "partition evolution is documented Spark DDL"

    def __init__(self, operation_id: str = "PART.add_identity",
                 domain: dict | None = None):
        self.operation_id = operation_id
        self.domain = domain or {"source": "p", "transform": "identity"}

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [dict(self.domain)]

    def extra_atomic_bindings(self, state) -> list[dict]:
        """D20 parameter map: PART.add_bucket on a string source as well as an int
        one (spec Appendix B hashes the two types differently)."""
        if self.operation_id != "PART.add_bucket":
            return []
        return [{"source": "p", "transform": "bucket[4]"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if args.get("source") not in state.table.schema.names():
            return Decision(Applicability.NOT_APPLICABLE, "partition source column absent")
        if self.operation_id == "PART.add_named" and not args.get("name"):
            return Decision(Applicability.NOT_APPLICABLE, "add_named needs an explicit name")
        if not _partition_tracked(state):
            return Decision(Applicability.UNKNOWN, "partition spec not modelled by this family")
        sid = field_id(state.table, args["source"])
        if _spec_has(state.table, sid, args.get("transform", "identity")):
            return Decision(Applicability.NOT_APPLICABLE, "already partitioned by that source")
        if any(src == args.get("source") and t == args.get("transform", "identity")
               for src, t in state.table.partition_spec.fields):
            return Decision(Applicability.NOT_APPLICABLE, "already partitioned by that source")
        name = args.get("name") or _default_add_name(args["source"], args.get("transform", "identity"))
        if any(n == name for n, *_ in current_spec(state.table)):
            return Decision(Applicability.NOT_APPLICABLE, f"partition field {name!r} exists")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        transform = args.get("transform", "identity")
        sid = field_id(state.table, args["source"])
        name = args.get("name") or _default_add_name(args["source"], transform)
        fmt = state.table.format_version
        new = new_partition_field(state.table, name, transform, sid, fmt)
        # RL-0099: a void (V1-dropped) field whose name the new field takes is renamed
        # to name_<fieldId> (BaseUpdatePartitionSpec.addField, lines 223-233).
        kept = tuple((f"{n}_{f}" if t == "void" and n == name else n, t, s, f)
                     for n, t, s, f in current_spec(state.table))
        table = set_spec(state.table, kept + (new,), fmt)
        # Rows are unchanged: a partition transform is not a visible column.
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        clause = _transform_sql(args.get("transform", "identity"), args["source"])
        if args.get("name"):
            clause += f" AS {args['name']}"
        return [f"ALTER TABLE {_fq(state)} ADD PARTITION FIELD {clause}"]

    def extra_after_facts(self, before, after, args) -> dict:
        # Every earlier spec is retained, unchanged.
        return {"spec_fields_by_id": {
            str(sid): [{"name": n, "transform": t, "source-id": s, "field-id": f}
                       for n, t, s, f in spec]
            for sid, spec in all_specs(before.table).items()}}

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows_unchanged": before.table.rows.as_dicts(),
            "historical_spec_ids_retained": list(after.table.partition_spec.historical_spec_ids)
            if after else None,
            "note": "files under the old spec must remain readable",
        }


def _partition_tracked(state) -> bool:
    from ._evolution import partition_tracked
    return partition_tracked(state.table)


def _drop_field(table, name: str, fmt: int | None) -> tuple:
    """BaseUpdatePartitionSpec.apply: V2+ removes the field; V1 keeps it with the
    ``void`` transform (same name, same field id)."""
    out = []
    for n, t, s, f in current_spec(table):
        if n != name:
            out.append((n, t, s, f))
        elif (fmt or 1) < 2:
            out.append((n, "void", s, f))
    return tuple(out)


class DropPartitionField(EvolutionAdapter):
    """``PART.drop``: the current spec changes; old files remain readable."""

    operation_id = "PART.drop"
    tags = ("partition_evolution",)

    def _live(self, state):
        return [n for n, t, _s, _f in current_spec(state.table) if t != "void"]

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or not _partition_tracked(state):
            return []
        live = self._live(state)
        return [{"name": live[0]}] if live else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not _partition_tracked(state):
            return Decision(Applicability.UNKNOWN, "partition spec not modelled by this family")
        if args.get("name") not in self._live(state):
            return Decision(Applicability.NOT_APPLICABLE,
                            "fixture 'partitioned': no such live partition field")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        fmt = state.table.format_version
        table = set_spec(state.table, _drop_field(state.table, args["name"], fmt), fmt)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} DROP PARTITION FIELD {args['name']}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return AddPartitionField.extra_after_facts(self, before, after, args)


class ReplacePartitionField(EvolutionAdapter):
    """``PART.replace``: REPLACE PARTITION FIELD old WITH new transform. Both specs are
    retained; new files use the replacement."""

    operation_id = "PART.replace"
    tags = ("partition_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or not _partition_tracked(state):
            return []
        for n, t, s, _f in current_spec(state.table):
            source = next((f.name for f in state.table.schema.fields if f.field_id == s), None)
            if t == "identity" and source:
                typ = state.table.schema.by_name(source).type
                if typ in ("string", "int", "long"):
                    return [{"name": n, "source": source, "transform": "truncate[1]"
                             if typ == "string" else "truncate[10]"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not _partition_tracked(state):
            return Decision(Applicability.UNKNOWN, "partition spec not modelled by this family")
        if not any(n == args.get("name") and t != "void" for n, t, *_ in current_spec(state.table)):
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'partitioned': no such field")
        sid = field_id(state.table, args.get("source", ""))
        if sid is None or _spec_has(state.table, sid, args.get("transform", "")):
            return Decision(Applicability.NOT_APPLICABLE, "replacement source/transform invalid")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        fmt = state.table.format_version
        sid = field_id(state.table, args["source"])
        kept = _drop_field(state.table, args["name"], fmt)
        name = _default_add_name(args["source"], args["transform"])
        # A void field is renamed to name_<fieldId> ONLY when the added field takes its
        # name (BaseUpdatePartitionSpec.addField, lines 223-233, identical 1.10.2-1.12.0).
        # Step 9 (RL-0099): the model renamed the voided field at V1 unconditionally;
        # MEASURED on 1.10.1 and 1.12.0, REPLACE ... WITH truncate(1, p) keeps 'p'.
        kept = tuple((f"{n}_{f}" if t == "void" and n == name else n, t, s, f)
                     for n, t, s, f in kept)
        new = new_partition_field(state.table, name, args["transform"], sid, fmt)
        table = set_spec(state.table, kept + (new,), fmt)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} REPLACE PARTITION FIELD {args['name']} WITH "
                f"{_transform_sql(args['transform'], args['source'])}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return AddPartitionField.extra_after_facts(self, before, after, args)


class RenamePartitionSource(EvolutionAdapter):
    """``PART.rename_source``: rename a partition source column. The transform keeps
    referencing the same source id and the spec is not changed at all (SchemaUpdate
    never touches partition specs), so spec id and field name are unchanged."""

    operation_id = "PART.rename_source"
    tags = ("partition_evolution", "schema_evolution")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not state.table.exists or not _partition_tracked(state):
            return []
        for _n, t, s, _f in current_spec(state.table):
            source = next((f.name for f in state.table.schema.fields if f.field_id == s), None)
            if t != "void" and source and not state.table.schema.by_name(f"{source}_src"):
                return [{"from": source, "to": f"{source}_src"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not _partition_tracked(state):
            return Decision(Applicability.UNKNOWN, "partition spec not modelled by this family")
        sid = field_id(state.table, args.get("from", ""))
        if sid is None or not any(s == sid and t != "void" for _n, t, s, _f in current_spec(state.table)):
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'partitioned': not a source")
        if state.table.schema.by_name(args.get("to", "")):
            return Decision(Applicability.NOT_APPLICABLE, "target name exists")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        from .schema import RenameColumn
        return RenameColumn().expected_effect(state, args, outcome)

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} RENAME COLUMN {args['from']} TO {args['to']}"]

    def extra_after_facts(self, before, after, args) -> dict:
        facts = AddPartitionField.extra_after_facts(self, before, after, args)
        facts["schemas_added"] = 1
        return facts


# ---------------------------------------------------------------------------
# Reads and writes across specs (fixture evolved_partition)
# ---------------------------------------------------------------------------

def _evolved(state) -> bool:
    if not state.table.exists or not _partition_tracked(state):
        return False
    return len(all_specs(state.table)) >= 2


def _written_under_current(state) -> bool:
    table = evo(state.table)
    return table.spec_marker is not None and len(table.snapshot_history) > table.spec_marker


class MultiSpecWrite(EvolutionAdapter):
    """``PART.multi_spec_write``: append after evolution. The new files must use the
    current spec (their directories carry its partition values); prior files and
    rows are retained."""

    operation_id = "PART.multi_spec_write"
    tags = ("partition_evolution", "data_evolution")
    claim_reason = "append to an evolved table is documented (partition evolution)"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"start_id": 100 + len(state.table.rows)}] if _evolved(state) else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not _evolved(state):
            return Decision(Applicability.NOT_APPLICABLE,
                            "fixture 'evolved_partition': needs two partition specs")
        return Decision(Applicability.APPLICABLE)

    def _rows(self, state, args) -> list[dict]:
        start = int(args["start_id"])
        out = []
        for offset, (p, v) in enumerate((("a", 7), ("b", 8))):
            row = {"id": start + offset, "p": p, "v": v, "note": f"m{start + offset}"}
            out.append({n: row.get(n) for n in state.table.schema.names()})
        return out

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(append_rows(state, self._rows(state, args)))

    def compile(self, state, args, actor) -> list[str]:
        names = state.table.schema.names()
        values = ", ".join("(" + ", ".join(_literal(r[n]) for n in names) + ")"
                           for r in self._rows(state, args))
        return [f"INSERT INTO {_fq(state)} ({', '.join(names)}) VALUES {values}"]

    def extra_after_facts(self, before, after, args) -> dict:
        # Every field of the current spec is in the path, a V1 ``void`` one as
        # ``name=null`` (PartitionSpec.partitionToPath).
        spec = [(n, t, s) for n, t, s, _f in current_spec(before.table)]
        facts: dict = {"snapshot_count_delta": 1}
        if not spec:
            return facts
        dirs = set()
        for row in self._rows(before, args):
            parts = []
            for n, t, s in spec:
                source = next(f.name for f in before.table.schema.fields if f.field_id == s)
                parts.append(partition_path(n, t, None if t == "void" else row.get(source)))
            dirs.add("/data/" + "/".join(parts) + "/")
        facts["new_data_files_under"] = sorted(dirs)
        return facts


class MultiSpecRead(EvolutionAdapter):
    """``PART.multi_spec_read``: predicate reads across specs. The rows matching a
    predicate on the partition source and the rows not matching it (null-safe) must
    together be exactly the model: no row lost or duplicated by pruning."""

    operation_id = "PART.multi_spec_read"
    tags = ("partition_evolution",)
    claim_reason = "reads across partition specs are documented (partition evolution)"

    def _source(self, state) -> str | None:
        for _n, t, s, _f in current_spec(state.table):
            name = next((f.name for f in state.table.schema.fields if f.field_id == s), None)
            if name and t != "void":
                return name
        return None

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if _evolved(state) and _written_under_current(state) and self._source(state):
            return [{"column": self._source(state), "value": "b"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if not _evolved(state) or not _written_under_current(state):
            return Decision(Applicability.NOT_APPLICABLE,
                            "fixture 'evolved_partition': needs files under two specs")
        if not state.table.schema.by_name(args.get("column", "")):
            return Decision(Applicability.NOT_APPLICABLE, "no such column")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..spark import json_row

        cols = json_row(*state.table.schema.names())
        fq, col, value = _fq(state), args["column"], _literal(args["value"])
        return [f"SELECT {cols} FROM {fq} WHERE {col} <=> {value} UNION ALL "
                f"SELECT {cols} FROM {fq} WHERE NOT ({col} <=> {value})"]

    def metadata_expectation(self, before, after, args) -> dict:
        # A read must not change metadata at all: same facts before and after.
        facts = super().metadata_expectation(before, after, args)
        facts["after"]["snapshot_count_delta"] = 0
        return facts


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    AddPartitionField(),
    AddPartitionField("PART.add_bucket", {"source": "id", "transform": "bucket[4]"}),
    AddPartitionField("PART.add_named", {"source": "p", "transform": "truncate[1]",
                                         "name": "p_initial"}),
    DropPartitionField(),
    ReplacePartitionField(),
    RenamePartitionSource(),
    MultiSpecWrite(),
    MultiSpecRead(),
    InvalidTransform(),
    *(CreatePartitioned(op) for op in sorted(CREATE_CASES)),
)
