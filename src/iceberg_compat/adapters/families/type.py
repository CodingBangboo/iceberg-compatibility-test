"""TYPE family adapters (Phase 4 Step 4, Batch B).

A TYPE operation is a round trip: boundary values of one type are written and must
read back exactly. The inventory names a ``typed`` fixture; the state model builds
it from the base fixture with ``SCHEMA.add_optional(type=...)``, so the precondition
here is "a column of this type exists", validated against metadata.json before use
(the metadata oracle's ``before`` facts).

Oracle: the exact typed multiset of rows. Values are predicted in the form Spark
3.5.10's ``to_json`` emits them (JacksonGenerator.scala / JSONOptions.scala at
v3.5.10, cited per type below), computed here from the literal written, never read
back. Stated limits of that transport: DECIMAL travels as a JSON number (so values
are chosen to be exact in binary64 and any lost digit changes the number), TIMESTAMP
to millisecond precision, and ``-0.0`` parses equal to ``0.0`` (signed zero is not
distinguished; recorded, not hidden). The column type itself is asserted from
metadata.json.

``TYPE.case_collision`` is the one structural negative: an added column that differs
from an existing one only by case.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from ..base import Applicability, Decision, Effect, _fq
from ._dataplane import DataPlaneAdapter
from ._nested import NESTED_NULL_SPEC
from ._v3 import HELPER_SPECS_TYPE
from ._evolution import (
    EvolutionAdapter,
    append_rows,
    json_binary,
    json_timestamp_ntz,
    json_timestamp_utc,
    negative_effect,
    needs_table,
)

FAMILY = "TYPE"

_TS = (
    datetime(1970, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
    datetime(2024, 2, 29, 23, 59, 59, 999000, tzinfo=timezone.utc),
    datetime(1969, 12, 31, 23, 59, 59, 1000, tzinfo=timezone.utc),
)
_NTZ = tuple(t.replace(tzinfo=None) for t in _TS)

#: operation -> (iceberg type, [(SQL literal, predicted to_json value)]).
#: Each value list is a boundary set for the type; see the module docstring.
CASES: dict[str, tuple[str, list[tuple[str, object]]]] = {
    # DecimalType -> gen.writeNumber(java BigDecimal): plain digits for these scales.
    "TYPE.decimal": ("decimal(9,2)", [
        ("CAST('9999999.99' AS DECIMAL(9,2))", 9999999.99),
        ("CAST('-9999999.99' AS DECIMAL(9,2))", -9999999.99),
        ("CAST('0.01' AS DECIMAL(9,2))", 0.01),
        ("CAST('-0.01' AS DECIMAL(9,2))", -0.01),
    ]),
    # FloatType -> gen.writeNumber(float); Jackson's default QUOTE_NON_NUMERIC_NUMBERS
    # writes NaN/Infinity as strings.
    "TYPE.float_special": ("float", [
        ("CAST('NaN' AS FLOAT)", "NaN"),
        ("CAST('Infinity' AS FLOAT)", "Infinity"),
        ("CAST('-Infinity' AS FLOAT)", "-Infinity"),
        ("CAST('-0.0' AS FLOAT)", -0.0),
        ("CAST('3.4028235E38' AS FLOAT)", 3.4028235e38),
    ]),
    # BinaryType -> gen.writeBinary: Base64.
    "TYPE.binary": ("binary", [
        ("X''", json_binary(b"")),
        ("X'00'", json_binary(b"\x00")),
        ("X'00FF7F80'", json_binary(b"\x00\xff\x7f\x80")),
    ]),
    # TimestampType -> timestampFormatter ("yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]") in the
    # session zone; literals carry an explicit UTC offset.
    "TYPE.utc_timestamp": ("timestamptz", [
        (f"TIMESTAMP '{t.strftime('%Y-%m-%d %H:%M:%S.%f')}+00:00'", json_timestamp_utc(t))
        for t in _TS
    ]),
    # TimestampNTZType -> "yyyy-MM-dd'T'HH:mm:ss[.SSS]"; wall time, no zone.
    "TYPE.local_timestamp": ("timestamp", [
        (f"TIMESTAMP_NTZ '{t.strftime('%Y-%m-%d %H:%M:%S.%f')}'", json_timestamp_ntz(t))
        for t in _NTZ
    ]),
}


class TypedRoundtrip(EvolutionAdapter):
    """Write the boundary set of one type into a column of that type; read it back."""

    tags = ("type_roundtrip", "data_evolution")
    claim_reason = "Spark type maps to an Iceberg primitive (Spark type mapping docs)"
    claim_evidence = "https://iceberg.apache.org/docs/latest/spark-getting-started/#spark-type-to-iceberg-type"

    def __init__(self, operation_id: str):
        self.operation_id = operation_id
        self.iceberg_type, self.values = CASES[operation_id]

    def _column(self, state) -> str | None:
        for f in state.table.schema.fields:
            if f.type == self.iceberg_type:
                return f.name
        return None

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        column = self._column(state) if state.table.exists else None
        return [{"column": column}] if column else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        field = state.table.schema.by_name(args.get("column", ""))
        if not field or field.type != self.iceberg_type:
            return Decision(Applicability.NOT_APPLICABLE,
                            f"needs a {self.iceberg_type} column (fixture 'typed')")
        if not state.table.schema.by_name("id"):
            return Decision(Applicability.NOT_APPLICABLE, "needs the id column to key rows")
        return Decision(Applicability.APPLICABLE)

    def _rows(self, state, args) -> list[tuple[dict, dict]]:
        """(SQL literal row, predicted row) per boundary value."""
        start = 1000 + len(state.table.rows)
        out = []
        for offset, (literal, predicted) in enumerate(self.values):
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
        return Effect(append_rows(state, [m for _s, m in self._rows(state, args)]))

    def compile(self, state, args, actor) -> list[str]:
        names = state.table.schema.names()
        values = ", ".join(
            "(" + ", ".join(sql[n] for n in names) + ")" for sql, _m in self._rows(state, args))
        return [f"INSERT INTO {_fq(state)} ({', '.join(names)}) VALUES {values}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"snapshot_count_delta": 1}


class CaseCollision(EvolutionAdapter):
    """``TYPE.case_collision``: add ``P`` next to ``p``. Spark's default resolver is
    case-insensitive (spark.sql.caseSensitive=false), so the add is a duplicate and
    must be refused explicitly rather than produce an ambiguous schema. Safe negative."""

    operation_id = "TYPE.case_collision"
    tags = ("schema_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.exists and state.table.schema.by_name("p") and \
                not state.table.schema.by_name("P"):
            return [{"name": "P", "collides_with": "p"}]
        return []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        name, other = args.get("name", ""), args.get("collides_with", "")
        if not state.table.schema.by_name(other) or name == other or \
                name.lower() != other.lower() or state.table.schema.by_name(name):
            return Decision(Applicability.NOT_APPLICABLE, "needs a name differing only by case")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        f"{name!r} collides with {other!r} under the case-insensitive "
                        "resolver: explicit rejection, schema unchanged")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "an ambiguous column has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} ADD COLUMN {args['name']} STRING"]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    TypedRoundtrip("TYPE.decimal"),
    TypedRoundtrip("TYPE.float_special"),
    TypedRoundtrip("TYPE.binary"),
    TypedRoundtrip("TYPE.utc_timestamp"),
    TypedRoundtrip("TYPE.local_timestamp"),
    CaseCollision(),
    # D20 gap closure (families/_nested.py).
    DataPlaneAdapter(NESTED_NULL_SPEC),
    *(DataPlaneAdapter(spec) for spec in HELPER_SPECS_TYPE),
)
