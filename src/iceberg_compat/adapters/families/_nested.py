"""Nested-schema and typed-key atomic adapters (D20 Step 5 gap closure).

These close the Step 4 dispositions "fixture 'nested' has no recipe" (six operations)
and "needs two REQUIRED primitive columns" / "needs a REQUIRED float column" (two
identifier operations). Both blockers were in the harness, not in Iceberg: the row
oracle now compares nested values (RL-B-007), and an auxiliary table can carry the
exact columns the inventory fixture describes.

Fixtures (spec/phase1/fixtures.json):

* ``nested``: "base plus struct s(a INT,b STRING), array<struct<a INT,b STRING>>,
  map<string,struct<a INT,b STRING>>; include null, empty and populated values". The
  auxiliary table ``ba_nested_full`` has exactly those three columns (``s``, ``la``,
  ``ms``) and rows with populated, empty and null values of each. (The older Batch A
  ``ba_nested`` uses ``array<int>`` / ``map<string,int>``; it serves READ/UPDATE and is
  left unchanged.)
* ``typed``: "... required second id field for composite identifier". The auxiliary
  table ``ba_keys`` has two REQUIRED primitive key columns and a REQUIRED double.

Oracles, all independent of the client under test:

* rows: a fresh client process reads the table back and compares nested values
  exactly (null struct vs struct of nulls, null vs empty array/map, null element);
* schema: field ids from metadata.json in object storage, before (captured by the
  fixture) and after: unchanged ids for every untouched field, the renamed field's id
  kept, the dropped field absent, a new field given ``last-column-id + 1``;
* identifier fields: ``identifier-field-ids`` of the current schema;
* rejection: the auxiliary table's catalog pointer is unchanged.
"""

from __future__ import annotations

from ._dataplane import (
    Fixture,
    FixtureRun,
    Observed,
    OpContext,
    OpSpec,
    _literal,
    fx_aux_table,
    fresh_reads,
)

DOC_DDL = "https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--add-column"
DOC_IDS = "https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--set-identifier-fields"

# ---------------------------------------------------------------------------- nested

AUX_NESTED_FULL = "ba_nested_full"
_S = "STRUCT<a: INT, b: STRING>"
NESTED_FULL_DDL = f"id INT, s {_S}, la ARRAY<{_S}>, ms MAP<STRING, {_S}>"
NESTED_COLS = ("id", "s", "la", "ms")

#: Populated (1), struct-with-null-field + empty array + empty map (2), all null (3).
NESTED_FULL_ROWS = (
    {"id": 1, "s": {"a": 1, "b": "x"},
     "la": [{"a": 10, "b": "p"}, {"a": 11, "b": None}],
     "ms": {"k1": {"a": 100, "b": "m"}}},
    {"id": 2, "s": {"a": 2, "b": None}, "la": [], "ms": {}},
    {"id": 3, "s": None, "la": None, "ms": None},
)


def _struct_sql(value) -> str:
    if value is None:
        return f"CAST(NULL AS {_S})"
    return f"named_struct('a', {_literal(value['a'])}, 'b', {_literal(value['b'])})"


def _array_sql(values) -> str:
    if values is None:
        return f"CAST(NULL AS ARRAY<{_S}>)"
    if not values:
        return f"CAST(array() AS ARRAY<{_S}>)"
    return "array(" + ", ".join(_struct_sql(v) for v in values) + ")"


def _map_sql(values) -> str:
    if values is None:
        return f"CAST(NULL AS MAP<STRING, {_S}>)"
    if not values:
        return f"CAST(map() AS MAP<STRING, {_S}>)"
    return "map(" + ", ".join(f"{_literal(k)}, {_struct_sql(v)}"
                              for k, v in sorted(values.items())) + ")"


def nested_full_values_sql(rows) -> str:
    return ", ".join(f"({r['id']}, {_struct_sql(r['s'])}, {_array_sql(r['la'])}, "
                     f"{_map_sql(r['ms'])})" for r in rows)


def fx_nested_full(fr: FixtureRun) -> bool:
    return fx_aux_table(fr, AUX_NESTED_FULL, NESTED_FULL_DDL,
                        nested_full_values_sql(NESTED_FULL_ROWS), len(NESTED_FULL_ROWS))


NESTED_FULL = Fixture("nested_full", fx_nested_full)


def flat_schema(meta: dict) -> dict[str, dict]:
    """Every field of the current schema by dotted path (list ``element``, map
    ``key``/``value``), with its id, type and required flag."""
    schemas = meta.get("schemas") or []
    wanted = meta.get("current-schema-id")
    schema = next((s for s in schemas if s.get("schema-id") == wanted), {})
    out: dict[str, dict] = {}

    def visit_type(path: str, t) -> None:
        if not isinstance(t, dict):
            return
        kind = t.get("type")
        if kind == "struct":
            for f in t.get("fields") or []:
                visit_field(f"{path}.{f['name']}" if path else f["name"], f)
        elif kind == "list":
            sub = f"{path}.element"
            out[sub] = {"id": t.get("element-id"), "type": _type_name(t.get("element")),
                        "required": bool(t.get("element-required"))}
            visit_type(sub, t.get("element"))
        elif kind == "map":
            for part in ("key", "value"):
                sub = f"{path}.{part}"
                out[sub] = {"id": t.get(f"{part}-id"), "type": _type_name(t.get(part)),
                            "required": True if part == "key"
                            else bool(t.get("value-required"))}
                visit_type(sub, t.get(part))

    def visit_field(path: str, f: dict) -> None:
        out[path] = {"id": f.get("id"), "type": _type_name(f.get("type")),
                     "required": bool(f.get("required"))}
        visit_type(path, f.get("type"))

    visit_type("", {"type": "struct", "fields": schema.get("fields") or []})
    return out


def _type_name(t) -> str:
    return t if isinstance(t, str) else str((t or {}).get("type"))


def _aux_meta_before(op: OpContext, name: str) -> dict:
    return (((op.fixture.get("captured") or {}).get(f"aux:{name}") or {})
            .get("metadata") or {})


def schema_change(*, added: dict[str, tuple[str, bool]] = (),
                  removed: tuple[str, ...] = (), renamed: dict[str, str] = ()):
    """Field-id oracle over the auxiliary nested table (metadata.json, before/after)."""
    added = dict(added or {})
    renamed = dict(renamed or {})

    def oracle(op: OpContext, obs: Observed) -> None:
        before_meta = _aux_meta_before(op, AUX_NESTED_FULL)
        after_meta = op.probe.metadata(op.after.namespace, AUX_NESTED_FULL) or {}
        before, after = flat_schema(before_meta), flat_schema(after_meta)
        gone = set(removed) | {p for old in renamed
                               for p in before if p == old or p.startswith(old + ".")}
        kept = {p: v["id"] for p, v in before.items() if p not in gone}
        obs.add("untouched field ids unchanged (metadata.json before/after)", kept,
                {p: (after.get(p) or {}).get("id") for p in kept})
        for path in removed:
            obs.add(f"{path} removed", None, after.get(path))
        for old, new in renamed.items():
            obs.add(f"{old} renamed to {new} keeping its id",
                    {"id": (before.get(old) or {}).get("id"), "old_present": False},
                    {"id": (after.get(new) or {}).get("id"), "old_present": old in after})
        last = before_meta.get("last-column-id")
        for i, (path, (type_, required)) in enumerate(sorted(added.items()), start=1):
            obs.add(f"{path} added as a new optional field with id last-column-id+{i}",
                    {"id": None if last is None else last + i, "type": type_,
                     "required": required},
                    {k: (after.get(path) or {}).get(k) for k in ("id", "type", "required")})
    return oracle


def nested_rows(transform):
    def oracle(op: OpContext, obs: Observed) -> None:
        want = [transform(_copy(r)) for r in NESTED_FULL_ROWS]
        fresh_reads(op, obs, [("nested", f"{op.after.namespace}.{AUX_NESTED_FULL}",
                               NESTED_COLS, want)])
    return oracle


def _copy(value):
    if isinstance(value, dict):
        return {k: _copy(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy(v) for v in value]
    return value


def _struct_add_c(s):
    return None if s is None else dict(s, c=None)


def _add_nested(r):
    return dict(r, s=_struct_add_c(r["s"]))


def _add_element_field(r):
    return dict(r, la=None if r["la"] is None else [_struct_add_c(e) for e in r["la"]])


def _add_value_field(r):
    return dict(r, ms=None if r["ms"] is None
                else {k: _struct_add_c(v) for k, v in r["ms"].items()})


def _drop_b(r):
    return dict(r, s=None if r["s"] is None else {"a": r["s"]["a"]})


def _rename_b(r):
    return dict(r, s=None if r["s"] is None else {"a": r["s"]["a"], "bb": r["s"]["b"]})


def _aux(state) -> str:
    return f"{state.namespace}.{AUX_NESTED_FULL}"


NESTED_SPECS = (
    OpSpec(
        "SCHEMA.add_nested",
        lambda s, a: [f"ALTER TABLE {_aux(s)} ADD COLUMN s.c STRING"],
        lambda s, a: s,
        (schema_change(added={"s.c": ("string", False)}), nested_rows(_add_nested)),
        fixture=NESTED_FULL, minimum_format=1, tags=("schema_evolution",),
        claim="adding an optional field to a struct is documented Spark DDL",
        evidence=DOC_DDL,
    ),
    OpSpec(
        "SCHEMA.add_array_element_field",
        lambda s, a: [f"ALTER TABLE {_aux(s)} ADD COLUMN la.element.c STRING"],
        lambda s, a: s,
        (schema_change(added={"la.element.c": ("string", False)}),
         nested_rows(_add_element_field)),
        fixture=NESTED_FULL, minimum_format=1, tags=("schema_evolution",),
        claim="adding a field to an array's element struct is documented Spark DDL "
              "('points.element.z')", evidence=DOC_DDL,
    ),
    OpSpec(
        "SCHEMA.add_map_value_field",
        lambda s, a: [f"ALTER TABLE {_aux(s)} ADD COLUMN ms.value.c STRING"],
        lambda s, a: s,
        (schema_change(added={"ms.value.c": ("string", False)}),
         nested_rows(_add_value_field)),
        fixture=NESTED_FULL, minimum_format=1, tags=("schema_evolution",),
        claim="adding a field to a map's value struct is documented Spark DDL "
              "('points.value.b')", evidence=DOC_DDL,
    ),
    OpSpec(
        "SCHEMA.drop_nested",
        lambda s, a: [f"ALTER TABLE {_aux(s)} DROP COLUMN s.b"],
        lambda s, a: s,
        (schema_change(removed=("s.b",)), nested_rows(_drop_b)),
        fixture=NESTED_FULL, minimum_format=1, tags=("schema_evolution",),
        claim="dropping a nested struct field is documented Spark DDL",
        evidence="https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--drop-column",
    ),
    OpSpec(
        "SCHEMA.rename_nested",
        lambda s, a: [f"ALTER TABLE {_aux(s)} RENAME COLUMN s.b TO bb"],
        lambda s, a: s,
        (schema_change(renamed={"s.b": "s.bb"}), nested_rows(_rename_b)),
        fixture=NESTED_FULL, minimum_format=1, tags=("schema_evolution",),
        claim="renaming a nested struct field is documented Spark DDL",
        evidence="https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--rename-column",
    ),
)

#: TYPE.nested_null writes the null/empty/missing distinctions the fixture does not
#: already hold: a struct of nulls (vs a null struct), an array holding a null element
#: (vs empty / null), and a map holding a null value (vs empty / null).
NESTED_NULL_ROWS = (
    {"id": 4, "s": {"a": None, "b": None}, "la": [None], "ms": {"k": None}},
    {"id": 5, "s": None, "la": [], "ms": {}},
)


def _nested_null_values_sql() -> str:
    def arr(values):
        if values == [None]:
            return f"array(CAST(NULL AS {_S}))"
        return _array_sql(values)

    def mp(values):
        if values == {"k": None}:
            return f"map('k', CAST(NULL AS {_S}))"
        return _map_sql(values)
    return ", ".join(f"({r['id']}, {_struct_sql(r['s'])}, {arr(r['la'])}, {mp(r['ms'])})"
                     for r in NESTED_NULL_ROWS)


def _nested_null_rows(op: OpContext, obs: Observed) -> None:
    want = [_copy(r) for r in NESTED_FULL_ROWS + NESTED_NULL_ROWS]
    fresh_reads(op, obs, [("nested_null", f"{op.after.namespace}.{AUX_NESTED_FULL}",
                           NESTED_COLS, want)])


NESTED_NULL_SPEC = OpSpec(
    "TYPE.nested_null",
    lambda s, a: [f"INSERT INTO {_aux(s)} VALUES {_nested_null_values_sql()}"],
    lambda s, a: s,
    (_nested_null_rows,),
    fixture=NESTED_FULL, minimum_format=1, tags=("data_evolution",),
    claim="Spark SQL writes and reads null, empty and populated struct/array/map values",
    evidence="https://iceberg.apache.org/docs/latest/spark-writes/",
)

# ---------------------------------------------------------------------- typed keys

AUX_KEYS = "ba_keys"
KEYS_DDL = "k1 INT NOT NULL, k2 STRING NOT NULL, f DOUBLE NOT NULL, v INT"
KEYS_COLS = ("k1", "k2", "f", "v")
KEYS_ROWS = (
    {"k1": 1, "k2": "a", "f": 1.5, "v": 10},
    {"k1": 2, "k2": "b", "f": -2.25, "v": None},
)


def fx_keys(fr: FixtureRun) -> bool:
    values = ", ".join(f"({r['k1']}, {_literal(r['k2'])}, CAST({r['f']} AS DOUBLE), "
                       f"{'CAST(NULL AS INT)' if r['v'] is None else r['v']})"
                       for r in KEYS_ROWS)
    return fx_aux_table(fr, AUX_KEYS, KEYS_DDL, values, len(KEYS_ROWS))


KEYS = Fixture("typed_keys", fx_keys)


def _keys(state) -> str:
    return f"{state.namespace}.{AUX_KEYS}"


def _identifier_ids(op: OpContext, obs: Observed) -> None:
    before = flat_schema(_aux_meta_before(op, AUX_KEYS))
    meta = op.probe.metadata(op.after.namespace, AUX_KEYS) or {}
    schemas = meta.get("schemas") or []
    current = next((s for s in schemas if s.get("schema-id") == meta.get("current-schema-id")),
                   {})
    obs.add("identifier-field-ids of the current schema are exactly {k1, k2}",
            sorted([(before.get("k1") or {}).get("id"), (before.get("k2") or {}).get("id")],
                   key=str),
            sorted(current.get("identifier-field-ids") or [], key=str))
    obs.add("field ids unchanged", {p: v["id"] for p, v in before.items()},
            {p: (flat_schema(meta).get(p) or {}).get("id") for p in before})


def _keys_rows(op: OpContext, obs: Observed) -> None:
    fresh_reads(op, obs, [("keys", _keys(op.after), KEYS_COLS, [dict(r) for r in KEYS_ROWS])])


def _keys_unchanged(op: OpContext) -> list[dict]:
    before = ((op.fixture.get("captured") or {}).get(f"aux:{AUX_KEYS}") or {}).get("pointer")
    now = op.probe.pointer(op.before.namespace, AUX_KEYS)
    return [{"name": f"{AUX_KEYS} metadata pointer unchanged (catalog DB)",
             "passed": before is not None and before == now,
             "expected": before, "actual": now}]


KEY_SPECS = (
    OpSpec(
        "SCHEMA.identifier_composite",
        lambda s, a: [f"ALTER TABLE {_keys(s)} SET IDENTIFIER FIELDS k1, k2"],
        lambda s, a: s,
        (_identifier_ids, _keys_rows),
        fixture=KEYS, minimum_format=1, tags=("schema_evolution",),
        claim="SET IDENTIFIER FIELDS with several required primitive columns is "
              "documented Spark DDL", evidence=DOC_IDS,
    ),
    OpSpec(
        "SCHEMA.identifier_float",
        lambda s, a: [f"ALTER TABLE {_keys(s)} SET IDENTIFIER FIELDS f"],
        None, (), outcome="reject", fixture=KEYS, minimum_format=1,
        reject_checks=(_keys_unchanged,),
        evidence="spec/expected_rejections/schema.json ER-SCHEMA-007 (Schema."
                 "validateIdentifierField: 'must not be float or double field')",
    ),
)
