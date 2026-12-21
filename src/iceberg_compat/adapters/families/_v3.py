"""V3 feature probes and helper-built columns (D20 Step 5 gap closure).

Five operations that Step 4 left as dispositions now have probe adapters. None of them
claims support: each is an atomic capability probe (D13) with no prior claim, so the
run decides (success with the modelled data is PASS_SUPPORTED; a rejection that is
not registered stays BLOCKED; a success with the wrong data is a correctness failure
worth interpreting). Nothing here is evidence until it has run.

* ``FORMAT.v3_default_read``: ``ADD COLUMN c INT DEFAULT 7`` on a V3 table; historical
  rows must read the initial default (Iceberg spec, "Default values": initial-default).
* ``FORMAT.v3_default_write``: then ``ALTER COLUMN c SET DEFAULT 9`` and an INSERT that
  omits ``c``; the new row must get the write default 9 while historical rows keep the
  initial default 7 (the spec keeps the two defaults distinct).
* ``FORMAT.v3_row_lineage``: rewrite all data files, then read ``_row_id`` and
  ``_last_updated_sequence_number``. Spec ("Row Lineage"): row ids are assigned from
  each data file's ``first_row_id``, consecutively per commit from ``next-row-id`` (0
  on a new table), and are preserved, with the last-updated sequence number, when a
  row is copied unmodified. The oracle uses only what the spec fixes regardless of
  file layout: per base commit, the exact set of row ids; per row, the sequence number
  of the commit that wrote it (1 and 2); all ids distinct.
* ``FORMAT.v3_unknown``: a column of type ``unknown`` added through the Iceberg API by
  the pinned fixture helper (Spark SQL cannot create one); the spec says it is always
  null, so every row must read null.
* ``TYPE.uuid``: a ``uuid`` column added the same way (Spark has no UUID type); a Spark
  INSERT of a canonical UUID string must read back identically, and metadata.json must
  still say ``uuid``.

The helper writes fixtures; it never grades. Every assertion here reads object storage
or a fresh client process.
"""

from __future__ import annotations

from dataclasses import replace

from ...adapters import spark
from ...planner.state import SchemaField, SchemaModel, TypedMultiset
from ._dataplane import (
    Fixture,
    FixtureRun,
    Observed,
    OpContext,
    OpSpec,
    fq,
    fresh_reads,
    main_rows,
    rows_of,
    schema_fields,
    with_snapshot,
)

SPEC = "https://iceberg.apache.org/spec/"


def _with_column(state, name: str, type_: str, value) -> object:
    table = state.table
    schema = table.schema
    field = SchemaField(schema.next_field_id, name, type_, False)
    schema = replace(schema, fields=schema.fields + (field,),
                     next_field_id=schema.next_field_id + 1)
    rows = [dict(r, **{name: value}) for r in rows_of(state)]
    return state.with_table(replace(table, schema=schema,
                                    rows=TypedMultiset.from_dicts(rows)))


def _append(state, rows: list[dict]) -> object:
    table = state.table
    merged = rows_of(state) + rows
    table = replace(table, rows=TypedMultiset.from_dicts(merged))
    table = table.with_snapshot("append", len(table.snapshot_history) + 1)
    return state.with_table(table)


def _column_type(name: str):
    def oracle(op: OpContext, obs: Observed) -> None:
        meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
        found = next((f for f in schema_fields(meta) if f["name"] == name), {})
        expected = next((f.type for f in op.after.table.schema.fields if f.name == name), None)
        obs.add(f"column {name} type in metadata.json", expected, found.get("type"))
    return oracle


# ------------------------------------------------------------------------ defaults

def _default_read(state, args):
    return _with_column(state, "c", "int", 7)


def _default_write(state, args):
    state = _with_column(state, "c", "int", 7)
    return _append(state, [{"id": 5, "p": "c", "v": 50, "note": "n", "c": 9}])


DEFAULT_SPECS = (
    OpSpec(
        "FORMAT.v3_default_read",
        lambda s, a: [f"ALTER TABLE {fq(s)} ADD COLUMN c INT DEFAULT 7"],
        _default_read, (main_rows(), _column_type("c")),
        minimum_format=3, tags=("schema_evolution", "format_evolution"),
        evidence=SPEC + "#default-values",
    ),
    OpSpec(
        "FORMAT.v3_default_write",
        lambda s, a: [f"ALTER TABLE {fq(s)} ADD COLUMN c INT DEFAULT 7",
                      f"ALTER TABLE {fq(s)} ALTER COLUMN c SET DEFAULT 9",
                      f"INSERT INTO {fq(s)} (id, p, v, note) VALUES (5, 'c', 50, 'n')"],
        _default_write, (main_rows(), _column_type("c")),
        minimum_format=3, tags=("schema_evolution", "format_evolution"),
        evidence=SPEC + "#default-values",
    ),
)

# ---------------------------------------------------------------------- row lineage

def _lineage(op: OpContext, obs: Observed) -> None:
    from ...planner.workloads import BASE_COMMIT_BATCHES  # import cycle via operations

    result = op.probe.sql([f"SELECT to_json(named_struct('id', id, 'row_id', _row_id, "
                           f"'seq', _last_updated_sequence_number)) FROM {fq(op.after)}"])
    got = {r.get("id"): r for r in result.rows}
    obs.reads.append({"ok": result.ok, "rows": len(result.rows)})
    fmt = op.after.table.format_version
    if fmt is not None and fmt < 3:
        # RL-0150: below V3 there is no row lineage (rows read a null _row_id). The step
        # is an expected negative whose rewrite may still succeed; it asserts no lineage
        # facts, so a success grades as capability drift, never as a crash or a false
        # correctness failure. main_rows() still checks the data.
        obs.evidence["row_lineage"] = f"not asserted: table is V{fmt}"
        return
    start = 0
    for commit, batch in enumerate(BASE_COMMIT_BATCHES, start=1):
        ids = [r["id"] for r in batch]
        obs.add(f"commit {commit}: row ids are exactly {start}..{start + len(ids) - 1}",
                list(range(start, start + len(ids))),
                sorted(((got.get(i) or {}).get("row_id") for i in ids if i in got),
                       key=lambda x: (x is None, x if x is not None else 0))
                if all(i in got for i in ids) else "<missing rows>")
        obs.add(f"commit {commit}: last-updated sequence number {commit} kept after rewrite",
                {i: commit for i in ids}, {i: (got.get(i) or {}).get("seq") for i in ids})
        start += len(ids)
    obs.add("row ids distinct", len(got), len({r.get("row_id") for r in got.values()}))


LINEAGE_SPEC = OpSpec(
    "FORMAT.v3_row_lineage",
    lambda s, a: [f"CALL {spark.CATALOG}.system.rewrite_data_files(table => "
                  f"'{s.namespace}.{s.table_name}', options => map('rewrite-all', 'true'))"],
    lambda s, a: with_snapshot(s, "replace"),
    (_lineage, main_rows()),
    minimum_format=3, tags=("format_evolution", "maintenance"),
    evidence=SPEC + "#row-lineage",
)

# ------------------------------------------------------------- helper-built columns

def fx_helper_column(column: str, type_: str):
    """Add a column through the Iceberg API of the release under test."""
    def run(fr: FixtureRun) -> bool:
        from pathlib import Path

        from ...services import fixture_helper

        repo = Path(__file__).resolve().parents[4]
        source = repo / "infra" / "fixture-helper" / "FixtureHelper.java"
        release = fr.probe.ctx.client_release or ""
        try:
            built = fixture_helper.build(fr.probe.ctx.spark_container, source, release)
            fr.helper.append(built)
            if not built.get("compiled"):
                fr.failed = f"fixture helper does not compile for {release}"
                return False
            result = fixture_helper.run(
                fr.probe.ctx.spark_container, release, "add-column",
                namespace=fr.state.namespace, table=fr.state.table_name,
                column=column, type=type_,
                rest_uri="http://rest:8181", s3_endpoint="http://object-store:9000",
                access_key=fr.probe.ctx.access_key, secret_key=fr.probe.ctx.secret_key)
        except fixture_helper.HelperError as exc:
            fr.failed = f"fixture helper error: {exc}"
            return False
        fr.helper.append(result.as_dict())
        if not result.ok:
            fr.failed = f"fixture helper did not add the column: {result.status}"
            return False
        meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
        found = next((f for f in schema_fields(meta) if f["name"] == column), {})
        fr.check(f"column {column} of type {type_} in metadata.json (object storage)",
                 found.get("type") == type_, type_, found.get("type"))
        return not fr.failed

    def model(state, args):
        return _with_column(state, column, type_, None)

    return Fixture(f"helper_column({column}:{type_})", run, model)


UUID = "f79c3e09-677c-4bbd-a479-3f349cb785e7"

HELPER_SPECS_FORMAT = (
    OpSpec(
        "FORMAT.v3_unknown",
        lambda s, a: [f"SELECT to_json(named_struct('id', id, 'u', u), "
                      f"map('ignoreNullFields', 'false')) FROM {fq(s)}"],
        lambda s, a: s, (main_rows(), _column_type("u")),
        fixture=fx_helper_column("u", "unknown"), minimum_format=3,
        tags=("format_evolution",), evidence=SPEC + "#primitive-types",
    ),
)

HELPER_SPECS_TYPE = (
    OpSpec(
        "TYPE.uuid",
        lambda s, a: [f"INSERT INTO {fq(s)} (id, p, v, note, u) "
                      f"VALUES (5, 'c', 50, 'n', '{UUID}')"],
        lambda s, a: _append(s, [{"id": 5, "p": "c", "v": 50, "note": "n", "u": UUID}]),
        (main_rows(), _column_type("u")),
        fixture=fx_helper_column("u", "uuid"), minimum_format=1,
        tags=("data_evolution",), evidence=SPEC + "#primitive-types",
    ),
)
