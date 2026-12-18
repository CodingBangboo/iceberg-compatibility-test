"""TABLE family adapters.

Phase 3's ``CreateTable`` keeps its compile and effect unchanged (``execute.prepare_root``
and ``initial_state`` build every root with it); Phase 4 Batch A gives it an atomic
binding and an independent oracle. Every other TABLE.* operation is an `OpSpec` on the
shared parameterised adapter (`_dataplane.DataPlaneAdapter`). The oracle for a DDL
operation is the catalog DB row (authoritative, read from Postgres, not through the
server under test) and metadata.json parsed from object storage (format, UUID,
location, schema field ids, partition spec, properties, snapshots), plus a fresh
client's read where rows matter. Capability evidence is ``spec/capability/table.json``;
expected rejections are ``spec/expected_rejections/table.json``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ...planner.state import SchemaModel, TableState, TypedMultiset
from .. import contracts
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq
from ._dataplane import (
    AUX_OTHER,
    COLS,
    OTHER_ROWS,
    SPARK_DOCS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    canon,
    default_spec,
    fq,
    fresh_reads,
    fx_absent_tables,
    fx_history,
    fx_reset_namespaces,
    fx_two_tables,
    fx_unregistered,
    main_rows,
    model_fields,
    own_text,
    parse_text_rows,
    pointer_unchanged,
    row,
    rows_of,
    schema_fields,
    table_snapshot,
    with_rows,
)

FAMILY = "TABLE"

DOC = SPARK_DOCS["ddl"]


def _absent(*names: str) -> Fixture:
    return Fixture("absent:" + ",".join(names), lambda fr: fx_absent_tables(fr, names))


def _db_present(name: str, present: bool = True):
    def oracle(op, obs):
        tables = op.probe.tables(op.after.namespace)
        obs.add(f"{op.after.namespace}.{name} {'in' if present else 'absent from'} the "
                "catalog DB", present, name in tables)
    return oracle


def _new_table_facts(name: str, *, spec=None, props=None, location=None, rows=None):
    """Facts of a table created by the operation, from metadata.json + a fresh read."""
    def oracle(op, obs):
        ns = op.after.namespace
        fmt = op.after.table.format_version or op.after.initial_format or 2
        meta = op.probe.metadata(ns, name)
        obs.add(f"{name} in the catalog DB", True, meta is not None)
        meta = meta or {}
        obs.add(f"{name} format-version", fmt, meta.get("format-version"))
        obs.add(f"{name} has a table UUID", True, bool(meta.get("table-uuid")))
        if spec is not None:
            obs.add(f"{name} partition spec", spec, default_spec(meta))
            fields = next((s.get("fields") for s in meta.get("partition-specs") or []
                           if s.get("spec-id") == meta.get("default-spec-id")), []) or []
            obs.add(f"{name} partition field ids", list(range(1000, 1000 + len(spec))),
                    [f.get("field-id") for f in fields])
        for key, value in (props or {}).items():
            obs.add(f"{name} property {key}", value, (meta.get("properties") or {}).get(key))
        if location is not None:
            want = location(op)
            obs.add(f"{name} location", want, meta.get("location"))
            pointer = op.probe.pointer(ns, name) or ""
            obs.add(f"{name} metadata file under the requested location", True,
                    pointer.startswith(want + "/metadata/"))
            prefix = want.split("://", 1)[1].split("/", 1)[1] + "/data/"
            keys = op.probe.objects(prefix)
            obs.add(f"{name} data files under the requested location", True, bool(keys))
        if rows is not None:
            fresh_reads(op, obs, [(name, f"{ns}.{name}", COLS, rows(op))])
    return oracle


def _replace_facts(op, obs):
    """REPLACE keeps the table's identity and history (metadata.json)."""
    before = (op.fixture.get("captured") or {}).get("target") or {}
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    now = [s.get("snapshot-id") for s in meta.get("snapshots") or []]
    obs.add("table UUID unchanged by replace", before.get("uuid"), meta.get("table-uuid"))
    obs.add("prior snapshots retained", True, set(before.get("snapshot_ids") or []) <= set(now))
    obs.add("a new current snapshot", True,
            meta.get("current-snapshot-id") not in (before.get("snapshot_ids") or []))


def _unchanged_target(op, obs):
    before = (op.fixture.get("captured") or {}).get("target") or {}
    now = table_snapshot(op.probe, op.after.namespace, op.after.table_name)
    obs.add("catalog DB pointer unchanged", before.get("pointer"), now.get("pointer"))
    obs.add("table UUID unchanged", before.get("uuid"), now.get("uuid"))


def _renamed(op, obs):
    before = (op.fixture.get("captured") or {}).get("target") or {}
    old_ns, old_name = op.before.namespace, op.before.table_name
    new = table_snapshot(op.probe, op.after.namespace, op.after.table_name)
    obs.add("old name absent from the catalog DB", None, op.probe.pointer(old_ns, old_name))
    obs.add("new name resolves the same metadata (catalog DB)", before.get("pointer"),
            new.get("pointer"))
    obs.add("new name has the same table UUID (metadata.json)", before.get("uuid"),
            new.get("uuid"))


def _dropped(purge: bool):
    def oracle(op, obs):
        before = (op.fixture.get("captured") or {}).get("target") or {}
        ns, name = op.before.namespace, op.before.table_name
        obs.add("catalog entry absent (catalog DB)", None, op.probe.pointer(ns, name))
        objects = set(op.probe.objects(f"{ns}/{name}/"))
        earlier = set(before.get("objects") or [])
        data = {k for k in earlier if "/data/" in k}
        if purge:
            # The server owns the purge for a REST catalog (purgeRequested=true).
            # Only files the table REFERENCED (fixture: all_data_files, each one checked
            # in storage) must go. The prefix also holds orphans of earlier cases'
            # plain drops, which no purge of this table may touch or be blamed for
            # (RL-A-014: the first oracle compared the whole prefix and was wrong).
            referenced = set((op.fixture.get("captured") or {}).get("referenced_data") or [])
            obs.evidence["purge_unreferenced_prefix_objects_remaining"] = len(objects - referenced)
            obs.add("purge: the table referenced data files (fixture)", True, bool(referenced))
            obs.add("purge: every referenced data file removed (object storage)", [],
                    sorted(referenced & objects))
        else:
            obs.add("drop without purge: every previously recorded file remains", [],
                    sorted(earlier - objects))
    return oracle


def _referenced_data(fr) -> bool:
    """Data files reachable from any snapshot, then each confirmed in object storage."""
    result = fr.probe.sql([f"SELECT to_json(named_struct('f', file_path)) "
                           f"FROM {fq(fr.state)}.all_data_files"])
    fr.sql.append(f"SELECT file_path FROM {fq(fr.state)}.all_data_files")
    keys = sorted({str(r.get("f", "")).split("://", 1)[-1].split("/", 1)[-1]
                   for r in result.rows})
    if not fr.check("referenced data files listed", result.ok and bool(keys), ">=1",
                    len(keys)):
        return False
    listed = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    fr.check("every referenced data file exists in object storage", set(keys) <= listed,
             [], sorted(set(keys) - listed))
    fr.captured["referenced_data"] = keys
    return not fr.failed


def _model_drop(state, args):
    return state.with_table(TableState(namespace_exists=True))


def _no_new_state(op, obs):
    captured = (op.fixture.get("captured") or {})
    before_tables = captured.get("tables_before")
    obs.add("namespace's tables unchanged (catalog DB)", before_tables,
            sorted(op.probe.tables(op.after.namespace)))
    _unchanged_target(op, obs)


def _capture_tables(fr) -> bool:
    fr.captured["tables_before"] = sorted(fr.probe.tables(fr.state.namespace))
    return True


def _prop_fact(key: str, value):
    def oracle(op, obs):
        meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
        obs.add(f"property {key} (metadata.json)", value, (meta.get("properties") or {}).get(key))
        before = (op.fixture.get("captured") or {}).get("target") or {}
        now = [s.get("snapshot-id") for s in meta.get("snapshots") or []]
        obs.add("no snapshot added by a property change", before.get("snapshot_ids"), now)
    return oracle


def _set_prop_fixture(fr) -> bool:
    if not fr.run([f"ALTER TABLE {fq(fr.state)} SET TBLPROPERTIES ('ba.k'='v1')"], "property"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    return fr.check("property ba.k=v1 set (metadata.json)",
                    (meta.get("properties") or {}).get("ba.k") == "v1", "v1",
                    (meta.get("properties") or {}).get("ba.k"))


def _location_for(op_or_state, leaf: str) -> str:
    state = getattr(op_or_state, "after", op_or_state)
    return f"s3://warehouse/ba_{leaf}/v{state.table.format_version or 2}/t"


def _new_location(op, obs):
    want = _location_for(op, "newloc")
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    obs.add("metadata location updated (metadata.json)", want, meta.get("location"))


def parse_show_tables(text):
    """SHOW TABLES rows. The spark-sql CLI prints only the table name, one per line
    (Spark's Hive-style result formatting of ShowTablesExec; MEASURED on clients 1.10.1
    and 1.12.0, Step 5, RL-0051); a namespace/tableName/isTemporary row is also read."""
    return [{"table": name} for name in show_tables_names(text)]


def show_tables_names(rows, namespace: str | None = None) -> list[str]:
    """Table names from spark-sql ``SHOW TABLES`` output rows (split on tabs).

    A one-column row is a bare table name (the CLI's form). A three-column row is
    namespace, table, isTemporary; with ``namespace`` given, only its rows count.
    """
    names = []
    for cols in rows:
        cols = [c.strip() for c in cols]
        if len(cols) == 1 and cols[0]:
            names.append(cols[0])
        elif len(cols) >= 2 and (namespace is None or cols[0] == namespace):
            names.append(cols[1])
    return names


def _list_expected(op):
    # Views live in the same catalog table but SHOW TABLES excludes them (RL-0057).
    tables = sorted(op.probe.table_names(op.after.namespace))
    return [{"table": t} for t in tables]


def _list_contains_both(op, obs):
    tables = op.probe.tables(op.after.namespace)
    obs.add("both fixture tables in the catalog DB", True,
            {op.after.table_name, AUX_OTHER} <= tables)


def parse_describe(text):
    """`DESCRIBE TABLE EXTENDED`: the column rows, then 'Location' and the snapshot."""
    out, in_columns = [], True
    for cols in text:
        key = cols[0].strip()
        if not key or key.startswith("#"):
            in_columns = False
            continue
        if in_columns and len(cols) >= 2:
            out.append({"col": key, "type": cols[1].strip()})
        elif key == "Location" and len(cols) >= 2:
            out.append({"location": cols[1].strip()})
        elif key == "Table Properties" and len(cols) >= 2:
            for item in cols[1].strip("[] ").split(","):
                k, _, v = item.partition("=")
                if k.strip() in ("current-snapshot-id", "format-version"):
                    out.append({k.strip(): v.strip()})
    return out


_SPARK_TYPE = {"int": "int", "string": "string", "long": "bigint"}


def _describe_expected(op):
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    out = [{"col": f["name"], "type": _SPARK_TYPE.get(f["type"], f["type"])}
           for f in schema_fields(meta)]
    out.append({"location": meta.get("location")})
    out.append({"current-snapshot-id": str(meta.get("current-snapshot-id"))})
    out.append({"format-version": str(meta.get("format-version"))})
    return out


def _model_matches_metadata(op, obs):
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    obs.add("metadata.json schema equals the model (field ids)",
            model_fields(op.after.table.schema),
            [dict(f, type=f["type"]) for f in schema_fields(meta)])


def _registered(op, obs):
    captured = op.fixture.get("captured") or {}
    meta = op.probe.metadata(op.after.namespace, "ba_reg") or {}
    obs.add("registered table has the source's UUID (metadata.json)",
            captured.get("registered_uuid"), meta.get("table-uuid"))
    obs.add("registered pointer is the given metadata file (catalog DB)",
            (op.fixture.get("bindings") or {}).get("metadata"),
            op.probe.pointer(op.after.namespace, "ba_reg"))


def _bind_target_pointer(fr) -> bool:
    location = fr.probe.pointer(fr.state.namespace, fr.state.table_name)
    fr.bindings["metadata"] = location or ""
    return fr.check("target pointer captured (catalog DB)", bool(location), "a location",
                    location)


def _absent_in_db(name: str):
    def check(op):
        present = op.probe.pointer(op.before.namespace, name)
        return [{"name": f"{name} not created (catalog DB)", "passed": present is None,
                 "expected": None, "actual": present}]
    return check


REPLACEMENT = (row(70, "r", 700, "replaced"), row(71, "r", 710, None))
SRC = "SELECT * FROM VALUES (70, 'r', 700, 'replaced'), (71, 'r', 710, CAST(NULL AS STRING)) AS s(id, p, v, note)"
COLS_DDL = "id INT NOT NULL, p STRING, v INT, note STRING"


def _fmt(state) -> str:
    return f"'format-version'='{state.table.format_version or state.initial_format or 2}'"


#: D19 successor limitations (contracts.SUCCESSOR_CLASSES). Each step is itself
#: modelled and checked; only what comes after it is not.
_REPLACE_LIMIT = contracts.reason(
    "REPLACE_RESETS", "REPLACE TABLE AS SELECT takes the schema of its query (id becomes "
    "nullable) and resets the partition spec and sort order; the model keeps only rows")
_PREFIX_LIMIT = contracts.reason(
    "STORAGE_PREFIX", "the table keeps its old location under its new name, and the "
    "object-listing oracles of later steps look under <namespace>/<new name>/")
_LOCATION_LIMIT = contracts.reason(
    "STORAGE_PREFIX", "new files go to the new location, outside <namespace>/<table>/ "
    "where the object-listing oracles of later steps look")


def _model_rename(namespace: str | None, name: str):
    def effect(state, args):
        return replace(state, namespace=namespace or state.namespace, table_name=name)
    return effect


NS2 = "ba_ns2"
TWO_TABLES = Fixture("two_tables", fx_two_tables)


def _ns2_fixture(fr) -> bool:
    return fx_reset_namespaces(fr, {NS2: {"props": {"purpose": "batch-a"}}})


SPECS = (
    OpSpec(
        "TABLE.create_partitioned",
        lambda s, a: [f"CREATE TABLE {s.namespace}.ba_part ({COLS_DDL}) USING iceberg "
                      f"PARTITIONED BY (p, bucket(4, id)) TBLPROPERTIES ({_fmt(s)})"],
        lambda s, a: s,
        (_new_table_facts("ba_part", spec=[{"source": "p", "transform": "identity"},
                                           {"source": "id", "transform": "bucket[4]"}],
                          rows=lambda op: []),),
        fixture=_absent("ba_part"), minimum_format=1, claim="CREATE TABLE ... PARTITIONED BY",
        evidence=DOC + "#partitioned-by",
    ),
    OpSpec(
        "TABLE.create_location",
        lambda s, a: [f"CREATE TABLE {s.namespace}.ba_loc ({COLS_DDL}) USING iceberg "
                      f"LOCATION '{_location_for(s, 'loc')}' TBLPROPERTIES ({_fmt(s)})",
                      f"INSERT INTO {s.namespace}.ba_loc VALUES (1, 'a', 10, 'loc')"],
        lambda s, a: s,
        (_new_table_facts("ba_loc", location=lambda op: _location_for(op, "loc"),
                          rows=lambda op: [row(1, "a", 10, "loc")]),),
        fixture=_absent("ba_loc"), minimum_format=1, claim="CREATE TABLE ... LOCATION",
        evidence=DOC + "#create-table",
    ),
    OpSpec(
        "TABLE.create_properties",
        lambda s, a: [f"CREATE TABLE {s.namespace}.ba_props ({COLS_DDL}) USING iceberg "
                      f"TBLPROPERTIES ({_fmt(s)}, 'ba.owner'='batch-a', 'ba.k'='v')"],
        lambda s, a: s,
        (_new_table_facts("ba_props", props={"ba.owner": "batch-a", "ba.k": "v"}),),
        fixture=_absent("ba_props"), minimum_format=1, claim="CREATE TABLE ... TBLPROPERTIES",
        evidence=DOC + "#create-table",
    ),
    OpSpec(
        "TABLE.create_if_not_exists",
        lambda s, a: [f"CREATE TABLE IF NOT EXISTS {fq(s)} (x INT) USING iceberg"],
        lambda s, a: s, (main_rows(), _unchanged_target), minimum_format=1, schema_agnostic=True,
        claim="CREATE TABLE IF NOT EXISTS leaves an existing table alone", evidence=DOC,
    ),
    OpSpec(
        "TABLE.create_duplicate",
        lambda s, a: [f"CREATE TABLE {fq(s)} (x INT) USING iceberg"],
        None, (), outcome="reject", minimum_format=1, schema_agnostic=True,
        evidence="spec/phase1/operations.json: 'Already-exists rejection; original table unchanged'",
    ),
    OpSpec(
        "TABLE.ctas",
        lambda s, a: [f"CREATE TABLE {s.namespace}.ba_ctas USING iceberg TBLPROPERTIES ({_fmt(s)}) "
                      f"AS SELECT * FROM {fq(s)} WHERE p = 'a'"],
        lambda s, a: s,
        (_new_table_facts("ba_ctas", rows=lambda op: [r for r in rows_of(op.after) if r["p"] == "a"]),),
        fixture=_absent("ba_ctas"), minimum_format=1, claim="CREATE TABLE AS SELECT",
        evidence=DOC + "#create-table--as-select",
    ),
    OpSpec(
        "TABLE.ctas_failure",
        lambda s, a: [f"CREATE TABLE {s.namespace}.ba_ctasf USING iceberg TBLPROPERTIES "
                      f"({_fmt(s)}) AS SELECT id, "
                      f"CAST(raise_error('batch-a ctas failure') AS STRING) AS note FROM {fq(s)}"],
        None, (), fixture=_absent("ba_ctasf"), outcome="reject", minimum_format=1,
        reject_checks=(_absent_in_db("ba_ctasf"),),
        evidence="spec/phase1/operations.json: 'No visible partially populated target'",
    ),
    OpSpec(
        "TABLE.rtas",
        lambda s, a: [f"REPLACE TABLE {fq(s)} USING iceberg TBLPROPERTIES ({_fmt(s)}) AS {SRC}"],
        lambda s, a: with_rows(s, [dict(r) for r in REPLACEMENT], "overwrite"),
        (main_rows(), _replace_facts), fixture=Fixture("history", fx_history),
        successor_limitation=_REPLACE_LIMIT,
        minimum_format=1, claim="REPLACE TABLE AS SELECT keeps identity and history",
        evidence=DOC + "#replace-table--as-select",
    ),
    OpSpec(
        "TABLE.rtas_failure",
        lambda s, a: [f"REPLACE TABLE {fq(s)} USING iceberg AS SELECT id, "
                      f"CAST(raise_error('batch-a rtas failure') AS STRING) AS note FROM {fq(s)}"],
        None, (), outcome="reject", minimum_format=1,
        evidence="spec/phase1/operations.json: 'Original table remains readable with same rows'",
    ),
    OpSpec(
        "TABLE.create_or_replace_missing",
        lambda s, a: [f"CREATE OR REPLACE TABLE {s.namespace}.ba_cor USING iceberg "
                      f"TBLPROPERTIES ({_fmt(s)}) AS {SRC}"],
        lambda s, a: s,
        (_new_table_facts("ba_cor", rows=lambda op: [dict(r) for r in REPLACEMENT]),),
        fixture=_absent("ba_cor"), minimum_format=1, claim="CREATE OR REPLACE TABLE (absent)",
        evidence=DOC + "#replace-table--as-select",
    ),
    OpSpec(
        "TABLE.create_or_replace_existing",
        lambda s, a: [f"CREATE OR REPLACE TABLE {fq(s)} USING iceberg TBLPROPERTIES ({_fmt(s)}) "
                      f"AS {SRC}"],
        lambda s, a: with_rows(s, [dict(r) for r in REPLACEMENT], "overwrite"),
        (main_rows(), _replace_facts), fixture=Fixture("history", fx_history),
        successor_limitation=_REPLACE_LIMIT,
        minimum_format=1, claim="CREATE OR REPLACE TABLE (existing) keeps identity and history",
        evidence=DOC + "#replace-table--as-select",
    ),
    OpSpec(
        "TABLE.rename",
        lambda s, a: [f"ALTER TABLE {fq(s)} RENAME TO {s.namespace}.ba_renamed"],
        _model_rename(None, "ba_renamed"), (main_rows(), _renamed),
        fixture=_absent("ba_renamed"), minimum_format=1, claim="ALTER TABLE ... RENAME TO",
        successor_limitation=_PREFIX_LIMIT,
        evidence=DOC + "#alter-table--rename-to",
    ),
    OpSpec(
        "TABLE.rename_cross_namespace",
        lambda s, a: [f"ALTER TABLE {fq(s)} RENAME TO {NS2}.ba_moved"],
        _model_rename(NS2, "ba_moved"), (main_rows(), _renamed),
        fixture=Fixture("namespace ba_ns2", _ns2_fixture), minimum_format=1,
        successor_limitation=_PREFIX_LIMIT,
        claim="the JDBC-backed REST catalog renames across namespaces",
        evidence=DOC + "#alter-table--rename-to",
    ),
    OpSpec(
        "TABLE.rename_conflict",
        lambda s, a: [f"ALTER TABLE {fq(s)} RENAME TO {s.namespace}.{AUX_OTHER}"],
        None, (), fixture=TWO_TABLES, outcome="reject", minimum_format=1,
        reject_checks=(pointer_unchanged(f"{AUX_OTHER} pointer unchanged (catalog DB)",
                                         lambda op: op.before.namespace, AUX_OTHER),),
        evidence="spec/phase1/operations.json: 'Both original tables unchanged'",
    ),
    OpSpec(
        "TABLE.drop",
        lambda s, a: [f"DROP TABLE {fq(s)}"], _model_drop, (_dropped(False),),
        minimum_format=1, schema_agnostic=True, claim="DROP TABLE without PURGE keeps files", evidence=DOC + "#drop-table",
    ),
    OpSpec(
        "TABLE.purge",
        lambda s, a: [f"DROP TABLE {fq(s)} PURGE"], _model_drop, (_dropped(True),),
        fixture=Fixture("referenced data files", _referenced_data), minimum_format=1, claim="DROP TABLE ... PURGE removes the table's files",
        evidence=DOC + "#drop-table--purge",
    ),
    OpSpec(
        "TABLE.drop_missing_guard",
        lambda s, a: [f"DROP TABLE IF EXISTS {s.namespace}.ba_missing"],
        lambda s, a: s, (_no_new_state,),
        fixture=_absent("ba_missing") + Fixture("capture tables", _capture_tables),
        minimum_format=1, claim="DROP TABLE IF EXISTS on a missing table is a no-op",
        evidence=DOC + "#drop-table",
    ),
    OpSpec(
        "TABLE.set_property",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('ba.k'='v1')"],
        lambda s, a: s, (main_rows(), _prop_fact("ba.k", "v1")), minimum_format=1,
        schema_agnostic=True,
        claim="ALTER TABLE ... SET TBLPROPERTIES", evidence=DOC + "#alter-table--set-tblproperties",
    ),
    OpSpec(
        "TABLE.unset_property",
        lambda s, a: [f"ALTER TABLE {fq(s)} UNSET TBLPROPERTIES ('ba.k')"],
        lambda s, a: s, (main_rows(), _prop_fact("ba.k", None)),
        fixture=Fixture("property ba.k", _set_prop_fixture), minimum_format=1,
        schema_agnostic=True,
        claim="ALTER TABLE ... UNSET TBLPROPERTIES", evidence=DOC + "#alter-table--unset-tblproperties",
    ),
    OpSpec(
        "TABLE.location",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET LOCATION '{_location_for(s, 'newloc')}'"],
        lambda s, a: s, (main_rows(), _new_location), minimum_format=1,
        successor_limitation=_LOCATION_LIMIT,
        claim="ALTER TABLE ... SET LOCATION; old files stay readable", evidence=DOC,
    ),
    OpSpec(
        "TABLE.list",
        lambda s, a: [f"SHOW TABLES IN {s.namespace}"],
        lambda s, a: s,
        (own_text(
            parse_show_tables, _list_expected), _list_contains_both),
        fixture=TWO_TABLES, minimum_format=1, claim="SHOW TABLES lists exactly the catalog's tables",
        evidence=SPARK_DOCS["queries"],
    ),
    OpSpec(
        "TABLE.load",
        lambda s, a: [f"DESCRIBE TABLE EXTENDED {fq(s)}"],
        lambda s, a: s,
        (own_text(
            parse_describe, _describe_expected), _model_matches_metadata),
        minimum_format=1, claim="loading a table reports its schema, location and snapshot",
        evidence=DOC,
    ),
    OpSpec(
        "TABLE.register",
        lambda s, a: [f"CALL ic.system.register_table(table => '{s.namespace}.ba_reg', "
                      "metadata_file => '{{metadata}}')"],
        lambda s, a: s,
        (lambda op, obs: fresh_reads(op, obs, [("reg", f"{op.after.namespace}.ba_reg", COLS,
                                                 rows_of(op.after))]), _registered),
        fixture=_absent("ba_reg") + Fixture("unregistered", fx_unregistered), minimum_format=1,
        claim="system.register_table registers existing metadata",
        evidence=SPARK_DOCS["procedures"] + "#register_table",
    ),
    OpSpec(
        "TABLE.register_conflict",
        lambda s, a: [f"CALL ic.system.register_table(table => '{s.namespace}.{AUX_OTHER}', "
                      "metadata_file => '{{metadata}}')"],
        None, (), fixture=TWO_TABLES + Fixture("target pointer", _bind_target_pointer),
        outcome="reject", minimum_format=1,
        reject_checks=(pointer_unchanged(f"{AUX_OTHER} pointer unchanged (catalog DB)",
                                         lambda op: op.before.namespace, AUX_OTHER),),
        evidence="spec/phase1/operations.json: 'Existing registration unchanged'",
    ),
)


# ----------------------------------------------------------------------------
# TABLE.create_empty (Phase 3 CreateTable): compile/effect unchanged
# ----------------------------------------------------------------------------

def _create_empty_facts(op, obs):
    ns, name = op.after.namespace, op.after.table_name
    meta = op.probe.metadata(ns, name)
    obs.add("table in the catalog DB", True, meta is not None)
    meta = meta or {}
    obs.add("format-version (metadata.json)", op.after.table.format_version,
            meta.get("format-version"))
    obs.add("schema field ids, names, types, required (metadata.json)",
            model_fields(op.after.table.schema), schema_fields(meta))
    obs.add("has a table UUID", True, bool(meta.get("table-uuid")))
    obs.add("location", f"s3://warehouse/{ns}/{name}", meta.get("location"))
    obs.add("zero snapshots", [], meta.get("snapshots") or [])
    fresh_reads(op, obs, [("rows", f"{ns}.{name}", COLS, [])])


_CREATE_EMPTY_HOOKS = DataPlaneAdapter(OpSpec(
    "TABLE.create_empty", lambda s, a: [], lambda s, a: s, (_create_empty_facts,),
    fixture=Fixture("absent target", lambda fr: fx_absent_tables(fr, [fr.state.table_name])),
))


class CreateTable(BaseAdapter):
    operation_id = "TABLE.create_empty"
    tags = ("data_evolution",)
    #: Batch A: the atomic probe starts from a namespace without the table.
    atomic_root = "namespace"
    format_independent = False

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"format_version": f} for f in policy.initial_formats]

    def atomic_bindings(self, state) -> list[dict]:
        return [{"format_version": state.initial_format or 2}]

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

    # Batch A execution hooks (runner/execute.py ADAPTER_HOOKS), delegated.
    def prepare_fixture(self, ctx, state, args, jars) -> dict:
        return _CREATE_EMPTY_HOOKS.prepare_fixture(ctx, state, args, jars)

    def observe_success(self, ctx, before, after, args, run, jars, fixture) -> dict:
        return _CREATE_EMPTY_HOOKS.observe_success(ctx, before, after, args, run, jars, fixture)


DISPOSITIONS: tuple[Disposition, ...] = ()

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (CreateTable(),) + tuple(DataPlaneAdapter(s) for s in SPECS)
