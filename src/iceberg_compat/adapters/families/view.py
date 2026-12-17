"""VIEW family adapters (Phase 4 Batch E, A-P4-2: in scope via Spark SQL and REST).

All 13 inventory VIEW.* operations have an adapter. One parameterised class, `ViewOp`,
covers them; each operation is a `ViewSpec`: the fixture view it needs (if any), the
statements that ARE the operation, and the expectation its oracle checks.

**Oracle (independent).** The JDBC catalog row in Postgres (``iceberg_type = 'VIEW'``,
the metadata pointer and the previous pointer) and the view metadata.json parsed from
object storage (``*.gz.metadata.json``, gzip handled): view UUID, versions, version log,
the stored SQL representation and dialect, schema field names, properties, location.
Rows a view returns are compared with rows predicted from the planner's model of the
base table, never with another Spark read. Listing and DESCRIBE/SHOW CREATE output is
compared with the catalog DB and metadata.json.

**Fixture.** Every operation except the three CREATE variants needs the `view`
fixture (spec/phase1/operations.json ``fixture_id: view``). It is produced by its own
spark-sql invocation and validated from the catalog DB row and metadata.json before
the operation runs; an invalid fixture raises `FixtureInvalid`.

**Format.** A view has its own metadata format (view format-version 1). The table
format of the base fixture does not bind the view, so these operations are
format-independent; they are run on the base fixture at the requested table format.

**Request boundary.** VIEW.invalid_replace is rejected during Spark analysis, before
any catalog request: client-local, never server evidence. Its expected rejection is in
``spec/expected_rejections/view.json`` with a basis in the pinned Spark runtime.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from .. import spark
from . import _special as sp
from ._special import FixtureInvalid, SurfaceAdapter, SurfaceResult, check, verdict

FAMILY = "VIEW"

DOC = ("Iceberg Spark DDL docs (views: CREATE/ALTER/DROP/SHOW/DESCRIBE VIEW), "
       "release notes 1.5.0 (REST/JDBC view support, Spark 3.4/3.5 SQL views)")

#: Query a fixture or created view selects from the base table. Its expected rows are
#: computed from the planner's model of the base table (the independent prediction).
FILTER_A = "SELECT id, v FROM {fq} WHERE p = 'a'"
FILTER_B = "SELECT id, v FROM {fq} WHERE p = 'b'"
ALL_COLUMNS = "SELECT id, p, v, note FROM {fq}"
INVALID = "SELECT no_such_column FROM {fq}"
CUSTOM_LOCATION = "s3://warehouse/p4e_custom_view_location/{ns}/{name}"


def _expected_rows(state, query: str) -> list[dict]:
    rows = state.table.rows.as_dicts()
    if query == FILTER_A:
        return [{"id": r["id"], "v": r["v"]} for r in rows if r.get("p") == "a"]
    if query == FILTER_B:
        return [{"id": r["id"], "v": r["v"]} for r in rows if r.get("p") == "b"]
    if query == ALL_COLUMNS:
        return [{k: r.get(k) for k in ("id", "p", "v", "note")} for r in rows]
    raise ValueError(query)


def _columns(query: str) -> list[str]:
    return {FILTER_A: ["id", "v"], FILTER_B: ["id", "v"],
            ALL_COLUMNS: ["id", "p", "v", "note"]}[query]


@dataclass(frozen=True)
class ViewSpec:
    #: Query of the fixture view (None: the operation creates the view itself).
    fixture_query: str | None = None
    fixture_properties: tuple[tuple[str, str], ...] = ()
    #: How the operation is phrased; see ViewOp.compile.
    kind: str = "create"
    query: str | None = None
    properties: tuple[tuple[str, str], ...] = ()
    unset: tuple[str, ...] = ()
    custom_location: bool = False
    #: The operation appends one row to the base table before querying (VIEW.query).
    appends_to_source: bool = False


SPECS: dict[str, ViewSpec] = {
    "VIEW.create": ViewSpec(kind="create", query=FILTER_A),
    "VIEW.create_properties": ViewSpec(
        kind="create", query=FILTER_A,
        properties=(("p4e.owner", "batch-e"), ("p4e.purpose", "properties"))),
    "VIEW.create_location": ViewSpec(kind="create", query=FILTER_A, custom_location=True),
    "VIEW.drop": ViewSpec(fixture_query=FILTER_A, kind="drop"),
    "VIEW.replace": ViewSpec(fixture_query=FILTER_A, kind="replace", query=FILTER_B),
    "VIEW.set_properties": ViewSpec(
        fixture_query=FILTER_A, fixture_properties=(("k1", "v1"),), kind="set",
        properties=(("k1", "v1b"), ("k2", "v2"))),
    "VIEW.unset_properties": ViewSpec(
        fixture_query=FILTER_A, fixture_properties=(("k1", "v1"), ("k2", "v2")),
        kind="unset", unset=("k1",)),
    "VIEW.show": ViewSpec(fixture_query=FILTER_A, kind="show"),
    "VIEW.show_create": ViewSpec(
        fixture_query=FILTER_A, fixture_properties=(("k1", "v1"),), kind="show_create"),
    "VIEW.describe": ViewSpec(
        fixture_query=FILTER_A, fixture_properties=(("k1", "v1"),), kind="describe"),
    "VIEW.query": ViewSpec(fixture_query=ALL_COLUMNS, kind="query", appends_to_source=True),
    "VIEW.rename": ViewSpec(fixture_query=FILTER_A, kind="rename"),
    "VIEW.invalid_replace": ViewSpec(fixture_query=FILTER_A, kind="replace", query=INVALID),
}

#: The row VIEW.query appends to the source before querying the view.
APPENDED_ROW = {"id": 105, "p": "c", "v": 1050, "note": "view-source-append"}


def _props_sql(properties) -> str:
    if not properties:
        return ""
    body = ", ".join(f"'{k}'='{v}'" for k, v in properties)
    return f" TBLPROPERTIES ({body})"


class ViewOp(SurfaceAdapter):
    doc_evidence = DOC
    tags = ("view",)
    #: D19: every view here is defined over the table under test by column name
    #: (id, p, v, note), and VIEW.query appends to it.
    schema_bound = True

    def __init__(self, operation_id: str) -> None:
        self.operation_id = operation_id
        self.spec = SPECS[operation_id]
        self.negative = operation_id == "VIEW.invalid_replace"
        # A view has its own metadata format, so view operations are format-independent
        # (module docstring), except VIEW.query, which reads the base table's rows
        # through the view after appending to it: the table format reaches it.
        self.format_independent = operation_id != "VIEW.query"
        # Step 6: every view operation creates its view (fixtures.json ``view``) inside
        # its own step, via `fixture_statements`, before the operation under test.
        self.produces_fixtures = ("view",)

    # -- naming -----------------------------------------------------------------
    def view(self, state) -> str:
        return f"{state.namespace}.{self.name()}"

    def renamed(self, state) -> str:
        return f"{state.namespace}.{self.name('_renamed')}"

    def location(self, state) -> str:
        return CUSTOM_LOCATION.format(ns=state.namespace, name=self.name())

    # -- state model --------------------------------------------------------------
    def expected_effect(self, state, args, outcome):
        if outcome == "expected_rejection" or not self.spec.appends_to_source:
            return super().expected_effect(state, args, outcome)
        table = state.table
        names = table.schema.names()
        table = replace(table, rows=table.rows.append([{k: APPENDED_ROW.get(k) for k in names}]))
        table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        return sp.Effect(state.with_table(table))

    # -- statements -----------------------------------------------------------------
    def fixture_statements(self, state) -> list[str]:
        spec = self.spec
        fq = f"{state.namespace}.{state.table_name}"
        statements = [f"DROP VIEW IF EXISTS {self.view(state)}"]
        if spec.kind == "rename":
            statements.append(f"DROP VIEW IF EXISTS {self.renamed(state)}")
        statements.append(
            f"CREATE VIEW {self.view(state)}{_props_sql(spec.fixture_properties)} AS "
            + spec.fixture_query.format(fq=fq))
        return statements

    def surface_statements(self, state, args, actor) -> list[str]:
        spec = self.spec
        fq = f"{state.namespace}.{state.table_name}"
        view = self.view(state)
        if spec.kind == "create":
            props = list(spec.properties)
            if spec.custom_location:
                props.append(("location", self.location(state)))
            return [f"DROP VIEW IF EXISTS {view}",
                    f"CREATE VIEW {view}{_props_sql(props)} AS " + spec.query.format(fq=fq)]
        if spec.kind == "drop":
            return [f"DROP VIEW {view}"]
        if spec.kind == "replace":
            return [f"CREATE OR REPLACE VIEW {view} AS " + spec.query.format(fq=fq)]
        if spec.kind == "set":
            return [f"ALTER VIEW {view} SET{_props_sql(spec.properties)}"]
        if spec.kind == "unset":
            keys = ", ".join(f"'{k}'" for k in spec.unset)
            return [f"ALTER VIEW {view} UNSET TBLPROPERTIES ({keys})"]
        if spec.kind == "show":
            return [f"SHOW VIEWS IN {state.namespace}"]
        if spec.kind == "show_create":
            return [f"SHOW CREATE TABLE {view}"]
        if spec.kind == "describe":
            return [f"DESCRIBE EXTENDED {view}"]
        if spec.kind == "query":
            values = ", ".join(spark_literal(APPENDED_ROW.get(k))
                               for k in state.table.schema.names())
            return [f"INSERT INTO {fq} VALUES ({values})"]
        if spec.kind == "rename":
            return [f"ALTER VIEW {view} RENAME TO {self.renamed(state)}"]
        raise ValueError(spec.kind)

    def _read_back(self, state, target: str) -> str | None:
        if self.negative or self.spec.kind not in ("create", "replace", "query", "rename"):
            return None
        query = self.spec.query if self.spec.kind in ("create", "replace") else self.spec.fixture_query
        if query is None:
            return None
        cols = _columns(query)
        return f"SELECT {spark.json_row(*cols)} FROM {target}"

    # -- execution ------------------------------------------------------------------
    def validate_fixture(self, ctx, state) -> dict:
        entry = sp.entry_with_metadata(ctx, state.namespace, self.name())
        metadata = entry.get("metadata") or {}
        sql = _current_sql(metadata)
        expected_sql = self.spec.fixture_query.format(fq=f"{state.namespace}.{state.table_name}")
        checks = {
            "fixture_view_in_catalog_db": check(
                entry.get("exists") is True and entry.get("iceberg_type") == "VIEW",
                "row with iceberg_type=VIEW", {k: entry.get(k) for k in
                                               ("exists", "iceberg_type")}),
            "fixture_metadata_readable": check(bool(metadata), "view metadata.json",
                                               entry.get("metadata_error") or "ok"),
            "fixture_sql_stored": check(sql == expected_sql, expected_sql, sql),
            "fixture_properties_stored": check(
                all((metadata.get("properties") or {}).get(k) == v
                    for k, v in self.spec.fixture_properties),
                dict(self.spec.fixture_properties), metadata.get("properties")),
        }
        result = verdict(checks, pointer=entry.get("metadata_location"),
                         view_uuid=metadata.get("view-uuid"),
                         versions=len(metadata.get("versions") or []))
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return result

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        """Produce the `view` fixture and validate it before the operation runs."""
        if self.spec.fixture_query is None:
            return {"fixture": None}
        produced = sp.run_sql(ctx, jars, self.fixture_statements(state))
        if not produced.ok:
            raise FixtureInvalid(self.operation_id, {
                "fixture_sql_failed": produced.stderr.splitlines()[-6:]})
        return {"fixture": self.validate_fixture(ctx, state)}

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = sp.run_sql(ctx, jars, statements)
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [],
                             {"operation_stdout_rows": sp.text_rows(run.stdout)})

    def _view_rows(self, ctx, state, jars) -> tuple[list | None, list | None]:
        target = self.renamed(state) if self.spec.kind == "rename" else self.view(state)
        read = self._read_back(state, target)
        if read is None:
            return None, None
        result = sp.run_sql(ctx, jars, [read])
        return (result.rows if result.ok else None,
                None if result.ok else result.stderr.splitlines()[-4:])

    # -- oracles --------------------------------------------------------------------
    def verify_success(self, ctx, state, args, run, jars, prepared=None,
                       mutate: bool = False) -> dict:
        spec = self.spec
        evidence = dict(getattr(run, "evidence", {}) or {})
        evidence["view_rows"], evidence["view_read_error"] = self._view_rows(ctx, state, jars)
        fq = f"{state.namespace}.{state.table_name}"
        checks: dict = {}
        fixture = (prepared or {}).get("fixture") or {}
        target_name = self.name("_renamed") if spec.kind == "rename" else self.name()
        entry = sp.entry_with_metadata(ctx, state.namespace, target_name)
        metadata = entry.get("metadata") or {}

        if spec.kind == "drop":
            checks["view_absent_in_catalog_db"] = check(
                entry.get("readable") is True and entry.get("exists") is False
                and not mutate, "no row", {k: entry.get(k) for k in ("readable", "exists")})
            return verdict(checks, fixture=fixture)

        if evidence.get("view_read_error"):
            checks["view_readable"] = check(False, "rows", evidence["view_read_error"])
        checks["view_in_catalog_db"] = check(
            entry.get("exists") is True and entry.get("iceberg_type") == "VIEW",
            "row with iceberg_type=VIEW",
            {k: entry.get(k) for k in ("exists", "iceberg_type", "metadata_location")})
        checks["metadata_readable"] = check(bool(metadata), "view metadata.json",
                                            entry.get("metadata_error") or "ok")
        if spec.kind in ("create", "replace"):
            expected_sql = spec.query.format(fq=fq)
            if mutate:
                expected_sql = expected_sql.replace("SELECT id", "SELECT id + 1")
            checks["stored_sql_representation"] = check(
                _current_sql(metadata) == expected_sql, expected_sql, _current_sql(metadata))
            checks["dialect_is_spark"] = check(
                _current_dialect(metadata) == "spark", "spark", _current_dialect(metadata))
            checks["schema_columns"] = check(
                _schema_names(metadata) == _columns(spec.query), _columns(spec.query),
                _schema_names(metadata))
            checks["view_rows_match_model"] = sp.rows_check(
                _expected_rows(state, spec.query), evidence.get("view_rows"),
                "rows the view returns vs rows predicted from the base-table model")
        if spec.kind == "create":
            checks["one_version"] = check(len(metadata.get("versions") or []) == 1, 1,
                                          len(metadata.get("versions") or []))
            for key, value in spec.properties:
                want = value + ("-mutated" if mutate else "")
                checks[f"property_{key}"] = check(
                    (metadata.get("properties") or {}).get(key) == want, want,
                    (metadata.get("properties") or {}).get(key))
            if spec.custom_location:
                want = self.location(state) + ("-mutated" if mutate else "")
                checks["metadata_location_field"] = check(
                    metadata.get("location") == want, want, metadata.get("location"))
                pointer = entry.get("metadata_location") or ""
                checks["pointer_under_custom_location"] = check(
                    pointer.startswith(want + "/metadata/"), want + "/metadata/...", pointer)
                bucket, key_prefix = sp.storage_oracle.parse_s3_uri(want + "/")
                listed = sp.list_prefix(ctx, key_prefix)
                checks["metadata_object_exists_at_location"] = check(
                    any(k.endswith(".metadata.json") for k in listed), "a metadata.json",
                    listed)
        if spec.kind == "replace":
            checks["same_view_uuid"] = check(
                metadata.get("view-uuid") == fixture.get("view_uuid") and not mutate,
                fixture.get("view_uuid"), metadata.get("view-uuid"),
                "CREATE OR REPLACE keeps the view's identity and appends a version")
            checks["two_versions"] = check(len(metadata.get("versions") or []) == 2, 2,
                                           len(metadata.get("versions") or []))
            checks["version_log_two_entries"] = check(
                len(metadata.get("version-log") or []) == 2, 2,
                len(metadata.get("version-log") or []))
            checks["previous_pointer_is_fixture"] = check(
                entry.get("previous_metadata_location") == fixture.get("pointer"),
                fixture.get("pointer"), entry.get("previous_metadata_location"))
        if spec.kind in ("set", "unset"):
            props = metadata.get("properties") or {}
            expected = dict(spec.fixture_properties)
            expected.update(dict(spec.properties))
            for key in spec.unset:
                expected.pop(key, None)
            if mutate:
                expected["k_mutation"] = "present"
            for key, value in expected.items():
                checks[f"property_{key}"] = check(props.get(key) == value, value, props.get(key))
            for key in spec.unset:
                checks[f"property_{key}_absent"] = check(key not in props, "absent",
                                                         props.get(key))
            checks["same_view_uuid"] = check(metadata.get("view-uuid") == fixture.get("view_uuid"),
                                             fixture.get("view_uuid"), metadata.get("view-uuid"))
            checks["pointer_advanced_from_fixture"] = check(
                entry.get("previous_metadata_location") == fixture.get("pointer"),
                fixture.get("pointer"), entry.get("previous_metadata_location"))
        if spec.kind == "show":
            names = sp.catalog_names(ctx, state.namespace)
            listed = [row[1] for row in evidence.get("operation_stdout_rows") or []
                      if len(row) >= 2 and row[0] == state.namespace]
            expected_views = sorted(names.get("views") or [])
            if mutate:
                expected_views = expected_views + ["p4e_mutation_phantom_view"]
            checks["listing_equals_catalog_db_views"] = check(
                sorted(listed) == expected_views, expected_views, sorted(listed),
                "exact: no missing, extra or duplicate identifier; tables excluded")
            checks["fixture_view_listed"] = check(self.name() in listed, self.name(), listed)
        if spec.kind == "show_create":
            text = run.stdout or ""
            stored = _current_sql(metadata)
            checks["stored_sql_in_output"] = check(
                bool(stored) and stored in text and not mutate, stored, text[-600:])
            for key, value in spec.fixture_properties:
                checks[f"property_{key}_in_output"] = check(
                    f"'{key}' = '{value}'" in text, f"'{key}' = '{value}'", text[-600:])
            checks["columns_in_output"] = check(
                all(c in text for c in _schema_names(metadata)), _schema_names(metadata),
                text[-600:])
        if spec.kind == "describe":
            rows = evidence.get("operation_stdout_rows") or []
            described = [(r[0], r[1]) for r in rows if len(r) >= 2 and r[0]
                         and not r[0].startswith("#") and r[0] in _schema_names(metadata)]
            stored = [(f.get("name"), _spark_type(f.get("type"))) for f in _schema_fields(metadata)]
            if mutate:
                stored = stored + [("phantom", "int")]
            checks["columns_and_types_match_metadata"] = check(
                described == stored, stored, described)
            text = run.stdout or ""
            for key, value in spec.fixture_properties:
                checks[f"property_{key}_described"] = check(
                    f"'{key}' = '{value}'" in text, f"'{key}' = '{value}'", text[-400:])
        if spec.kind == "query":
            appended = state.table.rows.append([{k: APPENDED_ROW.get(k)
                                                 for k in state.table.schema.names()}])
            expected = [{k: r.get(k) for k in ("id", "p", "v", "note")}
                        for r in appended.as_dicts()]
            if mutate:
                expected = sp.mutated_rows(expected)
            checks["view_reflects_source_append"] = sp.rows_check(
                expected, evidence.get("view_rows"),
                "view rows after the source append vs the model (base rows + appended)")
            checks["view_definition_unchanged"] = check(
                entry.get("metadata_location") == fixture.get("pointer"),
                fixture.get("pointer"), entry.get("metadata_location"))
        if spec.kind == "rename":
            old = sp.catalog_entry(ctx, state.namespace, self.name())
            checks["old_identifier_absent"] = check(old.get("exists") is False, False,
                                                    old.get("exists"))
            checks["same_metadata_under_new_name"] = check(
                entry.get("metadata_location") == fixture.get("pointer") and not mutate,
                fixture.get("pointer"), entry.get("metadata_location"))
            checks["same_view_uuid"] = check(metadata.get("view-uuid") == fixture.get("view_uuid"),
                                             fixture.get("view_uuid"), metadata.get("view-uuid"))
            checks["renamed_view_rows_match_model"] = sp.rows_check(
                _expected_rows(state, spec.fixture_query), evidence.get("view_rows"))
        return verdict(checks, fixture=fixture, view_rows=evidence.get("view_rows"))

    def check_rejection(self, ctx, state, args, run, jars, prepared=None) -> dict:
        """VIEW.invalid_replace: the previous valid view must be untouched and usable."""
        fixture = (prepared or {}).get("fixture") or {}
        entry = sp.entry_with_metadata(ctx, state.namespace, self.name())
        metadata = entry.get("metadata") or {}
        if not entry.get("readable") or (entry.get("exists") and not metadata):
            return {"mutated": None, "reason": "catalog DB or view metadata unreadable",
                    "entry": {k: entry.get(k) for k in ("readable", "exists")}}
        read = sp.run_sql(ctx, jars, [
            f"SELECT {spark.json_row('id', 'v')} FROM {self.view(state)}"])
        expected = _expected_rows(state, self.spec.fixture_query)
        usable = read.ok and sp.rows_check(expected, read.rows)["passed"]
        unchanged = (entry.get("metadata_location") == fixture.get("pointer")
                     and len(metadata.get("versions") or []) == fixture.get("versions"))
        return {
            "mutated": not (unchanged and usable),
            "pointer_before": fixture.get("pointer"),
            "pointer_after": entry.get("metadata_location"),
            "versions_before": fixture.get("versions"),
            "versions_after": len(metadata.get("versions") or []),
            "previous_view_still_usable": usable,
            "rows_after": read.rows if read.ok else read.stderr.splitlines()[-3:],
            "source": "catalog DB row + view metadata.json + a read of the old view",
        }


def spark_literal(value) -> str:
    from ..base import _literal
    return _literal(value)


def _current_version(metadata: dict) -> dict:
    current = metadata.get("current-version-id")
    for version in metadata.get("versions") or []:
        if version.get("version-id") == current:
            return version
    return {}


def _current_sql(metadata: dict) -> str | None:
    for rep in _current_version(metadata).get("representations") or []:
        if rep.get("type") == "sql":
            return rep.get("sql")
    return None


def _current_dialect(metadata: dict) -> str | None:
    for rep in _current_version(metadata).get("representations") or []:
        if rep.get("type") == "sql":
            return rep.get("dialect")
    return None


def _schema_fields(metadata: dict) -> list[dict]:
    schema_id = _current_version(metadata).get("schema-id")
    for schema in metadata.get("schemas") or []:
        if schema.get("schema-id") == schema_id:
            return list(schema.get("fields") or [])
    return []


def _schema_names(metadata: dict) -> list[str]:
    return [f.get("name") for f in _schema_fields(metadata)]


def _spark_type(iceberg_type) -> str:
    return {"int": "int", "long": "bigint", "string": "string", "boolean": "boolean",
            "double": "double", "float": "float"}.get(iceberg_type, str(iceberg_type))


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = tuple(ViewOp(op) for op in sorted(SPECS))
