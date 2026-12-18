"""Batch A (core data plane) shared machinery: fixtures, independent oracles, adapter.

Phase 4 Step 4, Batch A. One parameterised adapter, `DataPlaneAdapter`, serves the
TABLE, NS, WRITE, READ, DELETE, UPDATE and MERGE families. Each operation is an
`OpSpec` value (its SQL, its fixture, its abstract effect and its oracle), not a
hand-written class. The registry skips this module (leading underscore); the family
modules import it.

How an operation is executed (hooks in `runner/execute.py`, ``ADAPTER_HOOKS``):

1. ``prepare_fixture`` builds the fixture the operation needs on top of the plan's
   root, then **validates it from independent sources** (the catalog DB row in
   Postgres, metadata.json and the object listing in object storage) before anything
   relies on it. A fixture that fails validation is ``BLOCKED_FIXTURE``.
2. The operation runs on the pinned client (Spark SQL, or the DataFrame API through
   a PySpark driver on the same Spark runtime and jars).
3. ``observe_success`` compares the abstract model's prediction with what
   independent sources show: a fresh client's read of the rows, metadata.json
   (format, UUID, schema field ids, partition specs, sort orders, refs, properties,
   snapshots and their summaries), the object listing (which data, delete and
   deletion-vector files appeared or vanished, and their file formats), the catalog
   DB (namespaces, namespace properties, table entries) and, where it is the
   assertion, the REST listing seen by a fresh non-Spark client. "Exit code 0" is
   never the oracle.
4. ``observe_rejection`` adds the no-forbidden-mutation checks the generic table
   check cannot see (another table, a namespace's properties).

**Layout control (F-03).** A row-level DELETE/UPDATE/MERGE on files that each hold
only matching rows becomes a whole-file metadata delete, so the same SQL produces a
different physical result depending on layout. Every copy-on-write or merge-on-read
operation here first rewrites the table into a single data file (``single_file``) and
validates that layout, and its oracle asserts the representation that follows.

**Search (D19).** Every adapter here takes part in the generated-history search.
Where its statements, fixture or oracle hold is stated per state by `model_contract`
(``adapters/contracts.py``): the base-column binding, each fixture component's
precondition (`FIXTURE_COMPONENTS`), and the row change a physical oracle needs. A
step whose successor is not modelled declares ``OpSpec.successor_limitation`` and
may only end a history. Growth is bounded by the coverage-guided search's budget
(``planner/workloads.py``), not by excluding adapters.
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
from dataclasses import dataclass, field, replace
from typing import Callable, Iterable

from ...runner import timing
from ...oracles import catalog as catalog_oracle
from ...oracles import storage as storage_oracle
from ...planner.state import (
    ArtifactExpectation,
    PlanningState,
    SchemaField,
    SchemaModel,
    TableState,
    TypedMultiset,
)
from .. import contracts, spark
from ..base import (
    Applicability,
    BaseAdapter,
    Capability,
    CapabilityDecision,
    Decision,
    Effect,
    _literal,
)

COLS = ("id", "p", "v", "note")
SPARK_DOCS = {
    "ddl": "https://iceberg.apache.org/docs/1.10.1/spark-ddl/",
    "writes": "https://iceberg.apache.org/docs/1.10.1/spark-writes/",
    "queries": "https://iceberg.apache.org/docs/1.10.1/spark-queries/",
    "procedures": "https://iceberg.apache.org/docs/1.10.1/spark-procedures/",
    "config": "https://iceberg.apache.org/docs/1.10.1/spark-configuration/",
    "spark_ns": "https://spark.apache.org/docs/3.5.5/sql-ref-syntax-ddl-create-database.html",
    "branching": "https://iceberg.apache.org/docs/1.10.1/branching/",
    "functions": "https://iceberg.apache.org/docs/1.10.1/spark-queries/#querying-with-sql",
}


# ----------------------------------------------------------------------------
# Small value helpers
# ----------------------------------------------------------------------------

def canon(value: object) -> str:
    """A hashable, order-independent rendering, for comparing facts as rows."""
    return json.dumps(value, sort_keys=True, default=str)


def fact(name: str, value: object) -> dict:
    return {"fact": name, "value": canon(value)}


def values_sql(rows: Iterable[dict], cols: Iterable[str] = COLS) -> str:
    cols = tuple(cols)
    return ", ".join("(" + ", ".join(_literal(r.get(c)) for c in cols) + ")" for r in rows)


def row(id_: int, p: str | None, v: int | None, note: str | None) -> dict:
    return {"id": id_, "p": p, "v": v, "note": note}


def rows_of(state: PlanningState) -> list[dict]:
    return state.table.rows.as_dicts()


def with_rows(state: PlanningState, rows: list[dict], kind: str | None = None) -> PlanningState:
    table = replace(state.table, rows=TypedMultiset.from_dicts(rows))
    if kind:
        table = table.with_snapshot(kind, len(table.snapshot_history) + 1)
    return state.with_table(table)


def with_snapshot(state: PlanningState, kind: str) -> PlanningState:
    table = state.table.with_snapshot(kind, len(state.table.snapshot_history) + 1)
    return state.with_table(table)


def parse_text_rows(stdout: str) -> list[list[str]]:
    """spark-sql prints result rows on stdout, tab separated (logs go to stderr)."""
    out = []
    for line in (stdout or "").splitlines():
        if not line.strip() or line.lstrip().startswith("{"):
            continue
        out.append(line.split("\t"))
    return out


# ----------------------------------------------------------------------------
# Independent observation (never through the Spark client under test)
# ----------------------------------------------------------------------------

class Unreadable(Exception):
    """An independent source could not be read: the oracle is not established."""


class Probe:
    """Reads the catalog DB, object storage and REST, and runs fixture SQL."""

    def __init__(self, ctx, jars: str) -> None:
        self.ctx = ctx
        self.jars = jars

    # -- client (fixture producer only; never an oracle) ----------------------
    def sql(self, statements: list[str]):
        return spark.run_sql(self.ctx.spark_container, ";\n".join(statements) + ";",
                             self.jars)

    # -- catalog database (authoritative, not the server under test) ----------
    def psql(self, query: str) -> list[list[str]]:
        completed = subprocess.run(
            ["docker", "exec", self.ctx.db_container, "psql", "-U", "iceberg", "-d",
             "iceberg_catalog", "-At", "-F", "\t", "-c", query],
            capture_output=True, text=True, timeout=60,
        )
        if completed.returncode != 0:
            raise Unreadable(f"catalog DB query failed: {completed.stderr.strip()[:200]}")
        return [line.split("\t") for line in completed.stdout.splitlines() if line]

    def namespaces(self) -> set[str]:
        rows = self.psql("select distinct namespace from iceberg_namespace_properties "
                         "union select distinct table_namespace from iceberg_tables")
        return {r[0] for r in rows}

    def ns_properties(self, namespace: str) -> dict[str, str] | None:
        rows = self.psql(
            "select property_key, property_value from iceberg_namespace_properties "
            f"where namespace = '{namespace}'")
        if not rows:
            return None
        return {r[0]: (r[1] if len(r) > 1 else "") for r in rows}

    def tables(self, namespace: str) -> set[str]:
        rows = self.psql("select table_name from iceberg_tables "
                         f"where table_namespace = '{namespace}'")
        return {r[0] for r in rows}

    def table_names(self, namespace: str) -> set[str]:
        """Tables only. ``tables`` also returns views (iceberg_tables holds both); SHOW
        TABLES lists tables only (MEASURED, Step 5, RL-0057)."""
        rows = self.psql("select table_name from iceberg_tables "
                         f"where table_namespace = '{namespace}' "
                         "and coalesce(iceberg_type, 'TABLE') <> 'VIEW'")
        return {r[0] for r in rows}

    def pointer(self, namespace: str, table: str) -> str | None:
        rows = self.psql("select metadata_location from iceberg_tables where "
                         f"table_namespace = '{namespace}' and table_name = '{table}'")
        return rows[0][0] if rows else None

    # -- object storage --------------------------------------------------------
    def metadata_at(self, location: str) -> dict:
        try:
            return storage_oracle.read_table_metadata(
                self.ctx.object_store_container, location,
                access_key=self.ctx.access_key, secret_key=self.ctx.secret_key)
        except storage_oracle.StorageError as exc:
            raise Unreadable(str(exc)[:300]) from exc

    def metadata(self, namespace: str, table: str) -> dict | None:
        location = self.pointer(namespace, table)
        return self.metadata_at(location) if location else None

    def objects(self, prefix: str) -> list[str]:
        try:
            return sorted(storage_oracle.list_objects(
                self.ctx.object_store_container, self.ctx.bucket, prefix=prefix,
                access_key=self.ctx.access_key, secret_key=self.ctx.secret_key))
        except storage_oracle.StorageError as exc:
            raise Unreadable(str(exc)[:300]) from exc

    def object_exists(self, uri: str) -> bool:
        bucket, key = storage_oracle.parse_s3_uri(uri)
        try:
            return storage_oracle.object_exists(
                self.ctx.object_store_container, bucket, key,
                access_key=self.ctx.access_key, secret_key=self.ctx.secret_key)
        except storage_oracle.StorageError as exc:
            raise Unreadable(str(exc)[:300]) from exc

    # -- a fresh non-Spark client of the server under test --------------------
    def rest_namespaces(self) -> list[str]:
        try:
            return [".".join(n) for n in catalog_oracle.list_namespaces(self.ctx.rest_url)]
        except catalog_oracle.CatalogError as exc:
            raise Unreadable(str(exc)[:300]) from exc


def table_snapshot(probe: Probe, namespace: str, table: str) -> dict:
    """Pointer, metadata facts and the object listing of one table, right now."""
    location = probe.pointer(namespace, table)
    out: dict = {"pointer": location, "objects": probe.objects(f"{namespace}/{table}/")}
    if location:
        meta = probe.metadata_at(location)
        out["uuid"] = meta.get("table-uuid")
        out["current"] = meta.get("current-snapshot-id")
        out["snapshot_ids"] = [s.get("snapshot-id") for s in meta.get("snapshots") or []]
        out["refs"] = {k: v.get("snapshot-id") for k, v in (meta.get("refs") or {}).items()}
        out["metadata"] = meta
    return out


def current_summary(meta: dict) -> dict:
    current = meta.get("current-snapshot-id")
    for snapshot in meta.get("snapshots") or []:
        if snapshot.get("snapshot-id") == current:
            return dict(snapshot.get("summary") or {})
    return {}


def snapshot_by_id(meta: dict, snapshot_id) -> dict:
    for snapshot in meta.get("snapshots") or []:
        if snapshot.get("snapshot-id") == snapshot_id:
            return snapshot
    return {}


def file_kinds(keys: Iterable[str]) -> dict[str, list[str]]:
    """Data / delete / DV files under ``data/``, by the client-independent signal."""
    out: dict[str, list[str]] = {"data": [], "position_delete": [], "dv": [],
                                 "delete_other": []}
    for key in keys:
        if "/data/" not in key:
            continue
        name = key.rsplit("/", 1)[-1]
        if name.endswith(".puffin"):
            out["dv"].append(key)
        elif "-deletes." in name:
            out["position_delete"].append(key)
        elif "delete" in name:
            out["delete_other"].append(key)
        else:
            out["data"].append(key)
    return out


def ext(key: str) -> str:
    return key.rsplit(".", 1)[-1]


def schema_fields(meta: dict, schema_id: int | None = None) -> list[dict]:
    schemas = meta.get("schemas") or []
    wanted = meta.get("current-schema-id") if schema_id is None else schema_id
    schema = next((s for s in schemas if s.get("schema-id") == wanted),
                  schemas[-1] if schemas else {})
    return [{"id": f.get("id"), "name": f.get("name"),
             "type": f.get("type") if isinstance(f.get("type"), str) else canon(f.get("type")),
             "required": bool(f.get("required"))}
            for f in schema.get("fields") or []]


def default_spec(meta: dict) -> list[dict]:
    wanted = meta.get("default-spec-id")
    for spec in meta.get("partition-specs") or []:
        if spec.get("spec-id") == wanted:
            names = {f["id"]: f["name"] for f in schema_fields(meta)}
            return [{"source": names.get(f.get("source-id")), "transform": f.get("transform")}
                    for f in spec.get("fields") or []]
    return []


def model_fields(schema: SchemaModel) -> list[dict]:
    return [{"id": f.field_id, "name": f.name, "type": f.type, "required": f.required}
            for f in schema.fields]


# ----------------------------------------------------------------------------
# Fixtures
# ----------------------------------------------------------------------------

_EXCEPTION_LINE = re.compile(r"^[a-z][\w$]*(\.[\w$]+)+(Exception|Error): \S")


def root_causes(stderr: str, limit: int = 6) -> list[str]:
    """Every distinct ``Caused by:`` line of a Java stderr, in order (RL-0085).

    Read from the raw text: Spark prints enough generic ERROR lines that a capped
    exception summary can end before the first ``Caused by``."""
    out: list[str] = []
    for line in (stderr or "").splitlines():
        line = line.strip()
        # 'Caused by: X: m', or a bare exception line 'java.lang.FooException: m'
        # (MEASURED: Spark prints main's v4 refusal as a bare line, no 'Caused by').
        if (line.startswith("Caused by:") or _EXCEPTION_LINE.match(line)) \
                and "SparkException" not in line and line[:400] not in out:
            out.append(line[:400])
            if len(out) >= limit:
                break
    return out


def fixture_failure_causes(causes: list[str], head: int = 3, roots: int = 5) -> list[str]:
    """The first summary lines AND every distinct root cause (RL-0085).

    Spark prints its generic "write ... is aborting" ERROR lines first; the line that
    says why ("Caused by: ...UnsupportedOperationException: Cannot remove data files in
    v4") comes later. Keeping only the first three lost it, so a fixture failure could
    not be attributed.
    """
    out = list(causes[:head])
    for line in causes[head:]:
        if line.lstrip().startswith("Caused by") and line not in out:
            out.append(line)
            if len(out) >= head + roots:
                break
    return out


@dataclass
class FixtureRun:
    """What one fixture recipe did and whether it validated."""

    probe: Probe
    state: PlanningState
    args: dict
    sql: list[str] = field(default_factory=list)
    checks: list[dict] = field(default_factory=list)
    bindings: dict = field(default_factory=dict)
    captured: dict = field(default_factory=dict)
    helper: list[dict] = field(default_factory=list)
    failed: str = ""

    def run(self, statements: list[str], what: str) -> bool:
        self.sql.extend(statements)
        result = self.probe.sql(statements)
        if not result.ok:
            from ...runner import v4_verdicts
            causes = v4_verdicts.exception_summary(result.stderr or "")
            found = fixture_failure_causes(causes)
            found += [c for c in root_causes(result.stderr or "") if c not in found]
            self.failed = f"{what}: fixture SQL failed: {found}"
            return False
        return True

    def check(self, name: str, passed: bool, expected=None, actual=None) -> bool:
        self.checks.append({"name": name, "passed": bool(passed), "expected": expected,
                            "actual": actual})
        if not passed and not self.failed:
            self.failed = f"fixture validation failed: {name}"
        return bool(passed)


def fq(state: PlanningState, table: str | None = None) -> str:
    return f"{state.namespace}.{table or state.table_name}"


def _drop_table(fr: FixtureRun, name: str) -> None:
    # PURGE first; a plain DROP is the fallback so a stale fixture is always removable
    # (MEASURED in gate 8: PURGE cannot enumerate files whose metadata is gone).
    if not fr.probe.sql([f"DROP TABLE IF EXISTS {name} PURGE"]).ok:
        if not fr.probe.sql([f"DROP TABLE IF EXISTS {name}"]).ok:
            # RL-0111 (auditor B-03): the client under test could not drop it (e.g. a
            # table another release wrote that it cannot load). The harness owns the
            # catalog database: remove the row there, as RL-0087 does for the root
            # table, and record it -- never a silent failure.
            namespace, _, table = name.rpartition(".")
            removed = _clear_catalog_row(fr.probe.ctx, namespace, table)
            fr.sql.append(f"-- HARNESS: catalog row of {name} removed ({removed})")
    fr.sql.append(f"DROP TABLE IF EXISTS {name} PURGE")


def _clear_catalog_row(ctx, namespace: str, table: str) -> str:
    def lit(v: str) -> str:
        return "'" + str(v).replace("'", "''") + "'"
    done = subprocess.run(
        ["docker", "exec", ctx.db_container, "psql", "-U", "iceberg", "-d",
         "iceberg_catalog", "-At", "-c",
         f"DELETE FROM iceberg_tables WHERE table_namespace = {lit(namespace)} "
         f"AND table_name = {lit(table)} RETURNING metadata_location"],
        capture_output=True, text=True, timeout=60)
    return ("ok: " + ",".join(done.stdout.split())) if done.returncode == 0 \
        else "FAILED: " + done.stderr.strip()[:200]


def fx_absent_tables(fr: FixtureRun, names: Iterable[str]) -> bool:
    ns = fr.state.namespace
    for name in names:
        _drop_table(fr, f"{ns}.{name}")
    present = fr.probe.tables(ns)
    return fr.check("target tables absent in the catalog DB",
                    not (set(names) & present), sorted(names), sorted(set(names) & present))


def fx_reset_namespaces(fr: FixtureRun, spec: dict) -> bool:
    """Drop then (re)create the namespaces an NS case owns. ``spec`` maps namespace ->
    {"props": {...}, "tables": [...]} or None for "must be absent"."""
    owned = sorted(spec, key=lambda n: -n.count("."))
    for ns in owned:
        for table in sorted(fr.probe.tables(ns)):
            _drop_table(fr, f"{ns}.{table}")
    for ns in sorted(fr.probe.namespaces(), key=lambda n: -n.count(".")):
        if any(ns == o or ns.startswith(o + ".") for o in owned):
            for table in sorted(fr.probe.tables(ns)):
                _drop_table(fr, f"{ns}.{table}")
            fr.run([f"DROP NAMESPACE IF EXISTS {ns}"], f"drop namespace {ns}")
    create = []
    for ns in sorted(spec, key=lambda n: n.count(".")):
        if spec[ns] is None:
            continue
        props = spec[ns].get("props") or {}
        clause = (" WITH PROPERTIES (" + ", ".join(
            f"'{k}'='{v}'" for k, v in sorted(props.items())) + ")") if props else ""
        create.append(f"CREATE NAMESPACE {ns}{clause}")
        for table in spec[ns].get("tables") or []:
            create.append(f"CREATE TABLE {ns}.{table} (id INT) USING iceberg")
            create.append(f"INSERT INTO {ns}.{table} VALUES (1), (2)")
    if create and not fr.run(create, "create namespaces"):
        return False
    present = fr.probe.namespaces()
    for ns, want in spec.items():
        if want is None:
            fr.check(f"namespace {ns} absent (catalog DB)", ns not in present, False,
                     ns in present)
            continue
        props = fr.probe.ns_properties(ns) or {}
        fr.check(f"namespace {ns} present (catalog DB)", ns in present, True, ns in present)
        for key, value in (want.get("props") or {}).items():
            fr.check(f"namespace {ns} property {key}", props.get(key) == value, value,
                     props.get(key))
        tables = fr.probe.tables(ns)
        for table in want.get("tables") or []:
            fr.check(f"table {ns}.{table} present (catalog DB)", table in tables, True,
                     table in tables)
        fr.captured[f"props:{ns}"] = props
        fr.captured[f"pointers:{ns}"] = {t: fr.probe.pointer(ns, t) for t in tables}
    return not fr.failed


def fx_single_file(fr: FixtureRun, props: dict | None = None) -> bool:
    """Rewrite the target into ONE data file (F-03), optionally setting properties."""
    t = fq(fr.state)
    statements = []
    if props:
        statements.append(f"ALTER TABLE {t} SET TBLPROPERTIES (" + ", ".join(
            f"'{k}'='{v}'" for k, v in sorted(props.items())) + ")")
    statements.append(f"INSERT OVERWRITE {t} SELECT /*+ COALESCE(1) */ * FROM {t}")
    if not fr.run(statements, "single-file layout"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    summary = current_summary(meta)
    n_rows = len(fr.state.table.rows)
    fr.check("single live data file (F-03 layout control)",
             summary.get("total-data-files") == "1", "1", summary.get("total-data-files"))
    fr.check("live record count equals the model",
             summary.get("total-records") == str(n_rows), str(n_rows),
             summary.get("total-records"))
    fr.check("no live delete files", summary.get("total-delete-files", "0") == "0", "0",
             summary.get("total-delete-files"))
    for key, value in (props or {}).items():
        actual = (meta.get("properties") or {}).get(key)
        fr.check(f"table property {key}", actual == value, value, actual)
    return not fr.failed


def model_single_file(state: PlanningState, args: dict) -> PlanningState:
    return with_snapshot(state, "overwrite")


def fx_partitioned(fr: FixtureRun) -> bool:
    """Identity partition on ``p``; every live file rewritten into that spec."""
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} ADD PARTITION FIELD p",
                   f"INSERT OVERWRITE {t} SELECT * FROM {t}"], "partitioned"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    spec = default_spec(meta)
    fr.check("default spec is identity(p)", spec == [{"source": "p", "transform": "identity"}],
             [{"source": "p", "transform": "identity"}], spec)
    distinct = sorted({r["p"] for r in rows_of(fr.state)}, key=str)
    summary = current_summary(meta)
    fr.check("live files are one per partition value",
             summary.get("total-data-files") == str(len(distinct)), str(len(distinct)),
             summary.get("total-data-files"))
    return not fr.failed


def add_partition_field(state: PlanningState, column: str, transform: str) -> PlanningState:
    """``ALTER TABLE ... ADD PARTITION FIELD`` in the model, through Batch B's
    evolution state, so spec ids, partition field ids and the default name agree with
    what the evolution adapters predict for any later step (D19; before, only the
    bare `PartitionModel` moved and a later PART/SCHEMA oracle in the same history
    would have asserted a stale default spec id)."""
    from ._evolution import current_spec, field_id, new_partition_field, set_spec
    from .part import _default_add_name

    table = state.table
    fmt = table.format_version
    source = field_id(table, column)
    if source is None:  # pragma: no cover - excluded by the base-column contract
        raise ValueError(f"no column {column!r} to partition by")
    name = _default_add_name(column, transform)
    new = new_partition_field(table, name, transform, source, fmt)
    return state.with_table(set_spec(table, current_spec(table) + (new,), fmt))


def model_partitioned(state: PlanningState, args: dict) -> PlanningState:
    return with_snapshot(add_partition_field(state, "p", "identity"), "overwrite")


EVOLVED_ROWS = (row(5, "a", 50, "e5"), row(6, "b", 60, "e6"))


def fx_evolved_partition(fr: FixtureRun) -> bool:
    """Old files stay in spec 0; new rows land in the identity(p) spec."""
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} ADD PARTITION FIELD p",
                   f"INSERT INTO {t} VALUES {values_sql(EVOLVED_ROWS)}"], "evolved partition"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    specs = meta.get("partition-specs") or []
    fr.check("two partition specs retained", len(specs) == 2, 2, len(specs))
    keys = fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/")
    data = file_kinds(keys)["data"]
    fr.check("files exist in both specs",
             any("/p=" in k for k in data) and any("/p=" not in k for k in data),
             True, [k.rsplit("/", 2)[-2:] for k in data])
    return not fr.failed


def model_evolved_partition(state: PlanningState, args: dict) -> PlanningState:
    state = add_partition_field(state, "p", "identity")
    return with_rows(state, rows_of(state) + [dict(r) for r in EVOLVED_ROWS], "append")


EVOLVED_SCHEMA_ROW = {"id": 5, "p": "b", "value": 50, "note": "n5", "extra": "e5"}


def fx_evolved_schema(fr: FixtureRun) -> bool:
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} RENAME COLUMN v TO value",
                   f"ALTER TABLE {t} ADD COLUMN extra STRING",
                   f"INSERT INTO {t} VALUES {values_sql([EVOLVED_SCHEMA_ROW], ('id', 'p', 'value', 'note', 'extra'))}"],
                  "evolved schema"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    ids = {f["name"]: f["id"] for f in schema_fields(meta)}
    expected = {f.name: f.field_id for f in model_evolved_schema(fr.state, {}).table.schema.fields}
    fr.check("field ids after rename/add (metadata.json)", ids == expected, expected, ids)
    return not fr.failed


def model_evolved_schema(state: PlanningState, args: dict) -> PlanningState:
    schema = state.table.schema.rename("v", "value").add("extra", "string")
    rows = [dict({("value" if k == "v" else k): v for k, v in r.items()}, extra=None)
            for r in rows_of(state)] + [dict(EVOLVED_SCHEMA_ROW)]
    table = replace(state.table, schema=schema)
    return with_rows(state.with_table(table), rows, "append")


BRANCH = "ba_b1"
#: RL-0097: every write to BRANCH ends a generated history (see contracts).
BRANCH_HEAD_LIMIT = contracts.reason(
    "BRANCH_HEAD_UNTRACKED", f"the write moved branch {BRANCH} to a snapshot the model "
    "does not track")
TAG = "ba_tag"
TAGGED_EXTRA = row(5, "b", 50, "after-tag")


def fx_branched(fr: FixtureRun, wap: bool = False) -> bool:
    t = fq(fr.state)
    statements = [f"ALTER TABLE {t} CREATE BRANCH {BRANCH}"]
    if wap:
        statements.append(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.wap.enabled'='true')")
    if not fr.run(statements, "branched"):
        return False
    snap = table_snapshot(fr.probe, fr.state.namespace, fr.state.table_name)
    refs = snap.get("refs") or {}
    fr.check("branch created at main's snapshot", refs.get(BRANCH) == refs.get("main")
             and refs.get(BRANCH) is not None, refs.get("main"), refs.get(BRANCH))
    fr.captured["refs_before"] = refs
    return not fr.failed


def model_branched(state: PlanningState, args: dict) -> PlanningState:
    current = state.table.current_snapshot
    return state.with_table(state.table.add_ref(BRANCH, current.token if current else ""))


def fx_tagged(fr: FixtureRun) -> bool:
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} CREATE TAG {TAG}",
                   f"INSERT INTO {t} VALUES {values_sql([TAGGED_EXTRA])}"], "tagged"):
        return False
    snap = table_snapshot(fr.probe, fr.state.namespace, fr.state.table_name)
    refs = snap.get("refs") or {}
    fr.check("tag points at the pre-write snapshot",
             refs.get(TAG) is not None and refs.get(TAG) != refs.get("main"),
             "tag != main", refs)
    return not fr.failed


def model_tagged(state: PlanningState, args: dict) -> PlanningState:
    current = state.table.current_snapshot
    state = state.with_table(state.table.add_ref(TAG, current.token if current else ""))
    return with_rows(state, rows_of(state) + [dict(TAGGED_EXTRA)], "append")


def fx_history(fr: FixtureRun) -> bool:
    """Bind the first snapshot's id and a timestamp strictly between it and the next."""
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    snaps = meta.get("snapshots") or []
    fr.check("at least two append snapshots (the base root's two commits)",
             len(snaps) >= 2 and all((s.get("summary") or {}).get("operation") == "append"
                                     for s in snaps[:2]), ">=2 appends",
             [(s.get("summary") or {}).get("operation") for s in snaps])
    if len(snaps) >= 2:
        first, second = snaps[0], snaps[1]
        fr.check("first commit holds the first base batch",
                 (first.get("summary") or {}).get("total-records") == "2", "2",
                 (first.get("summary") or {}).get("total-records"))
        t1, t2 = first.get("timestamp-ms"), second.get("timestamp-ms")
        fr.check("distinct commit timestamps", isinstance(t1, int) and isinstance(t2, int)
                 and t2 > t1, "t2 > t1", [t1, t2])
        fr.bindings["snap1"] = str(first.get("snapshot-id"))
        if isinstance(t1, int) and isinstance(t2, int):
            fr.bindings["ts1_ms"] = str(t1 + (t2 - t1) // 2)
    return not fr.failed


def fx_expired(fr: FixtureRun) -> bool:
    if not fx_history(fr):
        return False
    t = fq(fr.state)
    snap1 = fr.bindings["snap1"]
    if not fr.run([f"CALL {spark.CATALOG}.system.expire_snapshots(table => '{t}', "
                   f"snapshot_ids => array({snap1}L))"], "expire the first snapshot"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    ids = [str(s.get("snapshot-id")) for s in meta.get("snapshots") or []]
    fr.check("first snapshot no longer in metadata.json", snap1 not in ids, "absent", ids)
    return not fr.failed


AUX_TYPED = "ba_typed"
TYPED_COLS = ("k", "s", "d", "dt", "b", "dbl", "bi")
TYPED_DDL = "k INT, s STRING, d DECIMAL(10,2), dt DATE, b BOOLEAN, dbl DOUBLE, bi BIGINT"
TYPED_ROWS = (
    {"k": 1, "s": "iceberg", "d": 12.34, "dt": "2024-01-15", "b": True, "dbl": 1.5, "bi": 10000000000},
    {"k": 2, "s": None, "d": None, "dt": None, "b": None, "dbl": None, "bi": None},
    {"k": None, "s": "nullkey", "d": 0.5, "dt": "1970-01-01", "b": False, "dbl": -2.25, "bi": -1},
    {"k": 34, "s": "abcdef", "d": 99.99, "dt": "2000-02-29", "b": True, "dbl": 0.0, "bi": 7},
)


def _typed_value_sql(col: str, value) -> str:
    if value is None:
        return "NULL"
    if col == "dt":
        return f"DATE '{value}'"
    if col == "d":
        return f"CAST({value} AS DECIMAL(10,2))"
    if col == "bi":
        return f"{value}L"
    return _literal(value)


def typed_values_sql(rows) -> str:
    return ", ".join("(" + ", ".join(_typed_value_sql(c, r[c]) for c in TYPED_COLS) + ")"
                     for r in rows)


def fx_aux_table(fr: FixtureRun, name: str, ddl: str, insert_values: str, expected_rows: int,
                 props: dict | None = None) -> bool:
    ns = fr.state.namespace
    fmt = fr.state.table.format_version or 2
    _drop_table(fr, f"{ns}.{name}")
    all_props = {"format-version": str(fmt), **(props or {})}
    clause = ", ".join(f"'{k}'='{v}'" for k, v in sorted(all_props.items()))
    if not fr.run([f"CREATE TABLE {ns}.{name} ({ddl}) USING iceberg TBLPROPERTIES ({clause})",
                   f"INSERT INTO {ns}.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                   f"{insert_values}"], f"aux table {name}"):
        return False
    meta = fr.probe.metadata(ns, name) or {}
    summary = current_summary(meta)
    fr.check(f"aux table {name} in catalog DB with {expected_rows} rows",
             summary.get("total-records") == str(expected_rows), str(expected_rows),
             summary.get("total-records"))
    fr.check(f"aux table {name} at format V{fmt}", meta.get("format-version") == fmt, fmt,
             meta.get("format-version"))
    fr.captured[f"aux:{name}"] = table_snapshot(fr.probe, ns, name)
    return not fr.failed


def fx_typed(fr: FixtureRun) -> bool:
    return fx_aux_table(fr, AUX_TYPED, TYPED_DDL, typed_values_sql(TYPED_ROWS), len(TYPED_ROWS))


AUX_NESTED = "ba_nested"
NESTED_DDL = "id INT, s STRUCT<a: INT, b: STRING>, arr ARRAY<INT>, m MAP<STRING, INT>"
NESTED_ROWS = (
    {"id": 1, "s": {"a": 10, "b": "x"}, "arr": [1, 2, 3], "m": {"k": 7, "z": 8}},
    {"id": 2, "s": {"a": 20, "b": None}, "arr": [], "m": {"k": 9}},
)


def nested_values_sql(rows) -> str:
    def one(r):
        arr = "array(" + ", ".join(str(x) for x in r["arr"]) + ")" if r["arr"] else "CAST(array() AS ARRAY<INT>)"
        m = "map(" + ", ".join(f"'{k}', {v}" for k, v in r["m"].items()) + ")"
        s = f"named_struct('a', {r['s']['a']}, 'b', {_literal(r['s']['b'])})"
        return f"({r['id']}, {s}, {arr}, {m})"
    return ", ".join(one(r) for r in rows)


def fx_nested(fr: FixtureRun) -> bool:
    return fx_aux_table(fr, AUX_NESTED, NESTED_DDL, nested_values_sql(NESTED_ROWS), len(NESTED_ROWS))


AUX_OTHER = "ba_other"
OTHER_ROWS = (row(100, "o", 1000, "other"),)


def fx_two_tables(fr: FixtureRun) -> bool:
    return fx_aux_table(fr, AUX_OTHER, "id INT NOT NULL, p STRING, v INT, note STRING",
                        values_sql(OTHER_ROWS), len(OTHER_ROWS))


def fx_mor_delete(fr: FixtureRun, where: str, expect: str) -> bool:
    """A Spark merge-on-read DELETE on the single-file layout, as a fixture producer."""
    t = fq(fr.state)
    before = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    if not fr.run([f"ALTER TABLE {t} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
                   f"DELETE FROM {t} WHERE {where}"], "merge-on-read delete"):
        return False
    after = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    kinds = file_kinds(after - before)
    fr.check(f"{expect} written (object storage)", bool(kinds[expect]), f">=1 {expect}",
             {k: len(v) for k, v in kinds.items()})
    fr.check("no data file written by the delete", not kinds["data"], [], kinds["data"])
    return not fr.failed


def fx_equality_delete(fr: FixtureRun, column: str, value: str) -> bool:
    """Equality delete written by the pinned Java fixture helper (gate 8, T5)."""
    from pathlib import Path

    from ...services import fixture_helper
    repo = Path(__file__).resolve().parents[4]
    source = repo / "infra" / "fixture-helper" / "FixtureHelper.java"
    release = fr.probe.ctx.client_release or ""
    before = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    try:
        built = fixture_helper.build(fr.probe.ctx.spark_container, source, release)
        if not built.get("compiled"):
            fr.failed = f"fixture helper does not compile for {release}"
            fr.helper.append(built)
            return False
        result = fixture_helper.run(
            fr.probe.ctx.spark_container, release, "equality-delete",
            namespace=fr.state.namespace, table=fr.state.table_name,
            equality_columns=column, values=f"{column}={value}",
            rest_uri="http://rest:8181", s3_endpoint="http://object-store:9000",
            access_key=fr.probe.ctx.access_key, secret_key=fr.probe.ctx.secret_key)
    except fixture_helper.HelperError as exc:
        fr.failed = f"fixture helper error: {exc}"
        return False
    fr.helper.append(result.as_dict())
    if not result.ok:
        fr.failed = f"fixture helper did not write an equality delete: {result.status}"
        return False
    after = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    new = file_kinds(after - before)
    fr.check("one new delete file (object storage)", len(new["position_delete"] + new["delete_other"]) >= 1,
             ">=1", {k: len(v) for k, v in new.items()})
    fr.check("helper reports EQUALITY_DELETES content",
             (result.payload or {}).get("delete_file_content") == "EQUALITY_DELETES",
             "EQUALITY_DELETES", (result.payload or {}).get("delete_file_content"))
    fr.check("no data file written", not new["data"], [], new["data"])
    return not fr.failed


def fx_unregistered(fr: FixtureRun) -> bool:
    """A table's metadata.json left in storage after a plain (non-purge) DROP."""
    ns = fr.state.namespace
    src = "ba_regsrc"
    _drop_table(fr, f"{ns}.{src}")
    if not fr.run([f"CREATE TABLE {ns}.{src} USING iceberg TBLPROPERTIES "
                   f"('format-version'='{fr.state.table.format_version or 2}') AS "
                   f"SELECT * FROM {fq(fr.state)}"], "registration source"):
        return False
    location = fr.probe.pointer(ns, src)
    meta = fr.probe.metadata_at(location) if location else {}
    if not fr.run([f"DROP TABLE {ns}.{src}"], "unregister (drop without purge)"):
        return False
    fr.check("source no longer in the catalog DB", fr.probe.pointer(ns, src) is None, None,
             fr.probe.pointer(ns, src))
    fr.check("its metadata.json still in object storage",
             bool(location) and fr.probe.object_exists(location), True, location)
    fr.bindings["metadata"] = location or ""
    fr.captured["registered_uuid"] = meta.get("table-uuid")
    return not fr.failed


def fx_format_files(fr: FixtureRun, file_format: str) -> bool:
    """Every live data file rewritten in ``file_format`` (another write path)."""
    t = fq(fr.state)
    before = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    if not fr.run([f"ALTER TABLE {t} SET TBLPROPERTIES ('write.format.default'='{file_format}')",
                   f"INSERT OVERWRITE {t} SELECT /*+ COALESCE(1) */ * FROM {t}"],
                  f"{file_format} files"):
        return False
    after = set(fr.probe.objects(f"{fr.state.namespace}/{fr.state.table_name}/data/"))
    new = file_kinds(after - before)["data"]
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    summary = current_summary(meta)
    fr.check(f"live data files are .{file_format} (object storage)",
             bool(new) and all(ext(k) == file_format for k in new)
             and summary.get("total-data-files") == str(len(new)),
             f"all .{file_format}", [ext(k) for k in new])
    return not fr.failed


def fx_sorted(fr: FixtureRun) -> bool:
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} WRITE ORDERED BY v"], "sort order"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    order = sort_order(meta)
    fr.check("default sort order is v ASC", order == [["v", "asc"]], [["v", "asc"]], order)
    return not fr.failed


def sort_order(meta: dict) -> list[list[str]]:
    names = {f["id"]: f["name"] for f in schema_fields(meta)}
    wanted = meta.get("default-sort-order-id")
    for order in meta.get("sort-orders") or []:
        if order.get("order-id") == wanted:
            return [[names.get(f.get("source-id")), f.get("direction")]
                    for f in order.get("fields") or []]
    return []


# ----------------------------------------------------------------------------
# The parameterised adapter
# ----------------------------------------------------------------------------

#: A fixture recipe: (run, model). ``run(fr)`` builds and validates in the real
#: system; ``model(state, args)`` is its abstract effect on the planner's state.
FixtureFn = Callable[[FixtureRun], bool]
ModelFn = Callable[[PlanningState, dict], PlanningState]


@dataclass(frozen=True)
class Fixture:
    name: str
    run: FixtureFn
    model: ModelFn = lambda s, a: s

    def __add__(self, other: "Fixture") -> "Fixture":
        def run(fr):
            return self.run(fr) and (fr.__setattr__("state", self.model(fr.state, fr.args)) or True) \
                and other.run(fr)
        return Fixture(f"{self.name}+{other.name}", run,
                       lambda s, a: other.model(self.model(s, a), a))


NONE = Fixture("none", lambda fr: True)


# ----------------------------------------------------------------------------
# D19: the contract of each fixture component (by its canonical name)
# ----------------------------------------------------------------------------
# A composite fixture is named "a+b+..."; each component's rule is checked on the
# PRE-fixture state (none of the components below changes what a later component's
# rule reads). A component with no entry here is an error at import time, so a new
# fixture cannot enter the search without a declared contract.

def _rule_unpartitioned_with_rows(state, name):
    return (contracts.unpartitioned_violation(state, f"fixture {name!r}")
            or contracts.rows_violation(state, f"fixture {name!r}"))


def _rule_rows(state, name):
    return contracts.rows_violation(state, f"fixture {name!r}")


def _rule_base_root(state, name):
    from ._history import is_base_root
    if is_base_root(state):
        return None
    return contracts.reason("BASE_ROOT_ONLY", f"fixture {name!r} binds the base root's "
                            "first two snapshots; this state is not the seeded base root")


def _rule_ref_free(ref: str):
    def rule(state, name):
        if state.table.current_snapshot is None:
            return contracts.reason("NEEDS_ROWS", f"fixture {name!r} creates ref {ref!r} "
                                    "at main's snapshot; the table has no snapshot")
        if ref in dict(state.table.refs):
            return contracts.reason("NAME_IN_USE", f"fixture {name!r} creates ref {ref!r}, "
                                    "which already exists in this history")
        return None
    return rule


def _rule_table_name_free(state, name):
    """``absent:<t>`` drops <t>; ``two_tables`` creates ba_other: never the table
    under test (a renamed one would be dropped by its own fixture)."""
    target = name.split(":", 1)[1] if name.startswith("absent:") else AUX_OTHER
    if state.table_name == target:
        return contracts.reason("NAME_IN_USE", f"fixture {name!r} owns table {target!r}, "
                                "which is the table under test in this state")
    return None


def _rule_namespace_free(state, name):
    """``namespaces:a,b`` / ``namespace x`` drop and recreate their namespaces."""
    owned = name.split(":", 1)[1].split(",") if ":" in name else [name.split(" ", 1)[1]]
    if any(state.namespace == o or state.namespace.startswith(o + ".") for o in owned):
        return contracts.reason("NAME_IN_USE", f"fixture {name!r} resets namespace(s) "
                                f"{owned}, which hold the table under test in this state")
    return None


def _rule_delete_format(state, name):
    """A delete-file fixture cannot exist below format 2 (RL-0078)."""
    fmt = state.table.format_version
    if fmt is not None and fmt < 2:
        return contracts.reason("FIXTURE_FORMAT", f"fixture {name!r} writes a delete "
                                f"file; the table is V{fmt}, delete files need V2+")
    return None


def _rule_equality_delete(state, name):
    return _rule_delete_format(state, name)


def _rule_mor_delete(state, name):
    """``mor_delete(id = N)``: a position delete / DV needs a row to mask and a row to
    keep (deleting every row of the single file is a metadata delete, F-03)."""
    floor = _rule_delete_format(state, name)
    if floor:
        return floor
    inner = name[len("mor_delete("):-1]
    column, value = (part.strip() for part in inner.split("="))
    value = int(value) if value.lstrip("-").isdigit() else value.strip("'")
    rows = rows_of(state)
    hit = sum(1 for r in rows if r.get(column) == value)
    if hit == 0 or hit == len(rows):
        return contracts.reason("NO_PHYSICAL_CHANGE", f"fixture {name!r} needs a row with "
                                f"{column} = {value!r} and another row; the model has "
                                f"{hit} of {len(rows)} matching")
    return None


def _rule_any_snapshot(state, name):
    if state.table.snapshot_history:
        return None
    return contracts.reason("NEEDS_ROWS", f"fixture {name!r} needs data files referenced "
                            "by a snapshot; the table has no snapshot")


#: (component-name prefix, touches the table under test?, rule or None).
#: The first matching prefix wins, so longer prefixes come first.
FIXTURE_COMPONENTS: tuple[tuple[str, bool, Callable | None], ...] = (
    ("none", False, None),
    ("absent:", False, _rule_table_name_free),
    ("namespaces:", False, _rule_namespace_free),
    ("namespace ", False, _rule_namespace_free),
    ("typed", False, None),
    ("nested", False, None),
    ("two_tables", False, _rule_table_name_free),
    ("target pointer", False, None),
    ("absent target", True, None),   # TABLE.create_empty's hooks: drops the target
    ("props:", True, None),
    ("snapshot id of a ref, or the first snapshot", True, None),  # contract on the spec
    ("capture tables", False, None),
    ("unregistered", True, None),
    ("referenced data files", True, _rule_any_snapshot),
    ("property ", True, None),
    ("avro files", True, _rule_rows),
    ("orc files", True, _rule_rows),
    ("parquet files", True, _rule_rows),
    ("sorted", True, None),
    ("branched", True, _rule_ref_free(BRANCH)),
    ("main_diverged", True, None),
    ("wap", True, None),
    ("tagged", True, _rule_ref_free(TAG)),
    ("helper_column(", True, _rule_base_root),  # D20
    ("rebuilt_at_v", True, _rule_base_root),     # D20: recreates the base root
    ("upgraded_to_v", True, None),               # D20: explicit fixture format upgrade  # D20: column added by the fixture helper
    ("history", True, _rule_base_root),
    ("expired", True, _rule_base_root),
    ("append", True, None),   # only after "history" (base root)
    ("delete", True, None),   # only after "history" (base root)
    ("single_file(", True, _rule_unpartitioned_with_rows),
    ("mor_delete(", True, _rule_mor_delete),
    ("equality_delete(", True, _rule_equality_delete),
    ("partitioned", True, _rule_unpartitioned_with_rows),
    ("evolved_partition", True, _rule_unpartitioned_with_rows),
    ("evolved_schema", True, None),  # the base-column binding covers it
)


def fixture_components(name: str) -> tuple[tuple[str, Callable | None], ...]:
    out = []
    for part in name.split("+"):
        for prefix, _touches, rule in FIXTURE_COMPONENTS:
            if part == prefix.strip() or part.startswith(prefix):
                out.append((part, rule))
                break
        else:
            raise ValueError(f"fixture component {part!r} (of {name!r}) has no declared "
                             "contract in FIXTURE_COMPONENTS (D19)")
    return tuple(out)


def _touches_main(part: str) -> bool:
    for prefix, touches, _rule in FIXTURE_COMPONENTS:
        if part == prefix.strip() or part.startswith(prefix):
            return touches
    return True


def _schema_bound(spec: "OpSpec", components) -> bool:
    """Does the base-column binding apply to this operation?

    Yes when its statements name the table under test, or a fixture component
    touches it, unless the spec is declared ``schema_agnostic``. Statements are
    compiled against a probe state whose table name cannot occur by accident.
    """
    if spec.schema_agnostic:
        return False
    if any(_touches_main(part) for part, _rule in components):
        return True
    probe = PlanningState(
        table=TableState(exists=True, format_version=2,
                         schema=SchemaModel(fields=tuple(
                             SchemaField(i, n, t, r)
                             for i, (n, t, r) in enumerate(contracts.BASE_COLUMNS, 1)),
                             next_field_id=5),
                         rows=TypedMultiset.from_dicts([row(1, "a", 10, "x")])),
        namespace="d19_probe_ns", table_name="d19_probe_main")
    try:
        statements = spec.statements(probe, dict(spec.args))
    except Exception:
        return True  # cannot tell: stay bound (conservative, never a silent widening)
    return any("d19_probe_ns.d19_probe_main" in str(st) for st in statements)


@dataclass
class Observed:
    """One oracle's output: rows to compare and the evidence behind them."""

    expected: list[dict] = field(default_factory=list)
    actual: list[dict] = field(default_factory=list)
    evidence: dict = field(default_factory=dict)
    reads: list = field(default_factory=list)

    def add(self, name: str, expected, actual) -> None:
        self.expected.append(fact(name, expected))
        self.actual.append(fact(name, actual))


@dataclass
class OpContext:
    """Everything an oracle may use. ``before``/``after`` are abstract models."""

    probe: Probe
    before: PlanningState
    after: PlanningState
    args: dict
    run: object
    fixture: dict


#: An oracle: given the context, add expected/actual rows to ``obs``.
OracleFn = Callable[[OpContext, Observed], None]
RejectFn = Callable[[OpContext], list[dict]]


@dataclass(frozen=True)
class OpSpec:
    operation_id: str
    statements: Callable[[PlanningState, dict], list[str]]
    effect: ModelFn | None
    oracles: tuple[OracleFn, ...]
    fixture: Fixture = NONE
    outcome: str = "success"  # success | reject
    minimum_format: int | None = None
    atomic_root: str = "base"
    args: dict = field(default_factory=dict)
    claim: str = ""
    evidence: str = ""
    reject_checks: tuple[RejectFn, ...] = ()
    tags: tuple[str, ...] = ()
    #: The operation's own semantics do not depend on the table format (namespace
    #: operations): representative runs need one format per release pair.
    format_independent: bool = False
    #: Non-SQL program (DataFrame API) run by the PySpark driver.
    dataframe: bool = False
    #: Step 8 (D-P4-4): the operation itself is one pinned fixture-helper command of
    #: the client release under test (a public Iceberg Java API call Spark cannot make).
    #: Its single statement is ``FIXTURE-HELPER <command> --opt value ...``.
    helper: bool = False
    #: D19. Extra per-state precondition of this operation's model, beyond the generic
    #: ones `DataPlaneAdapter.model_contract` derives (``"<CLASS>: detail"`` or None).
    contract: Callable[[PlanningState, dict], str | None] | None = None
    #: D19. Why the state after this step is not modelled (``"<CLASS>: detail"``); the
    #: step may then only end a generated history. Empty: the successor is modelled.
    successor_limitation: str = ""
    #: RL-0110 (auditor A-08): the operation tests client-side catalog caching, which
    #: the D22 session pool disables; it always runs in its own process with the
    #: catalog cache explicitly on.
    own_process: bool = False
    #: D19. The statements and oracles name no column of the target table, so the
    #: base-column binding (SCHEMA_BINDING) does not apply. Set only after reading
    #: the statements and every oracle of the operation.
    schema_agnostic: bool = False
    #: Step 6: the operation may run on a fixture the HISTORY already produced
    #: (binding ``fixture: "inherited"``) instead of building its own. Returns None
    #: when ``state`` carries everything the statements, model and oracles need, else
    #: the reason ("<CLASS>: detail"). Declared only after reading all three.
    inherits: Callable[[PlanningState], str | None] | None = None


class DataPlaneAdapter(BaseAdapter):
    """One adapter class for every Batch A operation; behaviour comes from `OpSpec`."""

    #: Only the adopted formats carry this adapter's documentation claim. Since Step 8
    #: (RL-0080) that rule is the base class's, for every family: at the draft format
    #: 4 only recorded evidence speaks, and probe standing comes from the V4-R01
    #: operation audit. Format 4 is therefore in range here, like everywhere else.
    evidenced_formats = (1, 2, 3, 4)

    def __init__(self, spec: OpSpec) -> None:
        self.spec = spec
        self.operation_id = spec.operation_id
        self.minimum_format = spec.minimum_format
        self.tags = spec.tags
        self.atomic_root = spec.atomic_root
        self.format_independent = spec.format_independent
        #: D19: every fixture component has a declared contract (raises otherwise).
        self.fixture_components = fixture_components(spec.fixture.name)
        #: D19: does the base-column binding apply? Derived from the statements and
        #: the fixture, never assumed: see `_schema_bound`.
        self.schema_bound = _schema_bound(spec, self.fixture_components)

    def __repr__(self) -> str:
        return f"DataPlaneAdapter({self.operation_id})"

    # -- planning ---------------------------------------------------------------
    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return self.atomic_bindings(state)

    # -- D19 model contract -------------------------------------------------------
    def model_contract(self, state, args) -> str | None:
        """Where this operation's statements, fixture and oracles hold (D19).

        In order: the base-column binding, each fixture component's precondition
        (on the pre-fixture state), the operation's own declared contract, and the
        row change a physical oracle asserts. The first violation is returned.
        """
        if not state.table.exists and self.spec.atomic_root != "namespace":
            return None  # structural precondition: the table does not exist
        args = self._clean(args)
        if self._inherited(args):
            if self.spec.inherits is None:
                return contracts.reason("MODEL_ERROR", "no inherited-fixture contract")
            return self.spec.inherits(state)
        if self.schema_bound:
            violation = contracts.base_schema_violation(state)
            if violation:
                return violation
        for name, rule in self.fixture_components:
            violation = rule(state, name) if rule else None
            if violation:
                return violation
        if self.spec.contract is not None:
            violation = self.spec.contract(state, args)
            if violation:
                return violation
        needs = [getattr(o, "needs_change", None) for o in self.spec.oracles]
        needs = [n for n in needs if n]
        if needs and self.spec.outcome == "success" and self.spec.effect is not None:
            try:
                prepared = self.fixture_state(state, args)
                after = self.spec.effect(prepared, args)
            except Exception as exc:  # reported, never hidden (MODEL_ERROR)
                return contracts.reason("MODEL_ERROR", f"{type(exc).__name__}: {exc}")
            removed = sum(contracts.removed_rows(prepared, after).values())
            if removed == 0:
                return contracts.reason(
                    "NO_PHYSICAL_CHANGE",
                    f"{'/'.join(needs)} oracle needs the statement to remove or change a "
                    "row; the model predicts none here")
            if "survivor" in needs and removed >= len(prepared.table.rows):
                return contracts.reason(
                    "NO_PHYSICAL_CHANGE",
                    "every live row would be removed, so the single data file is "
                    "dropped by a metadata delete instead of being rewritten or masked "
                    "(F-03), and the representation check would not apply")
        return None

    def successor_limitation(self, state, args) -> str | None:
        return self.spec.successor_limitation or None

    @staticmethod
    def _inherited(args: dict) -> bool:
        return args.get("fixture") == "inherited"

    def inherited_binding(self, state, args: dict) -> dict | None:
        """Step 6: the binding that uses the fixture the history produced, if valid."""
        if self.spec.inherits is None or self.spec.inherits(state) is not None:
            return None
        return dict(self._clean(args), fixture="inherited")

    def atomic_bindings(self, state) -> list[dict]:
        return [dict(self.spec.args)]

    def structural_precondition(self, state, args) -> Decision:
        if self.spec.atomic_root == "namespace":
            if not state.table.namespace_exists:
                return Decision(Applicability.NOT_APPLICABLE, "namespace does not exist")
        elif not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if self.spec.outcome == "reject":
            return Decision(Applicability.EXPECTED_NEGATIVE,
                            f"{self.operation_id}: a deliberately invalid request; the "
                            "assertion is a safe rejection with no committed change")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        if self.spec.outcome == "reject":
            return CapabilityDecision(
                Capability.SUPPORTED,
                "the safe-rejection contract is what is tested; PASS_EXPECTED_REJECTION "
                "still needs a spec/expected_rejections entry",
                evidence=self.spec.evidence or "spec/phase1/operations.json expected.when_supported")
        if self.spec.claim:
            return CapabilityDecision(Capability.SUPPORTED, self.spec.claim,
                                      evidence=self.spec.evidence)
        return evidence.lookup(self.operation_id, state)

    def fixture_state(self, state: PlanningState, args: dict) -> PlanningState:
        if self._inherited(args):
            return state  # the history already produced the fixture (Step 6)
        return self.spec.fixture.model(state, args)

    @staticmethod
    def _clean(args: dict) -> dict:
        """The planner's arguments, without the executor's runtime values."""
        return {k: v for k, v in args.items() if k != "_runtime"}

    def expected_effect(self, state, args, outcome: str) -> Effect:
        args = self._clean(args)
        prepared = self.fixture_state(state, args)
        if outcome == "expected_rejection":
            return Effect(prepared, outcome="expected_rejection")
        if self.spec.outcome == "reject" or self.spec.effect is None:
            return Effect(None, unknown=True,
                          reason=f"{self.operation_id}: no success model (a rejection is "
                                 "the contract)")
        return Effect(self.spec.effect(prepared, args))

    def compile(self, state, args, actor) -> list[str]:
        runtime = args.get("_runtime")
        args = self._clean(args)
        statements = self.spec.statements(self.fixture_state(state, args), args)
        if runtime is not None:
            # Executor path: bind runtime values from the validated fixture.
            statements = self.bind_statements(statements, runtime)
        return statements

    # -- merge shim: Batch A's hooks through the executor's ONE vocabulary ---------
    # (Phase 4 merge of Batch A, RL-0038). `prepare_fixture`, `bind_statements` and
    # `observe_rejection` are Batch A's own methods below; these expose them under the
    # standard names. Behaviour is unchanged.
    def prepare_runtime(self, ctx, state, args, classpath) -> dict:
        fixture = self.prepare_fixture(ctx, state, self._clean(args), classpath)
        return {
            "ok": bool(fixture.get("prepared")),
            # This adapter applies its fixture inside its own models (expected_effect,
            # compile) from the ORIGINAL state, so the executor continues from it.
            "state": state,
            "runtime": dict(fixture, _jars=classpath),
            "evidence": fixture,
            "reason": "fixture not prepared or failed validation: "
                      + str(fixture.get("reason", "")),
        }

    def verify_rejection(self, ctx, state, args, run, prepared) -> dict | None:
        runtime = (prepared or {}).get("runtime") or {}
        clean = self._clean(args)
        baseline = self.expected_effect(state, clean, "expected_rejection").state or state
        checks = self.observe_rejection(ctx, baseline, clean, runtime.get("_jars"), runtime)
        if any(c.get("passed") is False for c in checks):
            mutated: bool | None = True
        elif any(c.get("passed") is None for c in checks):
            mutated = None
        else:
            mutated = False
        return {"mutated": mutated, "adapter_checks": checks}

    # -- execution hooks (runner/execute.py ADAPTER_HOOKS) ------------------------
    def prepare_fixture(self, ctx, state, args, jars) -> dict:
        probe = Probe(ctx, jars)
        fr = FixtureRun(probe, state, args)
        fixture = NONE if self._inherited(args) else self.spec.fixture
        try:
            ok = fixture.run(fr)
            if ok:
                final = self.fixture_state(state, args)
                fr.captured["target"] = table_snapshot(probe, final.namespace,
                                                       final.table_name)
                fr.captured["target"].pop("metadata", None)
        except Unreadable as exc:
            ok, fr.failed = False, f"fixture validation source unreadable: {exc}"
        return {
            "fixture": "inherited" if self._inherited(args) else self.spec.fixture.name,
            "prepared": bool(ok) and not fr.failed,
            "reason": fr.failed,
            "sql": fr.sql,
            "validation": fr.checks,
            "bindings": fr.bindings,
            "captured": fr.captured,
            "helper": fr.helper,
        }

    def bind_statements(self, statements: list[str], fixture: dict | None) -> list[str]:
        bindings = (fixture or {}).get("bindings") or {}
        out = []
        for statement in statements:
            for key, value in bindings.items():
                statement = statement.replace("{{" + key + "}}", str(value))
            if "{{" in statement:
                raise ValueError(f"{self.operation_id}: unbound placeholder in {statement!r}")
            out.append(statement)
        return out

    def run_statements(self, ctx, statements: list[str], jars):
        if self.spec.helper:
            return run_helper_statement(ctx, statements)
        if self.spec.dataframe:
            return run_pyspark(ctx, statements, jars)
        extra = (["--conf", "spark.sql.catalog.ic.cache-enabled=true"]
                 if self.spec.own_process else None)
        return spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars,
                             extra_conf=extra)

    def observe_success(self, ctx, before, after, args, run, jars, fixture) -> dict:
        args = self._clean(args)
        obs = Observed()
        op = OpContext(Probe(ctx, jars), before, after, args, run, fixture or {})
        established = True
        try:
            for oracle in self.spec.oracles:
                oracle(op, obs)
        except Unreadable as exc:
            established = False
            obs.evidence["unreadable"] = str(exc)
        return {"expected": obs.expected, "actual": obs.actual,
                "evidence": dict(obs.evidence, reads=obs.reads),
                "established": established}

    def observe_rejection(self, ctx, state, args, jars, fixture) -> list[dict]:
        op = OpContext(Probe(ctx, jars), state, state, args, None, fixture or {})
        checks: list[dict] = []
        for check in self.spec.reject_checks:
            try:
                checks.extend(check(op))
            except Unreadable as exc:
                checks.append({"name": getattr(check, "__name__", "check"),
                               "passed": None, "error": str(exc)})
        return checks


HELPER_PREFIX = "FIXTURE-HELPER "


def run_helper_statement(ctx, statements: list[str]) -> "spark.SqlResult":
    """Run an operation that IS one fixture-helper command (Step 8, D-P4-4).

    The command runs on the client container against the jars of the client release
    under test, exactly like a helper-built fixture, and its table arguments are the
    runtime namespace and table. The result has the shape of a SQL run so the executor
    grades it unchanged: success, or a non-zero return code whose stderr carries the
    Java exception type and message (what the D9 registry matches). The helper reports
    what Iceberg did; every assertion is still made by the oracles.
    """
    import shlex
    from pathlib import Path

    from ...services import fixture_helper

    if len(statements) != 1 or not statements[0].startswith(HELPER_PREFIX):
        raise ValueError(f"a helper operation has exactly one {HELPER_PREFIX!r} statement")
    tokens = shlex.split(statements[0][len(HELPER_PREFIX):])
    command, rest = tokens[0], tokens[1:]
    options: dict[str, str] = {}
    while rest:
        key = rest.pop(0)
        if not key.startswith("--") or not rest:
            raise ValueError(f"malformed helper statement {statements[0]!r}")
        options[key[2:].replace("-", "_")] = rest.pop(0)
    release = ctx.client_release or ""
    source = Path(__file__).resolve().parents[4] / "infra" / "fixture-helper" / "FixtureHelper.java"
    try:
        built = fixture_helper.build(ctx.spark_container, source, release)
    except fixture_helper.HelperError as exc:
        return spark.SqlResult(2, "", f"ERROR fixture helper could not be built: {exc}", [])
    if not built.get("compiled"):
        return spark.SqlResult(2, json.dumps(built, sort_keys=True),
                               f"ERROR fixture helper does not compile for {release}", [])
    result = fixture_helper.run(
        ctx.spark_container, release, command,
        rest_uri="http://rest:8181", s3_endpoint="http://object-store:9000",
        access_key=ctx.access_key, secret_key=ctx.secret_key, **options)
    # Provenance: which helper source this result came from (RL-0082: a defective
    # helper version must be identifiable in every result it produced).
    payload = dict(result.payload, harness_helper_build={
        "release": release, "source_sha256": built.get("source_sha256"),
        "status": built.get("status")})
    stdout = json.dumps(payload, sort_keys=True)
    if result.ok:
        return spark.SqlResult(0, stdout, "", [])
    lines = []
    if payload.get("exception_type"):
        lines.append(f"Exception in fixture helper: {payload['exception_type']}: "
                     f"{payload.get('exception_message')}")
    if payload.get("cause_type"):
        lines.append(f"Caused by: {payload['cause_type']}: {payload.get('cause_message')}")
    if not lines:
        lines.append(f"ERROR fixture helper status {result.status}: "
                     f"{payload.get('message', '')} {result.stderr_tail}".strip())
    return spark.SqlResult(result.returncode or 1, stdout, "\n".join(lines), [])


# ----------------------------------------------------------------------------
# Oracle building blocks
# ----------------------------------------------------------------------------

def fresh_reads(op: OpContext, obs: Observed, reads: list[tuple[str, str, Iterable[str], list[dict]]]) -> None:
    """Run every read in ONE fresh client process, tagging each result set.

    ``reads`` is ``[(tag, from_clause, columns, expected_rows)]``. A fresh process, not
    the operation's own session, so cached state cannot hide a lost commit.
    """
    statements = []
    for tag, source, columns, _ in reads:
        cols = tuple(columns)
        statements.append(
            f"SELECT to_json(named_struct('__q', '{tag}', '__r', struct({', '.join(cols)})), "
            f"map('ignoreNullFields', 'false')) FROM {source}")
    result = op.probe.sql(statements)
    if not result.ok:
        from ...runner import v4_verdicts
        if not v4_verdicts.read_failure_is_iceberg(result.stderr, result.returncode):
            # RL-0093: the verifying read failed without an Iceberg answer: the
            # oracle is not established (INCONCLUSIVE_INFRA), not "wrong data".
            obs.reads.append({"sql": statements, "ok": False,
                              "stderr_causes": _causes(result.stderr)})
            raise Unreadable(f"fresh read failed (exit {result.returncode}): "
                             + "; ".join(_causes(result.stderr))[:300])
    got: dict[str, list[dict]] = {tag: [] for tag, *_ in reads}
    for parsed in result.rows:
        got.setdefault(parsed.get("__q"), []).append(parsed.get("__r") or {})
    obs.reads.append({"sql": statements, "ok": result.ok,
                      "stderr_causes": [] if result.ok else
                      _causes(result.stderr)})
    for tag, _source, _cols, expected in reads:
        for r in expected:
            obs.expected.append({"__q": tag, **{k: _hashable(v) for k, v in r.items()}})
        for r in got.get(tag, []):
            obs.actual.append({"__q": tag, **{k: _hashable(v) for k, v in r.items()}})
        if not result.ok:
            obs.actual.append({"__q": tag, "__read_failed__": True})


def _hashable(value):
    return canon(value) if isinstance(value, (dict, list)) else value


def _causes(stderr: str) -> list[str]:
    from ...runner import v4_verdicts
    return v4_verdicts.exception_summary(stderr or "")[:4]


def main_rows(tag: str = "main") -> OracleFn:
    """The target table's rows, from a fresh client, against the abstract model."""
    def oracle(op: OpContext, obs: Observed) -> None:
        names = op.after.table.schema.names()
        fresh_reads(op, obs, [(tag, fq(op.after), names, rows_of(op.after))])
    return oracle


def own_rows(expected: Callable[[OpContext], list[dict]]) -> OracleFn:
    """A read operation's own output (the client under test's answer) vs the model."""
    def oracle(op: OpContext, obs: Observed) -> None:
        want = expected(op)
        obs.expected.extend({"__own": True, **{k: _hashable(v) for k, v in r.items()}}
                            for r in want)
        obs.actual.extend({"__own": True, **{k: _hashable(v) for k, v in r.items()}}
                          for r in getattr(op.run, "rows", []) or [])
    return oracle


def own_text(parse: Callable[[list[list[str]]], list[dict]],
             expected: Callable[[OpContext], list[dict]]) -> OracleFn:
    """A SHOW/DESCRIBE statement's printed result, parsed, vs an independent expectation."""
    def oracle(op: OpContext, obs: Observed) -> None:
        text = parse_text_rows(getattr(op.run, "stdout", ""))
        obs.evidence["own_text"] = text[:50]
        want = expected(op)
        obs.expected.extend({"__own": True, **r} for r in want)
        obs.actual.extend({"__own": True, **r} for r in parse(text))
    return oracle


def no_commit(op: OpContext, obs: Observed) -> None:
    """A read must not commit: the authoritative pointer is unchanged."""
    target = op.after
    before = (op.fixture.get("captured") or {}).get("target") or {}
    now = op.probe.pointer(target.namespace, target.table_name)
    obs.add("read committed nothing (catalog DB pointer unchanged)", before.get("pointer"), now)


def _diff(op: OpContext, namespace: str | None = None, table: str | None = None) -> tuple[dict, dict, dict]:
    namespace = namespace or op.after.namespace
    table = table or op.after.table_name
    before = (op.fixture.get("captured") or {}).get("target") or {}
    meta = op.probe.metadata(namespace, table) or {}
    keys = set(op.probe.objects(f"{namespace}/{table}/"))
    new = file_kinds(keys - set(before.get("objects") or []))
    return before, meta, new


def physical(kind: str) -> OracleFn:
    """The physical representation the operation must have written (object storage +
    the committed snapshot summary). ``kind``: cow | mor | metadata_delete | append |
    append:<format>.

    * cow: data file(s) rewritten (deleted-data-files >= 1, a new data file, unless
      every row of the file was removed), no delete file, no DV;
    * mor: a position delete file on V2 / a deletion vector (.puffin) on V3, no data
      file removed (deleted-data-files absent or 0);
    * metadata_delete: whole files dropped, nothing written;
    * append: new data files only (optionally all of one file format).
    """
    def oracle(op: OpContext, obs: Observed) -> None:
        before, meta, new = _diff(op)
        summary = current_summary(meta)
        fmt = op.after.table.format_version or 2
        obs.evidence.setdefault("physical", []).append(
            {"kind": kind, "summary": summary, "new_files": {k: len(v) for k, v in new.items()}})
        deleted = int(summary.get("deleted-data-files", "0") or 0)
        moved = meta.get("current-snapshot-id") != before.get("current")
        if kind == "cow":
            obs.add("cow: a new snapshot", True, moved)
            obs.add("cow: data file rewritten (deleted-data-files>=1)", True, deleted >= 1)
            obs.add("cow: no delete file or DV written", [], new["position_delete"] + new["dv"] + new["delete_other"])
        elif kind == "mor":
            want = "dv" if fmt >= 3 else "position_delete"
            obs.add("mor: a new snapshot", True, moved)
            obs.add(f"mor: {want} written (object storage)", True, bool(new[want]))
            obs.add("mor: no data file removed (deleted-data-files=0)", 0, deleted)
            if fmt >= 3:
                obs.add("mor V3: no new position delete file", [], new["position_delete"])
        elif kind == "metadata_delete":
            obs.add("metadata delete: a new snapshot", True, moved)
            obs.add("metadata delete: whole data files dropped", True, deleted >= 1)
            obs.add("metadata delete: nothing written", [], sum(new.values(), []))
        elif kind == "overwrite":
            obs.add("overwrite: a new snapshot", True, moved)
            obs.add("overwrite: replaced data files dropped (deleted-data-files>=1)",
                    True, deleted >= 1)
            obs.add("overwrite: replacement data files written", True, bool(new["data"]))
            obs.add("overwrite: no delete file written", [],
                    new["position_delete"] + new["dv"] + new["delete_other"])
        elif kind.startswith("append"):
            obs.add("append: a new snapshot", True, moved)
            obs.add("append: new data files written", True, bool(new["data"]))
            obs.add("append: no data file removed", 0, deleted)
            obs.add("append: no delete file written", [], new["position_delete"] + new["dv"])
            if ":" in kind:
                want_ext = kind.split(":", 1)[1]
                obs.add(f"append: new data files are .{want_ext}", [want_ext],
                        sorted({ext(k) for k in new["data"]}))
        else:  # pragma: no cover - a spec error
            raise ValueError(kind)
    # D19: what this physical check needs from the operation for its assertion to be
    # meaningful (read by `DataPlaneAdapter.model_contract`).
    if kind in ("cow", "mor"):
        oracle.needs_change = "survivor"
    elif kind in ("metadata_delete", "overwrite"):
        oracle.needs_change = kind
    return oracle


def needs_row_change(oracle: OracleFn) -> OracleFn:
    """Mark an oracle that asserts a physical effect of a changed row (D19)."""
    oracle.needs_change = "changed_row"
    return oracle


def meta_fact(name: str, expected: Callable[[OpContext], object],
              actual: Callable[[dict, OpContext], object],
              table: Callable[[OpContext], tuple[str, str]] | None = None) -> OracleFn:
    """One fact read from metadata.json in object storage (via the catalog DB pointer)."""
    def oracle(op: OpContext, obs: Observed) -> None:
        ns, t = table(op) if table else (op.after.namespace, op.after.table_name)
        meta = op.probe.metadata(ns, t)
        obs.add(name, expected(op), actual(meta, op) if meta is not None else "<absent>")
    return oracle


def snapshots_retained(op: OpContext, obs: Observed) -> None:
    before = ((op.fixture.get("captured") or {}).get("target") or {}).get("snapshot_ids") or []
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    now = [s.get("snapshot-id") for s in meta.get("snapshots") or []]
    obs.add("prior snapshots retained in metadata.json", True, set(before) <= set(now))


def same_uuid(op: OpContext, obs: Observed) -> None:
    before = ((op.fixture.get("captured") or {}).get("target") or {}).get("uuid")
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    obs.add("table UUID unchanged (metadata.json)", before, meta.get("table-uuid"))


def refs_fact(op: OpContext, obs: Observed, *, moved: Iterable[str], fixed: Iterable[str]) -> None:
    before = ((op.fixture.get("captured") or {}).get("target") or {}).get("refs") or {}
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    now = {k: v.get("snapshot-id") for k, v in (meta.get("refs") or {}).items()}
    for ref in fixed:
        obs.add(f"ref {ref} did not move (metadata.json)", before.get(ref), now.get(ref))
    for ref in moved:
        obs.add(f"ref {ref} moved (metadata.json)", True,
                now.get(ref) is not None and now.get(ref) != before.get(ref))


def pointer_unchanged(name: str, namespace: Callable[[OpContext], str],
                      table: str) -> RejectFn:
    """A rejection must leave another table's catalog pointer where the fixture put it."""
    def check(op: OpContext) -> list[dict]:
        ns = namespace(op)
        captured = (op.fixture.get("captured") or {})
        before = (captured.get(f"aux:{table}") or {}).get("pointer") \
            or (captured.get(f"pointers:{ns}") or {}).get(table)
        now = op.probe.pointer(ns, table)
        return [{"name": name, "passed": before is not None and before == now,
                 "expected": before, "actual": now}]
    check.__name__ = name
    return check


# ----------------------------------------------------------------------------
# DataFrame API driver (PySpark on the same pinned Spark runtime and jars)
# ----------------------------------------------------------------------------

DRIVER_PREAMBLE = """
import json, sys
from pyspark.sql import SparkSession, Row
spark = SparkSession.builder.getOrCreate()
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
BASE_SCHEMA = StructType([StructField("id", IntegerType(), False),
                          StructField("p", StringType(), True),
                          StructField("v", IntegerType(), True),
                          StructField("note", StringType(), True)])
def emit(df):
    # Explicit nulls, exactly like json_row() in Spark SQL.
    for r in df.selectExpr(
            "to_json(struct(*), map('ignoreNullFields', 'false'))").collect():
        print(r[0])
"""


def py_rows(rows: Iterable[dict], cols: Iterable[str] = COLS) -> str:
    """Rows as a Python literal for a PySpark program."""
    cols = tuple(cols)
    return "[" + ", ".join("(" + ", ".join(repr(r.get(c)) for c in cols) + ",)"
                           for r in rows) + "]"


def run_pyspark(ctx, statements: list[str], jars: str):
    """Run a DataFrame-API program with the same catalog conf as `spark.run_sql`.

    The program is the compiled statement list joined as Python source. Rows are
    printed as JSON lines, so the result parses exactly like a Spark SQL result.
    ``toJSON`` drops null fields, so programs that emit rows build them with
    ``to_json(struct(...), map('ignoreNullFields','false'))`` where nulls matter.
    """
    script = DRIVER_PREAMBLE + "\n".join(statements) + "\n"
    path = "/tmp/batch_a_df_driver.py"
    write = subprocess.run(
        ["docker", "exec", "-i", ctx.spark_container, "sh", "-c", f"cat > {path}"],
        input=script, capture_output=True, text=True, timeout=60)
    if write.returncode != 0:
        return spark.SqlResult(write.returncode, "", write.stderr, [])
    command = ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--jars", jars,
               *spark.catalog_conf(), path]
    with timing.client_call(pooled=False):  # own client JVM (Phase 4.5)
        completed = subprocess.run(["docker", "exec", ctx.spark_container, *command],
                                   capture_output=True, text=True, timeout=420)
    return spark.SqlResult(completed.returncode, completed.stdout, completed.stderr,
                           spark._parse_json_rows(completed.stdout))


# ----------------------------------------------------------------------------
# Dispositions (operations with no adapter), recorded in each family module
# ----------------------------------------------------------------------------

DISPOSITIONS_ALLOWED = ("NO_ADAPTER", "KNOWN_UNSUPPORTED", "BLOCKED_FIXTURE",
                        "BLOCKED_ARTIFACT", "NOT_APPLICABLE", "UNKNOWN")


@dataclass(frozen=True)
class Disposition:
    operation_id: str
    disposition: str
    reason: str
    evidence: str
    #: For NO_ADAPTER: what is missing, so it reads as unfinished work, not a blocker.
    remaining_work: str = ""

    def __post_init__(self) -> None:
        if self.disposition not in DISPOSITIONS_ALLOWED:
            raise ValueError(f"{self.operation_id}: disposition {self.disposition!r}")
        if not self.reason or not self.evidence:
            raise ValueError(f"{self.operation_id}: a disposition needs reason and evidence")


def spec_rows(ops: Iterable[OpSpec]) -> tuple[DataPlaneAdapter, ...]:
    return tuple(DataPlaneAdapter(s) for s in ops)


_SHELL_SAFE = re.compile(r"^[\w.=-]+$")


def quote(value: str) -> str:
    return value if _SHELL_SAFE.match(value) else shlex.quote(value)
