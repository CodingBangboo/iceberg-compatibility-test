"""MIG family adapters (Phase 4 Batch E, A-P4-2, ledger RL-0019).

**The session catalog is a FIXTURE PRODUCER, never a system under test.** MIG.snapshot
and MIG.add_files_* import files that a non-Iceberg table holds. That table is written
by Spark's built-in session catalog (``spark_catalog``, in-memory: the harness disables
Hive) as plain parquet on the client container's local disk. It is not configured as an
Iceberg catalog, it is never on a version axis, it never enters a census, denominator or
matrix (guard: ``tests/unit/test_batch_e.py::TestSessionCatalogIsAFixtureProducer``),
and nothing is asserted about it except that its files are unchanged. The system under
test is the same as everywhere else: the Spark Iceberg client against the REST catalog
server, which registers the imported table and writes its metadata.

**Why the imported files are on local disk, and what that costs.** The pinned Spark image
ships no Hadoop S3 filesystem (``/opt/spark/jars`` has no ``hadoop-aws``; MEASURED), so a
session table cannot be written to the warehouse bucket. The fixture's parquet files live
under ``file:/tmp/p4e/mig/...`` and the Iceberg table references them in place. Reading
such a table needs a FileIO that resolves ``file:`` as well as ``s3:``, so MIG statements
run with ``spark.sql.catalog.ic.io-impl=org.apache.iceberg.io.ResolvingFileIO`` (client
configuration only; the server's FileIO is untouched and writes metadata to S3 as
always). The same missing filesystem BLOCKS MIG.add_files_filter: a partitioned import
writes staging manifests through the Hadoop FileSystem API (MEASURED: ``No FileSystem
for scheme "s3"``), recorded BLOCKED_ARTIFACT in ``spec/capability/mig.json``.

**Dispositions (no adapter).** MIG.migrate and MIG.migrate_backup: NOT_APPLICABLE under
A-P4-2. ``MigrateTableSparkAction`` uses the SOURCE catalog as the destination
(``checkDestinationCatalog(sourceCatalog)``) and requires it to be an Iceberg
``SparkSessionCatalog`` ("Cannot migrate a table from a non-Iceberg Spark Session
Catalog"; javap on the pinned 1.10.1 and 1.12.0 runtimes). Migrating therefore requires
configuring the session catalog itself as an Iceberg catalog, and the operation's own
assertions (backup naming and retention, the replaced original) are about that session
catalog: it would become a tested system, which A-P4-2 forbids. Recorded in the batch
ledger (RL-E-006), not run.

**Oracles (independent).** Catalog DB rows; metadata.json from object storage (snapshot
summaries: added data files and records, ``gc.enabled``, table UUID, location, metadata
log); object listings (no data copied under the target's prefix; the file list and
rewritten metadata that rewrite_table_path stages); a ``find`` of the fixture's local
files before and after; rows compared with the fixture's predicted rows.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from .. import spark
from ..base import _literal
from . import _special as sp
from ._special import FixtureInvalid, SurfaceAdapter, SurfaceResult, check, verdict

FAMILY = "MIG"

DOC = ("Iceberg Spark procedures docs (snapshot, add_files, register_table, "
       "rewrite_table_path)")
RESOLVING_IO = ["--conf", f"spark.sql.catalog.{spark.CATALOG}.io-impl="
                "org.apache.iceberg.io.ResolvingFileIO"]
#: Two commits -> two parquet files in the fixture producer's table.
SOURCE_BATCHES = ([{"id": 1, "p": "a", "v": 10, "note": "m1"},
                   {"id": 2, "p": "a", "v": 20, "note": None}],
                  [{"id": 3, "p": "b", "v": 30, "note": "m3"}])
COLUMNS = ("id", "p", "v", "note")
SCHEMA_SQL = "id INT, p STRING, v INT, note STRING"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(r[c]) for c in COLUMNS) + ")" for r in rows)


def _source_rows() -> list[dict]:
    return [dict(r) for batch in SOURCE_BATCHES for r in batch]


#: MIG.add_files_filter imports only this partition of the source. One constant for the
#: compiled ``partition_filter`` and the expected rows (Phase 4.5: before C01 lifted
#: RL-0116 the expectation used every source row, a harness defect found live in
#: p45-c01-rerun-1.12.0: the correct import of p=a was graded FAIL_CORRECTNESS).
FILTER_COLUMN, FILTER_VALUE = "p", "a"


def _filtered_rows() -> list[dict]:
    return [r for r in _source_rows() if r[FILTER_COLUMN] == FILTER_VALUE]


@dataclass(frozen=True)
class MigSpec:
    kind: str           # snapshot | add_table | add_path | add_duplicate | register |
                        # rewrite_full | rewrite_incremental | add_filter
    session_source: bool = False


SPECS: dict[str, MigSpec] = {
    "MIG.snapshot": MigSpec("snapshot", session_source=True),
    "MIG.add_files_table": MigSpec("add_table", session_source=True),
    "MIG.add_files_path": MigSpec("add_path", session_source=True),
    "MIG.add_files_filter": MigSpec("add_filter", session_source=True),
    "MIG.add_files_duplicate": MigSpec("add_duplicate", session_source=True),
    "MIG.register_table": MigSpec("register"),
    "MIG.rewrite_path_full": MigSpec("rewrite_full"),
    "MIG.rewrite_path_incremental": MigSpec("rewrite_incremental"),
}


class MigOp(SurfaceAdapter):
    doc_evidence = DOC
    tags = ("migration",)

    def __init__(self, operation_id: str) -> None:
        self.operation_id = operation_id
        self.spec = SPECS[operation_id]
        self.negative = operation_id == "MIG.add_files_duplicate"

    # -- names -------------------------------------------------------------------
    #: RL-0116 (Step 9) blocked these in every cell: add_files writes its import
    #: manifests through new HadoopFileIO(conf) into the table's s3:// metadata location
    #: (SparkTableUtil, 1.10.1:372 / 1.12.0:370) and the pinned Spark image had no s3
    #: Hadoop filesystem. Lifted by Phase 4.5 C01 (D23): the client now carries the
    #: pinned hadoop-aws + AWS SDK and maps s3/s3a to S3A (`spark.hadoop_s3_conf`), so
    #: these run and are graded like every other operation, under the strict
    #: no-commit-on-rejection rule (behavioural finding B-01).
    STAGING_MANIFEST_OPS = ("MIG.add_files_path", "MIG.add_files_table",
                            "MIG.add_files_filter")

    def target(self, state) -> str:
        return f"{state.namespace}.{self.name()}"

    def source_dir(self, prepared) -> str:
        return f"{sp.SCRATCH}/mig/{self.name()}-{(prepared or {}).get('run', 'x')}/src"

    def session_table(self, prepared) -> str:
        return f"spark_catalog.default.p4e_src_{(prepared or {}).get('run', 'x')}"

    def declare_session_source(self, prepared) -> str:
        """Re-declare the fixture producer's table over its EXISTING files (no write)."""
        part = " PARTITIONED BY (p)" if self.spec.kind == "add_filter" else ""
        cols = "id INT, v INT, note STRING, p STRING" if part else SCHEMA_SQL
        return (f"CREATE TABLE {self.session_table(prepared)} ({cols}) USING parquet{part} "
                f"LOCATION 'file:{self.source_dir(prepared)}'")

    # -- statements ---------------------------------------------------------------
    def surface_statements(self, state, args, actor) -> list[str]:
        kind = self.spec.kind
        target = self.target(state)
        session = "<fixture-producer session table>"
        if kind == "snapshot":
            return [f"CALL {spark.CATALOG}.system.snapshot(source_table => '{session}', "
                    f"table => '{spark.CATALOG}.{target}')"]
        if kind in ("add_table", "add_duplicate"):
            return [f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                    f"source_table => '{session}')"]
        if kind == "add_path":
            return [f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                    "source_table => '`parquet`.`file:<fixture dir>`')"]
        if kind == "add_filter":
            return [f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                    f"source_table => '{session}', partition_filter => map('{FILTER_COLUMN}', '{FILTER_VALUE}'))"]
        if kind == "register":
            return [f"CALL {spark.CATALOG}.system.register_table(table => '{target}', "
                    "metadata_file => '<metadata.json of the unregistered fixture>')"]
        return [f"CALL {spark.CATALOG}.system.rewrite_table_path(table => '{target}', "
                "source_prefix => '<table location>', target_prefix => '<copy prefix>'"
                + (", start_version => '<metadata before the last commit>'"
                   if kind == "rewrite_incremental" else "") + ")"]

    def _statements(self, state, prepared) -> list[str]:
        kind = self.spec.kind
        target = self.target(state)
        session = self.session_table(prepared)
        lead = [self.declare_session_source(prepared)] if self.spec.session_source else []
        if kind == "snapshot":
            return lead + [f"CALL {spark.CATALOG}.system.snapshot(source_table => '{session}', "
                           f"table => '{spark.CATALOG}.{target}')"]
        if kind in ("add_table", "add_duplicate"):
            return lead + [f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                           f"source_table => '{session}')"]
        if kind == "add_path":
            return [f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                    f"source_table => '`parquet`.`file:{self.source_dir(prepared)}`')"]
        if kind == "add_filter":
            return lead + [f"ALTER TABLE {session} RECOVER PARTITIONS",
                           f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                           f"source_table => '{session}', partition_filter => map('{FILTER_COLUMN}', '{FILTER_VALUE}'))"]
        if kind == "register":
            return [f"CALL {spark.CATALOG}.system.register_table(table => '{target}', "
                    f"metadata_file => '{prepared['fixture']['pointer']}')"]
        fixture = prepared["fixture"]
        call = (f"CALL {spark.CATALOG}.system.rewrite_table_path(table => '{target}', "
                f"source_prefix => '{fixture['location']}', "
                f"target_prefix => '{self.copy_prefix(prepared)}', "
                f"staging_location => '{self.staging(prepared)}'")
        if kind == "rewrite_incremental":
            # The metadata of the commit BEFORE the last one, so exactly the last
            # commit's data is incremental (the oracle's expectation). Phase 4.5
            # (RL-0126): index [1] assumed a 3-version log; a V4 fixture has 4, so an
            # earlier start was compiled and a correct listing graded FAIL_CORRECTNESS.
            call += f", start_version => '{fixture['metadata_files'][-2].rsplit('/', 1)[1]}'"
        return [call + ")"]

    def copy_prefix(self, prepared) -> str:
        return f"s3://warehouse/p4e_copy/{self.name()}-{prepared['run']}"

    def staging(self, prepared) -> str:
        return f"s3://warehouse/p4e_staging/{self.name()}-{prepared['run']}/"

    # -- fixtures -------------------------------------------------------------------
    def _local_files(self, ctx, prepared) -> list[str]:
        listed = sp.exec_in_client(
            ctx, f"find {self.source_dir(prepared)} -name '*.parquet' -type f | sort")
        return [line for line in listed.stdout.splitlines() if line]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        prepared: dict = {"run": uuid.uuid4().hex[:8], "fixture_producer": (
            "Spark session catalog (in-memory parquet table): fixture producer only, "
            "not a system under test (A-P4-2, RL-0019)")}
        kind = self.spec.kind
        target = self.target(state)
        fmt = state.table.format_version or 2
        statements: list[str] = []
        if self.spec.session_source:
            part = kind == "add_filter"
            cols = "id INT, v INT, note STRING, p STRING" if part else SCHEMA_SQL
            session = self.session_table(prepared)
            statements.append(
                f"CREATE TABLE {session} ({cols}) USING parquet"
                + (" PARTITIONED BY (p)" if part else "")
                + f" LOCATION 'file:{self.source_dir(prepared)}'")
            for batch in SOURCE_BATCHES:
                if part:
                    rows = ", ".join(f"({_literal(r['id'])}, {_literal(r['v'])}, "
                                     f"{_literal(r['note'])}, {_literal(r['p'])})" for r in batch)
                    statements.append(f"INSERT INTO {session} SELECT /*+ COALESCE(1) */ * "
                                      f"FROM VALUES {rows} AS v(id, v, note, p)")
                else:
                    statements.append(f"INSERT INTO {session} SELECT /*+ COALESCE(1) */ * "
                                      f"FROM VALUES {_values(batch)} AS v(id, p, v, note)")
            if kind != "snapshot":
                part_sql = " PARTITIONED BY (p)" if part else ""
                cols_t = "id INT, v INT, note STRING, p STRING" if part else SCHEMA_SQL
                statements += [f"DROP TABLE IF EXISTS {target}",
                               f"CREATE TABLE {target} ({cols_t}) USING iceberg{part_sql} "
                               f"TBLPROPERTIES ('format-version'='{fmt}')"]
            else:
                statements.append(f"DROP TABLE IF EXISTS {target}")
            if kind == "add_duplicate":
                statements.append(f"CALL {spark.CATALOG}.system.add_files(table => '{target}', "
                                  f"source_table => '{session}')")
        else:
            source = target if kind != "register" else f"{state.namespace}.{self.name('_src')}"
            # DROP TABLE does not purge, and the table is re-created at the same
            # location, so objects of an earlier run stay under the prefix. Only what
            # this fixture writes is its data (RL-0056, MEASURED: run-s5-postfix).
            name = self.name("_src") if kind == "register" else self.name()
            prepared["preexisting_data_objects"] = sp.list_prefix(
                ctx, f"{state.namespace}/{name}/data/")
            statements += [f"DROP TABLE IF EXISTS {target}", f"DROP TABLE IF EXISTS {source}",
                           f"CREATE TABLE {source} ({SCHEMA_SQL}) USING iceberg "
                           f"TBLPROPERTIES ('format-version'='{fmt}')"]
            for batch in SOURCE_BATCHES:
                # One data file per commit (the validation counts them): without the
                # hint Spark may split a VALUES insert across tasks (RL-0054, MEASURED:
                # 3 files for 2 commits in run-s5-representative on client 1.10.1).
                statements.append(f"INSERT INTO {source} SELECT /*+ COALESCE(1) */ * "
                                  f"FROM VALUES {_values(batch)} AS v(id, p, v, note)")
        produced = sp.run_sql(ctx, jars, statements, extra_conf=RESOLVING_IO)
        if not produced.ok:
            raise FixtureInvalid(self.operation_id,
                                 {"fixture_sql_failed": produced.stderr.splitlines()[-6:]})
        if kind == "rewrite_incremental":
            # The data present BEFORE the last commit is what an incremental copy
            # from the second metadata version must NOT list again.
            prepared["data_before_last_commit"] = sp.list_prefix(
                ctx, f"{state.namespace}/{self.name()}/data/")
            last = sp.run_sql(ctx, jars, [
                f"INSERT INTO {target} VALUES "
                f"{_values([{'id': 4, 'p': 'c', 'v': 40, 'note': 'm4'}])}"])
            if not last.ok:
                raise FixtureInvalid(self.operation_id,
                                     {"fixture_sql_failed": last.stderr.splitlines()[-6:]})
        prepared["fixture"] = self.validate_fixture(ctx, state, prepared, jars)
        if kind == "register":
            dropped = sp.run_sql(ctx, jars, [f"DROP TABLE {state.namespace}.{self.name('_src')}"])
            gone = sp.catalog_entry(ctx, state.namespace, self.name("_src"))
            still = sp.storage_oracle.object_exists(
                ctx.object_store_container, ctx.bucket,
                prepared["fixture"]["pointer"].split("/", 3)[3],
                access_key=ctx.access_key, secret_key=ctx.secret_key)
            if not (dropped.ok and gone.get("exists") is False and still):
                raise FixtureInvalid(self.operation_id, {
                    "unregistered_fixture": {"drop_ok": dropped.ok, "row": gone,
                                             "metadata_file_still_in_storage": still}})
            prepared["fixture"]["unregistered"] = {"catalog_row_absent": True,
                                                   "metadata_file_still_in_storage": True}
        return prepared

    def validate_fixture(self, ctx, state, prepared, jars) -> dict:
        kind = self.spec.kind
        checks: dict = {}
        out: dict = {}
        if self.spec.session_source:
            files = self._local_files(ctx, prepared)
            out["source_files"] = files
            checks["fixture_producer_wrote_two_files"] = check(len(files) == 2, 2, files)
            # A direct file query resolves only in the session catalog; with the REST
            # catalog as default the path is sent to the server as a namespace
            # (MEASURED in run-p4e-smoke-c112: the fixture then BLOCKED, as it must).
            read = sp.run_sql(ctx, jars, [
                "USE spark_catalog",
                f"SELECT {spark.json_row(*COLUMNS)} FROM "
                f"parquet.`file:{self.source_dir(prepared)}`"])
            if kind == "add_filter":
                checks["fixture_producer_rows"] = check(read.ok, "readable", read.ok)
            else:
                checks["fixture_producer_rows"] = sp.rows_check(_source_rows(),
                                                                read.rows if read.ok else None)
            if kind != "snapshot":
                entry = sp.entry_with_metadata(ctx, state.namespace, self.name())
                snaps = (entry.get("metadata") or {}).get("snapshots") or []
                want = 1 if kind == "add_duplicate" else 0
                checks["target_table_state"] = check(
                    entry.get("exists") is True and len(snaps) == want,
                    f"exists with {want} snapshot(s)", {"exists": entry.get("exists"),
                                                        "snapshots": len(snaps)})
                out["pointer"] = entry.get("metadata_location")
                out["snapshot_ids"] = [s.get("snapshot-id") for s in snaps]
        else:
            name = self.name("_src") if kind == "register" else self.name()
            entry = sp.entry_with_metadata(ctx, state.namespace, name)
            metadata = entry.get("metadata") or {}
            snaps = metadata.get("snapshots") or []
            want = 3 if kind == "rewrite_incremental" else 2
            checks["history_fixture"] = check(len(snaps) == want, want, len(snaps))
            log = [m.get("metadata-file") for m in metadata.get("metadata-log") or []]
            out.update(pointer=entry.get("metadata_location"),
                       table_uuid=metadata.get("table-uuid"), location=metadata.get("location"),
                       metadata_files=log + [entry.get("metadata_location")],
                       snapshot_ids=[s.get("snapshot-id") for s in snaps])
            before = set(prepared.get("preexisting_data_objects") or [])
            data = [k for k in sp.list_prefix(ctx, f"{state.namespace}/{name}/data/")
                    if k not in before]
            out["data_objects"] = data
            out["preexisting_data_objects_ignored"] = len(before)
            checks["data_files_in_storage"] = check(len(data) == want, want, data)
        result = verdict(checks, **out)
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return result

    # -- execution ------------------------------------------------------------------
    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = sp.run_sql(ctx, jars, self._statements(state, prepared), extra_conf=RESOLVING_IO)
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [],
                             {"statements": self._statements(state, prepared),
                              "stdout_rows": sp.text_rows(run.stdout)})

    # -- oracles --------------------------------------------------------------------
    def verify_success(self, ctx, state, args, run, jars, prepared=None,
                       mutate: bool = False) -> dict:
        kind = self.spec.kind
        fixture = (prepared or {}).get("fixture") or {}
        target = self.target(state)
        entry = sp.entry_with_metadata(ctx, state.namespace, self.name())
        metadata = entry.get("metadata") or {}
        snapshots = metadata.get("snapshots") or []
        current = next((s for s in snapshots
                        if s.get("snapshot-id") == metadata.get("current-snapshot-id")), {})
        summary = current.get("summary") or {}
        checks: dict = {"target_in_catalog_db": check(
            entry.get("exists") is True and entry.get("iceberg_type") in ("TABLE", None),
            "a TABLE row", {k: entry.get(k) for k in ("exists", "iceberg_type")})}
        expected_rows = _filtered_rows() if kind == "add_filter" else _source_rows()
        if kind in ("snapshot", "add_table", "add_path"):
            want_files = "2" if not mutate else "3"
            checks["imported_two_data_files"] = check(
                summary.get("added-data-files") == want_files, want_files,
                summary.get("added-data-files"))
            checks["imported_record_count"] = check(
                summary.get("added-records") == str(len(expected_rows)),
                str(len(expected_rows)), summary.get("added-records"))
            copied = [k for k in sp.list_prefix(ctx, f"{state.namespace}/{self.name()}/")
                      if "/data/" in k]
            checks["no_data_copied_into_target"] = check(
                copied == [], [], copied, "files are referenced in place, not copied")
            after = self._local_files(ctx, prepared)
            checks["fixture_producer_files_untouched"] = check(
                after == fixture.get("source_files"), fixture.get("source_files"), after)
            if kind == "snapshot":
                props = metadata.get("properties") or {}
                checks["gc_disabled_protects_source"] = check(
                    props.get("gc.enabled") == "false", "false", props.get("gc.enabled"),
                    "a snapshot must not let expiry delete the source's files")
                checks["one_snapshot"] = check(len(snapshots) == 1, 1, len(snapshots))
        if kind == "register":
            checks["pointer_is_the_registered_file"] = check(
                entry.get("metadata_location") == fixture.get("pointer") and not mutate,
                fixture.get("pointer"), entry.get("metadata_location"))
            checks["same_table_uuid"] = check(
                metadata.get("table-uuid") == fixture.get("table_uuid"),
                fixture.get("table_uuid"), metadata.get("table-uuid"))
            checks["history_preserved"] = check(
                [s.get("snapshot-id") for s in snapshots] == fixture.get("snapshot_ids"),
                fixture.get("snapshot_ids"), [s.get("snapshot-id") for s in snapshots])
        if kind in ("rewrite_full", "rewrite_incremental"):
            return self._verify_rewrite(ctx, state, run, prepared, entry, mutate)
        if mutate and kind == "register":
            expected_rows = sp.mutated_rows(expected_rows)
        if kind == "add_table" and mutate:
            expected_rows = sp.mutated_rows(expected_rows)
        read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*COLUMNS)} FROM {target}"],
                          extra_conf=RESOLVING_IO)
        checks["rows_exact"] = sp.rows_check(expected_rows, read.rows if read.ok else None,
                                             "rows read through the Iceberg table vs the "
                                             "fixture producer's predicted rows")
        return verdict(checks, summary=summary, fixture_producer=prepared.get("fixture_producer"))

    def _verify_rewrite(self, ctx, state, run, prepared, entry, mutate) -> dict:
        kind = self.spec.kind
        fixture = (prepared or {}).get("fixture") or {}
        cells = [c for row in (getattr(run, "evidence", {}) or {}).get("stdout_rows") or []
                 for c in row]
        file_list = next((c for c in cells if c.startswith("s3://") and c.endswith("file-list")),
                         None)
        checks: dict = {"file_list_reported": check(bool(file_list), "s3://.../file-list", cells)}
        pairs: list[list[str]] = []
        if file_list:
            try:
                text = sp.fetch_bytes(ctx, file_list).decode()
                pairs = [line.split(",", 1) for line in text.splitlines() if line]
            except sp.storage_oracle.StorageError as exc:
                checks["file_list_readable"] = check(False, "readable", str(exc)[:200])
        target_prefix = self.copy_prefix(prepared) + ("-mutated" if mutate else "")
        checks["every_target_under_copy_prefix"] = check(
            bool(pairs) and all(len(p) == 2 and p[1].startswith(target_prefix) for p in pairs),
            target_prefix + "/...", pairs[:6])
        sources = {p[0] for p in pairs if p}
        data = {f"s3://{ctx.bucket}/{k}" for k in fixture.get("data_objects") or []}
        if kind == "rewrite_full":
            checks["every_data_file_listed"] = check(data <= sources, sorted(data),
                                                     sorted(sources))
        else:
            # Only the commit after start_version adds a data file to replicate.
            earlier = {f"s3://{ctx.bucket}/{k}" for k in
                       (prepared or {}).get("data_before_last_commit") or []}
            added = data - earlier
            checks["only_new_data_files_listed"] = check(
                bool(added) and (data & sources) == added, sorted(added),
                sorted(data & sources), "data committed before start_version is not re-listed")
        staged = [k for k in sp.list_prefix(ctx, self.staging(prepared).split("/", 3)[3])
                  if k.endswith(".metadata.json")]
        rewritten = None
        if staged:
            latest = sorted(staged)[-1]
            try:
                rewritten = sp.read_metadata(ctx, f"s3://{ctx.bucket}/{latest}")
            except sp.storage_oracle.StorageError:
                rewritten = None
        checks["rewritten_metadata_points_at_copy"] = check(
            bool(rewritten) and (rewritten or {}).get("location") == self.copy_prefix(prepared)
            and all((s.get("manifest-list") or "").startswith(self.copy_prefix(prepared))
                    for s in (rewritten or {}).get("snapshots") or []),
            self.copy_prefix(prepared), {"location": (rewritten or {}).get("location"),
                                         "staged": staged[-3:]})
        after = sp.catalog_entry(ctx, state.namespace, self.name())
        checks["source_table_untouched"] = check(
            after.get("metadata_location") == fixture.get("pointer"), fixture.get("pointer"),
            after.get("metadata_location"))
        return verdict(checks, file_list=file_list, pairs=len(pairs))

    def check_rejection(self, ctx, state, args, run, jars, prepared=None) -> dict:
        """MIG.add_files_duplicate: the target is unchanged (no second import)."""
        fixture = (prepared or {}).get("fixture") or {}
        entry = sp.entry_with_metadata(ctx, state.namespace, self.name())
        if not entry.get("readable") or not entry.get("metadata"):
            return {"mutated": None, "reason": "catalog DB or metadata.json unreadable"}
        snaps = [s.get("snapshot-id") for s in entry["metadata"].get("snapshots") or []]
        if self.spec.kind != "add_duplicate":
            # Any other import target starts EMPTY (validated); only its pointer and
            # snapshots can show a forbidden change. (RL-E-013: this branch used to
            # expect the duplicate fixture's imported rows for every kind.)
            moved = entry.get("metadata_location") != fixture.get("pointer")
            return {
                "mutated": moved or snaps != fixture.get("snapshot_ids"),
                "pointer_before": fixture.get("pointer"),
                "pointer_after": entry.get("metadata_location"),
                "snapshots_before": fixture.get("snapshot_ids"), "snapshots_after": snaps,
                "properties_after": (entry["metadata"].get("properties") or {}),
                "source": "catalog DB row + metadata.json of the import target",
            }
        read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*COLUMNS)} "
                                      f"FROM {self.target(state)}"], extra_conf=RESOLVING_IO)
        rows_ok = read.ok and sp.rows_check(_source_rows(), read.rows)["passed"]
        return {
            "mutated": not (entry.get("metadata_location") == fixture.get("pointer")
                            and snaps == fixture.get("snapshot_ids") and rows_ok),
            "pointer_before": fixture.get("pointer"),
            "pointer_after": entry.get("metadata_location"),
            "snapshots_before": fixture.get("snapshot_ids"), "snapshots_after": snaps,
            "rows_still_imported_once": rows_ok,
            "source": "catalog DB row + metadata.json of the import target + a read",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
#: MIG.migrate and MIG.migrate_backup have no adapter by disposition (module docstring).
ADAPTERS = tuple(MigOp(op) for op in sorted(SPECS))
