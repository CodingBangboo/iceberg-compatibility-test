"""META family adapters: the sixteen metadata-table reads (Phase 4 Step 4, Batch C).

Which Iceberg table and access form each inventory operation uses is NOT redefined
here: it comes from `runner/metadata_tables.OPERATIONS`, the table the F-01
investigation executed all sixteen operations from (``suffix``, ``suffix_v1``,
``time_travel``, ``dataframe``). These adapters run the same reads through the
generic executor, with a typed binding, a fixture, and an oracle that compares the
rows with metadata.json and the object listing -- never with another metadata table,
and never with "the query returned something".

**F-01 is reproduced, not excused.** On client 1.10.1 x server 1.12.0 every one of
these reads is rejected by the Apache REST fixture's Jetty (``Suspicious Path
Character`` for the ``%1F`` namespace separator). The adapters claim SUPPORTED from
the documentation, so the executor grades that rejection ``FAIL_COMPATIBILITY``
(`v4_verdicts.classify_step`, claim ``supported``). It is never registered as an
expected rejection. Its attribution to the fixture's HTTP layer is a separate axis,
established by the existing controls (`metadata_tables.run`: the second REST
implementation and the two concurrent fixture releases; ADR-0006), and is recorded
next to the verdict, never instead of it.

Capability evidence: ``spec/capability/meta.json``.
"""

from __future__ import annotations

import subprocess

from ...runner import timing
from ...runner import metadata_tables as q2
from . import _history as h
from ._history import Check, HistoryAdapter

FAMILY = "META"

DOCS = "https://iceberg.apache.org/docs/latest/spark-queries/#inspecting-tables"


def _int(summary: dict, key: str) -> int:
    try:
        return int((summary or {}).get(key) or 0)
    except (TypeError, ValueError):
        return -1


def _current_summary(meta: dict) -> dict:
    return h._snap(meta, meta.get("current-snapshot-id")).get("summary") or {}


def _paths_exist(obs, paths, what: str) -> Check:
    paths = sorted({p for p in paths if p})
    if obs.objects is None:
        return Check(f"{what} exist in object storage", False, "object listing unavailable")
    missing = [p for p in paths if p not in obs.objects]
    return Check(f"{what} exist in object storage ({len(paths)})", bool(paths) and not missing,
                 {"missing": missing[:10]})


class MetaRead(HistoryAdapter):
    """Read one metadata table; check its rows against metadata.json."""

    evidence_url = DOCS
    support_reason = "metadata tables are documented Spark read surfaces"
    wants_objects = True
    needs_ids = False
    read_only = True
    #: Field name -> SQL expression, rendered with ``named_struct``.
    columns: tuple[tuple[str, str], ...] = ()

    @property
    def spec(self) -> dict:
        return q2.OPERATIONS[self.operation_id]

    def target_sql(self, fq, args, ids, runtime):
        return [h.marker_select_named(self.columns, f"{fq}.{self.spec['table']}")]

    def op_checks(self, obs, args, runtime):
        rows = h.marker_rows(obs.stdout)
        return self.row_checks(obs, rows)

    def row_checks(self, obs, rows) -> list[Check]:
        raise NotImplementedError(self.operation_id)


def _snapshot_triples(meta: dict) -> list[list]:
    return sorted([s.get("snapshot-id"), s.get("parent-snapshot-id"),
                   (s.get("summary") or {}).get("operation")]
                  for s in meta.get("snapshots") or [])


class History(MetaRead):
    operation_id = "META.history"
    columns = (("snapshot_id", "snapshot_id"), ("parent_id", "parent_id"),
               ("is_current_ancestor", "is_current_ancestor"))

    def row_checks(self, obs, rows):
        meta = obs.meta_after
        parents = {s.get("snapshot-id"): s.get("parent-snapshot-id")
                   for s in meta.get("snapshots") or []}
        chain = set(h.ancestry(meta, meta.get("current-snapshot-id")))
        want = sorted([e.get("snapshot-id"), parents.get(e.get("snapshot-id")),
                       e.get("snapshot-id") in chain]
                      for e in meta.get("snapshot-log") or [])
        got = sorted([r.get("snapshot_id"), r.get("parent_id"), r.get("is_current_ancestor")]
                     for r in rows)
        return [Check("history rows = snapshot-log with parents and current ancestry",
                      bool(want) and got == want, {"expected": want, "actual": got})]


class MetadataLog(MetaRead):
    operation_id = "META.metadata_log"
    columns = (("file", "file"), ("latest_snapshot_id", "latest_snapshot_id"))

    def row_checks(self, obs, rows):
        meta = obs.meta_after
        want = sorted([e.get("metadata-file") for e in meta.get("metadata-log") or []]
                      + [obs.pointer])
        got = sorted(r.get("file") for r in rows)
        last = [r for r in rows if r.get("file") == obs.pointer]
        return [
            Check("metadata_log_entries files = metadata-log + the current pointer",
                  got == want, {"expected": want, "actual": got}),
            Check("the current pointer's row names the current snapshot",
                  len(last) == 1 and last[0].get("latest_snapshot_id")
                  == meta.get("current-snapshot-id"), last),
        ]


class Snapshots(MetaRead):
    operation_id = "META.snapshots"
    columns = (("snapshot_id", "snapshot_id"), ("parent_id", "parent_id"),
               ("operation", "operation"))

    def row_checks(self, obs, rows):
        want = _snapshot_triples(obs.meta_after)
        got = sorted([r.get("snapshot_id"), r.get("parent_id"), r.get("operation")]
                     for r in rows)
        return [Check("snapshots rows (id, parent, operation) = metadata.json",
                      bool(want) and got == want, {"expected": want, "actual": got})]


class Entries(MetaRead):
    operation_id = "META.entries"
    columns = (("status", "status"), ("snapshot_id", "snapshot_id"),
               ("content", "data_file.content"), ("file_path", "data_file.file_path"))

    def row_checks(self, obs, rows):
        summary = _current_summary(obs.meta_after)
        live_data = [r for r in rows if r.get("status") != 2 and r.get("content") == 0]
        ids = {s.get("snapshot-id") for s in obs.meta_after.get("snapshots") or []}
        return [
            Check("live data entries = current summary total-data-files",
                  len(live_data) == _int(summary, "total-data-files"),
                  {"expected": _int(summary, "total-data-files"), "actual": len(live_data)}),
            Check("every entry's snapshot_id is a snapshot of the table",
                  bool(rows) and all(r.get("snapshot_id") in ids for r in rows)),
            _paths_exist(obs, [r.get("file_path") for r in rows if r.get("status") != 2],
                         "live entry files"),
        ]


class Files(MetaRead):
    operation_id = "META.files"
    minimum_format = 2
    fixture = "position_deleted"
    columns = (("content", "content"), ("file_path", "file_path"),
               ("record_count", "record_count"))

    def row_checks(self, obs, rows):
        summary = _current_summary(obs.meta_after)
        data = [r for r in rows if r.get("content") == 0]
        deletes = [r for r in rows if r.get("content") not in (0, None)]
        return [
            Check("data files = total-data-files",
                  len(data) == _int(summary, "total-data-files"),
                  {"expected": _int(summary, "total-data-files"), "actual": len(data)}),
            Check("delete files = total-delete-files",
                  len(deletes) == _int(summary, "total-delete-files"),
                  {"expected": _int(summary, "total-delete-files"), "actual": len(deletes)}),
            Check("records in data files = total-records",
                  sum(int(r.get("record_count") or 0) for r in data)
                  == _int(summary, "total-records")),
            _paths_exist(obs, [r.get("file_path") for r in rows], "listed files"),
        ]


class FilesV1(Files):
    operation_id = "META.files_v1"
    minimum_format = 1
    fixture = None

    def parameter_domain(self, state, policy):
        if state.table.format_version != 1:
            return []
        return super().parameter_domain(state, policy)

    def structural_precondition(self, state, args):
        from ..base import Applicability, Decision

        if state.table.format_version != 1:
            return Decision(Applicability.NOT_APPLICABLE, "META.files_v1 is the format-1 read")
        return super().structural_precondition(state, args)


class Manifests(MetaRead):
    operation_id = "META.manifests"
    columns = (("content", "content"), ("path", "path"),
               ("added_data", "added_data_files_count"),
               ("existing_data", "existing_data_files_count"),
               ("added_delete", "added_delete_files_count"),
               ("existing_delete", "existing_delete_files_count"))

    def row_checks(self, obs, rows):
        summary = _current_summary(obs.meta_after)
        data = sum(int(r.get("added_data") or 0) + int(r.get("existing_data") or 0)
                   for r in rows if r.get("content") == 0)
        return [
            Check("data manifests account for total-data-files",
                  data == _int(summary, "total-data-files"),
                  {"expected": _int(summary, "total-data-files"), "actual": data}),
            _paths_exist(obs, [r.get("path") for r in rows], "manifests"),
        ]


class Partitions(MetaRead):
    operation_id = "META.partitions"
    fixture = "evolved_partition"
    columns = (("record_count", "record_count"), ("file_count", "file_count"))

    def row_checks(self, obs, rows):
        summary = _current_summary(obs.meta_after)
        return [
            Check("partition record counts sum to total-records",
                  sum(int(r.get("record_count") or 0) for r in rows)
                  == _int(summary, "total-records"),
                  {"expected": _int(summary, "total-records"),
                   "rows": rows}),
            Check("partition file counts sum to total-data-files",
                  sum(int(r.get("file_count") or 0) for r in rows)
                  == _int(summary, "total-data-files")),
            Check("old and new partition values both reported (>1 partition)", len(rows) > 1,
                  len(rows)),
        ]


class PositionDeletes(MetaRead):
    operation_id = "META.position_deletes"
    minimum_format = 2
    fixture = "position_deleted"
    columns = (("file_path", "file_path"), ("pos", "pos"),
               ("delete_file_path", "delete_file_path"))

    def row_checks(self, obs, rows):
        summary = _current_summary(obs.meta_after)
        return [
            Check("position_deletes rows = total-position-deletes",
                  len(rows) == _int(summary, "total-position-deletes") and bool(rows),
                  {"expected": _int(summary, "total-position-deletes"), "actual": rows}),
            _paths_exist(obs, [r.get("delete_file_path") for r in rows], "delete files"),
            _paths_exist(obs, [r.get("file_path") for r in rows], "deleted-from data files"),
        ]


def _added(meta: dict, key: str) -> int:
    return sum(_int(s.get("summary") or {}, key) for s in meta.get("snapshots") or [])


class AllDataFiles(MetaRead):
    operation_id = "META.all_data_files"
    columns = (("file_path", "file_path"),)

    def row_checks(self, obs, rows):
        distinct = {r.get("file_path") for r in rows}
        want = _added(obs.meta_after, "added-data-files")
        return [Check("distinct data files across all snapshots = sum of added-data-files",
                      len(distinct) == want and want > 0,
                      {"expected": want, "actual": len(distinct), "rows": len(rows)}),
                _paths_exist(obs, distinct, "historical data files")]


class AllDeleteFiles(MetaRead):
    operation_id = "META.all_delete_files"
    minimum_format = 2
    fixture = "position_deleted"
    columns = (("content", "content"), ("file_path", "file_path"))

    def row_checks(self, obs, rows):
        distinct = {r.get("file_path") for r in rows}
        want = _added(obs.meta_after, "added-delete-files")
        return [Check("distinct delete files across all snapshots = sum of added-delete-files",
                      len(distinct) == want and want > 0,
                      {"expected": want, "actual": len(distinct)}),
                _paths_exist(obs, distinct, "historical delete files")]


class AllEntries(MetaRead):
    operation_id = "META.all_entries"
    columns = (("snapshot_id", "snapshot_id"), ("status", "status"),
               ("content", "data_file.content"), ("file_path", "data_file.file_path"))

    def row_checks(self, obs, rows):
        added = {r.get("file_path") for r in rows if r.get("content") == 0
                 and r.get("status") == 1}
        want = _added(obs.meta_after, "added-data-files")
        ids = {s.get("snapshot-id") for s in obs.meta_after.get("snapshots") or []}
        return [
            Check("distinct ADDED data entries across all manifests = sum of added-data-files",
                  len(added) == want and want > 0, {"expected": want, "actual": len(added)}),
            Check("every entry's snapshot_id is a snapshot of the table",
                  bool(rows) and all(r.get("snapshot_id") in ids for r in rows)),
        ]


class AllManifests(MetaRead):
    operation_id = "META.all_manifests"
    columns = (("path", "path"), ("reference_snapshot_id", "reference_snapshot_id"))

    def row_checks(self, obs, rows):
        want = sorted(s.get("snapshot-id") for s in obs.meta_after.get("snapshots") or [])
        got = sorted({r.get("reference_snapshot_id") for r in rows})
        return [Check("every snapshot's manifest list is represented",
                      got == want and bool(want), {"expected": want, "actual": got}),
                _paths_exist(obs, [r.get("path") for r in rows], "manifests")]


class Refs(MetaRead):
    operation_id = "META.refs"
    fixture = "branched"
    columns = (("name", "name"), ("type", "type"), ("snapshot_id", "snapshot_id"))

    def row_checks(self, obs, rows):
        want = sorted([n, (r.get("type") or "").upper(), r.get("snapshot-id")]
                      for n, r in (obs.meta_after.get("refs") or {}).items())
        got = sorted([r.get("name"), (r.get("type") or "").upper(), r.get("snapshot_id")]
                     for r in rows)
        return [Check("refs rows (name, type, snapshot) = metadata.json refs",
                      len(want) > 1 and got == want, {"expected": want, "actual": got})]


class MetadataTimeTravel(MetaRead):
    operation_id = "META.metadata_time_travel"
    binding = {"at": "s1"}
    needs_ids = True

    def target_sql(self, fq, args, ids, runtime):
        at = ids[args["at"]]
        return [
            h.marker_select_named(
                (("src", "'files'"), ("content", "content"), ("record_count", "record_count")),
                f"{fq}.files VERSION AS OF {at}"),
            h.marker_select_named(
                (("src", "'manifests'"), ("content", "content"),
                 ("added_data", "added_data_files_count"),
                 ("existing_data", "existing_data_files_count")),
                f"{fq}.manifests VERSION AS OF {at}"),
        ]

    def row_checks(self, obs, rows):
        at_id = obs.ids_before.get("s1")
        summary = h._snap(obs.meta_after, at_id).get("summary") or {}
        files = [r for r in rows if r.get("src") == "files" and r.get("content") == 0]
        manifests = [r for r in rows if r.get("src") == "manifests" and r.get("content") == 0]
        in_manifests = sum(int(r.get("added_data") or 0) + int(r.get("existing_data") or 0)
                           for r in manifests)
        return [
            Check("files AS OF s1 = s1's total-data-files",
                  len(files) == _int(summary, "total-data-files") and bool(files),
                  {"expected": _int(summary, "total-data-files"), "actual": len(files)}),
            Check("records AS OF s1 = s1's total-records",
                  sum(int(r.get("record_count") or 0) for r in files)
                  == _int(summary, "total-records")),
            Check("manifests AS OF s1 account for s1's data files",
                  in_manifests == _int(summary, "total-data-files")),
            Check("the historical view differs from the current one (s1 is not current)",
                  at_id != obs.meta_after.get("current-snapshot-id")),
        ]


_DF_SCRIPT = """
import json, sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
target, form = sys.argv[1], sys.argv[2]
df = spark.table(target) if form == "spark_table" else spark.read.format("iceberg").load(target)
for r in df.select("snapshot_id", "parent_id", "operation").collect():
    print("%s%s" % ("{marker}", json.dumps({{"form": form, "snapshot_id": r[0],
                                           "parent_id": r[1], "operation": r[2]}})))
"""
_DF_PATH = "/tmp/batchc_metadata_df.py"
FORMS = ("spark_table", "reader_load")


class MetadataDataFrame(MetaRead):
    """``META.metadata_df``: the DataFrame API, both access forms, via spark-submit.

    The one non-spark-sql surface in Batch C, run through the executor's
    ``run_statements`` hook. Same forms as the F-01 run (`metadata_tables`).
    """

    operation_id = "META.metadata_df"

    def target_sql(self, fq, args, ids, runtime):
        target = f"{fq}.{self.spec['table']}"
        return [f"DATAFRAME {form} {target}" for form in FORMS]

    def run_statements(self, ctx, statements, jars):
        from .. import spark

        subprocess.run(["docker", "exec", "-i", ctx.spark_container, "sh", "-c",
                        f"cat > {_DF_PATH}"],
                       input=_DF_SCRIPT.format(marker=h.MARKER), capture_output=True,
                       text=True, timeout=60, check=True)
        out, err, code = [], [], 0
        for statement in statements:
            _, form, target = statement.split(" ", 2)
            with timing.client_call(pooled=False):  # own client JVM (Phase 4.5)
                done = subprocess.run(
                    ["docker", "exec", ctx.spark_container, "/opt/spark/bin/spark-submit",
                     "--master", "local[*]", "--jars", jars, *spark.catalog_conf(),
                     _DF_PATH, target, form],
                    capture_output=True, text=True, timeout=420)
            out.append(done.stdout)
            err.append(done.stderr)
            code = code or done.returncode
        stdout = "\n".join(out)
        return spark.SqlResult(returncode=code, stdout=stdout, stderr="\n".join(err),
                               rows=spark._parse_json_rows(stdout))

    def row_checks(self, obs, rows):
        want = _snapshot_triples(obs.meta_after)
        checks = []
        for form in FORMS:
            got = sorted([r.get("snapshot_id"), r.get("parent_id"), r.get("operation")]
                         for r in rows if r.get("form") == form)
            checks.append(Check(f"{form}: (id, parent, operation) = metadata.json",
                                bool(want) and got == want, {"expected": want, "actual": got}))
        return checks


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    History(),
    MetadataLog(),
    Snapshots(),
    Entries(),
    Files(),
    FilesV1(),
    Manifests(),
    Partitions(),
    PositionDeletes(),
    AllDataFiles(),
    AllDeleteFiles(),
    AllEntries(),
    AllManifests(),
    Refs(),
    MetadataDataFrame(),
    MetadataTimeTravel(),
)
