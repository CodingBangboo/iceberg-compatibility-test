"""STREAM family adapters (Phase 4 Batch E, A-P4-2: a Structured Streaming driver on the
same Spark client, no new engine).

All 12 inventory STREAM.* operations have an adapter, driven through
``infra/compose/spark/stream_driver.py`` submitted with the client's own pinned jars and
the same catalog configuration as spark-sql.

**Oracles (independent).**

* *Committed epochs*: every snapshot the streaming sink commits carries
  ``spark.sql.streaming.queryId`` and ``spark.sql.streaming.epochId`` in its summary
  (Iceberg ``SparkWrite`` streaming commit; verified by javap on the pinned jars). The
  oracle reads metadata.json from object storage and requires the epochs of the query
  to be exactly ``0..n-1``: no gap, no duplicate, one query id across restarts, and
  ``added-records`` per epoch equal to the input file of that micro-batch.
* *Exact rows*: sink rows (read back) and source micro-batches (reported per batch by
  the driver) are compared with rows predicted from the inputs the adapter wrote.
* *Physical evidence*: partition directories in the object listing
  (STREAM.write_partitioned), snapshot operations in metadata.json (the overwrite /
  delete snapshots a read must refuse or skip, the compaction during maintenance).

**Fixtures** (``append_history``, ``overwrite_history``, ``position_deleted``,
``partitioned``, ``stream_checkpoint``) are produced in their own client invocation and
validated from metadata.json (snapshot operations, one data file per append) before the
stream starts. Each operation uses its own table, so the base table ``wg.t`` stays
unchanged and the executor's read-back verifies that; STREAM.write_append writes INTO
the base table, as its inventory fixture ``base`` says, and its effect is modelled.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace

from .. import spark
from ..base import Applicability, Capability, CapabilityDecision, Decision, Effect
from . import _special as sp
from ._special import FixtureInvalid, SurfaceAdapter, SurfaceResult, check, verdict

FAMILY = "STREAM"

DOC = ("Iceberg Spark Structured Streaming docs (spark-structured-streaming: streaming "
       "reads with stream-from-timestamp, rate limits, skip-overwrite/skip-delete; "
       "streaming writes in append/complete mode, fanout, checkpoints)")
SCHEMA = "id INT, p STRING, v INT, note STRING"
QUERY_ID = "spark.sql.streaming.queryId"
EPOCH_ID = "spark.sql.streaming.epochId"
#: The floor client of the census; STREAM.upgrade_checkpoint resumes from it.
UPGRADE_FROM = "1.10.1"


def _row(i: int, p: str) -> dict:
    return {"id": i, "p": p, "v": i * 10, "note": f"s{i}"}


#: Input files (one micro-batch each) for the write operations.
WRITE_FILES = ([_row(201, "a"), _row(202, "b")], [_row(203, "a"), _row(204, "c")])
RESTART_FILES = ([_row(301, "a"), _row(302, "b")], [_row(303, "a")], [_row(304, "c")])
MAINT_FILES = ([_row(401, "a")], [_row(402, "b")], [_row(403, "a")], [_row(404, "c")])
#: Append commits of the read fixtures (one data file each).
APPENDS = ([_row(1, "a"), _row(2, "a")], [_row(3, "b"), _row(4, "b")],
           [_row(5, "c"), _row(6, "c")])
OVERWRITE_ROW = {"id": 90, "p": "o", "v": 900, "note": "overwrite"}


def _values(rows) -> str:
    from ..base import _literal
    return ", ".join("(" + ", ".join(_literal(r[k]) for k in ("id", "p", "v", "note")) + ")"
                     for r in rows)


def _version(pin: str | None) -> tuple:
    try:
        return tuple(int(x) for x in (pin or "").split("."))
    except ValueError:
        return ()


@dataclass(frozen=True)
class StreamSpec:
    kind: str                      # read | write
    fixture: str                   # append_history | overwrite_history | position_deleted | none
    options: tuple[tuple[str, str], ...] = ()
    output_mode: str = "append"
    partitioned: bool = False
    restart: bool = False
    upgrade: bool = False
    maintenance: bool = False
    from_timestamp: bool = False
    into_base: bool = False


SPECS: dict[str, StreamSpec] = {
    "STREAM.read_start": StreamSpec("read", "append_history", from_timestamp=True),
    "STREAM.read_rate": StreamSpec(
        "read", "append_history", options=(("streaming-max-files-per-micro-batch", "1"),)),
    "STREAM.read_overwrite_reject": StreamSpec("read", "overwrite_history"),
    "STREAM.read_skip_overwrite": StreamSpec(
        "read", "overwrite_history", options=(("streaming-skip-overwrite-snapshots", "true"),)),
    "STREAM.read_delete_reject": StreamSpec("read", "position_deleted"),
    "STREAM.read_skip_delete": StreamSpec(
        "read", "position_deleted", options=(("streaming-skip-delete-snapshots", "true"),)),
    "STREAM.write_append": StreamSpec("write", "none", into_base=True),
    "STREAM.write_complete": StreamSpec("write", "none", output_mode="complete"),
    "STREAM.write_partitioned": StreamSpec(
        "write", "none", partitioned=True, options=(("fanout-enabled", "true"),)),
    "STREAM.restart_checkpoint": StreamSpec("write", "none", restart=True),
    "STREAM.upgrade_checkpoint": StreamSpec("write", "none", restart=True, upgrade=True),
    "STREAM.maintenance": StreamSpec("write", "none", maintenance=True),
}
NEGATIVE = {"STREAM.read_overwrite_reject", "STREAM.read_delete_reject"}
FORMAT_FLOOR_2 = {"STREAM.read_delete_reject", "STREAM.read_skip_delete"}


class StreamOp(SurfaceAdapter):
    doc_evidence = DOC
    tags = ("stream",)

    def __init__(self, operation_id: str) -> None:
        self.operation_id = operation_id
        self.spec = SPECS[operation_id]
        self.negative = operation_id in NEGATIVE
        #: D19: only write_append touches the table under test (into_base); every
        #: other stream reads or writes its own table, recreated by its fixture.
        self.schema_bound = self.spec.into_base
        # Inventory format_constraint.minimum_candidate (position_deleted fixture).
        self.minimum_format = 2 if operation_id in FORMAT_FLOOR_2 else 1
        # Step 6: a restart case writes the stream and its checkpoint inside its own
        # step before restarting from it, so it produces fixtures.json
        # ``stream_checkpoint`` itself (curated INT.checkpoint_* compile as one step).
        self.produces_fixtures = ("stream_checkpoint",) if self.spec.restart else ()

    #: RL-0113: clients whose micro-batch source writes its initial offset through the
    #: TABLE's FileIO (javap of SparkMicroBatchStream$InitialOffsetStore: 1.10.1 and
    #: 1.10.2; 1.11.0, 1.12.0 and the frozen main use HadoopFileIO). Under this harness's
    #: S3FileIO catalog that write to the local checkpoint fails ("Invalid S3 URI,
    #: cannot determine scheme: file:..."), MEASURED in s9-r1c-atomic-1101; the pinned
    #: Spark image has no hadoop-aws, so an S3 checkpoint is not available either.
    TABLE_IO_OFFSET_STORE = ("1.10.1", "1.10.2")

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        if self.spec.kind == "read" and state.client_pin in self.TABLE_IO_OFFSET_STORE:
            return CapabilityDecision(
                Capability.BLOCKED_FIXTURE,
                f"client {state.client_pin} writes the streaming initial offset through "
                "the table FileIO (S3FileIO), which cannot write the harness's local "
                "checkpoint; no S3-capable Hadoop filesystem in the pinned Spark image "
                "(RL-0113): technically blocked, not a compatibility result",
                evidence="javap SparkMicroBatchStream$InitialOffsetStore; "
                         "artifacts/s9-r1c-atomic-1101 STREAM.read_delete_reject",
                basis="measured")
        return super().declare_capability(state, args, evidence)

    def structural_precondition(self, state, args) -> Decision:
        if self.spec.upgrade:
            frm = args.get("from_client", UPGRADE_FROM)
            if state.client_pin and _version(state.client_pin) <= _version(frm):
                return Decision(Applicability.NOT_APPLICABLE,
                                f"no client upgrade into {state.client_pin} from {frm}: "
                                "the resuming client must be newer than the writer")
        return super().structural_precondition(state, args)

    # -- names -------------------------------------------------------------------
    def table(self, state) -> str:
        if self.spec.into_base:
            return f"{state.namespace}.{state.table_name}"
        return f"{state.namespace}.{self.name()}"

    def files(self) -> tuple[list[dict], ...]:
        if self.spec.restart:
            return RESTART_FILES
        if self.spec.maintenance:
            return MAINT_FILES
        return WRITE_FILES

    # -- state model ---------------------------------------------------------------
    def expected_effect(self, state, args, outcome):
        if outcome == "expected_rejection" or not self.spec.into_base:
            return super().expected_effect(state, args, outcome)
        table = state.table
        names = table.schema.names()
        for index, batch in enumerate(self.files(), start=1):
            table = replace(table, rows=table.rows.append([{k: r.get(k) for k in names}
                                                           for r in batch]))
            table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        return Effect(state.with_table(table))

    def surface_statements(self, state, args, actor) -> list[str]:
        spec = self.spec
        options = ", ".join(f"{k}={v}" for k, v in spec.options) or "none"
        if spec.kind == "read":
            return [f"-- structured streaming READ of {self.table(state)} "
                    f"(Trigger.AvailableNow, options: {options})"]
        detail = ("restart from the same checkpoint" if spec.restart and not spec.upgrade
                  else f"resume with this client from a checkpoint written by "
                       f"{args.get('from_client', UPGRADE_FROM)}" if spec.upgrade
                  else "compaction while the query runs" if spec.maintenance else
                  f"{spec.output_mode} mode")
        return [f"-- structured streaming WRITE into {self.table(state)} ({detail}, "
                f"one micro-batch per input file, options: {options})"]

    # -- fixtures -------------------------------------------------------------------
    def _create_sql(self, state, *, partitioned: bool = False, complete: bool = False) -> list[str]:
        fmt = state.table.format_version or 2
        target = self.table(state)
        columns = "p STRING, n BIGINT, total BIGINT" if complete else (
            "id INT, p STRING, v INT, note STRING")
        part = " PARTITIONED BY (p)" if partitioned else ""
        props = f"'format-version'='{fmt}'"
        if self.spec.fixture == "position_deleted":
            props += ", 'write.delete.mode'='merge-on-read'"
        return [f"DROP TABLE IF EXISTS {target}",
                f"CREATE TABLE {target} ({columns}) USING iceberg{part} TBLPROPERTIES ({props})"]

    def fixture_statements(self, state) -> list[str]:
        spec = self.spec
        target = self.table(state)
        if spec.kind == "write":
            if spec.into_base:
                return []
            return self._create_sql(state, partitioned=spec.partitioned,
                                    complete=spec.output_mode == "complete")
        statements = self._create_sql(state)
        insert = (f"INSERT INTO {target} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                  "{values} AS v(id, p, v, note)")
        statements.append(insert.format(values=_values(APPENDS[0])))
        statements.append(insert.format(values=_values(APPENDS[1])))
        if spec.fixture == "overwrite_history":
            statements.append(f"INSERT OVERWRITE {target} VALUES {_values([OVERWRITE_ROW])}")
        elif spec.fixture == "position_deleted":
            statements.append(f"DELETE FROM {target} WHERE id = 1")
        statements.append(insert.format(values=_values(APPENDS[2])))
        return statements

    def _fixture_operations(self) -> list[str]:
        middle = {"overwrite_history": ["overwrite"], "position_deleted": ["delete"]}.get(
            self.spec.fixture, [])
        return ["append", "append"] + middle + ["append"]

    def validate_fixture(self, ctx, state) -> dict:
        name = self.table(state).split(".", 1)[1]
        entry = sp.entry_with_metadata(ctx, state.namespace, name)
        metadata = entry.get("metadata") or {}
        snapshots = metadata.get("snapshots") or []
        checks = {"fixture_table_in_catalog_db": check(
            entry.get("exists") is True, True, entry.get("exists"))}
        if self.spec.kind == "read":
            operations = [(s.get("summary") or {}).get("operation") for s in snapshots]
            checks["snapshot_operations"] = check(
                operations == self._fixture_operations(), self._fixture_operations(), operations)
            appends = [s for s in snapshots if (s.get("summary") or {}).get("operation") == "append"]
            files = [(s.get("summary") or {}).get("added-data-files") for s in appends]
            checks["one_data_file_per_append"] = check(
                files == ["1"] * len(appends), ["1"] * len(appends), files)
            if self.spec.fixture == "position_deleted":
                deletes = [s.get("summary") or {} for s in snapshots
                           if (s.get("summary") or {}).get("operation") == "delete"]
                checks["delete_snapshot_writes_deletes"] = check(
                    bool(deletes) and any(d.get("added-position-deletes") or d.get("added-dvs")
                                          or d.get("added-delete-files") for d in deletes),
                    "position deletes or deletion vectors", deletes)
            if self.spec.from_timestamp:
                stamps = [s.get("timestamp-ms") for s in snapshots]
                checks["commits_far_enough_apart"] = check(
                    len(stamps) == 3 and stamps[1] - stamps[0] >= 2, ">= 2 ms between s1, s2",
                    stamps)
        else:
            checks["fixture_table_empty"] = check(not snapshots, "no snapshots",
                                                  len(snapshots))
        result = verdict(checks, pointer=entry.get("metadata_location"),
                         snapshot_ids=[s.get("snapshot-id") for s in snapshots],
                         timestamps=[s.get("timestamp-ms") for s in snapshots])
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return result

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        prepared: dict = {"run": uuid.uuid4().hex[:8]}
        statements = self.fixture_statements(state)
        if statements:
            produced = sp.run_sql(ctx, jars, statements)
            if not produced.ok:
                raise FixtureInvalid(self.operation_id, {
                    "fixture_sql_failed": produced.stderr.splitlines()[-6:]})
            prepared["fixture"] = self.validate_fixture(ctx, state)
        elif self.spec.into_base:
            name = state.table_name
            entry = sp.entry_with_metadata(ctx, state.namespace, name)
            snapshots = (entry.get("metadata") or {}).get("snapshots") or []
            prepared["fixture"] = {"pointer": entry.get("metadata_location"),
                                   "snapshot_ids": [s.get("snapshot-id") for s in snapshots]}
        return prepared

    # -- execution ------------------------------------------------------------------
    def _paths(self, prepared) -> tuple[str, str]:
        run = (prepared or {}).get("run", "x")
        short = self.operation_id.split(".", 1)[1]
        return (f"{sp.SCRATCH}/stream/{short}-{run}/input",
                f"{sp.SCRATCH}/stream/{short}-{run}/checkpoint")

    def _inputs(self, source: str, batches) -> list[dict]:
        return [{"action": "write_input", "dir": source, "file": f"f{i:02d}.json", "rows": rows}
                for i, rows in enumerate(batches)]

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        spec = self.spec
        source, checkpoint = self._paths(prepared)
        target = self.table(state)
        options = dict(spec.options)
        if spec.kind == "read":
            if spec.from_timestamp:
                stamps = ((prepared or {}).get("fixture") or {}).get("timestamps") or []
                # Strictly between commit 1 and commit 2: whether the boundary is
                # inclusive cannot change which snapshots qualify.
                options["stream-from-timestamp"] = str(stamps[0] + 1)
            phases = [{"action": "stream_read", "source": target, "options": options,
                       "checkpoint": checkpoint}]
            run, events = sp.run_stream_driver(ctx, jars, phases, label=self.name())
            return SurfaceResult(run.returncode, run.stdout, run.stderr, [],
                                 {"events": events, "options": options})
        write = {"action": "stream_write", "source_dir": source, "schema": SCHEMA,
                 "target": target, "checkpoint": checkpoint, "output_mode": spec.output_mode,
                 "aggregate": spec.output_mode == "complete", "options": options}
        files = self.files()
        if spec.maintenance:
            phases = self._inputs(source, files[:2]) + [{
                "action": "stream_write_concurrent_sql", "source_dir": source,
                "schema": SCHEMA, "target": target, "checkpoint": checkpoint,
                "batches_before": 2,
                "maintenance": [
                    f"CALL {spark.CATALOG}.system.rewrite_data_files(table => "
                    f"'{target}', options => map('min-input-files','2'))"],
                "files_after": [{"file": f"f{i:02d}.json", "rows": rows}
                                for i, rows in enumerate(files[2:], start=2)]}]
            run, events = sp.run_stream_driver(ctx, jars, phases, label=self.name())
            return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {"events": events})
        if not spec.restart:
            phases = self._inputs(source, files) + [write]
            run, events = sp.run_stream_driver(ctx, jars, phases, label=self.name())
            return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {"events": events})
        # Restart: two PROCESSES on one durable checkpoint. The first writes two
        # micro-batches and exits; the second finds the same files plus new ones and
        # must commit only the new epochs.
        first_jars = jars
        if spec.upgrade:
            first_jars = jars.replace(f"/{state.client_pin}/", f"/{args.get('from_client', UPGRADE_FROM)}/") \
                .replace(f"-{state.client_pin}.jar", f"-{args.get('from_client', UPGRADE_FROM)}.jar")
        run1, events1 = sp.run_stream_driver(
            ctx, first_jars, self._inputs(source, files[:2]) + [write], label=self.name("_1"))
        if not run1.ok:
            return SurfaceResult(run1.returncode, run1.stdout, run1.stderr, [],
                                 {"events_first": events1, "first_jars": first_jars})
        more = [{"action": "write_input", "dir": source, "file": f"f{i:02d}.json", "rows": rows}
                for i, rows in enumerate(files[2:], start=2)]
        run2, events2 = sp.run_stream_driver(ctx, jars, more + [write], label=self.name("_2"))
        return SurfaceResult(run2.returncode, run1.stdout + run2.stdout,
                             run1.stderr + run2.stderr, [],
                             {"events_first": events1, "events": events2,
                              "first_jars": first_jars, "second_jars": jars})

    # -- oracles --------------------------------------------------------------------
    def _epochs(self, metadata: dict, before_ids: list) -> dict:
        new = [s for s in metadata.get("snapshots") or [] if s.get("snapshot-id") not in before_ids]
        streaming = [s for s in new if QUERY_ID in (s.get("summary") or {})]
        return {
            "new_snapshots": len(new),
            "streaming_snapshots": streaming,
            "query_ids": sorted({s["summary"][QUERY_ID] for s in streaming}),
            "epochs": [int(s["summary"][EPOCH_ID]) for s in streaming],
            "added_records": [int(s["summary"].get("added-records", 0)) for s in streaming],
            "operations": [(s.get("summary") or {}).get("operation") for s in new],
        }

    def verify_success(self, ctx, state, args, run, jars, prepared=None,
                       mutate: bool = False) -> dict:
        spec = self.spec
        evidence = getattr(run, "evidence", {}) or {}
        if spec.kind == "read":
            return self._verify_read(state, evidence, prepared, mutate)
        return self._verify_write(ctx, state, args, evidence, prepared, jars, mutate)

    def _expected_read_rows(self) -> list[dict]:
        spec = self.spec
        if spec.from_timestamp:
            return APPENDS[1] + APPENDS[2]
        # Skips emit every APPENDED row once (a streaming read is an append feed):
        # the overwrite's own rows and the delete are skipped, earlier appends stay.
        return APPENDS[0] + APPENDS[1] + APPENDS[2]

    def _verify_read(self, state, evidence, prepared, mutate) -> dict:
        reads = sp.phase_records(evidence.get("events") or [], "stream_read")
        batches = (reads[0].get("batches") if reads else None) or []
        emitted = [row for b in batches for row in b.get("rows") or []]
        expected = list(self._expected_read_rows())
        if mutate:
            expected = sp.mutated_rows(expected)
        checks = {
            "driver_completed": check(bool(reads), "stream_read phase done",
                                      sp.failed_phase(evidence.get("events") or [])),
            "emitted_rows_exactly_once": sp.rows_check(
                expected, emitted, "every expected row once, nothing else"),
        }
        if self.spec.options and dict(self.spec.options).get(
                "streaming-max-files-per-micro-batch"):
            sizes = [len(b.get("rows") or []) for b in batches if b.get("rows")]
            checks["each_micro_batch_within_limit"] = check(
                sizes == [2, 2, 2], "three batches of one 2-row file each", sizes,
                "max-files-per-micro-batch=1 and one data file per append")
        return verdict(checks, batches=[{"batch_id": b.get("batch_id"),
                                         "rows": len(b.get("rows") or [])} for b in batches],
                       options=evidence.get("options"))

    def _expected_sink_rows(self) -> list[dict]:
        rows = [r for batch in self.files() for r in batch]
        if self.spec.output_mode == "complete":
            totals: dict[str, dict] = {}
            for r in rows:
                cell = totals.setdefault(r["p"], {"p": r["p"], "n": 0, "total": 0})
                cell["n"] += 1
                cell["total"] += r["v"]
            return list(totals.values())
        return rows

    def _verify_write(self, ctx, state, args, evidence, prepared, jars, mutate) -> dict:
        spec = self.spec
        target = self.table(state)
        name = target.split(".", 1)[1]
        entry = sp.entry_with_metadata(ctx, state.namespace, name)
        metadata = entry.get("metadata") or {}
        before = ((prepared or {}).get("fixture") or {}).get("snapshot_ids") or []
        epochs = self._epochs(metadata, before)
        files = self.files()
        expected_epochs = list(range(len(files)))
        if mutate:
            expected_epochs = expected_epochs + [len(files)]
        checks = {
            "sink_metadata_readable": check(bool(metadata), "metadata.json",
                                            entry.get("metadata_error") or "ok"),
            "epochs_contiguous_no_duplicates": check(
                sorted(epochs["epochs"]) == expected_epochs
                and len(set(epochs["epochs"])) == len(epochs["epochs"]),
                expected_epochs, epochs["epochs"],
                "spark.sql.streaming.epochId of every snapshot the query committed"),
            "one_query_id": check(len(epochs["query_ids"]) == 1, 1, epochs["query_ids"],
                                  "a restart from the same checkpoint keeps the query id"),
        }
        if spec.output_mode == "append":
            by_epoch = dict(zip(epochs["epochs"], epochs["added_records"]))
            wanted = {i: len(rows) for i, rows in enumerate(files)}
            checks["added_records_per_epoch"] = check(by_epoch == wanted, wanted, by_epoch)
        else:
            ops = [(s.get("summary") or {}).get("operation") for s in epochs["streaming_snapshots"]]
            checks["complete_mode_overwrites"] = check(
                ops == ["overwrite"] * len(files), ["overwrite"] * len(files), ops)
        if not spec.into_base:
            columns = ("p", "n", "total") if spec.output_mode == "complete" else (
                "id", "p", "v", "note")
            read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*columns)} FROM {target}"])
            checks["sink_rows_exact"] = sp.rows_check(
                self._expected_sink_rows(), read.rows if read.ok else None,
                "sink rows vs rows predicted from the input files")
        if spec.partitioned:
            listed = sp.list_prefix(ctx, f"{state.namespace}/{name}/data/")
            dirs = sorted({k.split("/data/", 1)[1].split("/", 1)[0] for k in listed
                           if "/data/" in k})
            wanted = sorted({f"p={r['p']}" for batch in files for r in batch})
            checks["partition_directories_in_storage"] = check(dirs == wanted, wanted, dirs)
            spec_fields = [f.get("name") for s in metadata.get("partition-specs") or []
                           for f in s.get("fields") or []]
            checks["identity_partition_spec"] = check(spec_fields == ["p"], ["p"], spec_fields)
        if spec.upgrade:
            first = sp.phase_records(evidence.get("events_first") or [], "stream_write")
            started = [e for e in evidence.get("events_first") or []
                       if e.get("event") == "session_started"]
            second = [e for e in evidence.get("events") or [] if e.get("event") == "session_started"]
            frm = args.get("from_client", UPGRADE_FROM)
            checks["first_writer_ran_old_client"] = check(
                bool(started) and started[0].get("iceberg_version") == frm, frm,
                started[0].get("iceberg_version") if started else None)
            checks["resuming_writer_ran_this_client"] = check(
                bool(second) and second[0].get("iceberg_version") == state.client_pin,
                state.client_pin, second[0].get("iceberg_version") if second else None)
            checks["first_writer_committed"] = check(bool(first), "stream_write done", first)
        if spec.maintenance:
            done = sp.phase_records(evidence.get("events") or [], "stream_write_concurrent_sql")
            checks["query_active_during_maintenance"] = check(
                bool(done) and done[0].get("query_active_during_maintenance") is True, True,
                done[0].get("query_active_during_maintenance") if done else None)
            checks["compaction_committed_between_epochs"] = check(
                "replace" in epochs["operations"], "a replace snapshot", epochs["operations"])
        return verdict(checks, epochs={k: v for k, v in epochs.items()
                                       if k != "streaming_snapshots"})

    def check_rejection(self, ctx, state, args, run, jars, prepared=None) -> dict:
        """A refused read: no incorrect row emitted, and the source table untouched."""
        evidence = getattr(run, "evidence", {}) or {}
        fixture = (prepared or {}).get("fixture") or {}
        name = self.table(state).split(".", 1)[1]
        entry = sp.catalog_entry(ctx, state.namespace, name)
        if not entry.get("readable"):
            return {"mutated": None, "reason": "catalog DB unreadable"}
        # Batches emitted before the refusal are reported on the phase_failed event.
        emitted = [row for e in evidence.get("events") or [] if e.get("action") == "stream_read"
                   for b in e.get("batches") or [] for row in b.get("rows") or []]
        refused = sp.failed_phase(evidence.get("events") or [])
        allowed = APPENDS[0] + APPENDS[1]
        wrong = [r for r in emitted if r not in allowed]
        return {
            "mutated": entry.get("metadata_location") != fixture.get("pointer") or bool(wrong),
            "source_pointer_before": fixture.get("pointer"),
            "source_pointer_after": entry.get("metadata_location"),
            "rows_emitted_before_refusal": emitted,
            "incorrect_rows_emitted": wrong,
            "refusal_reported_by_driver": refused,
            "source": "catalog DB row of the source table + rows the driver emitted",
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = tuple(StreamOp(op) for op in sorted(SPECS))
