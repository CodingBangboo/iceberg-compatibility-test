"""Structured Streaming driver for the STREAM.* adapters (Phase 4 Batch E, A-P4-2).

The same pinned Spark client as every other operation: this script is submitted with
the same ``--jars`` (the checksum-verified Iceberg runtime of the client under test)
and the same catalog configuration that ``adapters/spark.catalog_conf`` passes to
``spark-sql``. It is not a second engine and not a second catalog; it exists only
because Structured Streaming has no SQL surface.

It executes a JSON plan of phases in ONE SparkSession and writes one JSON event per
line. The harness never parses console output. Grading is done outside, from the
catalog database and metadata.json in object storage (committed epochs, snapshot
summaries) and from the exact rows this driver reports per micro-batch.

Phases (``plan["phases"]``):

* ``{"action": "sql", "statements": [...]}`` -- run statements in this session;
* ``{"action": "write_input", "dir": d, "file": f, "rows": [...]}`` -- write one JSON
  file (one row per line) into a local streaming source directory;
* ``{"action": "stream_write", ...}`` -- file source -> Iceberg sink, one micro-batch
  per input file (``maxFilesPerTrigger=1``), ``Trigger.AvailableNow``;
* ``{"action": "stream_read", ...}`` -- Iceberg source -> ``foreachBatch``, reporting
  every micro-batch's rows, ``Trigger.AvailableNow``;
* ``{"action": "stream_write_concurrent_sql", ...}`` -- a running processing-time query
  while this driver runs SQL (maintenance) in the same session, then more input.
* ``{"action": "external_sql", "statements": [...]}`` -- the same statements in a
  SEPARATE client process (``spark-sql``, same jars and conf), i.e. another writer.

Invoked as:
    spark-submit stream_driver.py <plan.json> <out.jsonl>
Exit code 0 when every phase completed, 1 when a phase raised (the exception is also
printed to stderr, so the harness's exception summary sees the real type/message).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import traceback


def emit(handle, record: dict) -> None:
    handle.write(json.dumps(record, default=str, sort_keys=True) + "\n")
    handle.flush()
    os.fsync(handle.fileno())


def rows_of(data_frame) -> list[dict]:
    # asDict keeps None as None, so null and missing stay distinct.
    return [row.asDict(recursive=True) for row in data_frame.collect()]


#: Phase 4.5 (RL-0128): printed when an AvailableNow query has not terminated within
#: the phase timeout. The harness maps it to INCONCLUSIVE_INFRA: a stalled query says
#: nothing about Iceberg (MEASURED: a JVM stall of ~587 s with no heartbeats, the
#: timeout returned False, and the driver reported the half-run query as a success).
STREAM_TIMEOUT_MARKER = "HARNESS_STREAM_TIMEOUT"


def await_finished(query, timeout_seconds) -> None:
    """Wait for an AvailableNow query; raise if it timed out or failed."""
    finished = query.awaitTermination(timeout_seconds)
    if not finished:
        try:
            query.stop()
        finally:
            raise RuntimeError(
                f"{STREAM_TIMEOUT_MARKER}: streaming query {query.id} did not terminate "
                f"within {timeout_seconds} s")
    error = query.exception()
    if error is not None:
        raise RuntimeError(f"streaming query terminated with exception: {error}")


class PhaseError(Exception):
    """A phase failed after producing partial results worth reporting."""

    def __init__(self, message: str, detail: dict) -> None:
        super().__init__(message)
        self.detail = detail


def _java_cause(exc: BaseException) -> str:
    """The JVM exception chain as text, when py4j gives us one."""
    parts = []
    while isinstance(exc, PhaseError) and exc.__cause__ is not None:
        exc = exc.__cause__
    java = getattr(exc, "_origin", None) or getattr(exc, "java_exception", None)
    while java is not None:
        try:
            parts.append(f"{java.getClass().getName()}: {java.getMessage()}")
            java = java.getCause()
        except Exception:  # noqa: BLE001 - best effort, never mask the original
            break
    return "\n".join(parts)


def main() -> int:
    plan_path, out_path = sys.argv[1], sys.argv[2]
    plan = json.load(open(plan_path))
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("iceberg-compat-stream-driver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    status = 0
    with open(out_path, "w") as out:
        emit(out, {"event": "session_started",
                   "application_id": spark.sparkContext.applicationId,
                   "iceberg_version": spark.sql(
                       "SELECT reflect('org.apache.iceberg.IcebergBuild', 'version') AS v"
                   ).collect()[0]["v"]})
        for index, phase in enumerate(plan["phases"]):
            action = phase["action"]
            try:
                record = run_phase(spark, phase, plan)
                emit(out, {"event": "phase_done", "index": index, "action": action,
                           **record})
            except Exception as exc:  # noqa: BLE001 - reported, then the run stops
                cause = _java_cause(exc)
                emit(out, {"event": "phase_failed", "index": index, "action": action,
                           "python_type": type(exc).__name__, "message": str(exc)[:4000],
                           "java_cause_chain": cause,
                           **(exc.detail if isinstance(exc, PhaseError) else {})})
                sys.stderr.write(f"stream_driver phase {index} ({action}) failed\n")
                if cause:
                    sys.stderr.write(cause + "\n")
                traceback.print_exc()
                status = 1
                break
    spark.stop()
    return status


def run_phase(spark, phase: dict, plan: dict) -> dict:
    action = phase["action"]
    if action == "sql":
        results = []
        for statement in phase["statements"]:
            frame = spark.sql(statement)
            results.append(rows_of(frame) if phase.get("collect") else None)
        return {"statements": len(phase["statements"]),
                "results": results if phase.get("collect") else None}
    if action == "write_input":
        os.makedirs(phase["dir"], exist_ok=True)
        # Write to a hidden temp name then rename: the file source must never see a
        # half-written file (it ignores names starting with '.').
        final = os.path.join(phase["dir"], phase["file"])
        temp = os.path.join(phase["dir"], "." + phase["file"] + ".tmp")
        with open(temp, "w") as handle:
            for row in phase["rows"]:
                handle.write(json.dumps(row) + "\n")
        os.rename(temp, final)
        return {"file": final, "rows": len(phase["rows"])}
    if action == "stream_write":
        return stream_write(spark, phase)
    if action == "stream_read":
        return stream_read(spark, phase)
    if action == "stream_write_concurrent_sql":
        return stream_write_concurrent_sql(spark, phase)
    if action == "external_sql":
        return external_sql(phase, plan)
    raise ValueError(f"unknown phase action {action!r}")


def _source(spark, phase: dict):
    reader = (spark.readStream.schema(phase["schema"])
              .option("maxFilesPerTrigger", 1).json(phase["source_dir"]))
    # The file source reads every column as nullable, and an Iceberg table with a
    # required ``id`` refuses a nullable input column (MEASURED: "id should be
    # required, but is optional"). coalesce with a sentinel makes the column
    # non-nullable without weakening any check: no input row has a null id, and a
    # -1 reaching the sink would fail the exact-rows oracle.
    reader = reader.selectExpr("coalesce(id, -1) AS id", "p", "v", "note")
    if phase.get("aggregate"):
        # Complete mode needs an aggregation: one row per key with its count and sum.
        # Explicit, ordered aggregate columns. A dict-style agg() does not fix the
        # column order (MEASURED: it produced total before n, which Iceberg refuses
        # as "total is out of order, before n").
        from pyspark.sql import functions as F
        reader = reader.groupBy("p").agg(F.count("id").alias("n"),
                                         F.sum("v").cast("long").alias("total"))
    return reader


def stream_write(spark, phase: dict) -> dict:
    writer = (_source(spark, phase).writeStream.format("iceberg")
              .outputMode(phase.get("output_mode", "append"))
              .option("checkpointLocation", phase["checkpoint"])
              .trigger(availableNow=True))
    for key, value in (phase.get("options") or {}).items():
        writer = writer.option(key, value)
    query = writer.toTable(phase["target"])
    await_finished(query, phase.get("timeout_seconds", 600))
    progress = [p for p in (query.recentProgress or [])]
    return {"query_id": str(query.id), "run_id": str(query.runId),
            "batches": [p.get("batchId") for p in progress],
            "input_rows": [p.get("numInputRows") for p in progress]}


def stream_read(spark, phase: dict) -> dict:
    batches: list[dict] = []

    def collect(frame, batch_id):
        batches.append({"batch_id": batch_id, "rows": rows_of(frame)})

    reader = spark.readStream.format("iceberg")
    for key, value in (phase.get("options") or {}).items():
        reader = reader.option(key, value)
    try:
        query = (reader.load(phase["source"]).writeStream.foreachBatch(collect)
                 .option("checkpointLocation", phase["checkpoint"])
                 .trigger(availableNow=True).start())
        await_finished(query, phase.get("timeout_seconds", 600))
    except Exception as exc:  # noqa: BLE001 - re-raised with what was emitted so far
        # Rows emitted BEFORE a refusal are evidence: a refusal must not have been
        # preceded by incorrect data.
        raise PhaseError(str(exc), {"batches": batches}) from exc
    return {"query_id": str(query.id), "batches": batches}


def stream_write_concurrent_sql(spark, phase: dict) -> dict:
    """A RUNNING query plus SQL in the same session, while it runs (maintenance)."""
    writer = (_source(spark, phase).writeStream.format("iceberg").outputMode("append")
              .option("checkpointLocation", phase["checkpoint"])
              .trigger(processingTime=f"{phase.get('trigger_ms', 2000)} milliseconds"))
    query = writer.toTable(phase["target"])
    deadline = time.time() + phase.get("timeout_seconds", 600)

    def committed_batches() -> int:
        progress = query.recentProgress or []
        return len([p for p in progress if (p.get("numInputRows") or 0) > 0])

    while committed_batches() < phase["batches_before"] and time.time() < deadline:
        time.sleep(0.5)
    if not query.isActive:
        raise RuntimeError(f"query stopped before maintenance: {query.exception()}")
    maintenance = []
    for statement in phase["maintenance"]:
        maintenance.append(rows_of(spark.sql(statement)))
    still_active = query.isActive
    for item in phase["files_after"]:
        os.makedirs(phase["source_dir"], exist_ok=True)
        final = os.path.join(phase["source_dir"], item["file"])
        temp = os.path.join(phase["source_dir"], "." + item["file"] + ".tmp")
        with open(temp, "w") as handle:
            for row in item["rows"]:
                handle.write(json.dumps(row) + "\n")
        os.rename(temp, final)
    expected_total = phase["batches_before"] + len(phase["files_after"])
    while committed_batches() < expected_total and time.time() < deadline:
        if query.exception() is not None:
            break
        time.sleep(0.5)
    error = query.exception()
    query.stop()
    if error is not None:
        raise RuntimeError(f"streaming write terminated with exception: {error}")
    return {"query_id": str(query.id), "maintenance_results": maintenance,
            "query_active_during_maintenance": still_active,
            "batches_with_input": committed_batches()}


def external_sql(phase: dict, plan: dict) -> dict:
    """Another client PROCESS (spark-sql, same pinned jars and catalog conf)."""
    command = ["/opt/spark/bin/spark-sql", "--master", "local[1]",
               "--jars", plan["jars"], *plan["catalog_conf"],
               "-e", ";\n".join(phase["statements"]) + ";"]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=600)
    if completed.returncode != 0:
        raise RuntimeError("external writer failed: " + completed.stderr[-2000:])
    return {"returncode": completed.returncode}


if __name__ == "__main__":
    sys.exit(main())
