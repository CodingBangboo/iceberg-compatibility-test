"""One SparkSession that executes statement batches on request (Phase 4 Step 7).

The retained-session and multi-actor lanes of the Dynamic suite need the SAME client
application to run workload steps before and after a catalog server replacement, and
two client applications at different releases to be live at once. `retained_session.py`
takes its whole plan up front; dynamic steps are compiled from the evolving state, so
this server takes them one batch at a time.

Protocol (files in <work-dir>, so the harness never parses a console):

* on start it writes ``ready.json``: application id, the Iceberg build on the
  classpath (corroboration; the jar checksum is the authority), pid;
* the harness writes ``cmd-<n>.json`` (n = 1, 2, ...): ``{"statements": [...]}`` or
  ``{"stop": true}``; it is executed in order, statement by statement, stopping at the
  first error, like ``spark-sql -e``;
* the result is ``res-<n>.json``: ``returncode`` (0 or 1), ``stdout`` (every result row
  that is a single JSON-object string, one per line: what ``spark-sql`` prints for a
  ``to_json`` projection, so the harness parses it exactly as it parses spark-sql),
  ``stderr`` (the error, with its Java class), and timings.

Invoked as:
    spark-submit session_server.py <work-dir>
"""

from __future__ import annotations

import json
import os
import sys
import time
import traceback

POLL_SECONDS = 0.2
IDLE_TIMEOUT_SECONDS = 3600


def _write(path: str, record: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as handle:
        json.dump(record, handle, default=str)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _json_lines(frame) -> list[str]:
    out = []
    for row in frame.collect():
        values = list(row)
        if len(values) == 1 and isinstance(values[0], str):
            text = values[0].strip()
            if text.startswith("{") and text.endswith("}"):
                out.append(text)
    return out


def _error_text(spark, exc: BaseException) -> str:
    """What ``spark-sql -e`` prints for a failed statement: the message line (for a
    SparkThrowable, ``[ERROR_CLASS] message``) and the Java stack with its ``Caused
    by`` chain, so the harness's exception summary reads it identically."""
    lines = [str(exc).splitlines()[0] if str(exc) else type(exc).__name__]
    java = getattr(exc, "java_exception", None) or getattr(exc, "_origin", None)
    if java is not None:
        try:
            jvm = spark.sparkContext._jvm
            writer = jvm.java.io.StringWriter()
            java.printStackTrace(jvm.java.io.PrintWriter(writer))
            lines.append(str(writer.toString())[:12000])
        except Exception:  # noqa: BLE001 - fall back to the Python rendering
            lines.append(f"{type(exc).__name__}: {exc}")
    else:
        lines.append(f"{type(exc).__name__}: {exc}")
        lines.append(traceback.format_exc()[-3000:])
    return "\n".join(lines)


def _reset(spark, catalog: str, namespace: str) -> None:
    """Return the session to its start state between batches (Step 7, D22): runtime
    SQL conf (static conf, e.g. the catalog, survives RESET), temporary views, cached
    data, and the current catalog and namespace."""
    spark.sql("RESET")
    for table in spark.catalog.listTables():
        if table.isTemporary:
            spark.catalog.dropTempView(table.name)
    spark.catalog.clearCache()
    if (spark.catalog.currentCatalog(), spark.catalog.currentDatabase()) != (catalog,
                                                                              namespace):
        spark.catalog.setCurrentCatalog(catalog)


def main() -> int:
    work = sys.argv[1]
    os.makedirs(work, exist_ok=True)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("iceberg-compat-session-server").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        version, commit = spark.sql(
            "SELECT reflect('org.apache.iceberg.IcebergBuild', 'version'), "
            "reflect('org.apache.iceberg.IcebergBuild', 'gitCommitId')"
        ).collect()[0]
    except Exception:  # noqa: BLE001 - corroboration only
        version = commit = None
    start_catalog = spark.catalog.currentCatalog()
    start_namespace = spark.catalog.currentDatabase()
    _write(os.path.join(work, "ready.json"), {
        "application_id": spark.sparkContext.applicationId,
        "iceberg_version": version,
        "git_commit": commit,
        "pid": os.getpid(),
        "started_at": time.time(),
    })

    n = 1
    idle_since = time.time()
    try:
        while True:
            cmd_path = os.path.join(work, f"cmd-{n}.json")
            if not os.path.exists(cmd_path):
                if time.time() - idle_since > IDLE_TIMEOUT_SECONDS:
                    return 3
                time.sleep(POLL_SECONDS)
                continue
            idle_since = time.time()
            command = json.load(open(cmd_path))
            if command.get("stop"):
                _write(os.path.join(work, f"res-{n}.json"), {"returncode": 0, "stopped": True})
                return 0
            started = time.time()
            stdout: list[str] = []
            stderr = ""
            returncode = 0
            for statement in command.get("statements") or []:
                try:
                    stdout.extend(_json_lines(spark.sql(statement)))
                except Exception as exc:  # noqa: BLE001 - classified by the harness
                    returncode = 1
                    stderr = _error_text(spark, exc)
                    break
            if command.get("reset"):
                try:
                    _reset(spark, start_catalog, start_namespace)
                except Exception as exc:  # noqa: BLE001 - the harness discards the app
                    _write(os.path.join(work, f"res-{n}.json"), {
                        "returncode": returncode, "stdout": "\n".join(stdout),
                        "stderr": stderr, "reset_failed": _error_text(spark, exc),
                        "application_id": spark.sparkContext.applicationId,
                        "seconds": round(time.time() - started, 3)})
                    n += 1
                    continue
            _write(os.path.join(work, f"res-{n}.json"), {
                "returncode": returncode, "stdout": "\n".join(stdout), "stderr": stderr,
                "application_id": spark.sparkContext.applicationId,
                "seconds": round(time.time() - started, 3),
            })
            n += 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
