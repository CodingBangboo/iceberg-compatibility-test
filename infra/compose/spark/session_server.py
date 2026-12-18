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
  rendered by ``HiveResult.hiveResultString``, the routine ``spark-sql``'s
  SparkSQLDriver prints with, one per line, so the harness parses it exactly as it
  parses spark-sql), ``stderr`` (the error, with its Java class), and timings.
  Phase 4.5 (RL-0129): it used to keep only rows that were a bare JSON object, which
  silently dropped ``BATCHC_ROW {json}`` marker rows and tab-separated text rows.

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


#: Phase 4.5 (RL-0129): printed when a result could not be rendered as spark-sql
#: would; the harness maps it to INCONCLUSIVE_INFRA (it says nothing about Iceberg).
RENDER_FAILURE_MARKER = "HARNESS_POOL_RENDER_FAILED"


def _from_jvm(exc: BaseException) -> bool:
    """Raised by Spark/Iceberg on the JVM side: a py4j ``Py4JJavaError`` or PySpark's
    converted form (``pyspark.errors.exceptions.*``). A plain ``Py4JError`` (the call
    itself failed) or a Python error is not."""
    for cls in type(exc).__mro__:
        if cls.__name__ == "Py4JJavaError" or getattr(cls, "__module__", "").startswith(
                "pyspark.errors.exceptions"):
            return True
    return False


def _cli_lines(spark, frame) -> list[str]:
    """The lines ``spark-sql -e`` prints for this statement's result.

    SparkSQLDriver.run renders with ``HiveResult.hiveResultString(executedPlan)``
    (tab-separated columns, NULL for null, Hive formatting of every type) and the CLI
    prints each string on its own line; this calls the same routine on the same plan.
    The plan executes once, as ``collect()`` did before.
    """
    try:
        plan = frame._jdf.queryExecution().executedPlan()
        rendered = spark.sparkContext._jvm.org.apache.spark.sql.execution.HiveResult \
            .hiveResultString(plan)
        lines = list(spark.sparkContext._jvm.scala.collection.JavaConverters
                     .seqAsJavaList(rendered))
    except Exception as exc:  # noqa: BLE001 - never fall back to a lossy rendering
        # Phase 4.5 (RL-0138): hiveResultString EXECUTES the query, so an exception
        # raised on the JVM side (Spark or Iceberg answering, e.g. "Missing required
        # field: partition") is the statement's own failure, exactly as spark-sql
        # reports it: it propagates unchanged. Only a failure of this Python/py4j
        # plumbing is a rendering failure.
        if _from_jvm(exc):
            raise
        raise RuntimeError(f"{RENDER_FAILURE_MARKER}: {type(exc).__name__}: {exc}") from exc
    out = []
    for line in lines:
        # The CLI prints a row as one line; a value with an embedded newline spans
        # several, exactly as here once joined.
        out.extend(str(line).split("\n"))
    return out


def failed_in_line(statement: str) -> str:
    """The line spark-sql's SparkSQLDriver logs before a failed statement's error
    (``ERROR SparkSQLDriver: Failed in [<statement>]``). Phase 4.5 (RL-0132): the
    harness reads it to tell WHICH statement of a multi-statement step failed
    (reconciliation.failing_statement_index, RL-0101); without it, the earlier
    statements' legitimate commits were attributed to the rejected one."""
    return f"ERROR SparkSQLDriver: Failed in [{statement}]"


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
    session_state = spark._jsparkSession.sessionState()
    # Phase 4.5 (RL-0131): this used spark.catalog.listTables(), which parses the
    # current namespace; under the REST catalog it is "" and the parse failed on EVERY
    # reset, so every application was discarded after one call (a pool of one-shot
    # JVMs: correct, but slower than spark-sql). The session's own catalog APIs
    # need no namespace:
    session_state.catalog().clearTempTables()  # local and global temporary views
    spark.catalog.clearCache()
    # Back to the configured default catalog AND its default namespace
    # (setCurrentCatalog to the current catalog left a USE'd namespace in place).
    session_state.catalogManager().reset()
    now = (spark.catalog.currentCatalog(), spark.catalog.currentDatabase())
    if now != (catalog, namespace):
        raise RuntimeError(f"session not back at its start state: {now} != "
                           f"{(catalog, namespace)}")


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
                    stdout.extend(_cli_lines(spark, spark.sql(statement)))
                except Exception as exc:  # noqa: BLE001 - classified by the harness
                    returncode = 1
                    stderr = failed_in_line(statement) + "\n" + _error_text(spark, exc)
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
