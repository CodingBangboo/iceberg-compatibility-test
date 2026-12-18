"""Spark adapter.

Maps semantic operations onto spark-sql invocations inside the pinned client
container. Semantic operation IDs stay stable; SQL strings are an adapter detail
(handover section 3).

Catalog configuration is passed explicitly on every invocation. Nothing is read
from a baked-in spark-defaults.conf, because a stale default could silently define
the actor under test -- which is exactly what tabulario/spark-iceberg does.
"""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass

from ..runner import timing as _timing

CATALOG = "ic"
_ANSI = re.compile(r"\x1b\[[0-9;]*m")

#: Spark's to_json OMITS null fields by default, so a NULL column disappears from the
#: output object entirely and becomes indistinguishable from a missing column. The
#: oracle must keep "null" and "missing" distinct (SCENARIO_SPECIFICATION.md section 3:
#: "Typed multiset with duplicates, null vs missing"), so every to_json call must ask
#: for explicit nulls. Use json_row() rather than hand-writing to_json.
_JSON_OPTIONS = "map('ignoreNullFields', 'false')"


def json_row(*columns: str) -> str:
    """Render a to_json(struct(...)) expression that preserves explicit nulls."""
    return f"to_json(struct({', '.join(columns)}), {_JSON_OPTIONS})"


@dataclass
class SqlResult:
    returncode: int
    stdout: str
    stderr: str
    rows: list[dict[str, object]]

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def catalog_conf(
    rest_uri: str = "http://rest:8181",
    warehouse: str = "s3://warehouse/",
    s3_endpoint: str = "http://object-store:9000",
) -> list[str]:
    return [
        "--conf",
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "--conf",
        f"spark.sql.catalog.{CATALOG}=org.apache.iceberg.spark.SparkCatalog",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.type=rest",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.uri={rest_uri}",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.warehouse={warehouse}",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.s3.endpoint={s3_endpoint}",
        "--conf",
        f"spark.sql.catalog.{CATALOG}.s3.path-style-access=true",
        "--conf",
        f"spark.sql.defaultCatalog={CATALOG}",
        "--conf",
        "spark.ui.showConsoleProgress=false",
        "--conf",
        "spark.ui.enabled=false",
        # spark-sql enables Hive support by default, which spins up a Derby
        # metastore_db in the working directory. MEASURED: two CONCURRENT spark-sql
        # sessions collide on it and leave a stale lock that breaks every subsequent
        # session in the container, with errors that look nothing like the real cause.
        # Nothing here needs a Hive metastore -- the Iceberg REST catalog is the
        # catalog -- so Derby is disabled outright.
        "--conf",
        "spark.sql.catalogImplementation=in-memory",
        *hadoop_s3_conf(s3_endpoint),
    ]


def hadoop_s3_conf(s3_endpoint: str = "http://object-store:9000") -> list[str]:
    """Phase 4.5 C01 (D23): an S3-capable Hadoop filesystem for the client.

    The pinned support jars (hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262, matching
    the image's Hadoop 3.3.4; `services.jars.client_support_jars`) go on the driver's
    system classpath, and the ``s3``/``s3a`` schemes map to S3A against the stack's
    object store. Credentials are NOT passed here: S3A's default chain reads the
    container's AWS_* environment, the same source the catalog's S3FileIO uses. Only
    Hadoop-FileSystem paths are affected (add_files import manifests, streaming
    checkpoints); Iceberg table IO stays on S3FileIO.
    """
    from ..services import jars as _jars

    return [
        "--conf", f"spark.driver.extraClassPath={_jars.support_classpath()}",
        "--conf", "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", f"spark.hadoop.fs.s3a.endpoint={s3_endpoint}",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
    ]


#: Step 7 (D22): a `runner.sql_pool.SqlPool` routing every call to a long-lived
#: application for the call's classpath; None runs each call in a new spark-sql process.
_POOL = None


def set_pool(pool):
    """Install (or remove, with None) the pool; returns the previous one."""
    global _POOL
    previous, _POOL = _POOL, pool
    return previous


def current_pool():
    return _POOL


def run_sql(
    container: str,
    statements: str,
    jars: str,
    timeout: int = 420,
    extra_conf: list[str] | None = None,
) -> SqlResult:
    """Execute SQL in the client container and return parsed JSON rows.

    Rows are emitted via json_row() so NULL stays a real null and types survive,
    instead of being flattened into tab-separated text where the string 'NULL' and a
    null value are indistinguishable.

    With a pool installed (D22) the statements run in the pool's application for this
    classpath instead; a call with ``extra_conf`` always gets its own process.
    """
    if _POOL is not None and not extra_conf:
        return _POOL.run(container, statements, jars, timeout)
    with _timing.client_call(pooled=False):
        return _run_fresh(container, statements, jars, timeout, extra_conf)


def _run_fresh(container, statements, jars, timeout, extra_conf) -> SqlResult:
    import uuid as _uuid

    marker = f"icompat-{_uuid.uuid4().hex[:12]}"
    command = [
        "/opt/spark/bin/spark-sql",
        "--master",
        "local[*]",
        "--jars",
        jars,
        *catalog_conf(),
        # RL-0107 (auditor B-07): a unique name so a timed-out client can be found.
        "--conf", f"spark.app.name={marker}",
        *(extra_conf or []),
        "-e",
        statements,
    ]
    try:
        completed = subprocess.run(
            ["docker", "exec", container, *command],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        # Only the docker exec client was killed; the in-container JVM may still be
        # running and could commit later, while the next case rebuilds the table.
        subprocess.run(["docker", "exec", container, "pkill", "-9", "-f", marker],
                       capture_output=True, timeout=60)
        left = subprocess.run(["docker", "exec", container, "pgrep", "-f", marker],
                              capture_output=True, text=True, timeout=60)
        exc.in_container_process_killed = left.returncode != 0  # type: ignore[attr-defined]
        raise
    return SqlResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        rows=_parse_json_rows(completed.stdout),
    )


def _parse_json_rows(stdout: str) -> list[dict[str, object]]:
    rows = []
    for line in _ANSI.sub("", stdout).splitlines():
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                rows.append(parsed)
    return rows


def effective_iceberg_build(container: str, jars: str) -> dict:
    """Version and git commit of the Iceberg build on the classpath, from a NEW process.

    Corroboration only (the jar checksum is the authority); the commit is what a build
    from a pinned commit is attested by (Step 7).
    """
    result = run_sql(
        container,
        "SELECT " + json_row(
            "reflect('org.apache.iceberg.IcebergBuild', 'version') AS iceberg_version",
            "reflect('org.apache.iceberg.IcebergBuild', 'gitCommitId') AS git_commit"),
        jars,
    )
    row = result.rows[0] if result.rows else {}
    return {"version": row.get("iceberg_version"), "commit": row.get("git_commit")}


def effective_iceberg_version(container: str, jars: str) -> str | None:
    """Ask the running client which Iceberg build is actually on its classpath.

    Corroboration only. The authoritative evidence is the verified jar checksum:
    feature_evolution.csv CAP-VERSION-REPORT records that 1.9.0 could report
    'unknown' through the version API, so a version string alone is never a pin.
    """
    result = run_sql(
        container,
        "SELECT "
        + json_row(
            "reflect('org.apache.iceberg.IcebergBuild', 'version') AS iceberg_version"
        ),
        jars,
    )
    if result.rows:
        value = result.rows[0].get("iceberg_version")
        return str(value) if value is not None else None
    return None
