"""Pin attestation -- `iceberg-compat doctor`.

Proves a pin is genuinely usable rather than merely reachable. handover section 4A:
"Backend health check is necessary but insufficient: check catalog config and a real
namespace/table load."

Scope limit: this attests pins and runs one fixture smoke. It is not the independent
oracle library, and it does not satisfy Phase 3 acceptance gates 3-10.
"""

from __future__ import annotations

import json
import subprocess
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path

from ..adapters import spark
from ..model.pins import Status
from . import jars as jars_service
from . import redact
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle

#: The `base` fixture recipe from spec/phase1/fixtures.json, whose oracle rows are
#: fixed by SCENARIO_SPECIFICATION.md section 3:
#:   (id,p,v,note) = (1,a,10,x), (2,a,20,null), (3,b,30,z), (4,b,40,w)
#: Written out here so the expected model is computed independently of the code
#: under test, and "at least two separate commits" is honoured.
BASE_COMMIT_BATCHES = (
    ((1, "a", 10, "x"), (2, "a", 20, None)),
    ((3, "b", 30, "z"), (4, "b", 40, "w")),
)
BASE_SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"


def expected_base_rows() -> list[dict[str, object]]:
    """Independent expected model: the fixture definition, not a Spark read-back."""
    return [
        {"id": i, "p": p, "v": v, "note": note}
        for batch in BASE_COMMIT_BATCHES
        for (i, p, v, note) in batch
    ]


def canonical_value(value: object) -> tuple:
    """A hashable, typed rendering of one value, recursing into nested values.

    Phase 4 harness gap RL-B-007: a struct, list or map read back through ``to_json``
    is a dict or list, which the former multiset could not hash (TypeError), so no
    nested value could be compared at all. The rules, each a correctness property:

    * **null is a value, missing is not**: ``None`` is ``("null",)``; a key absent from
      a struct or map is simply absent, at every depth, so ``{"a": None}`` and ``{}``
      differ (SCENARIO_SPECIFICATION.md section 3, "null vs missing");
    * **an empty container is not null**: ``[]``, ``{}`` and ``None`` are three values;
    * **lists are ordered** (Iceberg list elements have positions), and duplicates count;
    * **structs and maps compare by key, not by key order**: a struct's field order is the
      schema's, which the projection already fixes, and a map is unordered. Both arrive
      from ``to_json`` as JSON objects, so they are one kind here; map keys are compared
      as JSON renders them (strings);
    * **types are not conflated**: ``True`` is not ``1`` and ``"1"`` is not ``1``.
      Numbers compare by value (``1 == 1.0``), because JSON does not keep the int/float
      distinction a DECIMAL or DOUBLE column would need; NaN equals NaN.
    """
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and value != value:  # NaN
            return ("nan",)
        return ("num", value)
    if isinstance(value, str):
        return ("str", value)
    if isinstance(value, dict):
        return ("object", tuple(sorted((str(k), canonical_value(v)) for k, v in value.items())))
    if isinstance(value, (list, tuple)):
        return ("list", tuple(canonical_value(v) for v in value))
    if isinstance(value, (bytes, bytearray)):
        return ("bytes", bytes(value))
    return ("other", type(value).__name__, repr(value))


def canonical_row(row: dict[str, object]) -> tuple:
    """A row as a hashable key: (column, canonical value) pairs, sorted by column."""
    return tuple(sorted((str(k), canonical_value(v)) for k, v in row.items()))


def _multiset(rows: list[dict[str, object]]) -> Counter:
    """Typed multiset with duplicate counts, null distinct from missing, at any depth."""
    return Counter(canonical_row(row) for row in rows)


def compare_rows(
    expected: list[dict[str, object]], actual: list[dict[str, object]]
) -> dict[str, object]:
    expected_ms, actual_ms = _multiset(expected), _multiset(actual)
    missing = expected_ms - actual_ms
    unexpected = actual_ms - expected_ms
    # Report the rows as they were given (nested values intact), not their keys.
    originals: dict[tuple, dict] = {}
    for row in list(expected) + list(actual):
        originals.setdefault(canonical_row(row), row)
    return {
        "match": not missing and not unexpected,
        "expected_count": len(expected),
        "actual_count": len(actual),
        "missing": [dict(originals[k]) for k in missing.elements()],
        "unexpected": [dict(originals[k]) for k in unexpected.elements()],
    }


def _sql_literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def base_fixture_sql(namespace: str, table: str, table_format: int) -> str:
    """Deterministic, parameter-rendered SQL. No raw external input."""
    fq = f"{namespace}.{table}"
    statements = [
        f"CREATE NAMESPACE IF NOT EXISTS {namespace}",
        f"DROP TABLE IF EXISTS {fq}",
        # Format is selected explicitly; RESEARCH.md section 3 requires that formats
        # be chosen, never left to a default.
        f"CREATE TABLE {fq} ({BASE_SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{table_format}')",
    ]
    for batch in BASE_COMMIT_BATCHES:
        values = ", ".join(
            "(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in batch
        )
        statements.append(f"INSERT INTO {fq} VALUES {values}")
    statements.append(
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}"
    )
    return ";\n".join(statements) + ";"


def container_image_digest(container: str) -> str | None:
    completed = subprocess.run(
        ["docker", "inspect", container, "--format", "{{.Image}}"],
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return None
    image_id = completed.stdout.strip()
    repo = subprocess.run(
        ["docker", "image", "inspect", image_id, "--format", "{{json .RepoDigests}}"],
        capture_output=True,
        text=True,
    )
    if repo.returncode == 0:
        try:
            digests = json.loads(repo.stdout)
        except json.JSONDecodeError:
            digests = []
        if digests:
            return str(digests[0])
    return image_id


def catalog_config(rest_url: str) -> dict[str, object]:
    """GET /v1/config -- necessary, explicitly not sufficient."""
    try:
        with urllib.request.urlopen(f"{rest_url}/v1/config", timeout=30) as response:
            return {"status": response.status, "body": json.load(response)}
    except urllib.error.HTTPError as exc:
        return {"status": exc.code, "error": "http error"}
    except (urllib.error.URLError, json.JSONDecodeError) as exc:
        return {"status": None, "error": str(exc)}


def server_request_log(container: str, since: str | None = None) -> list[str]:
    """Catalog-server log lines, used to correlate the REST request boundary.

    Log-derived correlation, not a proxy capture. It is recorded as supporting
    evidence only: correctness_verdicts.json#/request_observation_policy requires
    distinguishing a client-local rejection from an observed server request, and a
    log line is the weakest admissible form of that evidence.
    """
    command = ["docker", "logs", container]
    if since:
        command += ["--since", since]
    completed = subprocess.run(command, capture_output=True, text=True)
    # Redact before the lines go anywhere: the catalog server logs its full property
    # map at startup, including jdbc.password. Gate 10 requires no credentials in logs.
    return redact.redact_lines((completed.stdout + completed.stderr).splitlines()[-200:])


def attest_combination(
    *,
    client_release: str,
    server_release: str,
    server_image: str,
    spark_container: str,
    rest_container: str,
    rest_url: str,
    jars_dir: Path,
    table_format: int = 2,
    namespace: str = "n",
    table: str = "t",
) -> dict[str, object]:
    """Attest one client x server combination end to end."""
    record: dict[str, object] = {
        "client_release": client_release,
        "server_release": server_release,
        "server_image_requested": server_image,
        "table_format": table_format,
        "checks": {},
    }
    checks: dict[str, object] = record["checks"]  # type: ignore[assignment]

    checks["client_jar_checksums"] = {
        "failures": jars_service.verify(jars_dir, client_release),
    }
    checks["server_image_digest"] = {
        "running": container_image_digest(rest_container),
        "requested": server_image,
    }
    checks["catalog_config"] = catalog_config(rest_url)

    jars = jars_service.classpath(jars_dir, client_release)
    checks["effective_client_runtime"] = {
        "reported": spark.effective_iceberg_version(spark_container, jars),
        "authority": "verified jar checksum; version string is corroboration only",
    }

    sql = base_fixture_sql(namespace, table, table_format)
    result = spark.run_sql(spark_container, sql, jars)
    expected = expected_base_rows()
    comparison = compare_rows(expected, result.rows)
    checks["base_fixture_smoke"] = {
        "sql_exit": result.returncode,
        "commits": len(BASE_COMMIT_BATCHES),
        "comparison": comparison,
        "stderr_tail": result.stderr.splitlines()[-15:] if not result.ok else [],
    }
    # Independent metadata oracle: read the catalog pointer over REST and parse the
    # metadata JSON straight from object storage, so neither Spark nor the Iceberg
    # client interprets it for us. handover gate 2 asks for rows AND metadata.
    checks["metadata_oracle"] = _metadata_check(
        rest_url, rest_container.rsplit("-rest", 1)[0], namespace, table, table_format
    )
    checks["request_evidence"] = {
        "server_log_tail": server_request_log(rest_container)[-25:],
        "kind": "log-derived correlation (supporting evidence only)",
    }

    passed = (
        not checks["client_jar_checksums"]["failures"]
        and checks["catalog_config"].get("status") == 200
        and result.ok
        and comparison["match"]
        and bool(checks["metadata_oracle"].get("passed"))
    )
    record["status"] = Status.RESOLVED.value if passed else Status.BLOCKED_CAPABILITY_UNKNOWN.value
    record["attested"] = passed
    record["replay_command"] = (
        f"ICEBERG_CLIENT_VERSION={client_release} ICEBERG_SERVER_IMAGE={server_image} "
        f"docker compose -f infra/compose/docker-compose.yml up -d && "
        f"iceberg-compat doctor --client {client_release} --server {server_release}"
    )
    if not passed:
        record["note"] = (
            "Attestation did not pass. This is a harness/pin result, NOT a compatibility "
            "finding: no verdict in the correctness taxonomy is implied."
        )
    return record


def _metadata_check(
    rest_url: str, project: str, namespace: str, table: str, table_format: int
) -> dict[str, object]:
    """Verify table identity and format from sources independent of the engine.

    The format version is the point: RESEARCH.md requires that a format be explicitly
    chosen and that no implicit upgrade or downgrade be accepted, so the value written
    in the metadata file itself is what we check -- not what Spark reports.
    """
    try:
        loaded = catalog_oracle.load_table(rest_url, namespace, table)
    except catalog_oracle.CatalogError as exc:
        return {"passed": False, "error": f"catalog load failed: {exc}"}

    location = loaded.get("metadata_location")
    if not isinstance(location, str):
        return {"passed": False, "error": "catalog returned no metadata-location"}

    try:
        raw = storage_oracle.read_table_metadata(
            f"{project}-object-store", location, access_key="admin", secret_key="password"
        )
    except storage_oracle.StorageError as exc:
        return {"passed": False, "error": f"metadata read failed: {exc}", "metadata_location": location}

    summary = storage_oracle.summarise_metadata(raw)
    checks = {
        "format_version_as_requested": summary.get("format_version") == table_format,
        "uuid_agrees_with_catalog": summary.get("table_uuid") == loaded.get("table_uuid"),
        "has_snapshots": bool(summary.get("snapshot_ids")),
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "metadata_location": location,
        "from_storage": summary,
        "catalog_uuid": loaded.get("table_uuid"),
        "note": "catalog pointer over REST; metadata JSON parsed from object storage",
    }
