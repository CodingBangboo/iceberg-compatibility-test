"""Q2 investigation: old client + new server metadata-table rejection.

`DECISIONS.md` D2 authorizes this investigation. The finding under examination:

| server | client 1.10.1 | client 1.12.0 |
|---|---|---|
| 1.10.1 | OK | OK |
| 1.12.0 | **REJECTED** | OK |

with `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}`
returned **by the server**, while ordinary operations on the same cell are unaffected.

The verdict is deliberately withheld until the evidence supports a specific claim,
because three very different things would produce this same table:

1. **A genuine Iceberg protocol incompatibility** -- the newer server rejects a request
   shape the older client is entitled to send. That is FAIL_COMPATIBILITY for `META.*`.
2. **A fixture dependency** -- the rejection comes from the Jetty version bundled in the
   Apache test fixture, not from Iceberg's protocol. The handover warns the fixture "is
   a test implementation, not a proxy for all commercial catalogs", so this would be a
   property of our harness's catalog choice, not of Iceberg.
3. **A harness defect** -- our own URL construction or configuration causing it.

So the module runs four kinds of experiment, and each one is designed to *discriminate*
between those explanations rather than merely reproduce the symptom:

* **Same-version baseline controls.** If `1.10.1 -> 1.10.1` also failed, the finding
  would not be about version skew at all.
* **Both cross-version directions.** An old-client/new-server failure means something
  quite different if new-client/old-server fails too.
* **A direct server probe, with the client removed entirely.** `curl` sends both the
  encoded and unencoded identifier forms to each server. This is the decisive
  experiment: it isolates which path encoding each server accepts, with no Iceberg
  client in the loop to be blamed.
* **A non-REST catalog control.** The same client reads the same metadata table through
  a JDBC catalog, no REST server involved. If that works, the client's metadata-table
  support is fine and the problem lives in the REST path layer.

Throughout, the data is independently verified to exist in object storage, so a failure
to *read* snapshots is never confused with there being no snapshots to read.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from . import timing
from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..services import compose, control_catalog, jars as jars_service, redact
from ..services.state import StackContext
from . import transitions

NAMESPACE = "q2"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
BASE_A = ((1, "a", 10, "x"), (2, "a", 20, None))
BASE_B = ((3, "b", 30, "z"), (4, "b", 40, "w"))
#: The six metadata tables the first Q2 run tested. Kept because the original finding
#: was stated over exactly these, and the review that narrowed F-01 refers to them.
ORIGINAL_SIX = ("snapshots", "history", "manifests", "files", "refs", "partitions")

#: Every `META.*` operation in `spec/phase1/operations.json`, and how each one is
#: actually executed. The inventory has SIXTEEN, not six: the first run tested only the
#: six above and the finding said "every metadata table". A reviewer correctly asked
#: for the verdict to be restricted to what was verified, unless the other ten were
#: tested too -- so they are tested, each on the same four cells with the same
#: controls, rather than argued into the finding by mechanism.
#:
#: kind:
#:   ``suffix``      SQL ``SELECT count(*) FROM <table>.<name>`` on the format-2 table
#:   ``suffix_v1``   the same, on a separate FORMAT-1 table (``META.files_v1``)
#:   ``time_travel`` SQL ``VERSION AS OF <snapshot id>`` on a metadata table
#:   ``dataframe``   the DataFrame API (``spark.table`` and ``DataFrameReader.load``),
#:                   via spark-submit rather than spark-sql
#:
#: ``META.metadata_log`` is the inventory's name; the Iceberg table is called
#: ``metadata_log_entries``.
OPERATIONS: dict[str, dict] = {
    "META.history": {"kind": "suffix", "table": "history"},
    "META.metadata_log": {"kind": "suffix", "table": "metadata_log_entries"},
    "META.snapshots": {"kind": "suffix", "table": "snapshots"},
    "META.entries": {"kind": "suffix", "table": "entries"},
    "META.files": {"kind": "suffix", "table": "files"},
    "META.files_v1": {"kind": "suffix_v1", "table": "files"},
    "META.manifests": {"kind": "suffix", "table": "manifests"},
    "META.partitions": {"kind": "suffix", "table": "partitions"},
    "META.position_deletes": {"kind": "suffix", "table": "position_deletes"},
    "META.all_data_files": {"kind": "suffix", "table": "all_data_files"},
    "META.all_delete_files": {"kind": "suffix", "table": "all_delete_files"},
    "META.all_entries": {"kind": "suffix", "table": "all_entries"},
    "META.all_manifests": {"kind": "suffix", "table": "all_manifests"},
    "META.refs": {"kind": "suffix", "table": "refs"},
    "META.metadata_df": {"kind": "dataframe", "table": "snapshots"},
    "META.metadata_time_travel": {"kind": "time_travel", "tables": ("files", "manifests")},
}
#: Back-compat name: the operation ids, in inventory order.
METADATA_TABLES = tuple(OPERATIONS)

#: Run by spark-submit for ``META.metadata_df``. One access form per process, so a
#: failure in one form cannot mask the other -- the same discipline as the SQL reads.
_DATAFRAME_SCRIPT = """
import json, sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
target, form = sys.argv[1], sys.argv[2]
if form == "spark_table":
    df = spark.table(target)
elif form == "reader_load":
    df = spark.read.format("iceberg").load(target)
else:
    raise SystemExit("unknown form " + form)
print(json.dumps({"n": df.count()}))
"""
_DATAFRAME_SCRIPT_PATH = "/tmp/q2_metadata_df.py"


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in rows)


@dataclass
class Probe:
    """One experiment and what it is meant to discriminate."""

    name: str
    purpose: str
    passed: bool | None = None
    detail: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "probe": self.name,
            "purpose": self.purpose,
            "passed": self.passed,
            "detail": redact.redact_value(self.detail),
        }


# --------------------------------------------------------------------------------
# 1. Spark-level: does the metadata table read work on this cell?
# --------------------------------------------------------------------------------

def _create_statements(fq: str) -> list[str]:
    """The ordinary operations: the cell must do these before metadata reads mean anything.

    Partitioned by ``p`` so ``META.partitions`` has real partitions to report. The first
    run used an unpartitioned table, which made that read nearly vacuous.
    """
    return [
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg PARTITIONED BY (p) "
        f"TBLPROPERTIES ('format-version'='2')",
        f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}",
    ]


def _fixture_statements(fq: str, fq_v1: str) -> list[str]:
    """State some metadata tables need before a read of them says anything.

    * a merge-on-read DELETE, so ``position_deletes`` and ``all_delete_files`` have a
      position-delete file to report (format 2: a delete FILE, not a deletion vector);
    * a tag (taken before the delete) and a branch, so ``refs`` has more than ``main``;
    * a separate FORMAT-1 table for ``META.files_v1``.

    Run as its own step and recorded separately from the ordinary operations, so a
    failure here is never mistaken for -- or hidden behind -- a metadata-read result.
    """
    return [
        f"ALTER TABLE {fq} CREATE TAG before_delete",
        f"ALTER TABLE {fq} SET TBLPROPERTIES ("
        f"'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')",
        f"DELETE FROM {fq} WHERE id = 1",
        f"ALTER TABLE {fq} CREATE BRANCH audit_branch",
        f"DROP TABLE IF EXISTS {fq_v1}",
        f"CREATE TABLE {fq_v1} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='1')",
        f"INSERT INTO {fq_v1} VALUES {_values(BASE_A)}",
    ]


def _setup_table(ctx: StackContext, table: str, classpath: str) -> subprocess.CompletedProcess | object:
    fq = f"{NAMESPACE}.{table}"
    return spark.run_sql(
        ctx.spark_container,
        "; ".join([f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}", *_create_statements(fq)])
        + ";",
        classpath,
    )


def _outcome(result) -> dict:
    # MEASURED: spark-submit prints the PySpark traceback -- which carries the Java
    # exception message -- on STDOUT, not stderr. Scanning stderr alone classified the
    # DataFrame read's `Suspicious Path Character` rejection as "another cause" on the
    # first full run, because stderr held only the WARN that the HTML body could not
    # be parsed. Both streams are scanned; spark-sql output is unaffected (its rows
    # are JSON lines and never contain these markers).
    stderr = (result.stderr or "") + "\n" + (result.stdout or "")
    return {
        "returncode": result.returncode,
        "ok": result.returncode == 0,
        "rows": result.rows,
        "suspicious_path_character": "Suspicious Path Character" in stderr,
        "bad_request": "BadRequestException" in stderr,
        "exception_trace_tail": [] if result.returncode == 0 else _exception_lines(stderr),
    }


def _run_dataframe(
    container: str, target: str, form: str, classpath: str,
    extra_conf: list[str] | None = None,
) -> spark.SqlResult:
    """``META.metadata_df``: read a metadata table through the DataFrame API."""
    subprocess.run(
        ["docker", "exec", "-i", container, "sh", "-c",
         f"cat > {_DATAFRAME_SCRIPT_PATH}"],
        input=_DATAFRAME_SCRIPT, capture_output=True, text=True, timeout=60, check=True,
    )
    with timing.client_call(pooled=False):  # own client JVM (Phase 4.5)
        completed = subprocess.run(
            ["docker", "exec", container, "/opt/spark/bin/spark-submit",
             "--master", "local[*]", "--jars", classpath,
             *spark.catalog_conf(), *(extra_conf or []),
             _DATAFRAME_SCRIPT_PATH, target, form],
            capture_output=True, text=True, timeout=420,
        )
    return spark.SqlResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        rows=spark._parse_json_rows(completed.stdout),
    )


def run_operations(
    ctx: StackContext, *, fq: str, fq_v1: str | None, snapshot_id: int | None,
    classpath: str, extra_conf: list[str] | None = None,
    which: dict[str, dict] | None = None,
) -> dict[str, dict]:
    """Execute every `META.*` operation, each in its own client process.

    One process per read, so one failure cannot mask the rest and no client-side
    cache carries state from one read into the next. An operation with several
    access forms is ``ok`` only if every form is.
    """
    results: dict[str, dict] = {}
    for op_id, op in (which or OPERATIONS).items():
        kind = op["kind"]
        if kind == "suffix_v1" and fq_v1 is None:
            results[op_id] = {"ran": False, "ok": None,
                              "reason": "the format-1 table could not be created"}
            continue
        if kind == "time_travel" and snapshot_id is None:
            results[op_id] = {"ran": False, "ok": None,
                              "reason": "no snapshot id was available to travel to"}
            continue

        variants: dict[str, dict] = {}
        if kind in ("suffix", "suffix_v1"):
            base = fq if kind == "suffix" else fq_v1
            target = f"{base}.{op['table']}"
            variants["sql"] = {"statement": f"SELECT count(*) FROM {target}",
                               **_outcome(spark.run_sql(
                                   ctx.spark_container,
                                   f"SELECT {spark.json_row('count(*) AS n')} FROM {target};",
                                   classpath, extra_conf=extra_conf))}
        elif kind == "time_travel":
            for meta in op["tables"]:
                target = f"{fq}.{meta} VERSION AS OF {snapshot_id}"
                variants[f"{meta}_version_as_of"] = {
                    "statement": f"SELECT count(*) FROM {target}",
                    **_outcome(spark.run_sql(
                        ctx.spark_container,
                        f"SELECT {spark.json_row('count(*) AS n')} FROM {target};",
                        classpath, extra_conf=extra_conf)),
                }
        elif kind == "dataframe":
            target = f"{fq}.{op['table']}"
            for form, call in (("spark_table", f"spark.table('{target}')"),
                               ("reader_load",
                                f"spark.read.format('iceberg').load('{target}')")):
                variants[form] = {
                    "statement": f"{call}.count()",
                    **_outcome(_run_dataframe(ctx.spark_container, target, form,
                                              classpath, extra_conf)),
                }
        else:  # pragma: no cover - a new kind must be implemented, not skipped
            raise ValueError(f"unknown operation kind {kind}")

        failed = [v for v in variants.values() if not v["ok"]]
        results[op_id] = {
            "ran": True,
            "kind": kind,
            "ok": not failed,
            "suspicious_path_character": bool(failed) and all(
                v["suspicious_path_character"] for v in failed
            ),
            "variants": variants,
        }
    return results


def read_metadata_tables(
    ctx: StackContext, table: str, classpath: str, *, which=None,
    snapshot_id: int | None = None, v1_table: str | None = None,
) -> dict:
    """Try each `META.*` operation individually, so one failure does not mask the rest."""
    return run_operations(
        ctx, fq=f"{NAMESPACE}.{table}",
        fq_v1=f"{NAMESPACE}.{v1_table}" if v1_table else None,
        snapshot_id=snapshot_id, classpath=classpath,
        which=({k: OPERATIONS[k] for k in which} if which else None),
    )


def _exception_lines(stderr: str) -> list[str]:
    """The exception lines, which are the evidence, not the whole 4000-line log."""
    keep = []
    for line in stderr.splitlines():
        stripped = line.strip()
        if any(
            marker in stripped
            for marker in (
                "Exception", "Suspicious", "Malformed", "Caused by",
                "org.apache.iceberg", "ERROR",
            )
        ):
            keep.append(redact.redact_text(stripped))
    return keep[-25:]


def run_cell(
    ctx: StackContext, *, client: str, server: str, jars_dir: Path, repo: Path,
    is_control: bool,
) -> dict:
    """One client x server cell: ordinary operations, then metadata tables."""
    table = f"t_{client}_{server}".replace(".", "_").replace("-", "_")
    classpath = jars_service.classpath(jars_dir, client)

    current = _current_server(repo)
    if current != server:
        evidence = transitions.replace_server(ctx, server, repo, from_release=current)
        if evidence.errors or not evidence.readiness:
            return {
                "cell": f"client {client} x server {server}",
                "client": client, "server": server,
                "is_same_version_control": is_control,
                "verdict": "INCONCLUSIVE_INFRA",
                "reason": f"could not start server {server}",
            }

    setup = _setup_table(ctx, table, classpath)
    effective = spark.effective_iceberg_version(ctx.spark_container, classpath)

    record: dict = {
        "cell": f"client {client} x server {server}",
        "client": client,
        "server": server,
        "is_same_version_control": is_control,
        "effective_client_runtime": effective,
        "client_runtime_attested": effective == client,
        "server_image": _current_server_image(repo),
        "ordinary_operations": {
            "returncode": setup.returncode,
            "ok": setup.returncode == 0,
            "note": "namespace create, table create at format 2 partitioned by p, two "
                "separate inserts",
            "exception_trace_tail": _exception_lines(setup.stderr or ""),
        },
    }
    if setup.returncode != 0:
        record["verdict"] = "INCONCLUSIVE_INFRA"
        record["reason"] = "ordinary operations failed, so the metadata-table read " \
                           "could not be isolated as the subject"
        return record

    # The state some metadata tables need: a MoR delete, a tag and branch, a v1 table.
    v1_table = f"{table}_v1"
    fixture = spark.run_sql(
        ctx.spark_container,
        "; ".join(_fixture_statements(f"{NAMESPACE}.{table}", f"{NAMESPACE}.{v1_table}"))
        + ";",
        classpath,
    )
    record["fixture_state"] = {
        "ok": fixture.returncode == 0,
        "note": "tag before_delete, merge-on-read DELETE of one row, branch "
                "audit_branch, and a separate format-1 table",
        "exception_trace_tail": _exception_lines(fixture.stderr or ""),
    }

    # Independent verification that there IS snapshot data to read. Without this, a
    # metadata-table read returning nothing could be mistaken for a rejection.
    record["independent_verification"] = _verify_independently(ctx, table)
    record["independent_verification_v1"] = _verify_independently(ctx, v1_table)
    snapshot_ids = record["independent_verification"].get("snapshot_ids") or []

    # An ordinary read, as the control for "the table is addressable at all".
    plain = spark.run_sql(
        ctx.spark_container,
        f"SELECT count(*) AS n FROM {NAMESPACE}.{table};", classpath,
    )
    record["plain_table_read"] = {
        "returncode": plain.returncode,
        "ok": plain.returncode == 0,
        "rows": plain.rows,
    }

    # Time travel targets the FIRST snapshot, taken from object storage rather than
    # from a metadata table -- reading it from `snapshots` would make the time-travel
    # probe depend on the very path under test.
    record["metadata_tables"] = read_metadata_tables(
        ctx, table, classpath,
        snapshot_id=snapshot_ids[0] if snapshot_ids else None,
        v1_table=v1_table if record["independent_verification_v1"].get("ok") else None,
    )
    failures = {k: v for k, v in record["metadata_tables"].items() if v["ok"] is False}
    record["metadata_tables_failed"] = sorted(failures)
    record["metadata_tables_ok"] = sorted(
        k for k, v in record["metadata_tables"].items() if v["ok"]
    )
    record["metadata_tables_not_run"] = sorted(
        k for k, v in record["metadata_tables"].items() if not v.get("ran")
    )
    record["all_failures_are_suspicious_path"] = bool(failures) and all(
        v["suspicious_path_character"] for v in failures.values()
    )
    record["verdict"] = "REPRODUCED" if failures else "NOT_REPRODUCED"
    return record


def _verify_independently(ctx: StackContext, table: str) -> dict:
    """Read the snapshot history from object storage, bypassing the client entirely."""
    try:
        entry = catalog_oracle.load_table(ctx.rest_url, NAMESPACE, table)
        raw = storage_oracle.read_table_metadata(
            ctx.object_store_container,
            entry["metadata_location"],
            access_key=ctx.access_key,
            secret_key=ctx.secret_key,
        )
    except (catalog_oracle.CatalogError, storage_oracle.StorageError, KeyError) as exc:
        return {"ok": False, "error": str(exc)}
    summary = storage_oracle.summarise_metadata(raw)
    current = next(
        (s for s in raw.get("snapshots") or []
         if s.get("snapshot-id") == raw.get("current-snapshot-id")), {}
    )
    totals = current.get("summary") or {}
    return {
        "ok": True,
        "format_version": summary["format_version"],
        "snapshot_count": summary["snapshot_count"],
        "snapshot_ids": summary["snapshot_ids"],
        "refs": summary["refs"],
        "current_total_position_deletes": totals.get("total-position-deletes"),
        "current_total_delete_files": totals.get("total-delete-files"),
        "note": (
            "parsed from object storage independently of Iceberg. There are snapshots "
            "to read, so a metadata-table failure is a READ failure, not an empty table"
        ),
    }


# --------------------------------------------------------------------------------
# 2. The decisive experiment: probe each server directly, no Iceberg client involved
# --------------------------------------------------------------------------------

def probe_server_paths(ctx: StackContext, *, server: str, table: str) -> dict:
    """Send both identifier encodings straight to the server with curl.

    This is what separates explanation 1 from explanations 2 and 3. If the unencoded
    form is rejected by the newer server and accepted by the older one, with no Iceberg
    client anywhere in the request, then the rejection is a property of the SERVER's
    HTTP layer and the client is merely the thing that happens to send that form.
    """
    # MEASURED, and the first version of this probe guessed wrong. Spark hands the
    # catalog `ns.tbl.snapshots` as namespace=[ns, tbl], name=snapshots, so the
    # metadata table goes on the wire as a MULTI-LEVEL NAMESPACE, not as a dotted
    # table name. The separator between namespace levels is what matters:
    #
    #   %1F  ASCII unit separator -- the REST spec default, what client 1.10.1 sends
    #   %2E  encoded dot          -- what server 1.12.0 advertises as an override
    #
    # Probing `tables/{table}.snapshots` returned 404 from both servers and made the
    # probe look non-discriminating, when the real request was never being sent.
    forms = {
        "unit_separator_ns": f"{NAMESPACE}%1F{table}/tables/snapshots",
        "encoded_dot_ns": f"{NAMESPACE}%2E{table}/tables/snapshots",
        "literal_dot_ns": f"{NAMESPACE}.{table}/tables/snapshots",
        # Control: the plain table, which works on every cell.
        "plain_table": f"{NAMESPACE}/tables/{table}",
    }
    results: dict[str, dict] = {}
    for name, suffix in forms.items():
        url = f"http://rest:8181/v1/namespaces/{suffix}"
        completed = subprocess.run(
            ["docker", "exec", ctx.spark_container, "curl", "-sS", "-o", "/tmp/q2body",
             "-w", "%{http_code}", "--max-time", "20", url],
            capture_output=True, text=True, timeout=60,
        )
        body = subprocess.run(
            ["docker", "exec", ctx.spark_container, "sh", "-c",
             "head -c 400 /tmp/q2body 2>/dev/null || true"],
            capture_output=True, text=True, timeout=30,
        ).stdout
        status = completed.stdout.strip()
        results[name] = {
            "request_path": f"/v1/namespaces/{suffix}",
            "http_status": status,
            "body": redact.redact_text(body[:400]),
            "suspicious_path_character": "Suspicious Path Character" in body,
            # An HTML body means the HTTP server rejected it before Iceberg saw it;
            # a JSON body means an Iceberg handler produced the response.
            "rejected_below_iceberg": body.lstrip().startswith("<html"),
        }
    return {"server": server, "forms": results}


def _current_server(repo: Path) -> str | None:
    env_path = repo / "infra" / "compose" / ".env"
    if not env_path.exists():
        return None
    for line in env_path.read_text().splitlines():
        if line.startswith("ICEBERG_SERVER_IMAGE="):
            return line.split("=", 1)[1].rsplit(":", 1)[-1]
    return None


def _current_server_image(repo: Path) -> str | None:
    env_path = repo / "infra" / "compose" / ".env"
    if not env_path.exists():
        return None
    for line in env_path.read_text().splitlines():
        if line.startswith("ICEBERG_SERVER_IMAGE="):
            return line.split("=", 1)[1]
    return None


def _advertised_config(ctx: StackContext) -> dict:
    """What the server tells clients at /v1/config.

    This turned out to be the other half of the mechanism: 1.12.0 advertises a
    `namespace-separator` override and 1.10.1 advertises none. A client that honours
    the override sends a separator the newer HTTP layer accepts; a client that predates
    it keeps sending the spec default.
    """
    try:
        body = catalog_oracle.config(ctx.rest_url)
    except Exception as exc:  # noqa: BLE001 - recorded, never silently dropped
        return {"error": str(exc)}
    return {
        "overrides": body.get("overrides"),
        "defaults": body.get("defaults"),
        "namespace_separator": (body.get("overrides") or {}).get("namespace-separator"),
    }


def server_http_stack(ctx: StackContext) -> dict:
    """Which Jetty the running server actually bundles -- the proposed mechanism."""
    result = subprocess.run(
        ["docker", "exec", ctx.rest_container, "sh", "-c",
         "ls /usr/lib/iceberg-rest/libs/ 2>/dev/null | grep -i jetty || "
         "unzip -l /usr/lib/iceberg-rest/*.jar 2>/dev/null | grep -io 'jetty[^/]*' | "
         "sort -u | head -20"],
        capture_output=True, text=True, timeout=60,
    )
    return {
        "jetty_evidence": [l for l in result.stdout.splitlines() if l.strip()][:20],
        "note": "the HTTP server bundled with the catalog fixture travels with the tag",
    }


# --------------------------------------------------------------------------------
# 3. Non-fixture catalog control: same client, same table, no REST server
# --------------------------------------------------------------------------------

def _control_operations(
    ctx: StackContext, *, fq: str, fq_v1: str, classpath: str, conf: list[str],
) -> dict:
    """Fixture state plus all `META.*` operations, for a catalog that is a control.

    The snapshot id for time travel comes from the control's own ``snapshots`` table:
    there is no independent storage read for these catalogs, and on a control the
    snapshots read is not the thing under suspicion.
    """
    fixture = spark.run_sql(
        ctx.spark_container, "; ".join(_fixture_statements(fq, fq_v1)) + ";",
        classpath, extra_conf=conf, timeout=600,
    )
    first = spark.run_sql(
        ctx.spark_container,
        f"SELECT {spark.json_row('snapshot_id')} FROM {fq}.snapshots "
        f"ORDER BY committed_at LIMIT 1;",
        classpath, extra_conf=conf,
    )
    snapshot_id = first.rows[0].get("snapshot_id") if first.rows else None
    reads = run_operations(
        ctx, fq=fq, fq_v1=fq_v1 if fixture.returncode == 0 else None,
        snapshot_id=snapshot_id, classpath=classpath, extra_conf=conf,
    )
    return {
        "fixture_state_ok": fixture.returncode == 0,
        "fixture_state_exception_tail": _exception_lines(fixture.stderr or ""),
        "time_travel_snapshot_id": snapshot_id,
        "metadata_tables": reads,
        "metadata_tables_ok": sorted(k for k, v in reads.items() if v["ok"]),
        "metadata_tables_failed": sorted(k for k, v in reads.items() if v["ok"] is False),
        "metadata_tables_not_run": sorted(k for k, v in reads.items() if not v.get("ran")),
    }


def jdbc_catalog_control(
    ctx: StackContext, *, client: str, jars_dir: Path
) -> dict:
    """Read a metadata table through a JDBC catalog, with no REST server in the path.

    If the same client reads `t.snapshots` successfully here, its metadata-table
    support is not the problem and the rejection belongs to the REST layer. That is the
    single most useful thing this control can establish.

    Honest scope limit, stated rather than implied: this removes REST entirely. It does
    NOT establish how a *different* REST catalog implementation behaves, so it cannot
    by itself decide whether the rejection is specific to the Apache test fixture.
    """
    # The Postgres driver is baked into the SERVER image, not the Spark client, so
    # the first attempt failed with "No suitable driver found" and the control
    # contributed nothing. Checksum-pinned to the same version the server uses.
    classpath = (
        jars_service.classpath(jars_dir, client)
        + ",/opt/iceberg-jars/_support/postgresql.jar"
    )
    catalog = "jdbccat"
    conf = [
        "--conf", f"spark.sql.catalog.{catalog}=org.apache.iceberg.spark.SparkCatalog",
        "--conf", f"spark.sql.catalog.{catalog}.catalog-impl=org.apache.iceberg.jdbc.JdbcCatalog",
        "--conf", f"spark.sql.catalog.{catalog}.uri=jdbc:postgresql://catalog-db:5432/iceberg_catalog",
        "--conf", f"spark.sql.catalog.{catalog}.jdbc.user=iceberg",
        "--conf", f"spark.sql.catalog.{catalog}.jdbc.password=iceberg",
        "--conf", f"spark.sql.catalog.{catalog}.warehouse=s3://warehouse/jdbc",
        "--conf", f"spark.sql.catalog.{catalog}.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
        "--conf", f"spark.sql.catalog.{catalog}.s3.endpoint=http://object-store:9000",
        "--conf", f"spark.sql.catalog.{catalog}.s3.path-style-access=true",
    ]
    table = f"{catalog}.{NAMESPACE}.jdbc_t"
    setup = spark.run_sql(
        ctx.spark_container,
        "; ".join([
            f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{NAMESPACE}",
            *_create_statements(table),
        ]) + ";",
        classpath, extra_conf=conf, timeout=600,
    )
    record: dict = {
        "catalog_kind": "jdbc (no REST server in the request path)",
        "client": client,
        "setup_ok": setup.returncode == 0,
        "setup_exception_tail": _exception_lines(setup.stderr or ""),
    }
    if setup.returncode != 0:
        record["conclusion"] = (
            "the JDBC control could not be established, so it contributes no evidence "
            "either way"
        )
        return record

    record.update(_control_operations(
        ctx, fq=table, fq_v1=f"{catalog}.{NAMESPACE}.jdbc_t_v1",
        classpath=classpath, conf=conf,
    ))
    record["conclusion"] = (
        "client CAN read metadata tables without REST"
        if not record["metadata_tables_failed"]
        else "client ALSO fails without REST, so the REST layer is not the cause"
    )
    record["scope_limit"] = (
        "Removes REST entirely. Does NOT establish how another REST catalog "
        "implementation behaves, so on its own it cannot decide whether the rejection "
        "is specific to the Apache test fixture."
    )
    return record


# --------------------------------------------------------------------------------
# 3b. Two Apache servers at once, on the SAME Postgres and the SAME warehouse
# --------------------------------------------------------------------------------

def concurrent_dual_server(
    ctx: StackContext, *, client: str, jars_dir: Path, table: str,
) -> dict:
    """Read ONE table through TWO server releases running at the same time.

    Every cross-version cell above is sequential: the server container is replaced
    between measurements. That leaves a confound the cell evidence cannot remove --
    something about the replacement, rather than the server build, could explain the
    difference.

    Here both releases are up simultaneously against the same catalog database and the
    same object store, so between the two reads *nothing changes at all*: same client
    jars, same table, same bytes, no restart. A difference in the answer can only be
    the server binary that served it.
    """
    classpath = jars_service.classpath(jars_dir, client)
    fq = f"{NAMESPACE}.{table}"
    servers = {
        "rest": "http://rest:8181",
        "rest-b": "http://rest-b:8181",
    }
    reachable = {
        name: _container_running(f"{ctx.project}-{name}") for name in servers
    }
    if not all(reachable.values()):
        return {
            "available": False,
            "containers_running": reachable,
            "note": (
                "needs the `control` Compose profile: "
                "COMPOSE_PROFILES=control docker compose up -d"
            ),
        }

    results: dict[str, dict] = {}
    for name, uri in servers.items():
        # run_sql emits its own catalog_conf() first and this one after, so these
        # --conf values override the defaults (later wins). That ordering is load
        # bearing: if it did not hold, both reads would silently go to `rest` and the
        # comparison would be of one server with itself. It fails CLOSED rather than
        # quietly -- both reads would then agree and `metadata_reads_disagree` would be
        # False -- and the measured asymmetry below is itself the proof that the
        # override takes effect.
        conf = spark.catalog_conf(rest_uri=uri)
        plain = spark.run_sql(
            ctx.spark_container,
            f"SELECT {spark.json_row('count(*) AS n')} FROM {fq};",
            classpath, extra_conf=conf,
        )
        meta = spark.run_sql(
            ctx.spark_container,
            f"SELECT {spark.json_row('count(*) AS n')} FROM {fq}.snapshots;",
            classpath, extra_conf=conf,
        )
        results[name] = {
            "rest_uri": uri,
            "server_release": _release_of(ctx, f"{ctx.project}-{name}"),
            "plain_read_ok": plain.returncode == 0,
            "plain_rows": plain.rows,
            "metadata_read_ok": meta.returncode == 0,
            "metadata_rows": meta.rows,
            "suspicious_path_character": "Suspicious Path Character" in (meta.stderr or ""),
            "exception_trace_tail": _exception_lines(meta.stderr or ""),
        }

    # Without this the "control" could silently be one release compared with itself,
    # which would make any agreement meaningless and any disagreement alarming.
    images = {r["server_release"] for r in results.values()}
    if len(images) < 2:
        return {
            "available": False,
            "servers": results,
            "note": (
                "both servers run the same image, so there is no comparison to make. "
                "Render .env with a different --server-b."
            ),
        }

    plain_agree = len({r["plain_read_ok"] for r in results.values()}) == 1
    meta_disagree = len({r["metadata_read_ok"] for r in results.values()}) > 1
    return {
        "available": True,
        "server_images_differ": True,
        "client": client,
        "table": fq,
        "servers": results,
        "ordinary_reads_agree": plain_agree,
        "metadata_reads_disagree": meta_disagree,
        "confound_removed": (
            "No server replacement between the two reads: both servers were already "
            "running, on one catalog database and one warehouse."
        ),
        "conclusion": (
            "the two server releases disagree about the same table at the same instant"
            if meta_disagree and plain_agree
            else "no simultaneous disagreement observed"
        ),
    }


def _container_running(name: str) -> bool:
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", name],
        capture_output=True, text=True, timeout=30,
    )
    return result.stdout.strip() == "true"


def _release_of(ctx: StackContext, container: str) -> str | None:
    """Ask the container which image it runs, rather than trusting .env."""
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{.Config.Image}}", container],
        capture_output=True, text=True, timeout=30,
    )
    return result.stdout.strip() or None


# --------------------------------------------------------------------------------
# 3c. A SECOND REST IMPLEMENTATION -- the control that separates Iceberg from Jetty
# --------------------------------------------------------------------------------

def second_rest_implementation_control(
    ctx: StackContext, *, client: str, jars_dir: Path, port: str | int = 8183,
) -> dict:
    """Same old client, same request shape, a REST server that is not the fixture.

    This is the control the JDBC one structurally could not be. The question it
    settles is narrow and important: when the old client sends the REST spec's default
    `%1F` namespace separator, does an independent REST implementation reject it too?

    * If it rejects it as well, the request shape is the problem and the finding is
      about the Iceberg REST protocol and the old client that speaks it.
    * If it serves the request, the rejection belongs to the Apache fixture's embedded
      HTTP server, and the finding must not be generalised to Iceberg's REST protocol
      or to catalogs at large.

    Establishing the control is reported separately from its result, because a control
    that failed to start proves nothing and must never read as evidence either way.
    """
    if not _container_running(ctx.control_catalog_container):
        return {
            "available": False,
            "note": (
                "needs the `control` Compose profile: "
                "COMPOSE_PROFILES=control docker compose up -d"
            ),
        }
    try:
        setup_evidence = control_catalog.ensure_ready(
            port,
            bucket=ctx.bucket, access_key=ctx.access_key,
            secret_key=ctx.secret_key, region=ctx.region,
        )
    except control_catalog.ControlCatalogError as exc:
        return {"available": False, "error": str(exc),
                "note": "control not established, so it contributes no evidence"}

    if setup_evidence.get("control_validity_warning"):
        return {
            "available": True,
            "usable_as_control": False,
            "setup": setup_evidence,
            "note": setup_evidence["control_validity_warning"],
        }

    classpath = jars_service.classpath(jars_dir, client)
    conf = spark.catalog_conf(
        rest_uri=setup_evidence["rest_uri"], warehouse=control_catalog.WAREHOUSE
    )
    table = "t1a_t"
    fq = f"{NAMESPACE}.{table}"
    setup = spark.run_sql(
        ctx.spark_container,
        "; ".join([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            *_create_statements(fq),
        ]) + ";",
        classpath, extra_conf=conf, timeout=600,
    )
    record: dict = {
        "available": True,
        "usable_as_control": True,
        "catalog_kind": "second REST implementation (lakekeeper, Rust/axum)",
        "client": client,
        "setup": setup_evidence,
        "setup_ok": setup.returncode == 0,
        "setup_exception_tail": _exception_lines(setup.stderr or ""),
    }
    if setup.returncode != 0:
        record["conclusion"] = (
            "the control table could not be created, so this control contributes no "
            "evidence either way"
        )
        return record

    record.update(_control_operations(
        ctx, fq=fq, fq_v1=f"{NAMESPACE}.{table}_v1", classpath=classpath, conf=conf,
    ))

    # The client-free version of the same question, so the result does not depend on
    # how Spark happens to resolve a metadata table.
    prefix = setup_evidence.get("prefix_from_config")
    record["direct_probe"] = _curl_probe(
        ctx,
        f"http://control-catalog:8181/catalog/v1/{prefix}/namespaces/"
        f"{NAMESPACE}%1F{table}/tables/snapshots",
    ) if prefix else {"skipped": "no prefix advertised at /v1/config"}

    accepted = not record["metadata_tables_failed"]
    record["conclusion"] = (
        "a second REST implementation serves the SAME client the SAME metadata tables, "
        "so the rejection is not a property of the Iceberg REST protocol"
        if accepted else
        "a second REST implementation ALSO rejects it, so the request shape itself is "
        "at issue and the finding is not specific to the Apache fixture"
    )
    record["separates"] = (
        "explanation 1 (Iceberg REST protocol incompatibility) from explanation 2 "
        "(a property of the Apache test fixture)"
    )
    return record


def _curl_probe(ctx: StackContext, url: str) -> dict:
    """Send one request from inside the network and report what came back."""
    completed = subprocess.run(
        ["docker", "exec", ctx.spark_container, "curl", "-sS", "--path-as-is",
         "-o", "/tmp/q2ctl", "-w", "%{http_code}", "--max-time", "20", url],
        capture_output=True, text=True, timeout=60,
    )
    body = subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         "head -c 400 /tmp/q2ctl 2>/dev/null || true"],
        capture_output=True, text=True, timeout=30,
    ).stdout
    return {
        "request_path": url.split("8181", 1)[-1],
        "http_status": completed.stdout.strip(),
        "body": redact.redact_text(body[:400]),
        "suspicious_path_character": "Suspicious Path Character" in body,
        "rejected_below_iceberg": body.lstrip().startswith("<html"),
    }


# --------------------------------------------------------------------------------
# 4. Classification
# --------------------------------------------------------------------------------

#: Placeholder in ``not_claimed`` lists, replaced by text computed from the evidence.
OUTSIDE_SCOPE = object()


def _outside_scope_text(ops: dict | None) -> str:
    if ops is None:
        return ("that any metadata-table operation other than those recorded in this "
                "evidence is affected, or any operation outside metadata tables")
    return ("that any operation other than the executed `META.*` operations listed in "
            "`scope` is affected")


def operation_scope(evidence: dict) -> dict | None:
    """Per-operation outcome across the cells. ``None`` if the cells carry no per-op data.

    This is what the verdict's scope is computed FROM, so the finding can never name
    an operation that was not executed, or one that the controls did not clear. An
    operation is in scope for a failing cell only if, on that cell, it failed with the
    fixture's ``Suspicious Path Character`` rejection AND it succeeded on every other
    cell (both same-version controls and the reverse cross direction).
    """
    cells = [c for c in evidence["cells"] if isinstance(c.get("metadata_tables"), dict)]
    if not cells:
        return None
    op_ids = [op for op in OPERATIONS if any(op in c["metadata_tables"] for c in cells)]
    op_ids += sorted({op for c in cells for op in c["metadata_tables"]} - set(op_ids))

    def outcome(cell: dict, op: str) -> str:
        r = cell["metadata_tables"].get(op)
        if r is None or not r.get("ran", True):
            return "NOT_RUN"
        if r["ok"]:
            return "OK"
        return "FAILED_SUSPICIOUS_PATH" if r.get("suspicious_path_character") else "FAILED_OTHER"

    per_op: dict[str, dict] = {}
    for op in op_ids:
        by_cell = {c["cell"]: outcome(c, op) for c in cells}
        failing = [cell for cell, o in by_cell.items() if o.startswith("FAILED")]
        others_ok = len(failing) == 1 and all(
            o == "OK" for cell, o in by_cell.items() if cell != failing[0]
        )
        if not failing:
            status = "NOT_RUN" if "NOT_RUN" in by_cell.values() else "OK_ON_EVERY_CELL"
        elif others_ok and by_cell[failing[0]] == "FAILED_SUSPICIOUS_PATH":
            status = "FAILS_ONLY_ON_ONE_CELL_SUSPICIOUS_PATH"
        elif others_ok:
            status = "FAILS_ONLY_ON_ONE_CELL_OTHER_CAUSE"
        else:
            status = "INCONCLUSIVE_CONTROLS_NOT_CLEAN"
        per_op[op] = {"by_cell": by_cell, "status": status,
                      "failing_cell": failing[0] if len(failing) == 1 else None}

    in_scope = [op for op, v in per_op.items()
                if v["status"] == "FAILS_ONLY_ON_ONE_CELL_SUSPICIOUS_PATH"]
    return {
        "operations": per_op,
        "in_scope": in_scope,
        "failing_cells": sorted({per_op[op]["failing_cell"] for op in in_scope}),
        "unaffected": [op for op, v in per_op.items() if v["status"] == "OK_ON_EVERY_CELL"],
        "excluded": {op: v["status"] for op, v in per_op.items()
                     if op not in in_scope and v["status"] != "OK_ON_EVERY_CELL"},
        "inventory_operations": list(OPERATIONS),
    }


def _scope_text(ops: dict | None, cells: list[str]) -> str:
    where = ", ".join(cells) if cells else "the affected cross-version cell"
    tail = (" How far this generalises beyond the Apache REST fixture is reported "
            "separately under `attribution`.")
    if ops is None:
        return (f"The metadata-table reads recorded in this evidence, on {where} only. "
                "No other `META.*` operation is covered." + tail)
    n, total = len(ops["in_scope"]), len(ops["inventory_operations"])
    head = (f"All {total} `META.*` operations of the phase-1 inventory"
            if n == total and set(ops["in_scope"]) == set(ops["inventory_operations"])
            else f"{n} of the {total} `META.*` operations of the phase-1 inventory")
    text = (f"{head}, each executed: {', '.join(ops['in_scope'])}. On {where} only, "
            "with Spark as the client, tables at format 2 (format 1 for META.files_v1).")
    if ops["unaffected"]:
        text += f" NOT affected on that cell: {', '.join(ops['unaffected'])}."
    if ops["excluded"]:
        text += " Excluded for lack of clean evidence: " + ", ".join(
            f"{op} ({status})" for op, status in ops["excluded"].items()) + "."
    return text + tail


def classify(evidence: dict) -> dict:
    """Decide what the evidence supports -- and refuse to overstate it.

    The classification is written as explicit preconditions rather than a narrative,
    so that a reader can check each one against the captured data.
    """
    cells = {c["cell"]: c for c in evidence["cells"]}
    controls = [c for c in evidence["cells"] if c["is_same_version_control"]]
    crosses = [c for c in evidence["cells"] if not c["is_same_version_control"]]

    ops = operation_scope(evidence)
    if ops is None:
        controls_clean = bool(controls) and all(
            c.get("verdict") == "NOT_REPRODUCED" for c in controls
        )
        reproduced = [c for c in crosses if c.get("verdict") == "REPRODUCED"]
    else:
        # Per operation: a control failing ONE operation removes that operation from
        # the scope (reported under `excluded`); it does not void the others.
        reproduced = [c for c in crosses if c["cell"] in ops["failing_cells"]]
        controls_clean = bool(controls) and bool(ops["in_scope"])
        if not reproduced and any(c.get("verdict") == "REPRODUCED" for c in crosses):
            controls_clean = False
            reproduced = [c for c in crosses if c.get("verdict") == "REPRODUCED"]
    ordinary_unaffected = all(
        c.get("ordinary_operations", {}).get("ok") for c in reproduced
    )

    probes = evidence.get("server_path_probes") or {}
    server_discriminates = None
    probe_note = "server probes unavailable"
    if len(probes) >= 2:
        unencoded = {
            server: p["forms"]["unit_separator_ns"]["suspicious_path_character"]
            for server, p in probes.items()
        }
        # The decisive shape: the servers disagree about the SAME request, sent by curl.
        server_discriminates = len(set(unencoded.values())) > 1
        probe_note = (
            "identical curl request using the REST spec's default %1F namespace "
            f"separator, rejected per server: {unencoded}"
        )

    def serves_scope(control: dict) -> bool:
        """Does a control serve every in-scope operation? Unrelated failures of an
        operation outside the scope must not flip a conclusion about the scope."""
        if ops is not None and isinstance(control.get("metadata_tables"), dict):
            return all(
                (control["metadata_tables"].get(op) or {}).get("ok") is True
                for op in ops["in_scope"]
            )
        return not control.get("metadata_tables_failed")

    jdbc = evidence.get("jdbc_control") or {}
    client_can_read_without_rest = bool(jdbc.get("setup_ok")) and serves_scope(jdbc)

    # The second REST implementation. This is what decides ATTRIBUTION -- whether the
    # failure belongs to Iceberg's REST protocol or to the Apache fixture's HTTP layer.
    # It never changes the verdict: the cell failed either way, and downgrading a
    # reproduced failure because its cause is the fixture would be suppressing it.
    second = evidence.get("second_rest_implementation") or {}
    second_usable = bool(second.get("available") and second.get("usable_as_control")
                         and second.get("setup_ok"))
    second_accepts = second_usable and serves_scope(second)

    dual = evidence.get("concurrent_dual_server") or {}
    simultaneous_disagreement = bool(
        dual.get("available") and dual.get("metadata_reads_disagree")
        and dual.get("ordinary_reads_agree")
    )

    findings = {
        "reproduced_on_cross_version_cells": [c["cell"] for c in reproduced],
        "same_version_controls_clean": controls_clean,
        "ordinary_operations_unaffected_on_failing_cells": ordinary_unaffected,
        "server_http_layer_discriminates": server_discriminates,
        "server_probe_note": probe_note,
        "client_reads_metadata_tables_without_rest": client_can_read_without_rest,
        "two_server_releases_disagree_simultaneously": simultaneous_disagreement,
        "second_rest_implementation_available": second_usable,
        "second_rest_implementation_accepts_the_request": (
            second_accepts if second_usable else None
        ),
        "operations_in_scope": ops["in_scope"] if ops else None,
        "operations_unaffected": ops["unaffected"] if ops else None,
        "operations_excluded": ops["excluded"] if ops else None,
    }

    # --- the classification itself -------------------------------------------
    if not reproduced:
        verdict, scope, reason = (
            "NOT_REPRODUCED", None,
            "the reported rejection did not reproduce in this run; the earlier "
            "observation is not withdrawn on that basis alone, but no verdict is "
            "asserted from this evidence",
        )
    elif not controls_clean:
        verdict, scope, reason = (
            "INCONCLUSIVE_INFRA", None,
            "a same-version control also failed, so this is not a version-skew "
            "finding and the harness is the first suspect",
        )
    elif server_discriminates and client_can_read_without_rest:
        verdict = "FAIL_COMPATIBILITY"
        scope = _scope_text(ops, [c["cell"] for c in reproduced])
        reason = (
            "Two independent discriminators agree. (1) An identical curl request, with "
            "no Iceberg client in the path, is accepted by one server release and "
            "rejected by another -- so the rejection is a property of the server's HTTP "
            "layer reached over the REST protocol, not of our client configuration. "
            "(2) The same client reads the same metadata tables successfully through a "
            "JDBC catalog, so its metadata-table support is not at fault. Ordinary "
            "operations on the failing cell are unaffected. The scope is exactly the "
            "operations that were executed and failed only on this cell -- nothing "
            "is included by analogy with the mechanism."
        )
    elif server_discriminates and not client_can_read_without_rest:
        verdict = "INCONCLUSIVE_COMMIT"
        scope = None
        reason = (
            "The servers do discriminate, but the client also failed to read metadata "
            "tables without REST, so client-side metadata-table support is not "
            "established as sound. Two candidate causes remain live and the evidence "
            "does not separate them."
        )
    else:
        verdict = "INCONCLUSIVE_COMMIT"
        scope = None
        reason = (
            "Reproduced on a cross-version cell with clean controls, but the direct "
            "server probe did not discriminate between the two server releases, so the "
            "proposed mechanism is unconfirmed. Classifying this as a compatibility "
            "failure would assert a cause the evidence does not establish."
        )

    # --- attribution: a separate axis from the verdict --------------------------
    # The verdict answers "did this client x server cell fail?". Attribution answers
    # "what is the failure a property OF?". Conflating them is how a fixture artefact
    # gets reported as an Iceberg protocol break, or a real break gets explained away.
    if not second_usable:
        attribution = {
            "status": "UNRESOLVED",
            "layer": None,
            "statement": (
                "The catalog under test is the Apache REST test fixture, which the "
                "handover warns 'is a test implementation, not a proxy for all "
                "commercial catalogs'. No second REST implementation was exercised in "
                "this run, so whether other REST catalogs reject the same request is "
                "OPEN and the verdict above is scoped to this catalog."
            ),
            "to_resolve": "run with the `control` Compose profile enabled",
        }
        not_claimed = [
            "that this affects catalogs other than the Apache REST test fixture",
            OUTSIDE_SCOPE,
            "that the same-version cells are affected",
        ]
    elif second_accepts:
        attribution = {
            "status": "RESOLVED",
            "layer": "apache_rest_fixture_http_layer",
            "statement": (
                "A second, independent REST implementation sharing no HTTP stack with "
                "the fixture serves the SAME client the SAME metadata tables over the "
                "SAME request shape. The rejection is therefore a property of the "
                "HTTP layer embedded in the Apache REST fixture build, NOT of the "
                "Iceberg REST protocol and NOT of the old client's request being "
                "malformed. The fixture is an artifact published by Apache Iceberg, so "
                "this remains an Iceberg defect -- it is simply not a protocol one."
            ),
            "blast_radius": (
                "Any catalog whose HTTP layer rejects the REST spec's default %1F "
                "namespace separator. Catalogs on a different HTTP stack, as "
                "demonstrated here, are unaffected."
            ),
        }
        not_claimed = [
            "that the Iceberg REST protocol is incompatible across these releases",
            "that REST catalogs in general reject this request -- one demonstrably "
            "does not",
            OUTSIDE_SCOPE,
            "that the same-version cells are affected",
            "that Lakekeeper is otherwise Iceberg-compatible; it is used here as a "
            "reference point for one request shape, nothing more",
        ]
    else:
        attribution = {
            "status": "RESOLVED",
            "layer": "iceberg_rest_protocol_or_request_shape",
            "statement": (
                "A second, independent REST implementation rejects the same request "
                "too. The problem is the request shape the old client emits, not a "
                "quirk of the Apache fixture, so the finding generalises beyond this "
                "catalog."
            ),
        }
        not_claimed = [
            OUTSIDE_SCOPE,
            "that the same-version cells are affected",
        ]

    not_claimed = [
        (_outside_scope_text(ops) if item is OUTSIDE_SCOPE else item)
        for item in not_claimed
    ]
    if ops is not None:
        not_claimed.append(
            "that other engines (only Spark was the client), or tables at other "
            "format versions (format 2, and format 1 for META.files_v1, were "
            "executed), behave the same"
        )
        for op, status in ops["excluded"].items():
            not_claimed.append(f"anything about {op}: {status}")

    return {
        "verdict": verdict,
        "scope": scope,
        "operation_scope": ops,
        "reason": reason,
        "discriminators": findings,
        "attribution": attribution,
        "verdict_vs_attribution": (
            "The verdict is about the cell: the configuration under test failed, and "
            "that is not downgraded by learning what caused it. The attribution is "
            "about generality, and it is what governs how far the finding may be "
            "stated."
        ),
        "not_claimed": not_claimed,
    }


# --------------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------------

def run(
    ctx: StackContext, *, jars_dir: Path, repo: Path,
    oldest: str = "1.10.1", newest: str = "1.12.0",
    control_catalog_port: str | int = 8183,
) -> dict:
    evidence: dict = {
        "investigation": "Q2",
        "decision": "DECISIONS.md D2 (INVESTIGATION AUTHORIZED)",
        "subject": (
            "metadata-table read rejected on an old-client/new-server cell with "
            "'Suspicious Path Character', while ordinary operations succeed"
        ),
        "cells": [],
        "server_path_probes": {},
    }

    # Controls first. If these fail, nothing downstream means what it appears to.
    for release in (oldest, newest):
        evidence["cells"].append(
            run_cell(ctx, client=release, server=release, jars_dir=jars_dir,
                     repo=repo, is_control=True)
        )
    # Both cross-version directions.
    for client, server in ((oldest, newest), (newest, oldest)):
        evidence["cells"].append(
            run_cell(ctx, client=client, server=server, jars_dir=jars_dir,
                     repo=repo, is_control=False)
        )

    # Direct server probes, client removed from the picture.
    for server in (oldest, newest):
        current = _current_server(repo)
        if current != server:
            transitions.replace_server(ctx, server, repo, from_release=current)
        table = f"t_{oldest}_{newest}".replace(".", "_").replace("-", "_")
        evidence["server_path_probes"][server] = probe_server_paths(
            ctx, server=server, table=table
        )
        evidence["server_path_probes"][server]["http_stack"] = server_http_stack(ctx)
        evidence["server_path_probes"][server]["advertised_config"] = _advertised_config(ctx)

    # Non-fixture catalog control, with the old client. Removes REST entirely.
    evidence["jdbc_control"] = jdbc_catalog_control(ctx, client=oldest, jars_dir=jars_dir)

    # Two Apache releases at once on one Postgres: removes the server-replacement
    # confound that every sequential cell above necessarily carries.
    #
    # `rest` must be the NEWEST release here, and saying so explicitly matters: the
    # probe loop above happens to leave it there, but relying on that would make the
    # control silently depend on loop order. If a future edit reordered the probes,
    # `rest` and `rest-b` would both be 1.10.1 and the comparison would vanish -- the
    # same-image guard would catch it, but only after the run.
    current = _current_server(repo)
    if current != newest:
        transitions.replace_server(ctx, newest, repo, from_release=current)
    evidence["concurrent_dual_server"] = concurrent_dual_server(
        ctx, client=oldest, jars_dir=jars_dir,
        table=f"t_{oldest}_{newest}".replace(".", "_").replace("-", "_"),
    )

    # A second REST IMPLEMENTATION: the only control that can separate an Iceberg
    # protocol incompatibility from a property of the Apache test fixture.
    evidence["second_rest_implementation"] = second_rest_implementation_control(
        ctx, client=oldest, jars_dir=jars_dir, port=control_catalog_port,
    )

    evidence["classification"] = classify(evidence)
    evidence["is_pass"] = False
    evidence["is_pass_note"] = (
        "An investigation record, not an acceptance gate. A reproduced compatibility "
        "failure is a FINDING about Iceberg, and finding one is the framework working "
        "correctly -- it is never a framework failure."
    )
    return evidence
