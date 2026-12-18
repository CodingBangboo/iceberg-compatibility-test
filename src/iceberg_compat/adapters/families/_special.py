"""Shared machinery for the Batch E special-surface families: VIEW, STREAM, MIG, CAT.

Not a family module (the leading underscore keeps `adapters/registry.py` from
discovering it). It holds what the four families share:

* **independent observation**: the JDBC catalog's own rows in Postgres (never the REST
  server under test), metadata.json parsed straight from object storage (gzip-aware,
  because view metadata is written ``*.gz.metadata.json``), and object listings;
* **surface execution**: spark-sql with extra catalog conf, and the Structured
  Streaming driver ``infra/compose/spark/stream_driver.py`` submitted with the SAME
  pinned jars and catalog conf as spark-sql (A-P4-2: no new engine);
* **`SurfaceAdapter`**: the base class. It plugs into the optional executor hooks of
  `runner/execute.py` (Batch C's RL-C-001: ``prepare_runtime``, ``run_statements``,
  ``verify_runtime``; plus Batch E's ``verify_rejection``, RL-E-001), so these
  operations are graded by the same executor and the same D9 classifier as every
  other family. Family modules implement ``prepare_surface`` / ``surface_statements``
  / ``run_surface`` / ``verify_success`` / ``check_rejection``; the base class maps
  them onto the executor hooks.

Design rules every adapter here follows (guide section 4, P4-08):

1. **Fixture validation before use.** A fixture is produced in its own client
   invocation and validated from the catalog DB / object storage before the target
   operation runs. An invalid fixture raises `FixtureInvalid`; the operation is not
   attempted and the case is BLOCKED_FIXTURE, never a verdict about Iceberg.
2. **An independent oracle.** ``verify_success`` compares an expectation computed
   from the adapter's parameters and the planner's state model with what the catalog
   DB and metadata.json say. Exit code 0 is never evidence. Rows a Spark query
   returns are compared with rows predicted from the model, not with another Spark
   read.
3. **Mutation.** Every oracle takes ``mutate``; when set it corrupts its OWN
   expectation (not the table rows), so a mutation run proves the family oracle, not
   only the executor's row check, detects a wrong expectation.
4. **Search-lane opt-out (RL-E-003).** `SurfaceAdapter.parameter_domain` is empty: the
   bounded DFS does not expand these operations. The planner's state model has no view,
   stream or second-table state, so every ordering of these effect-free edges would be
   an indistinguishable history and the branching factor would multiply the search by
   ~K^depth. They remain in atomic obligations (bound with their default arguments)
   and in curated histories, which bind through the same fallback.
"""

from __future__ import annotations

import gzip
import json
import shlex
import subprocess
import uuid
from dataclasses import dataclass, field

from ...oracles import storage as storage_oracle
from ...services.attest import compare_rows
from ...runner import timing
from .. import contracts, spark
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect

#: Where fixture producers and the streaming driver keep local state inside the
#: client container. Scratch only; never read back as evidence.
SCRATCH = "/tmp/p4e"
STREAM_DRIVER = "/opt/stack/stream_driver.py"


class FixtureInvalid(Exception):
    """A fixture failed validation. The target operation was not attempted."""

    def __init__(self, operation: str, detail: dict) -> None:
        super().__init__(f"{operation}: fixture invalid: {json.dumps(detail, default=str)[:600]}")
        self.operation = operation
        self.detail = detail


@dataclass
class SurfaceResult(spark.SqlResult):
    """`SqlResult` plus the evidence the surface collected for its oracle.

    ``rows`` is deliberately left empty for every surface operation, so the
    executor's own check reads the base table back and compares it with the state
    model (a "no collateral change" assertion). The surface's own output (view rows,
    micro-batches, listings) lives in ``evidence`` and is graded by the oracle.
    """

    evidence: dict = field(default_factory=dict)


class SurfaceStatements(list):
    """The compiled statements plus the state and arguments they came from."""

    def __init__(self, statements, state=None, args=None) -> None:
        super().__init__(statements)
        self.state = state
        self.args = dict(args or {})


# ---------------------------------------------------------------------------------
# Independent observation
# ---------------------------------------------------------------------------------

def psql(ctx, sql: str) -> tuple[bool, list[list[str]]]:
    """Query the JDBC catalog database directly (not through the REST server)."""
    completed = subprocess.run(
        ["docker", "exec", ctx.db_container, "psql", "-U", "iceberg", "-d",
         "iceberg_catalog", "-At", "-F", "\t", "-c", sql],
        capture_output=True, text=True, timeout=60,
    )
    if completed.returncode != 0:
        return False, [[completed.stderr.strip()[:300]]]
    return True, [line.split("\t") for line in completed.stdout.splitlines() if line]


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def catalog_entry(ctx, namespace: str, name: str) -> dict:
    """The catalog row for one identifier: pointer, previous pointer, TABLE/VIEW."""
    ok, rows = psql(ctx, (
        "select metadata_location, coalesce(previous_metadata_location,''), "
        "coalesce(iceberg_type,'') from iceberg_tables where table_namespace="
        f"{_quote(namespace)} and table_name={_quote(name)}"))
    if not ok:
        return {"readable": False, "error": rows[0][0] if rows else "", "exists": None}
    if not rows:
        return {"readable": True, "exists": False}
    location, previous, kind = rows[0]
    return {"readable": True, "exists": True, "metadata_location": location,
            "previous_metadata_location": previous or None, "iceberg_type": kind or None}


def catalog_names(ctx, namespace: str) -> dict:
    """Every identifier the catalog DB holds in a namespace, split by type."""
    ok, rows = psql(ctx, (
        "select table_name, coalesce(iceberg_type,'') from iceberg_tables where "
        f"table_namespace={_quote(namespace)} order by table_name"))
    if not ok:
        return {"readable": False, "error": rows[0][0] if rows else ""}
    views = sorted(name for name, kind in rows if kind == "VIEW")
    tables = sorted(name for name, kind in rows if kind != "VIEW")
    return {"readable": True, "tables": tables, "views": views}


def catalog_namespaces(ctx) -> dict:
    """Namespaces the catalog DB knows (properties table plus any holding objects)."""
    ok, rows = psql(ctx, (
        "select namespace from iceberg_namespace_properties union "
        "select table_namespace from iceberg_tables order by 1"))
    if not ok:
        return {"readable": False, "error": rows[0][0] if rows else ""}
    return {"readable": True, "namespaces": sorted({r[0] for r in rows})}


def fetch_bytes(ctx, location: str) -> bytes:
    """Raw object bytes from the object store (binary safe, unlike `storage._curl`)."""
    bucket, key = storage_oracle.parse_s3_uri(location)
    completed = subprocess.run(
        ["docker", "exec", ctx.object_store_container, "curl", "-sS", "--fail",
         "--max-time", "60", "--aws-sigv4", f"aws:amz:{ctx.region}:s3", "--user",
         f"{ctx.access_key}:{ctx.secret_key}", f"http://localhost:9000/{bucket}/{key}"],
        capture_output=True, timeout=120,
    )
    if completed.returncode != 0:
        raise storage_oracle.StorageError(
            f"fetch failed for {location}: {completed.stderr.decode(errors='replace')[:200]}")
    return completed.stdout


def read_metadata(ctx, location: str) -> dict:
    """metadata.json (table or view) parsed from storage; gzip handled by magic bytes."""
    raw = fetch_bytes(ctx, location)
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise storage_oracle.StorageError(f"{location} is not JSON metadata: {exc}") from exc


def list_prefix(ctx, prefix: str) -> list[str]:
    return storage_oracle.list_objects(
        ctx.object_store_container, ctx.bucket, prefix=prefix,
        access_key=ctx.access_key, secret_key=ctx.secret_key)


def entry_with_metadata(ctx, namespace: str, name: str) -> dict:
    """`catalog_entry` plus the metadata.json it points at, or the error reading it."""
    entry = catalog_entry(ctx, namespace, name)
    if entry.get("exists"):
        try:
            entry["metadata"] = read_metadata(ctx, entry["metadata_location"])
        except storage_oracle.StorageError as exc:
            entry["metadata_error"] = str(exc)[:300]
    return entry


# ---------------------------------------------------------------------------------
# Surface execution
# ---------------------------------------------------------------------------------

def run_sql(ctx, jars: str, statements: list[str], extra_conf: list[str] | None = None,
            timeout: int = 600) -> spark.SqlResult:
    return spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars,
                         timeout=timeout, extra_conf=extra_conf)


def text_rows(stdout: str) -> list[list[str]]:
    """spark-sql's tab-separated console rows (for SHOW/DESCRIBE, which cannot be
    wrapped in to_json). Log lines never contain a tab-separated record shape."""
    rows = []
    for line in stdout.splitlines():
        if "\t" in line:
            rows.append([cell.strip() for cell in line.split("\t")])
    return rows


def exec_in_client(ctx, script: str, timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "exec", ctx.spark_container, "sh", "-c", script],
                          capture_output=True, text=True, timeout=timeout)


def put_file(ctx, path: str, content: str) -> None:
    completed = subprocess.run(
        ["docker", "exec", "-i", ctx.spark_container, "sh", "-c",
         f"mkdir -p $(dirname {shlex.quote(path)}) && cat > {shlex.quote(path)}"],
        input=content, capture_output=True, text=True, timeout=60,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"cannot write {path} in the client container: {completed.stderr}")


def run_stream_driver(ctx, jars: str, phases: list[dict], *, label: str,
                      timeout: int = 900) -> tuple[spark.SqlResult, list[dict]]:
    """Submit the streaming driver with the client's pinned jars and catalog conf."""
    run_id = f"{label}-{uuid.uuid4().hex[:8]}"
    plan_path = f"{SCRATCH}/plans/{run_id}.json"
    out_path = f"{SCRATCH}/plans/{run_id}.out.jsonl"
    plan = {"phases": phases, "jars": jars, "catalog_conf": spark.catalog_conf()}
    put_file(ctx, plan_path, json.dumps(plan))
    command = ["/opt/spark/bin/spark-submit", "--master", "local[2]",
               "--conf", "spark.sql.shuffle.partitions=2",
               "--jars", jars, *spark.catalog_conf(), STREAM_DRIVER, plan_path, out_path]
    with timing.client_call(pooled=False):  # its own spark-submit JVM (Phase 4.5)
        completed = subprocess.run(["docker", "exec", ctx.spark_container, *command],
                                   capture_output=True, text=True, timeout=timeout)
    events: list[dict] = []
    out = exec_in_client(ctx, f"cat {shlex.quote(out_path)} 2>/dev/null")
    for line in out.stdout.splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return spark.SqlResult(completed.returncode, completed.stdout, completed.stderr, []), events


def phase_records(events: list[dict], action: str) -> list[dict]:
    return [e for e in events if e.get("event") == "phase_done" and e.get("action") == action]


def failed_phase(events: list[dict]) -> dict | None:
    return next((e for e in events if e.get("event") == "phase_failed"), None)


# ---------------------------------------------------------------------------------
# Oracle vocabulary
# ---------------------------------------------------------------------------------

def check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


def verdict(checks: dict, **extra) -> dict:
    """``match`` is True only if there is at least one check and every check passed."""
    return {"match": bool(checks) and all(c["passed"] for c in checks.values()),
            "checks": checks, "method": "independent: catalog DB rows + metadata.json "
            "from object storage + object listing; rows compared with the state model",
            **extra}


def rows_check(expected: list[dict], actual: list[dict] | None, note: str = "") -> dict:
    comparison = compare_rows(expected, actual or [])
    return check(comparison["match"], expected, actual, note or
                 f"multiset comparison: missing={comparison['missing']} "
                 f"unexpected={comparison['unexpected']}")


def mutated_rows(rows: list[dict]) -> list[dict]:
    """A deliberately wrong expectation: the first row's first int column + 1, or an
    extra row when nothing is numeric. Used only under ``mutate``."""
    if not rows:
        return [{"mutation": "phantom row"}]
    first = dict(rows[0])
    for key, value in first.items():
        if isinstance(value, int) and not isinstance(value, bool):
            first[key] = value + 1
            return [first] + [dict(r) for r in rows[1:]]
    return [dict(r) for r in rows] + [{"mutation": "phantom row"}]


# ---------------------------------------------------------------------------------
# Base class
# ---------------------------------------------------------------------------------

class SurfaceAdapter(BaseAdapter):
    """Base for operations whose effect is not visible in the base table's rows.

    Subclasses provide ``doc_evidence`` (the documentation claim that admits the
    operation in the observe tier; D11 rule 4), ``compile`` (the statements that ARE
    the operation, recorded in the result), ``run_surface`` and ``verify_success``
    (and ``verify_rejection`` for a safe-negative variant).
    """

    minimum_format = 1
    #: Documentation claim used under the observe tier only (D11). Measured evidence
    #: from `capability-record` replaces it; the measured tier never admits it.
    doc_evidence: str = ""
    #: True for a deliberately invalid variant (a safe negative with its own oracle).
    negative: bool = False
    #: Requires the seeded `base` root (a table exists). Every Batch E operation does.
    needs_table: bool = True
    tags: tuple[str, ...] = ()

    #: D19: True when the operation's statements or oracle read or write the table
    #: under test by its base column names (a view over it, a stream into it); the
    #: base-column binding (contracts.SCHEMA_BINDING) then applies. Operations on
    #: their own objects (own tables, namespaces, views), which every fixture here
    #: drops and recreates, are valid in any state that has the namespace and table.
    schema_bound: bool = False

    def parameter_domain(self, state, policy):
        # Default arguments only.
        return [{}]

    def model_contract(self, state, args) -> str | None:
        if self.schema_bound:
            return contracts.base_schema_violation(state)
        return None

    def structural_precondition(self, state, args) -> Decision:
        if self.needs_table and not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "needs the seeded base table")
        if self.negative:
            return Decision(Applicability.EXPECTED_NEGATIVE,
                            f"{self.operation_id} is a deliberately invalid variant")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            f"documented surface ({self.doc_evidence}); a documentation claim admits "
            "only in the observe tier (D11), measured evidence replaces it",
            evidence=self.doc_evidence,
        )

    # -- executor hooks (RL-C-001 + RL-E-001) ----------------------------------------
    def prepare_surface(self, ctx, state, args, jars) -> dict:
        """Produce and validate this operation's fixture. Raise FixtureInvalid."""
        return {}

    def prepare_runtime(self, ctx, state, args, classpath) -> dict:
        """Executor hook: runs BEFORE the commit-state capture and the log baseline.

        A fixture that fails validation stops the step as BLOCKED_FIXTURE; the
        operation is never attempted against an unvalidated fixture.
        """
        try:
            prepared = self.prepare_surface(ctx, state, args, classpath)
        except FixtureInvalid as exc:
            return {"ok": False, "reason": str(exc)[:600], "evidence": exc.detail}
        return {"ok": True, "state": state, "runtime": prepared, "evidence": prepared}

    def surface_statements(self, state, args, actor) -> list[str]:
        raise NotImplementedError(self.operation_id)

    def compile(self, state, args, actor) -> list[str]:
        # The executor's run_statements hook receives only (ctx, statements, jars), so
        # the statements carry the state and arguments they were compiled from.
        return SurfaceStatements(self.surface_statements(state, args, actor), state, args)

    def run_statements(self, ctx, statements, jars) -> SurfaceResult:
        """Executor hook: run ONLY the operation (read-backs belong to the oracles)."""
        state = getattr(statements, "state", None)
        args = getattr(statements, "args", {}) or {}
        run = self.run_surface(ctx, state, args, list(statements), jars, args.get("_runtime"))
        run.jars = jars
        return run

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = run_sql(ctx, jars, statements)
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {})

    def verify_success(self, ctx, state, args, run, jars, prepared=None,
                       mutate: bool = False) -> dict:
        raise NotImplementedError(self.operation_id)

    def verify_runtime(self, ctx, state, success_state, args, run, prepared) -> dict:
        """Executor hook: the independent oracle; it can only make the step stricter."""
        out = self.verify_success(ctx, state, args, run, getattr(run, "jars", ""),
                                  args.get("_runtime"))
        return dict(out, passed=out.get("match") is True)

    def verify_rejection(self, ctx, state, args, run, prepared) -> dict | None:
        """Executor hook (RL-E-001): extra no-mutation evidence for a rejected step."""
        check_rejection = getattr(self, "check_rejection", None)
        if check_rejection is None:
            return None
        return check_rejection(ctx, state, args, run, getattr(run, "jars", ""),
                               args.get("_runtime"))

    def expected_effect(self, state, args, outcome: str) -> Effect:
        # The base table is untouched by default: the operation's effect lives in its
        # own objects and is checked by verify_success. A subclass that changes the
        # base table models it.
        return Effect(state, outcome=outcome if outcome == "expected_rejection" else "success")

    def name(self, suffix: str = "") -> str:
        short = self.operation_id.split(".", 1)[1]
        return f"p4e_{short}{suffix}"
