"""Phase 3 acceptance gate 6 -- Spark cross-version interactions.

The gate, from handover section 7:

    Separately verify old->new and new->old Spark actors on the same server/table,
    both live where coexistence is claimed. Verify alternating operations and
    refresh; no second engine.

Three lanes, matching the templates in `scope.json`:

* ``TPL.STATIC-HISTORY`` -- a producer at one release writes, a target at another
  reads and modifies. Sequential, both directions.
* ``TPL.COEXIST`` -- two **simultaneously live** Spark sessions, each pinned to a
  different Iceberg client release, alternating operations on one table with explicit
  refresh between them.

The distinction the addendum insists on: **actor alternation is not a binary
replacement.** Switching which actor acts changes nothing about the deployed server or
the stored state, so these cases contribute zero transitions and are reported in the
interaction lane, never the upgrade lanes.

Both actors are Spark. No second engine is introduced
(`scope.json#/out_of_scope`).
"""

from __future__ import annotations

import json
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

from ..adapters import spark
from ..services import compose, jars as jars_service
from ..services.state import StackContext

NAMESPACE = "gate6"
TABLE = "t"
BARRIER_DIR = "/tmp/gate6_barriers"
#: Base fixture rows, written by the producer.
PRODUCER_ROWS = ((1, "a", 10, "x"), (2, "a", 20, None))
#: Rows the target actor appends, uniquely marked so provenance is unambiguous.
TARGET_ROWS = ((3, "b", 30, "target-wrote-this"),)
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in rows)


def _rows_sql() -> str:
    return f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {NAMESPACE}.{TABLE}"


@dataclass
class ActorRun:
    actor: str
    release: str
    sql: list[str]
    ok: bool
    rows: list[dict]
    stderr_tail: list[str]

    def as_dict(self) -> dict:
        return {
            "actor": self.actor,
            "actor_release": self.release,
            "sql": self.sql,
            "ok": self.ok,
            "rows": self.rows,
            "stderr_tail": self.stderr_tail,
        }


def _run_as(ctx: StackContext, release: str, actor: str, statements: list[str], jars_dir) -> ActorRun:
    """Run SQL as a specific actor -- i.e. with that release's pinned runtime jar."""
    jars = jars_service.classpath(jars_dir, release)
    result = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
    return ActorRun(
        actor=actor,
        release=release,
        sql=statements,
        ok=result.ok,
        rows=result.rows,
        stderr_tail=result.stderr.splitlines()[-8:] if not result.ok else [],
    )


# ---------------------------------------------------------------------------
# Lane 1/2: ordered producer -> target (TPL.STATIC-HISTORY)
# ---------------------------------------------------------------------------

def run_producer_target(
    ctx: StackContext, *, producer: str, target: str, jars_dir, table_format: int
) -> dict:
    """One release produces state; a different release consumes and modifies it."""
    record: dict = {
        "lane": "static_history",
        "template": "TPL.STATIC-HISTORY",
        "producer_release": producer,
        "target_release": target,
        "direction": "old_to_new" if producer < target else "new_to_old",
        "transitions": 0,
        "transition_note": (
            "actor alternation, NOT a binary replacement: the server pin and all "
            "stored state are untouched"
        ),
    }

    server_before = compose.container_id(ctx.rest_container)

    produce = _run_as(ctx, producer, "producer", [
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {NAMESPACE}.{TABLE}",
        f"CREATE TABLE {NAMESPACE}.{TABLE} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{table_format}')",
        f"INSERT INTO {NAMESPACE}.{TABLE} VALUES {_values(PRODUCER_ROWS)}",
    ], jars_dir)
    record["produce"] = produce.as_dict()
    if not produce.ok:
        record["verdict"] = "BLOCKED_FIXTURE"
        record["reason"] = "producer could not create the shared state"
        return record

    # The target reads what the producer wrote, then appends its own marked row.
    read_back = _run_as(ctx, target, "target", [_rows_sql()], jars_dir)
    record["target_read"] = read_back.as_dict()

    expected_after_produce = [
        {"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in PRODUCER_ROWS
    ]
    from ..services.attest import compare_rows

    read_comparison = compare_rows(expected_after_produce, read_back.rows)
    record["target_read_comparison"] = read_comparison

    modify = _run_as(ctx, target, "target", [
        f"INSERT INTO {NAMESPACE}.{TABLE} VALUES {_values(TARGET_ROWS)}",
        _rows_sql(),
    ], jars_dir)
    record["target_modify"] = modify.as_dict()

    expected_final = expected_after_produce + [
        {"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in TARGET_ROWS
    ]
    modify_comparison = compare_rows(expected_final, modify.rows)
    record["target_modify_comparison"] = modify_comparison

    # The producer reads back the target's change, with an explicit refresh.
    producer_refresh = _run_as(ctx, producer, "producer", [
        f"REFRESH TABLE {NAMESPACE}.{TABLE}",
        _rows_sql(),
    ], jars_dir)
    record["producer_refresh"] = producer_refresh.as_dict()
    refresh_comparison = compare_rows(expected_final, producer_refresh.rows)
    record["producer_refresh_comparison"] = refresh_comparison

    record["server_container_unchanged"] = (
        server_before == compose.container_id(ctx.rest_container)
    )
    passed = (
        read_back.ok and modify.ok and producer_refresh.ok
        and read_comparison["match"]
        and modify_comparison["match"]
        and refresh_comparison["match"]
        and record["server_container_unchanged"]
    )
    record["verdict"] = "PASS_SUPPORTED" if passed else "FAIL_CORRECTNESS"
    return record


# ---------------------------------------------------------------------------
# Lane 3: two simultaneously live sessions (TPL.COEXIST)
# ---------------------------------------------------------------------------

def _actor_plan(actor: str, release: str, phases: list[dict]) -> dict:
    return {"actor": actor, "actor_release": release, "phases": phases}


def _start_session(
    ctx: StackContext, release: str, actor: str, plan: dict, jars_dir
) -> tuple[subprocess.Popen, str]:
    """Launch a long-lived PySpark session for one actor."""
    out_path = f"/tmp/gate6_{actor}.jsonl"
    plan_path = f"/tmp/gate6_{actor}_plan.json"
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"rm -f {out_path}; mkdir -p {BARRIER_DIR}"],
        capture_output=True, timeout=60,
    )
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"cat > {plan_path} <<'PLANEOF'\n{json.dumps(plan)}\nPLANEOF"],
        capture_output=True, text=True, timeout=60,
    )
    command = [
        "docker", "exec", ctx.spark_container,
        "/opt/spark/bin/spark-submit", "--master", "local[2]",
        "--jars", jars_service.classpath(jars_dir, release),
        *spark.catalog_conf(),
        "/opt/stack/retained_session.py", plan_path, out_path, BARRIER_DIR,
    ]
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True), out_path


def _events(ctx: StackContext, out_path: str) -> list[dict]:
    result = subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"cat {out_path} 2>/dev/null || true"],
        capture_output=True, text=True, timeout=60,
    )
    events = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def _await(ctx: StackContext, out_path: str, event: str, barrier: str | None = None,
           timeout: int = 900) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        for item in _events(ctx, out_path):
            if item.get("event") == event and (barrier is None or item.get("barrier") == barrier):
                return True
        time.sleep(3)
    return False


def _release(ctx: StackContext, barrier: str) -> None:
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"mkdir -p {BARRIER_DIR} && touch {BARRIER_DIR}/{barrier}"],
        capture_output=True, timeout=60,
    )


def run_coexistence(
    ctx: StackContext, *, actor_a: str, actor_b: str, jars_dir, table_format: int
) -> dict:
    """Two live sessions on different client releases, alternating on one table."""
    record: dict = {
        "lane": "coexistence",
        "template": "TPL.COEXIST",
        "actor_a_release": actor_a,
        "actor_b_release": actor_b,
        "transitions": 0,
        "transition_note": (
            "both sessions stay alive throughout; no binary is replaced, so this is "
            "an interaction, not an upgrade"
        ),
    }
    fq = f"{NAMESPACE}.{TABLE}"

    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c", f"rm -rf {BARRIER_DIR}"],
        capture_output=True, timeout=60,
    )

    plan_a = _actor_plan("a", actor_a, [
        {"name": "a_setup", "steps": [
            {"id": "a1", "sql": f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"},
            {"id": "a2", "sql": f"DROP TABLE IF EXISTS {fq}"},
            {"id": "a3", "sql": f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
                                f"TBLPROPERTIES ('format-version'='{table_format}')"},
            {"id": "a4", "sql": f"INSERT INTO {fq} VALUES {_values(PRODUCER_ROWS)}"},
            {"id": "a5", "sql": f"SELECT * FROM {fq}", "collect": True},
        ]},
        {"name": "a_wait_for_b", "barrier": "a_resume"},
        {"name": "a_refresh_and_read", "steps": [
            {"id": "a6", "sql": f"REFRESH TABLE {fq}"},
            {"id": "a7", "sql": f"SELECT * FROM {fq}", "collect": True},
        ]},
    ])
    plan_b = _actor_plan("b", actor_b, [
        {"name": "b_wait_for_a", "barrier": "b_start"},
        {"name": "b_read_and_write", "steps": [
            {"id": "b1", "sql": f"SELECT * FROM {fq}", "collect": True},
            {"id": "b2", "sql": f"INSERT INTO {fq} VALUES {_values(TARGET_ROWS)}"},
            {"id": "b3", "sql": f"SELECT * FROM {fq}", "collect": True},
        ]},
    ])

    process_a, out_a = _start_session(ctx, actor_a, "a", plan_a, jars_dir)
    process_b, out_b = _start_session(ctx, actor_b, "b", plan_b, jars_dir)

    try:
        # Both sessions must be live before anything else is claimed.
        started_a = _await(ctx, out_a, "session_started")
        started_b = _await(ctx, out_b, "session_started")
        record["both_sessions_started"] = started_a and started_b
        if not (started_a and started_b):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "one or both sessions failed to start"
            return record

        if not _await(ctx, out_a, "barrier_waiting", "a_resume"):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "actor A did not reach its barrier"
            return record

        # A is parked but ALIVE while B acts -- that is the coexistence claim.
        record["a_alive_while_b_acts"] = process_a.poll() is None
        _release(ctx, "b_start")
        if not _await(ctx, out_b, "session_finished"):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "actor B did not finish"
            return record
        record["a_still_alive_after_b_finished"] = process_a.poll() is None

        _release(ctx, "a_resume")
        finished_a = _await(ctx, out_a, "session_finished")
        record["a_finished"] = finished_a
    finally:
        for process in (process_a, process_b):
            if process.poll() is None:
                process.terminate()

    events_a = _events(ctx, out_a)
    events_b = _events(ctx, out_b)
    record["events_a"] = [e for e in events_a if e.get("event") != "step" or e.get("rows")]
    record["events_b"] = [e for e in events_b if e.get("event") != "step" or e.get("rows")]

    # Provenance: every observation carries the actor and its release.
    record["actor_provenance_recorded"] = all(
        e.get("actor") and e.get("actor_release")
        for e in events_a + events_b if e.get("event") == "step"
    )

    from ..services.attest import compare_rows

    def rows_of(events, step_id):
        for item in events:
            if item.get("event") == "step" and item.get("id") == step_id:
                return item.get("rows")
        return None

    expected_initial = [{"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in PRODUCER_ROWS]
    expected_final = expected_initial + [
        {"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in TARGET_ROWS
    ]

    b_sees_a = compare_rows(expected_initial, rows_of(events_b, "b1") or [])
    b_after_write = compare_rows(expected_final, rows_of(events_b, "b3") or [])
    a_after_refresh = compare_rows(expected_final, rows_of(events_a, "a7") or [])
    record["b_sees_a_rows"] = b_sees_a
    record["b_after_own_write"] = b_after_write
    record["a_sees_b_rows_after_refresh"] = a_after_refresh

    passed = (
        record.get("both_sessions_started")
        and record.get("a_alive_while_b_acts")
        and record.get("a_still_alive_after_b_finished")
        and record.get("a_finished")
        and record.get("actor_provenance_recorded")
        and b_sees_a["match"] and b_after_write["match"] and a_after_refresh["match"]
    )
    record["verdict"] = "PASS_SUPPORTED" if passed else "FAIL_CORRECTNESS"
    return record


def run(
    ctx: StackContext, *, c_old: str, c_new: str, jars_dir: Path, table_format: int = 2,
    skip_coexistence: bool = False,
) -> dict:
    """Gate 6: both directions sequentially, plus genuine coexistence."""
    lanes = [
        run_producer_target(
            ctx, producer=c_old, target=c_new, jars_dir=jars_dir, table_format=table_format
        ),
        run_producer_target(
            ctx, producer=c_new, target=c_old, jars_dir=jars_dir, table_format=table_format
        ),
    ]
    if not skip_coexistence:
        lanes.append(
            run_coexistence(
                ctx, actor_a=c_old, actor_b=c_new, jars_dir=jars_dir,
                table_format=table_format,
            )
        )

    directions = {r.get("direction") for r in lanes if r.get("direction")}
    return {
        "gate": "6-spark-cross-version-interactions",
        "reporting": "cross-version interaction lane; separate from the upgrade lanes",
        "second_engine_introduced": False,
        "both_directions_executed": directions == {"old_to_new", "new_to_old"},
        "coexistence_executed": any(r["lane"] == "coexistence" for r in lanes),
        "total_transitions": sum(r.get("transitions", 0) for r in lanes),
        "lanes": lanes,
        "passed": bool(lanes)
        and all(str(r.get("verdict", "")).startswith("PASS") for r in lanes),
    }
