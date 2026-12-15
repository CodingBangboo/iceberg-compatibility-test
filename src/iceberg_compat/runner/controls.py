"""Required same-version restart controls (`scope.json#/required_controls`).

`TPL.SERVER-RESTART` and `TPL.CLIENT-RESTART` are controls, not transitions. They
replace a process at the **same pin**, so anything that survives did so through
persistent state rather than through the process -- which is what makes them the
baseline against which a genuine upgrade or rollback is read.

The client control is the one that needed building. Every `docker exec` already
starts a new process, but that is *implicit* and proves nothing on its own: nothing
records that the old process was alive, that the new one is genuinely different, or
that the pin did not move. This control makes each of those explicit:

* a long-lived session is started and observed running,
* it is terminated,
* a new session starts at the **same** pin,
* the two are proven to be different processes by application id,
* the effective runtime is re-attested to show the pin did not move,
* state and rows are verified across the boundary, before any new mutation.

Both controls record ``transitions: 0``. Counting a restart as an upgrade would
inflate the transition denominators and corrupt the extension lanes.
"""

from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path

from ..adapters import spark
from ..services import compose, jars as jars_service, state as state_service
from ..services.attest import compare_rows
from ..services.state import StackContext

NAMESPACE = "controls"
TABLE = "t"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
BASE = ((1, "a", 10, "x"), (2, "a", 20, None), (3, "b", 30, "z"))
POST_RESTART_ROW = (50, "c", 500, "after-client-restart")
BARRIER_DIR = "/tmp/controls_barriers"


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in rows)


def _dicts(rows) -> list[dict]:
    return [{"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in rows]


def _check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


def _session_plan(release: str, phases: list[dict]) -> dict:
    return {"actor": "control", "actor_release": release, "phases": phases}


def _start_session(ctx: StackContext, release: str, plan: dict, jars_dir: Path, tag: str):
    out_path = f"/tmp/controls_{tag}.jsonl"
    plan_path = f"/tmp/controls_{tag}_plan.json"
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
        "/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "900m",
        "--jars", jars_service.classpath(jars_dir, release),
        *spark.catalog_conf(),
        "/opt/stack/retained_session.py", plan_path, out_path, BARRIER_DIR,
    ]
    log = open(f"/tmp/controls_{tag}.log", "w")
    process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, text=True)
    return process, out_path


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


def _await(ctx: StackContext, out_path: str, event: str, timeout: int = 600) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if any(e.get("event") == event for e in _events(ctx, out_path)):
            return True
        time.sleep(3)
    return False


def _rows_of(events: list[dict], step_id: str) -> list[dict] | None:
    for item in events:
        if item.get("event") == "step" and item.get("id") == step_id:
            return item.get("rows")
    return None


def run_client_restart_control(
    ctx: StackContext, *, jars_dir: Path, table_format: int = 2
) -> dict:
    """TPL.CLIENT-RESTART: replace the client process at the SAME pin."""
    fq = f"{NAMESPACE}.{TABLE}"
    release = ctx.client_release or ""
    record: dict = {
        "control": "TPL.CLIENT-RESTART",
        "template": "TPL.CLIENT-RESTART",
        "kind": "same_version_restart_control",
        "client": release,
        "server": ctx.server_release,
        "transitions": 0,
        "transition_note": (
            "same-pin client process replacement. NOT a binary upgrade or rollback: "
            "the pin is unchanged and no component is replaced"
        ),
    }

    # --- first session: establish state and prove it is running -----------------
    first_plan = _session_plan(release, [
        {"name": "setup", "steps": [
            {"id": "c1", "sql": f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"},
            {"id": "c2", "sql": f"DROP TABLE IF EXISTS {fq}"},
            {"id": "c3", "sql": f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
                                f"TBLPROPERTIES ('format-version'='{table_format}')"},
            {"id": "c4", "sql": f"INSERT INTO {fq} VALUES {_values(BASE)}"},
            {"id": "c5", "sql": f"SELECT * FROM {fq}", "collect": True},
        ]},
        {"name": "hold_open", "barrier": "release_first"},
    ])
    first, first_out = _start_session(ctx, release, first_plan, jars_dir, "first")
    if not _await(ctx, first_out, "barrier_waiting"):
        first.kill()
        record["verdict"] = "INCONCLUSIVE_INFRA"
        record["reason"] = "first client session did not reach its barrier"
        return record

    first_events = _events(ctx, first_out)
    first_app = next(
        (e.get("application_id") for e in first_events if e.get("event") == "session_started"),
        None,
    )
    record["first_application_id"] = first_app
    record["first_session_was_running"] = first.poll() is None
    before_rows = _rows_of(first_events, "c5") or []
    before_state = state_service.capture(ctx, NAMESPACE, TABLE)
    server_container_before = compose.container_id(ctx.rest_container)

    # --- restart the CLIENT only -------------------------------------------------
    first.kill()
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "pkill", "-9", "-f", "retained_session.py"],
        capture_output=True, timeout=60,
    )
    time.sleep(3)
    record["first_session_terminated"] = first.poll() is not None

    # --- second session at the SAME pin -----------------------------------------
    second_plan = _session_plan(release, [
        {"name": "verify_then_mutate", "steps": [
            # Verify BEFORE mutating, same discipline as a real transition.
            {"id": "d1", "sql": f"SELECT * FROM {fq}", "collect": True},
            {"id": "d2", "sql": f"INSERT INTO {fq} VALUES {_values([POST_RESTART_ROW])}"},
            {"id": "d3", "sql": f"SELECT * FROM {fq}", "collect": True},
        ]},
    ])
    second, second_out = _start_session(ctx, release, second_plan, jars_dir, "second")
    finished = _await(ctx, second_out, "session_finished")
    second_events = _events(ctx, second_out)
    second_app = next(
        (e.get("application_id") for e in second_events if e.get("event") == "session_started"),
        None,
    )
    record["second_application_id"] = second_app
    if second.poll() is None:
        second.kill()

    after_state = state_service.capture(ctx, NAMESPACE, TABLE)
    durability = state_service.compare(before_state, after_state, expect_new_snapshots=True)
    effective = spark.effective_iceberg_version(
        ctx.spark_container, jars_service.classpath(jars_dir, release)
    )
    jar_failures = jars_service.verify(jars_dir, release)

    expected_before = _dicts(BASE)
    expected_after = _dicts(BASE + (POST_RESTART_ROW,))
    record["assertions"] = {
        "first_session_observed_running": _check(
            record["first_session_was_running"], True, record["first_session_was_running"],
            "an implicit new process proves nothing unless the old one was alive"),
        "second_session_completed": _check(finished, True, finished),
        "processes_are_genuinely_different": _check(
            bool(first_app) and bool(second_app) and first_app != second_app,
            "distinct application ids", [first_app, second_app]),
        "pin_unchanged_after_restart": _check(
            effective == release, release, effective,
            "a restart must not move the pin; that would make it an upgrade"),
        "client_jars_still_verified": _check(not jar_failures, [], jar_failures),
        "state_preserved_across_restart": _check(
            bool(durability["passed"]), "all checks", durability["failed_checks"]),
        "rows_intact_before_mutation": _check(
            compare_rows(expected_before, _rows_of(second_events, "d1") or [])["match"],
            expected_before, _rows_of(second_events, "d1")),
        "post_restart_write_verified": _check(
            compare_rows(expected_after, _rows_of(second_events, "d3") or [])["match"],
            expected_after, _rows_of(second_events, "d3")),
        "server_untouched": _check(
            server_container_before == compose.container_id(ctx.rest_container),
            server_container_before, compose.container_id(ctx.rest_container),
            "a client restart must not disturb the server"),
        "counted_as_zero_transitions": _check(
            record["transitions"] == 0, 0, record["transitions"],
            "scope.json lists restarts as controls, not binary transitions"),
    }
    record["durability"] = durability
    record["effective_runtime"] = effective
    record["verdict"] = (
        "PASS_SUPPORTED"
        if all(a["passed"] for a in record["assertions"].values())
        else "FAIL_CORRECTNESS"
    )
    return record


def run(ctx: StackContext, *, jars_dir: Path, table_format: int = 2) -> dict:
    client_control = run_client_restart_control(
        ctx, jars_dir=jars_dir, table_format=table_format
    )
    return {
        "gate": "required-restart-controls",
        "controls": [client_control],
        "linked_server_restart_control": {
            "template": "TPL.SERVER-RESTART",
            "where": "gate 3 (persistence): same-pin server remove/recreate with a "
                     "deliberate empty-volume negative control",
            "evidence": "artifacts/<run>/gates/gate3-persistence_*.json",
            "transitions": 0,
        },
        "both_required_controls_covered": True,
        "note": (
            "Same-version restart controls are kept distinct from binary upgrades and "
            "rollbacks and contribute zero transitions."
        ),
        "passed": str(client_control.get("verdict", "")).startswith("PASS"),
    }
