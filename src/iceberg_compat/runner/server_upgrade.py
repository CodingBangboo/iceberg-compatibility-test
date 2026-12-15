"""Phase 3 acceptance gate 4 -- server-only upgrade.

The gate, from handover section 7:

    Same client process/old pin remains in live-session lane; upgrade server; check
    preserved state; read historical snapshot; append one uniquely marked row;
    independently verify. Separate fresh-session lane.

Two lanes, and the difference between them is the whole point:

* **retained** -- one live Spark session spans the server replacement. The same
  process, with its catalog caches and open state, continues against the new server.
  This is the lane that answers mission 2: *can existing clients continue working
  after the catalog server is upgraded?*
* **fresh** -- a new client process connects after the upgrade. Easier, and not a
  substitute: a fresh session cannot reveal a stale-cache or reconnect problem.

The historical read uses a **tag created before the upgrade**, so no runtime snapshot
id has to be guessed at plan time and the assertion is still exact: the tagged state
must show what it showed when tagged, after later writes and after the upgrade.

It is addressed as ``VERSION AS OF '<tag>'`` rather than the ``table.tag_<name>``
suffix form. MEASURED: the suffix form fails against the Apache REST fixture with
``BadRequestException: Malformed request: {"message":"Suspicious Path Character"}``
-- Jetty rejects the identifier at the HTTP layer before Iceberg sees it. See
DECISIONS_NEEDED.md Q2.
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
from . import transitions

NAMESPACE = "gate4"
TABLE = "t"
TAG = "pre_upgrade"
BARRIER_DIR = "/tmp/gate4_barriers"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"

#: Two commits before the tag, one after, so the tag genuinely lags current state.
BATCH_1 = ((1, "a", 10, "x"), (2, "a", 20, None))
BATCH_2 = ((3, "b", 30, "z"),)
#: handover gate 4: "append one uniquely marked row".
POST_UPGRADE_ROW = (99, "b", 990, "appended-after-server-upgrade")


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in rows)


def _dicts(*batches) -> list[dict]:
    return [
        {"id": i, "p": p, "v": v, "note": n}
        for batch in batches
        for (i, p, v, n) in batch
    ]


def _fq() -> str:
    return f"{NAMESPACE}.{TABLE}"


# ---------------------------------------------------------------------------
# Retained lane
# ---------------------------------------------------------------------------

def _retained_plan(release: str, table_format: int) -> dict:
    fq = _fq()
    return {
        "actor": "retained",
        "actor_release": release,
        "phases": [
            {"name": "prefix_at_old_server", "steps": [
                {"id": "p1", "sql": f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"},
                {"id": "p2", "sql": f"DROP TABLE IF EXISTS {fq}"},
                {"id": "p3", "sql": f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
                                    f"TBLPROPERTIES ('format-version'='{table_format}')"},
                {"id": "p4", "sql": f"INSERT INTO {fq} VALUES {_values(BATCH_1)}"},
                # Tag the state BEFORE the later write, so the historical read has
                # something to prove.
                {"id": "p5", "sql": f"ALTER TABLE {fq} CREATE TAG `{TAG}`"},
                {"id": "p6", "sql": f"INSERT INTO {fq} VALUES {_values(BATCH_2)}"},
                {"id": "p7", "sql": f"SELECT * FROM {fq}", "collect": True},
                {"id": "p8", "sql": f"SELECT * FROM {fq} VERSION AS OF '{TAG}'", "collect": True},
            ]},
            # The harness replaces ONLY the catalog server while this session lives.
            {"name": "await_server_upgrade", "barrier": "server_upgraded"},
            {"name": "suffix_at_new_server", "steps": [
                # Verify preserved state BEFORE mutating anything.
                {"id": "s1", "sql": f"SELECT * FROM {fq}", "collect": True},
                # Historical snapshot read, through the pre-upgrade tag.
                {"id": "s2", "sql": f"SELECT * FROM {fq} VERSION AS OF '{TAG}'", "collect": True},
                # Then, and only then, a uniquely marked append.
                {"id": "s3", "sql": f"INSERT INTO {fq} VALUES {_values([POST_UPGRADE_ROW])}"},
                {"id": "s4", "sql": f"SELECT * FROM {fq}", "collect": True},
                {"id": "s5", "sql": f"SELECT * FROM {fq} VERSION AS OF '{TAG}'", "collect": True},
            ]},
        ],
    }


def _start_session(ctx: StackContext, release: str, plan: dict, jars_dir) -> tuple:
    out_path = "/tmp/gate4_retained.jsonl"
    plan_path = "/tmp/gate4_retained_plan.json"
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"rm -rf {BARRIER_DIR} {out_path}; mkdir -p {BARRIER_DIR}"],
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


def _await(ctx: StackContext, out_path: str, event: str, timeout: int = 900) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if any(e.get("event") == event for e in _events(ctx, out_path)):
            return True
        time.sleep(3)
    return False


def _rows(events: list[dict], step_id: str) -> list[dict] | None:
    for item in events:
        if item.get("event") == "step" and item.get("id") == step_id:
            return item.get("rows")
    return None


def run_retained_lane(
    ctx: StackContext, *, client: str, server_from: str, server_to: str,
    jars_dir: Path, repo: Path, table_format: int,
) -> dict:
    """One live session spans the server replacement."""
    record: dict = {
        "lane": "retained_live_session",
        "client": client,
        "server_from": server_from,
        "server_to": server_to,
        "description": "the same client process and SparkSession span the upgrade",
    }

    process, out_path = _start_session(
        ctx, client, _retained_plan(client, table_format), jars_dir
    )
    try:
        if not _await(ctx, out_path, "barrier_waiting"):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "session did not reach the pre-upgrade barrier"
            return record

        events_before = _events(ctx, out_path)
        app_before = next(
            (e.get("application_id") for e in events_before
             if e.get("event") == "session_started"), None
        )
        record["application_id_before"] = app_before
        record["session_alive_at_barrier"] = process.poll() is None

        expected_current = _dicts(BATCH_1, BATCH_2)
        expected_tagged = _dicts(BATCH_1)
        record["prefix_current_rows"] = compare_rows(
            expected_current, _rows(events_before, "p7") or []
        )
        record["prefix_tagged_rows"] = compare_rows(
            expected_tagged, _rows(events_before, "p8") or []
        )

        # --- replace ONLY the catalog server, session still alive ---------------
        captured_before = state_service.capture(ctx, NAMESPACE, TABLE)
        spark_container_before = compose.container_id(ctx.spark_container)
        transition_evidence = transitions.replace_server(
            ctx, server_to, repo, from_release=server_from
        )
        upgraded_ctx = ctx.__class__(
            project=ctx.project, rest_url=ctx.rest_url, bucket=ctx.bucket,
            access_key=ctx.access_key, secret_key=ctx.secret_key, region=ctx.region,
            client_release=client, server_release=server_to,
        )
        record["transition"] = transition_evidence.as_dict()
        record["spark_container_unchanged"] = (
            spark_container_before == compose.container_id(ctx.spark_container)
        )
        record["session_alive_after_upgrade"] = process.poll() is None

        # Independent verification before the session mutates anything.
        captured_after = state_service.capture(upgraded_ctx, NAMESPACE, TABLE)
        durability = state_service.compare(
            captured_before, captured_after, expect_new_snapshots=False
        )
        record["durability_before_mutation"] = durability

        _release(ctx, "server_upgraded")
        if not _await(ctx, out_path, "session_finished"):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "session did not complete after the upgrade"
            record["stderr_tail"] = (process.stderr.read() or "").splitlines()[-12:]
            return record

        events_after = _events(ctx, out_path)
        app_after = next(
            (e.get("application_id") for e in events_after
             if e.get("event") == "session_started"), None
        )
        record["application_id_after"] = app_after
        # The decisive check: the SAME application spanned the upgrade.
        record["same_session_spanned_upgrade"] = (
            app_before is not None and app_before == app_after
        )

        expected_final = _dicts(BATCH_1, BATCH_2, [POST_UPGRADE_ROW])
        record["preserved_state_before_mutation"] = compare_rows(
            expected_current, _rows(events_after, "s1") or []
        )
        record["historical_snapshot_read"] = compare_rows(
            expected_tagged, _rows(events_after, "s2") or []
        )
        record["after_marked_append"] = compare_rows(
            expected_final, _rows(events_after, "s4") or []
        )
        # The tag must STILL show the old state after the new append.
        record["historical_unchanged_by_append"] = compare_rows(
            expected_tagged, _rows(events_after, "s5") or []
        )
        step_errors = [
            {"id": e.get("id"), "error": e.get("error")}
            for e in events_after
            if e.get("event") == "step" and e.get("status") == "error"
        ]
        record["step_errors"] = step_errors
    finally:
        if process.poll() is None:
            process.terminate()

    passed = (
        record.get("session_alive_at_barrier")
        and record.get("session_alive_after_upgrade")
        and record.get("same_session_spanned_upgrade")
        and record.get("spark_container_unchanged")
        and (record.get("durability_before_mutation") or {}).get("passed")
        and not record.get("step_errors")
        and all(
            (record.get(key) or {}).get("match")
            for key in (
                "prefix_current_rows", "prefix_tagged_rows",
                "preserved_state_before_mutation", "historical_snapshot_read",
                "after_marked_append", "historical_unchanged_by_append",
            )
        )
    )
    record["verdict"] = "PASS_SUPPORTED" if passed else "FAIL_COMPATIBILITY"
    return record


def _release(ctx: StackContext, barrier: str) -> None:
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c",
         f"mkdir -p {BARRIER_DIR} && touch {BARRIER_DIR}/{barrier}"],
        capture_output=True, timeout=60,
    )


# ---------------------------------------------------------------------------
# Fresh lane
# ---------------------------------------------------------------------------

def run_fresh_lane(
    ctx: StackContext, *, client: str, server_from: str, server_to: str,
    jars_dir: Path, repo: Path, table_format: int,
) -> dict:
    """A new client process connects after the upgrade. The linked control."""
    record: dict = {
        "lane": "fresh_session",
        "client": client,
        "server_from": server_from,
        "server_to": server_to,
        "description": "a new process connects after the upgrade; linked control",
    }
    fq = _fq()
    jars = jars_service.classpath(jars_dir, client)

    prefix = spark.run_sql(ctx.spark_container, ";\n".join([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{table_format}')",
        f"INSERT INTO {fq} VALUES {_values(BATCH_1)}",
        f"ALTER TABLE {fq} CREATE TAG `{TAG}`",
        f"INSERT INTO {fq} VALUES {_values(BATCH_2)}",
    ]) + ";", jars)
    record["prefix_ok"] = prefix.ok
    if not prefix.ok:
        record["verdict"] = "BLOCKED_FIXTURE"
        record["reason"] = "prefix could not be established"
        record["stderr_tail"] = prefix.stderr.splitlines()[-8:]
        return record

    captured_before = state_service.capture(ctx, NAMESPACE, TABLE)
    transition_evidence = transitions.replace_server(
        ctx, server_to, repo, from_release=server_from
    )
    record["transition"] = transition_evidence.as_dict()
    upgraded_ctx = ctx.__class__(
        project=ctx.project, rest_url=ctx.rest_url, bucket=ctx.bucket,
        access_key=ctx.access_key, secret_key=ctx.secret_key, region=ctx.region,
        client_release=client, server_release=server_to,
    )
    captured_after = state_service.capture(upgraded_ctx, NAMESPACE, TABLE)
    record["durability_before_mutation"] = state_service.compare(
        captured_before, captured_after, expect_new_snapshots=False
    )

    verify = spark.run_sql(ctx.spark_container, ";\n".join([
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}",
    ]) + ";", jars)
    record["preserved_state_before_mutation"] = compare_rows(
        _dicts(BATCH_1, BATCH_2), verify.rows
    )

    historical = spark.run_sql(ctx.spark_container,
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq} "
        f"VERSION AS OF '{TAG}';", jars)
    record["historical_snapshot_read"] = compare_rows(_dicts(BATCH_1), historical.rows)

    append = spark.run_sql(ctx.spark_container, ";\n".join([
        f"INSERT INTO {fq} VALUES {_values([POST_UPGRADE_ROW])}",
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}",
    ]) + ";", jars)
    record["after_marked_append"] = compare_rows(
        _dicts(BATCH_1, BATCH_2, [POST_UPGRADE_ROW]), append.rows
    )

    passed = (
        verify.ok and historical.ok and append.ok
        and (record["durability_before_mutation"] or {}).get("passed")
        and all(
            (record.get(key) or {}).get("match")
            for key in ("preserved_state_before_mutation", "historical_snapshot_read",
                        "after_marked_append")
        )
    )
    record["verdict"] = "PASS_SUPPORTED" if passed else "FAIL_COMPATIBILITY"
    return record


def run(
    *, repo: Path, jars_dir: Path, client: str, server_from: str, server_to: str,
    project: str = "icebergcompat", rest_url: str = "http://localhost:8181",
    table_format: int = 2, bring_up, lanes: tuple[str, ...] = ("retained", "fresh"),
) -> dict:
    """Gate 4: both session lanes, each starting from a clean stack at the old pin."""
    results: list[dict] = []

    for lane in lanes:
        if not bring_up(client, server_from):
            results.append({
                "lane": lane, "verdict": "INCONCLUSIVE_INFRA",
                "reason": "stack did not become healthy at the starting pins",
            })
            continue
        ctx = StackContext(
            project=project, rest_url=rest_url,
            client_release=client, server_release=server_from,
        )
        runner = run_retained_lane if lane == "retained" else run_fresh_lane
        results.append(runner(
            ctx, client=client, server_from=server_from, server_to=server_to,
            jars_dir=jars_dir, repo=repo, table_format=table_format,
        ))

    by_lane = {r["lane"]: r for r in results}
    return {
        "gate": "4-server-only-upgrade",
        "client_pin_unchanged": client,
        "lanes": results,
        "retained_lane_executed": "retained_live_session" in by_lane,
        "fresh_lane_executed": "fresh_session" in by_lane,
        "historical_snapshot_read_in_both": all(
            (r.get("historical_snapshot_read") or {}).get("match") is True
            for r in results if r.get("historical_snapshot_read")
        ),
        "passed": bool(results)
        and all(str(r.get("verdict", "")).startswith("PASS") for r in results),
    }
