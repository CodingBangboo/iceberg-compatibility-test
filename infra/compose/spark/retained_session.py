"""A Spark session that stays alive across a catalog server replacement.

Gate 4 distinguishes two lanes:

  * **retained session** -- the same client process and the same SparkSession survive
    the server being replaced, so client-side catalog caches and any open state are
    still in play afterwards;
  * **fresh session** -- a new process connects to the upgraded server.

Driving this through `docker exec spark-sql` only ever produces the fresh lane, because
each exec starts and ends its own session. This script provides the retained lane: it
does its pre-upgrade work, blocks on a barrier file, and resumes in the *same* session
once the harness has replaced the server.

Steps and results are exchanged as files so the harness never has to parse an
interactive console. Every row is emitted with explicit nulls.

Barriers are NAMED, so two sessions can interleave: the harness releases one actor's
barrier at a time while both processes stay alive. That is what makes coexistence
genuine rather than two sequential runs wearing different hats.

Invoked as:
    spark-submit retained_session.py <plan.json> <out.jsonl> <barrier-dir>
"""

from __future__ import annotations

import json
import os
import sys
import time
import traceback

BARRIER_TIMEOUT_SECONDS = 900
POLL_SECONDS = 1.0


def emit(handle, record: dict) -> None:
    handle.write(json.dumps(record, default=str) + "\n")
    handle.flush()
    os.fsync(handle.fileno())


def rows_as_dicts(data_frame) -> list[dict]:
    """Collect rows with nulls preserved.

    asDict() keeps a None value as None, unlike to_json, which drops null fields
    unless explicitly told otherwise.
    """
    return [row.asDict(recursive=True) for row in data_frame.collect()]


def main() -> int:
    plan_path, out_path, barrier_dir = sys.argv[1], sys.argv[2], sys.argv[3]
    plan = json.load(open(plan_path))
    os.makedirs(barrier_dir, exist_ok=True)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("iceberg-compat-retained-session").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    with open(out_path, "w") as out:
        emit(out, {
            "event": "session_started",
            "application_id": spark.sparkContext.applicationId,
            "actor": plan.get("actor"),
            "actor_release": plan.get("actor_release"),
        })

        try:
            for phase in plan["phases"]:
                name = phase["name"]

                if phase.get("barrier"):
                    # Signal readiness, then block in the SAME session while the
                    # harness advances the other actor or replaces a component.
                    marker = os.path.join(barrier_dir, phase["barrier"])
                    emit(out, {
                        "event": "barrier_waiting",
                        "phase": name,
                        "barrier": phase["barrier"],
                        "actor": plan.get("actor"),
                    })
                    deadline = time.time() + BARRIER_TIMEOUT_SECONDS
                    while not os.path.exists(marker):
                        if time.time() > deadline:
                            emit(out, {"event": "barrier_timeout", "phase": name,
                                       "barrier": phase["barrier"]})
                            return 2
                        time.sleep(POLL_SECONDS)
                    emit(out, {"event": "barrier_released", "phase": name,
                               "barrier": phase["barrier"]})
                    continue

                for step in phase["steps"]:
                    sql = step["sql"]
                    record: dict = {
                        "event": "step", "phase": name, "id": step.get("id"),
                        "sql": sql,
                        # Actor provenance travels with every observation, so a row
                        # can always be attributed to the release that wrote it.
                        "actor": plan.get("actor"),
                        "actor_release": plan.get("actor_release"),
                    }
                    try:
                        frame = spark.sql(sql)
                        if step.get("collect"):
                            record["rows"] = rows_as_dicts(frame)
                        record["status"] = "ok"
                    except Exception as exc:  # noqa: BLE001 - classified by the harness
                        # A failure is data, not a crash: the harness decides whether an
                        # exception here is an expected rejection or a genuine failure.
                        record["status"] = "error"
                        record["error_class"] = type(exc).__name__
                        record["error"] = str(exc)[:2000]
                        record["traceback"] = traceback.format_exc()[-2000:]
                    emit(out, record)

            emit(out, {"event": "session_finished", "status": "ok"})
            return 0
        finally:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
