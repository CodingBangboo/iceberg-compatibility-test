"""Phase 3 acceptance gate 3 -- persistence.

The gate, verbatim from handover section 7:

    Populate namespace properties, table and two snapshots. Remove/recreate
    same-version server. Database and warehouse identity preserved, namespace
    properties/UUID/snapshot history correct before post-restart write.
    Deliberately replace DB with empty volume in a harness test: check must fail.
    A catalog that cannot preserve state is not eligible for upgrade results.

The negative control is the load-bearing part. A persistence check that cannot fail
proves nothing, so the gate only passes when the positive case passes *and* the
empty-volume case is correctly detected as a failure.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..adapters import spark
from ..services import compose, jars as jars_service, state as state_service
from ..services.state import StackContext

NAMESPACE = "gate3"
TABLE = "t"
#: Gate 3 requires namespace properties to exist and to survive a server replacement.
#:
#: ASSUMED (A2): fixtures.json's "namespace" recipe says owner=test, but Spark rejects
#: that outright -- UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY, "owner is a reserved
#: namespace property, it will be set to the current user". The recipe is not
#: executable as written through Spark SQL. We therefore use non-reserved keys, which
#: exercise exactly the same durability property. Recorded in DECISIONS_NEEDED.md; the
#: fixture recipe itself needs a correction in the research package.
NAMESPACE_PROPERTIES = {"purpose": "gate3-persistence", "retention-note": "do-not-expire"}
#: fixtures.json "base", written as two separate commits so there are two snapshots.
COMMIT_BATCHES = (
    ((1, "a", 10, "x"), (2, "a", 20, None)),
    ((3, "b", 30, "z"), (4, "b", 40, "w")),
)
#: handover gate 4 language -- "append one uniquely marked row".
POST_RESTART_ROW = (5, "b", 50, "post-restart-marker")
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"


@dataclass
class GateResult:
    name: str
    passed: bool
    detail: dict


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _rows(batches) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in batches)


def seed_sql(table_format: int) -> str:
    fq = f"{NAMESPACE}.{TABLE}"
    properties = ", ".join(f"'{k}'='{v}'" for k, v in NAMESPACE_PROPERTIES.items())
    statements = [
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"ALTER NAMESPACE {NAMESPACE} SET PROPERTIES ({properties})",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{table_format}')",
    ]
    for batch in COMMIT_BATCHES:
        statements.append(f"INSERT INTO {fq} VALUES {_rows(batch)}")
    return ";\n".join(statements) + ";"


def read_rows_sql() -> str:
    return (
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {NAMESPACE}.{TABLE};"
    )


def expected_rows(include_post_restart: bool = False) -> list[dict]:
    rows = [
        {"id": i, "p": p, "v": v, "note": note}
        for batch in COMMIT_BATCHES
        for (i, p, v, note) in batch
    ]
    if include_post_restart:
        i, p, v, note = POST_RESTART_ROW
        rows.append({"id": i, "p": p, "v": v, "note": note})
    return rows


def run(
    ctx: StackContext,
    *,
    jars_dir,
    table_format: int = 2,
    run_negative_control: bool = True,
) -> dict:
    """Run gate 3 end to end against an already-running stack."""
    from ..services.attest import compare_rows

    jars = jars_service.classpath(jars_dir, ctx.client_release or "")
    gates: list[GateResult] = []
    evidence: dict[str, object] = {
        "gate": "3-persistence",
        "client_release": ctx.client_release,
        "server_release": ctx.server_release,
        "table_format": table_format,
        "namespace_properties_requested": NAMESPACE_PROPERTIES,
    }

    # --- 1. seed ----------------------------------------------------------------
    seed = spark.run_sql(ctx.spark_container, seed_sql(table_format), jars)
    gates.append(GateResult("seed", seed.ok, {"exit": seed.returncode,
                                              "stderr_tail": seed.stderr.splitlines()[-8:]}))
    if not seed.ok:
        evidence["gates"] = [g.__dict__ for g in gates]
        evidence["passed"] = False
        evidence["reason"] = "fixture seeding failed; gate not evaluated"
        return evidence

    before = state_service.capture(ctx, NAMESPACE, TABLE)
    evidence["before"] = before.as_dict()

    # Two snapshots are a precondition of the gate, not an incidental detail.
    snapshot_count = before.table.get("snapshot_count")
    gates.append(
        GateResult(
            "precondition_two_snapshots",
            snapshot_count == 2,
            {"expected": 2, "actual": snapshot_count},
        )
    )
    properties = (before.catalog.get("namespace") or {}).get("properties") or {}
    gates.append(
        GateResult(
            "precondition_namespace_properties",
            all(properties.get(k) == v for k, v in NAMESPACE_PROPERTIES.items()),
            {"expected": NAMESPACE_PROPERTIES, "actual": properties},
        )
    )

    # --- 2. remove/recreate the server at the SAME pin --------------------------
    container_before = compose.container_id(ctx.rest_container)
    compose.recreate(ctx.project, "rest")
    healthy = compose.wait_healthy(ctx.rest_container)
    container_after = compose.container_id(ctx.rest_container)
    gates.append(
        GateResult(
            "server_container_actually_replaced",
            bool(container_before and container_after and container_before != container_after),
            {"before": (container_before or "")[:12], "after": (container_after or "")[:12]},
        )
    )
    gates.append(GateResult("server_healthy_after_recreate", healthy, {"healthy": healthy}))

    # --- 3. verify BEFORE any new mutation --------------------------------------
    # The ordering matters: handover requires comparing before the first post-restart
    # write, because a write would create new state that could mask a loss.
    after_restart = state_service.capture(ctx, NAMESPACE, TABLE)
    evidence["after_restart"] = after_restart.as_dict()
    pre_mutation = state_service.compare(before, after_restart, expect_new_snapshots=False)
    evidence["pre_mutation_comparison"] = pre_mutation
    gates.append(
        GateResult("state_preserved_before_mutation", bool(pre_mutation["passed"]),
                   {"failed_checks": pre_mutation["failed_checks"]})
    )

    read_back = spark.run_sql(ctx.spark_container, read_rows_sql(), jars)
    rows_before_write = compare_rows(expected_rows(), read_back.rows)
    gates.append(
        GateResult("rows_intact_before_mutation", bool(rows_before_write["match"]),
                   rows_before_write)
    )

    # --- 4. post-restart write, then verify -------------------------------------
    fq = f"{NAMESPACE}.{TABLE}"
    write = spark.run_sql(
        ctx.spark_container,
        f"INSERT INTO {fq} VALUES {_rows([POST_RESTART_ROW])};\n" + read_rows_sql(),
        jars,
    )
    rows_after_write = compare_rows(expected_rows(include_post_restart=True), write.rows)
    gates.append(
        GateResult("post_restart_write_and_verify",
                   write.ok and bool(rows_after_write["match"]),
                   {"exit": write.returncode, "comparison": rows_after_write,
                    "stderr_tail": write.stderr.splitlines()[-8:] if not write.ok else []})
    )

    after_write = state_service.capture(ctx, NAMESPACE, TABLE)
    evidence["after_write"] = after_write.as_dict()
    post_write = state_service.compare(before, after_write, expect_new_snapshots=True)
    evidence["post_write_comparison"] = post_write
    gates.append(
        GateResult("history_preserved_after_write", bool(post_write["passed"]),
                   {"failed_checks": post_write["failed_checks"]})
    )
    gates.append(
        GateResult(
            "new_snapshot_appended",
            (after_write.table.get("snapshot_count") or 0)
            == (before.table.get("snapshot_count") or 0) + 1,
            {
                "before": before.table.get("snapshot_count"),
                "after": after_write.table.get("snapshot_count"),
            },
        )
    )

    evidence["gates"] = [g.__dict__ for g in gates]
    positive_passed = all(g.passed for g in gates)
    evidence["positive_case_passed"] = positive_passed

    # --- 5. negative control: the check must FAIL on an empty database ----------
    if run_negative_control:
        negative = run_negative_control_empty_db(ctx, before)
        evidence["negative_control"] = negative
        evidence["passed"] = positive_passed and bool(negative["correctly_detected"])
    else:
        evidence["negative_control"] = {"skipped": True}
        evidence["passed"] = False
        evidence["reason"] = (
            "negative control skipped; gate 3 cannot pass without it, because a "
            "persistence check that cannot fail proves nothing"
        )
    return evidence


def run_negative_control_empty_db(
    ctx: StackContext, before: state_service.StateObservation
) -> dict:
    """Replace the catalog DB with an empty volume. The check MUST fail.

    This is a harness self-test: it deliberately destroys this project's catalog
    database to prove the durability comparison detects the loss. It only ever
    touches volumes prefixed with this project's name.
    """
    detail: dict[str, object] = {
        "intent": "replace catalog DB with an empty volume; durability check must fail",
    }
    try:
        compose.down(ctx.project, volumes=False)
        compose.remove_volume(ctx.catalog_db_volume, project=ctx.project)
        detail["volume_removed"] = not compose.volume_exists(ctx.catalog_db_volume)
        compose.up(ctx.project)
        compose.wait_healthy(ctx.rest_container)

        after = state_service.capture(ctx, NAMESPACE, TABLE)
        comparison = state_service.compare(before, after, expect_new_snapshots=False)
        detail["comparison"] = comparison
        detail["observed_system_identifier"] = after.catalog_db.get("system_identifier")
        detail["expected_system_identifier"] = before.catalog_db.get("system_identifier")
        detail["capture_errors"] = after.errors
        # Correct behaviour is for the comparison to FAIL.
        detail["correctly_detected"] = not comparison["passed"]
        detail["explanation"] = (
            "durability comparison failed as required"
            if not comparison["passed"]
            else "DURABILITY CHECK DID NOT FAIL -- the harness cannot detect catalog loss"
        )
    except (compose.ComposeError, OSError) as exc:
        detail["correctly_detected"] = False
        detail["error"] = str(exc)
    return detail
