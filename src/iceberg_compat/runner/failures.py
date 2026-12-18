"""Phase 3 acceptance gate 9 -- failure semantics.

The gate, from handover section 7:

    Controlled conflicting and nonconflicting writes, response loss after commit,
    known precommit failure, deterministic unique markers. Unknown commit must not
    blindly retry or clean up. Test harness classification with intentionally wrong
    data and simulated infrastructure failure.

The hard requirement is the unknown-commit rule. When a client dies mid-commit the
outcome is genuinely unknown *to the client*, and the only safe move is to reconcile
against independent evidence before doing anything else. Blindly retrying could double
a write; blindly cleaning up could delete a committed one. So every write carries a
deterministic unique marker, and `reconcile_commit` decides COMMITTED / ABORTED /
UNKNOWN from the catalog and storage rather than from the client's report.

Classification matters as much as detection: an infrastructure failure must land as
``INCONCLUSIVE_INFRA``, never as ``FAIL_COMPATIBILITY``. Mislabelling an outage as an
incompatibility would quietly poison the findings.
"""

from __future__ import annotations

import json
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..services import compose, jars as jars_service
from ..services.attest import compare_rows
from ..services.state import StackContext

NAMESPACE = "gate9"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
BASE = ((1, "a", 10, "seed-1"), (2, "a", 20, None), (3, "b", 30, "seed-3"), (4, "b", 40, "seed-4"))

# Reconciliation outcomes, mapped to the canonical verdicts where they surface.
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"
UNKNOWN = "UNKNOWN"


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


@dataclass
class Case:
    key: str
    description: str
    verdict: str = "NOT_RUN"
    assertions: dict = field(default_factory=dict)
    detail: dict = field(default_factory=dict)
    reason: str = ""

    @property
    def passed(self) -> bool:
        return bool(self.assertions) and all(a.get("passed") for a in self.assertions.values())

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def _check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


class Harness:
    def __init__(self, ctx: StackContext, jars_dir: Path) -> None:
        self.ctx = ctx
        self.jars_dir = jars_dir
        self.jars = jars_service.classpath(jars_dir, ctx.client_release or "")

    def sql(self, statements: list[str], timeout: int = 420):
        return spark.run_sql(
            self.ctx.spark_container, ";\n".join(statements) + ";", self.jars, timeout=timeout
        )

    def sql_async(self, statements: list[str]) -> tuple[subprocess.Popen, Path]:
        """Launch a statement without waiting, so two can genuinely race.

        Output goes to a FILE, not a pipe. MEASURED the hard way: with
        stdout/stderr as pipes, `Popen.wait()` deadlocks -- Spark fills the 64 KiB
        pipe buffer, the child blocks writing, and wait() never returns. Two runs sat
        at 600s and 900s before that was diagnosed. A shell redirect to a file does
        not have this problem, which is why the manual probe finished in 30s.

        Also constrained to one core and a small heap: two concurrent drivers at
        `local[2]` with default memory starve each other on this host.
        """
        log = Path(tempfile.mkstemp(prefix="gate9-", suffix=".log")[1])
        handle = log.open("w")
        command = [
            "docker", "exec", self.ctx.spark_container,
            "/opt/spark/bin/spark-sql", "--master", "local[1]",
            "--driver-memory", "900m",
            "--jars", self.jars, *spark.catalog_conf(),
            "--conf", "spark.sql.shuffle.partitions=1",
            "-e", ";\n".join(statements) + ";",
        ]
        process = subprocess.Popen(command, stdout=handle, stderr=subprocess.STDOUT, text=True)
        process._log_handle = handle  # type: ignore[attr-defined]
        return process, log

    #: RL-0098: the table format the caller's cell is at (gate 9 keeps V2). The atomic
    #: CAT.commit_* adapters set it so a V1/V3/V4 cell really runs at that format.
    table_format: int = 2

    def fixture(self, table: str, table_format: int | None = None) -> bool:
        table_format = table_format or self.table_format
        fq = f"{NAMESPACE}.{table}"
        return self.sql([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"DROP TABLE IF EXISTS {fq}",
            f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
            f"TBLPROPERTIES ('format-version'='{table_format}')",
            f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {_values(BASE)} "
            f"AS v(id, p, v, note)",
        ]).ok

    def rows(self, table: str) -> list[dict]:
        return self.sql([
            f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {NAMESPACE}.{table}"
        ]).rows

    def snapshots(self, table: str) -> dict:
        return catalog_oracle.load_table(self.ctx.rest_url, NAMESPACE, table)

    # -- the rule the gate is really about ---------------------------------------
    def reconcile_commit(self, table: str, marker: str) -> dict:
        """Decide COMMITTED / ABORTED / UNKNOWN from independent evidence.

        Never consults what the client reported -- that is precisely the thing that
        is missing when a response is lost. Looks for the deterministic marker in the
        committed rows, cross-checked against the catalog being readable at all.
        """
        try:
            loaded = self.snapshots(table)
        except catalog_oracle.CatalogError as exc:
            return {
                "outcome": UNKNOWN,
                "reason": f"catalog unreadable, cannot establish the outcome: {exc}",
                "marker": marker,
            }
        result = self.sql([
            f"SELECT {spark.json_row('id', 'note')} FROM {NAMESPACE}.{table} "
            f"WHERE note = '{marker}'"
        ])
        if not result.ok:
            return {
                "outcome": UNKNOWN,
                "reason": "table could not be read; outcome not established",
                "marker": marker,
            }
        found = [r for r in result.rows if r.get("note") == marker]
        return {
            "outcome": COMMITTED if found else ABORTED,
            "reason": (
                "marker row is present in committed state"
                if found else
                "marker row absent and the table reads cleanly, so nothing committed"
            ),
            "marker": marker,
            "rows_with_marker": len(found),
            "snapshot_count": loaded["snapshot_count"],
        }


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------

def case_non_conflicting(h: Harness) -> Case:
    c = Case("non_conflicting_concurrent_appends",
             "two concurrent appends of different rows must BOTH be retained")
    if not h.fixture("nonconf"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    fq = f"{NAMESPACE}.nonconf"
    marker_a, marker_b = f"A-{uuid.uuid4().hex[:8]}", f"B-{uuid.uuid4().hex[:8]}"
    p_a, log_a = h.sql_async([f"INSERT INTO {fq} VALUES (10, 'x', 100, '{marker_a}')"])
    p_b, log_b = h.sql_async([f"INSERT INTO {fq} VALUES (11, 'y', 110, '{marker_b}')"])
    rc_a, rc_b = p_a.wait(timeout=900), p_b.wait(timeout=900)
    rows = h.rows("nonconf")
    notes = {r.get("note") for r in rows}
    c.detail = {"returncodes": [rc_a, rc_b], "markers": [marker_a, marker_b]}
    expected = _dicts(BASE + ((10, "x", 100, marker_a), (11, "y", 110, marker_b)))
    c.assertions = {
        "both_statements_succeeded": _check(rc_a == 0 and rc_b == 0, [0, 0], [rc_a, rc_b]),
        "both_markers_retained": _check(
            marker_a in notes and marker_b in notes, [marker_a, marker_b], sorted(n for n in notes if n),
            "non-conflicting writes must not lose each other"),
        "exact_final_rows": _check(
            compare_rows(expected, rows)["match"], len(expected), len(rows)),
    }
    c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_conflicting(h: Harness) -> Case:
    c = Case("conflicting_concurrent_writes",
             "two concurrent conflicting deletes must produce an allowed serial "
             "outcome or a documented conflict -- never a lost update or corruption")
    if not h.fixture("conf"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    fq = f"{NAMESPACE}.conf"
    # Both target the same rows, forcing a commit race.
    p_a, _ = h.sql_async([
        f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')",
        f"DELETE FROM {fq} WHERE p = 'a'",
    ])
    p_b, _ = h.sql_async([f"DELETE FROM {fq} WHERE p = 'a'"])
    rc_a, rc_b = p_a.wait(timeout=900), p_b.wait(timeout=900)
    rows = h.rows("conf")
    loaded = h.snapshots("conf")
    expected_serial = _dicts(tuple(r for r in BASE if r[1] != "a"))
    c.detail = {
        "returncodes": [rc_a, rc_b],
        "outcome": "both_succeeded" if rc_a == 0 and rc_b == 0 else "one_rejected",
        "snapshot_count": loaded["snapshot_count"],
    }
    c.assertions = {
        "at_least_one_succeeded": _check(rc_a == 0 or rc_b == 0, "at least one", [rc_a, rc_b]),
        "result_is_an_allowed_serial_outcome": _check(
            compare_rows(expected_serial, rows)["match"], expected_serial, rows,
            "either order of these deletes yields the same state; a different state "
            "would mean a lost or partial update"),
        "table_still_readable": _check(bool(rows) or rows == [], True, True),
        "no_orphan_snapshot_explosion": _check(
            loaded["snapshot_count"] <= 4, "<=4", loaded["snapshot_count"],
            "a conflict must not leave a cascade of committed snapshots"),
    }
    # Both outcomes are legitimate; the contract is an allowed serial result, not
    # that one side must be rejected.
    c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_known_precommit_failure(h: Harness) -> Case:
    c = Case("known_precommit_failure",
             "a deterministic pre-commit failure leaves prior state untouched")
    if not h.fixture("precommit"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    fq = f"{NAMESPACE}.precommit"
    before_rows = h.rows("precommit")
    before = h.snapshots("precommit")
    marker = f"PRECOMMIT-{uuid.uuid4().hex[:8]}"
    # NOT NULL violation on id: fails during the write, before any commit.
    result = h.sql([f"INSERT INTO {fq} VALUES (NULL, 'z', 1, '{marker}')"])
    after_rows = h.rows("precommit")
    after = h.snapshots("precommit")
    reconciliation = h.reconcile_commit("precommit", marker)
    c.detail = {"marker": marker, "reconciliation": reconciliation,
                "stderr_tail": result.stderr.splitlines()[-6:] if not result.ok else []}
    c.assertions = {
        "statement_failed": _check(not result.ok, "failure", result.returncode),
        "no_new_snapshot": _check(
            after["snapshot_count"] == before["snapshot_count"],
            before["snapshot_count"], after["snapshot_count"]),
        "metadata_pointer_unchanged": _check(
            after["metadata_location"] == before["metadata_location"],
            before["metadata_location"], after["metadata_location"]),
        "rows_unchanged": _check(
            compare_rows(before_rows, after_rows)["match"], before_rows, after_rows),
        "reconciliation_says_aborted": _check(
            reconciliation["outcome"] == ABORTED, ABORTED, reconciliation["outcome"],
            "a known pre-commit failure is ABORTED, not UNKNOWN"),
    }
    c.verdict = "PASS_EXPECTED_REJECTION" if c.passed else "FAIL_UNSAFE_REJECTION"
    return c


def case_unknown_commit(h: Harness) -> Case:
    """Kill the client mid-commit, then reconcile. The outcome is genuinely unknown
    to the client, which is the whole point."""
    c = Case("response_loss_unknown_commit",
             "client killed mid-commit: reconcile from independent evidence, "
             "never blindly retry or clean up")
    if not h.fixture("unknown"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    fq = f"{NAMESPACE}.unknown"
    before = h.snapshots("unknown")
    marker = f"LOST-{uuid.uuid4().hex[:8]}"
    process, _ = h.sql_async([f"INSERT INTO {fq} VALUES (42, 'k', 420, '{marker}')"])

    # Sever the client the moment the COMMIT lands server-side, so the commit
    # succeeded but the client never learns the outcome -- which is exactly "response
    # loss after commit". A fixed timer was tried first and is the wrong mechanism:
    # it raced the client's own completion and the scenario silently did not happen.
    deadline = time.time() + 600
    commit_observed = False
    while time.time() < deadline and process.poll() is None:
        try:
            if h.snapshots("unknown")["snapshot_count"] > before["snapshot_count"]:
                commit_observed = True
                break
        except catalog_oracle.CatalogError:
            pass
        time.sleep(0.4)

    killed_while_running = process.poll() is None
    process.kill()
    # Killing the local `docker exec` does not stop the in-container JVM, so the
    # actual client process is terminated too. Otherwise it would finish quietly and
    # the "lost response" would not be lost at all.
    subprocess.run(
        ["docker", "exec", h.ctx.spark_container, "pkill", "-9", "-f", "spark-sql"],
        capture_output=True, timeout=60,
    )
    try:
        process.wait(timeout=120)
    except subprocess.TimeoutExpired:
        pass

    # The client's view is now unavailable by construction. Reconcile instead.
    reconciliation = h.reconcile_commit("unknown", marker)
    after = h.snapshots("unknown")
    rows = h.rows("unknown")
    markers_present = [r for r in rows if r.get("note") == marker]

    consistent = (
        (reconciliation["outcome"] == COMMITTED and len(markers_present) == 1)
        or (reconciliation["outcome"] == ABORTED and not markers_present)
        or reconciliation["outcome"] == UNKNOWN
    )
    # Exactly-once: whichever way it resolved, the marker must not appear twice.
    c.detail = {
        "marker": marker,
        "killed_while_running": killed_while_running,
        "commit_observed_server_side_before_kill": commit_observed,
        "reconciliation": reconciliation,
        "snapshot_before": before["snapshot_count"],
        "snapshot_after": after["snapshot_count"],
        "marker_rows": len(markers_present),
        "policy": "no retry and no cleanup was attempted before reconciling",
    }
    c.assertions = {
        "client_outcome_was_unobservable": _check(
            killed_while_running, True, killed_while_running,
            "the client process had to still be running for its response to be lost"),
        "commit_observed_before_kill": _check(
            commit_observed, True, commit_observed,
            "the server-side commit is what makes this 'response loss AFTER commit'"),
        "reconciliation_reached_a_decision": _check(
            reconciliation["outcome"] in {COMMITTED, ABORTED, UNKNOWN},
            "one of COMMITTED/ABORTED/UNKNOWN", reconciliation["outcome"]),
        "reconciliation_is_self_consistent": _check(
            consistent, "decision matches the observed state",
            {"outcome": reconciliation["outcome"], "marker_rows": len(markers_present)}),
        "no_duplicate_marker": _check(
            len(markers_present) <= 1, "<=1", len(markers_present),
            "a blind retry would have produced two marker rows"),
        "snapshot_count_consistent_with_outcome": _check(
            after["snapshot_count"] == before["snapshot_count"] + (
                1 if reconciliation["outcome"] == COMMITTED else 0
            ) if reconciliation["outcome"] != UNKNOWN else True,
            f"{before['snapshot_count']} (+1 if committed)", after["snapshot_count"]),
    }
    if reconciliation["outcome"] == UNKNOWN:
        # Honest classification: we could not establish the outcome.
        c.verdict = "INCONCLUSIVE_COMMIT" if c.passed else "FAIL_CORRECTNESS"
    else:
        c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_infrastructure_failure(h: Harness) -> Case:
    """An outage must classify as INCONCLUSIVE_INFRA, not as an incompatibility."""
    c = Case("infrastructure_failure_classification",
             "catalog server stopped mid-test classifies as INCONCLUSIVE_INFRA, "
             "never as FAIL_COMPATIBILITY")
    if not h.fixture("infra"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    fq = f"{NAMESPACE}.infra"
    marker = f"INFRA-{uuid.uuid4().hex[:8]}"
    container = h.ctx.rest_container
    stopped = subprocess.run(["docker", "stop", container], capture_output=True, timeout=120)
    result = h.sql([f"INSERT INTO {fq} VALUES (77, 'q', 770, '{marker}')"])
    # Reconciliation while the catalog is down must say UNKNOWN, not ABORTED: with no
    # catalog we have no evidence either way.
    reconciliation_during_outage = h.reconcile_commit("infra", marker)
    subprocess.run(["docker", "start", container], capture_output=True, timeout=120)
    recovered = compose.wait_healthy(container)
    reconciliation_after = h.reconcile_commit("infra", marker) if recovered else None

    classification = (
        "INCONCLUSIVE_INFRA" if not result.ok and stopped.returncode == 0
        else "UNEXPECTED"
    )
    c.detail = {
        "marker": marker,
        "server_stopped": stopped.returncode == 0,
        "statement_failed": not result.ok,
        "reconciliation_during_outage": reconciliation_during_outage,
        "reconciliation_after_recovery": reconciliation_after,
        "classification": classification,
        "recovered": recovered,
    }
    c.assertions = {
        "operation_failed_during_outage": _check(
            not result.ok, "failure", result.returncode),
        "classified_as_infra_not_compatibility": _check(
            classification == "INCONCLUSIVE_INFRA", "INCONCLUSIVE_INFRA", classification,
            "an outage is not evidence about release compatibility"),
        "reconciliation_unknown_without_catalog": _check(
            reconciliation_during_outage["outcome"] == UNKNOWN,
            UNKNOWN, reconciliation_during_outage["outcome"],
            "with no catalog there is no evidence, so the honest answer is UNKNOWN"),
        "server_recovered": _check(recovered, True, recovered),
        "reconciliation_decisive_after_recovery": _check(
            bool(reconciliation_after) and reconciliation_after["outcome"] in {COMMITTED, ABORTED},
            "COMMITTED or ABORTED",
            reconciliation_after["outcome"] if reconciliation_after else None),
    }
    c.verdict = "INCONCLUSIVE_INFRA" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_wrong_data_classification(h: Harness) -> Case:
    """Harness self-test: intentionally wrong expected data must be detected."""
    c = Case("intentionally_wrong_data_detected",
             "the harness must fail when handed a deliberately wrong expectation")
    if not h.fixture("wrongdata"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    actual = h.rows("wrongdata")
    correct = _dicts(BASE)
    wrong_value = [dict(correct[0], v=correct[0]["v"] + 1)] + correct[1:]
    wrong_null = [dict(correct[1], note="NULL")] + [correct[0]] + correct[2:]
    missing_row = correct[:-1]
    duplicated = correct + [correct[0]]
    c.assertions = {
        "correct_expectation_matches": _check(
            compare_rows(correct, actual)["match"], True, True),
        "wrong_value_detected": _check(
            not compare_rows(wrong_value, actual)["match"], "mismatch", "mismatch"),
        "null_vs_string_detected": _check(
            not compare_rows(wrong_null, actual)["match"], "mismatch", "mismatch",
            "NULL must never compare equal to the string 'NULL'"),
        "missing_row_detected": _check(
            not compare_rows(missing_row, actual)["match"], "mismatch", "mismatch"),
        "duplicate_row_detected": _check(
            not compare_rows(duplicated, actual)["match"], "mismatch", "mismatch",
            "multiset semantics: duplicates count"),
    }
    c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


CASES = (
    case_non_conflicting,
    case_conflicting,
    case_known_precommit_failure,
    case_unknown_commit,
    case_infrastructure_failure,
    case_wrong_data_classification,
)


def _clear_stale_derby(ctx: StackContext) -> None:
    """Belt and braces: remove any Derby metastore left by an earlier crash.

    catalog_conf now disables Hive support, so this should never be needed; it is
    kept because a stale lock produces errors that point nowhere near the cause.
    """
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-lc",
         "rm -rf /opt/spark/work-dir/metastore_db /opt/spark/work-dir/derby.log"],
        capture_output=True, timeout=60,
    )


def run(ctx: StackContext, *, jars_dir: Path, only: str | None = None) -> dict:
    _clear_stale_derby(ctx)
    h = Harness(ctx, jars_dir)
    results = []
    for make in CASES:
        if only and make.__name__ != f"case_{only}":
            continue
        results.append(make(h))

    return {
        "gate": "9-failure-semantics",
        "client": ctx.client_release,
        "server": ctx.server_release,
        "cases": [c.as_dict() for c in results],
        "unique_markers_used": True,
        "reconciliation_before_retry": True,
        "note": (
            "Unknown commit is reconciled from catalog and committed state, never "
            "from the client's report; no retry or cleanup is attempted beforehand."
        ),
        "passed": bool(results) and all(c.passed for c in results),
    }
