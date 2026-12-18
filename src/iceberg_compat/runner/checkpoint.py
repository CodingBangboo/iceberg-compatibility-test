"""Durable run manifest and per-case checkpoint store (Phase 4.5 P07, PERF-06).

Scheduling state, never a verdict: PENDING -> RUNNING -> TERMINAL, or RUNNING ->
RECOVERY_REQUIRED when an attempt was interrupted and could have changed state. A
verdict comes only from the existing runners' evidence; the store records which
attempt produced it, the evidence file and its digest.

Durability: SQLite with WAL and ``synchronous=FULL``; a claim and a terminal commit are
single transactions. A terminal commit is accepted only for the attempt that holds
the claim and only if its evidence file exists and parses; committing the same
(case, attempt) again is a no-op (idempotent), and a case is never TERMINAL twice.

Resume (whole-case granularity, guide section 5):

1. the run manifest's fingerprints must equal those of the current frozen inputs,
   otherwise the resume is refused (start a new run);
2. TERMINAL cases are skipped; their evidence digest is re-verified;
3. a RUNNING attempt left by a dead process is examined: complete evidence on disk
   (killed after writing it, before the commit) is committed; otherwise the case is
   RECOVERY_REQUIRED. It is never retried blindly;
4. `recover` (explicit) quarantines the interrupted attempt: the caller first makes
   sure no client process of it can still commit (kills and verifies), records what
   the attempt left (commit-state capture), and only then re-queues the case as a
   fresh whole-case attempt; the old attempt and its partial evidence stay.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

PENDING, RUNNING, TERMINAL, RECOVERY_REQUIRED = (
    "PENDING", "RUNNING", "TERMINAL", "RECOVERY_REQUIRED")
STATES = (PENDING, RUNNING, TERMINAL, RECOVERY_REQUIRED)

# attempt outcomes
ATTEMPT_RUNNING, ATTEMPT_COMMITTED, ATTEMPT_INTERRUPTED, ATTEMPT_QUARANTINED = (
    "running", "committed", "interrupted", "quarantined")

SCHEMA = """
CREATE TABLE IF NOT EXISTS run (
    key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS cases (
    case_id TEXT PRIMARY KEY, position INTEGER NOT NULL, suite TEXT NOT NULL,
    state TEXT NOT NULL, attempt_id TEXT, verdict TEXT, evidence TEXT,
    evidence_sha256 TEXT, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS attempts (
    attempt_id TEXT PRIMARY KEY, case_id TEXT NOT NULL, worker TEXT NOT NULL,
    pid INTEGER NOT NULL, host TEXT NOT NULL, started_at REAL NOT NULL,
    finished_at REAL, outcome TEXT NOT NULL, evidence TEXT, note TEXT);
"""


class ResumeRefused(RuntimeError):
    """The frozen inputs differ from the run manifest's fingerprints."""


class CommitRefused(RuntimeError):
    """A terminal commit that would be unsafe or ambiguous."""


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def evidence_complete(path: Path | None) -> dict | None:
    """The parsed evidence if the file exists, parses and carries a verdict."""
    if path is None or not Path(path).is_file():
        return None
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) and data.get("verdict") else None


def _alive(pid: int, host: str) -> bool:
    if host != socket.gethostname():
        return True  # cannot tell; treat as alive (never steal a live claim)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Store:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, isolation_level=None, timeout=60)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)

    @contextmanager
    def tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        else:
            self.db.execute("COMMIT")

    def close(self) -> None:
        self.db.close()

    # ------------------------------------------------------------------ manifest

    def manifest(self) -> dict | None:
        row = self.db.execute("SELECT value FROM run WHERE key='manifest'").fetchone()
        return json.loads(row[0]) if row else None

    def initialise(self, manifest: dict, cases: list[dict]) -> str:
        """Create the run (``new``) or validate a resume (``resumed``). One transaction,
        so several workers starting together cannot both create the run."""
        with self.tx():
            return self._initialise(manifest, cases)

    def _initialise(self, manifest: dict, cases: list[dict]) -> str:
        existing = self.manifest()
        if existing is not None:
            if existing["fingerprints"] != manifest["fingerprints"]:
                diff = {k: (existing["fingerprints"].get(k), v)
                        for k, v in manifest["fingerprints"].items()
                        if existing["fingerprints"].get(k) != v}
                raise ResumeRefused(f"frozen inputs changed since the run started: {diff}")
            ids = [r[0] for r in self.db.execute(
                "SELECT case_id FROM cases ORDER BY position")]
            if ids != [c["case_id"] for c in cases]:
                raise ResumeRefused("the case list or its order differs from the run's")
            return "resumed"
        now = time.time()
        self.db.execute("INSERT INTO run VALUES ('manifest', ?)",
                        (json.dumps(manifest, sort_keys=True),))
        self.db.executemany(
            "INSERT INTO cases (case_id, position, suite, state, updated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            [(c["case_id"], i, c["suite"], PENDING, now) for i, c in enumerate(cases)])
        return "new"

    # ------------------------------------------------------------------ claims

    def claim(self, case_id: str, worker: str) -> str | None:
        """Atomically move PENDING -> RUNNING with a new attempt id; None if the case is
        not PENDING (another worker has it, or it is terminal / needs recovery)."""
        attempt = f"ATT.{uuid.uuid4().hex[:16]}"
        now = time.time()
        with self.tx() as db:
            row = db.execute("SELECT state FROM cases WHERE case_id=?", (case_id,)).fetchone()
            if row is None or row[0] != PENDING:
                return None
            db.execute("UPDATE cases SET state=?, attempt_id=?, updated_at=? "
                       "WHERE case_id=?", (RUNNING, attempt, now, case_id))
            db.execute("INSERT INTO attempts (attempt_id, case_id, worker, pid, host, "
                       "started_at, outcome) VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (attempt, case_id, worker, os.getpid(), socket.gethostname(), now,
                        ATTEMPT_RUNNING))
        return attempt

    def set_evidence_path(self, attempt_id: str, path: Path) -> None:
        """Where this attempt's evidence will be written (before running it)."""
        with self.tx() as db:
            db.execute("UPDATE attempts SET evidence=? WHERE attempt_id=?",
                       (str(path), attempt_id))

    def commit_terminal(self, case_id: str, attempt_id: str, evidence: Path) -> bool:
        """RUNNING (this attempt) -> TERMINAL. Returns False if already committed by
        this same attempt (idempotent); raises if unsafe."""
        data = evidence_complete(evidence)
        if data is None:
            raise CommitRefused(f"{case_id}: evidence {evidence} is missing or incomplete")
        digest = file_sha256(evidence)
        now = time.time()
        with self.tx() as db:
            row = db.execute("SELECT state, attempt_id, evidence_sha256 FROM cases "
                             "WHERE case_id=?", (case_id,)).fetchone()
            if row is None:
                raise CommitRefused(f"{case_id} is not in this run")
            state, holder, sha = row
            if state == TERMINAL:
                if holder == attempt_id and sha == digest:
                    return False
                raise CommitRefused(f"{case_id} is already TERMINAL (attempt {holder})")
            if state != RUNNING or holder != attempt_id:
                raise CommitRefused(f"{case_id}: attempt {attempt_id} does not hold the "
                                    f"claim (state {state}, holder {holder})")
            db.execute("UPDATE cases SET state=?, verdict=?, evidence=?, evidence_sha256=?, "
                       "updated_at=? WHERE case_id=?",
                       (TERMINAL, data["verdict"], str(evidence), digest, now, case_id))
            db.execute("UPDATE attempts SET outcome=?, finished_at=?, evidence=? "
                       "WHERE attempt_id=?",
                       (ATTEMPT_COMMITTED, now, str(evidence), attempt_id))
        return True

    def fail_attempt(self, case_id: str, attempt_id: str, note: str) -> None:
        """The driver itself failed around a case (no evidence): needs recovery."""
        now = time.time()
        with self.tx() as db:
            db.execute("UPDATE cases SET state=?, updated_at=? WHERE case_id=? AND "
                       "attempt_id=? AND state=?",
                       (RECOVERY_REQUIRED, now, case_id, attempt_id, RUNNING))
            db.execute("UPDATE attempts SET outcome=?, finished_at=?, note=? "
                       "WHERE attempt_id=?", (ATTEMPT_INTERRUPTED, now, note[:2000],
                                              attempt_id))

    # ------------------------------------------------------------------ recovery

    def recover_abandoned(self, *, alive=_alive) -> dict:
        """Examine RUNNING claims whose process is gone (step 3 of a resume)."""
        out = {"committed_from_evidence": [], "recovery_required": [], "still_running": []}
        rows = self.db.execute(
            "SELECT c.case_id, c.attempt_id, a.pid, a.host, a.evidence FROM cases c "
            "JOIN attempts a ON a.attempt_id = c.attempt_id WHERE c.state=?",
            (RUNNING,)).fetchall()
        for case_id, attempt, pid, host, evidence in rows:
            if alive(pid, host):
                out["still_running"].append(case_id)
                continue
            if evidence and evidence_complete(Path(evidence)) is not None:
                self.commit_terminal(case_id, attempt, Path(evidence))
                with self.tx() as db:
                    db.execute("UPDATE attempts SET note=? WHERE attempt_id=?",
                               ("process ended after writing complete evidence and "
                                "before the terminal commit; committed on resume", attempt))
                out["committed_from_evidence"].append(case_id)
            else:
                now = time.time()
                with self.tx() as db:
                    db.execute("UPDATE cases SET state=?, updated_at=? WHERE case_id=?",
                               (RECOVERY_REQUIRED, now, case_id))
                    db.execute("UPDATE attempts SET outcome=?, finished_at=?, note=? "
                               "WHERE attempt_id=?",
                               (ATTEMPT_INTERRUPTED, now,
                                "process ended without complete evidence; the attempt "
                                "may have changed catalog/storage state", attempt))
                out["recovery_required"].append(case_id)
        return out

    def requeue_after_quarantine(self, case_id: str, quarantine: dict) -> None:
        """RECOVERY_REQUIRED -> PENDING, after the caller quarantined the attempt
        (``quarantine`` must prove no client process of it is left)."""
        if not quarantine.get("no_client_process_left"):
            raise CommitRefused(f"{case_id}: cannot requeue: a client process of the "
                                f"interrupted attempt may still run ({quarantine})")
        now = time.time()
        with self.tx() as db:
            row = db.execute("SELECT state, attempt_id FROM cases WHERE case_id=?",
                             (case_id,)).fetchone()
            if row is None or row[0] != RECOVERY_REQUIRED:
                raise CommitRefused(f"{case_id} is not RECOVERY_REQUIRED")
            db.execute("UPDATE attempts SET outcome=?, note=COALESCE(note, '') || ? "
                       "WHERE attempt_id=?",
                       (ATTEMPT_QUARANTINED,
                        " | quarantined: " + json.dumps(quarantine, sort_keys=True,
                                                         default=str)[:4000], row[1]))
            db.execute("UPDATE cases SET state=?, attempt_id=NULL, updated_at=? "
                       "WHERE case_id=?", (PENDING, now, case_id))

    def verify_terminal(self) -> list[str]:
        """TERMINAL cases whose evidence is gone or changed since the commit."""
        bad = []
        for case_id, evidence, sha in self.db.execute(
                "SELECT case_id, evidence, evidence_sha256 FROM cases WHERE state=?",
                (TERMINAL,)):
            if not evidence or not Path(evidence).is_file() or file_sha256(
                    Path(evidence)) != sha:
                bad.append(case_id)
        return bad

    # ------------------------------------------------------------------ queries

    def counts(self) -> dict:
        out = {s: 0 for s in STATES}
        for state, n in self.db.execute("SELECT state, COUNT(*) FROM cases GROUP BY state"):
            out[state] = n
        return out

    def pending(self) -> list[str]:
        return [r[0] for r in self.db.execute(
            "SELECT case_id FROM cases WHERE state=? ORDER BY position", (PENDING,))]

    def terminal_records(self) -> list[dict]:
        return [{"case_id": c, "suite": s, "verdict": v, "evidence": e,
                 "evidence_sha256": h, "attempt_id": a}
                for c, s, v, e, h, a in self.db.execute(
                    "SELECT case_id, suite, verdict, evidence, evidence_sha256, attempt_id "
                    "FROM cases WHERE state=? ORDER BY position", (TERMINAL,))]

    def attempts(self, case_id: str | None = None) -> list[dict]:
        q = ("SELECT attempt_id, case_id, worker, pid, outcome, evidence, note, started_at, "
             "finished_at FROM attempts")
        args: tuple = ()
        if case_id is not None:
            q += " WHERE case_id=?"
            args = (case_id,)
        cols = ("attempt_id", "case_id", "worker", "pid", "outcome", "evidence", "note",
                "started_at", "finished_at")
        return [dict(zip(cols, r)) for r in self.db.execute(q + " ORDER BY started_at", args)]


def run_fingerprints(repo: Path, *, inputs: dict, case_ids: list[str], policy: dict) -> dict:
    """Fingerprints of everything a resume must find unchanged."""
    def sha(path: Path) -> str | None:
        return file_sha256(path) if path.is_file() else None

    import subprocess

    tree = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD:src"],
                          capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "-C", str(repo), "status", "--porcelain", "--", "src",
                            "spec"], capture_output=True, text=True).stdout.strip()
    jar_manifests = hashlib.sha256()
    for m in sorted((repo / "infra" / "jars").glob("*/MANIFEST.json")):
        jar_manifests.update(m.read_bytes())
    freeze = repo / "spec" / "reconciliation" / "spec-freeze.json"
    spec_freeze = json.loads(freeze.read_text()) if freeze.is_file() else {}
    return {
        **inputs,
        "case_ids_sha256": hashlib.sha256("\n".join(case_ids).encode()).hexdigest(),
        "cases": len(case_ids),
        "spec_revision": spec_freeze.get("revision"),
        "spec_sha256": spec_freeze.get("spec_sha256"),
        "code_tree": tree + ("+DIRTY" if dirty else ""),
        "lock_sha256": sha(repo / "resolved-lock.json"),
        "built_images_sha256": sha(repo / "infra" / "server" / "built-images.json"),
        "jar_manifests_sha256": jar_manifests.hexdigest(),
        "policy": json.dumps(policy, sort_keys=True),
    }
