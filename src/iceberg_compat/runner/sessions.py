"""Live client sessions for the Dynamic suite's retained and multi-actor lanes (Step 7).

`execute.execute_plan` runs every operation in a fresh ``spark-sql`` process: the
``fresh`` lane. A ``retained`` plan instead runs its operations in ONE client
application (`infra/compose/spark/session_server.py`) that stays alive across every
server replacement; a ``multi_actor`` plan keeps two applications at different client
releases live at once and switches which one acts. Which process ran a step is part of
the step's evidence (application id), so "retained" is proven, not assumed.

Only the operation statements under test run in a session. Independent oracles keep
their own fresh processes, so a stale retained session cannot vouch for itself.
"""

from __future__ import annotations

import json
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..services import jars as jars_service
from . import timing
from ..services.state import StackContext

SCRIPT = "/opt/stack/session_server.py"
READY_TIMEOUT_S = 420
STEP_TIMEOUT_S = 420


class SessionError(RuntimeError):
    """The session did not start, died, or did not answer in time."""


def _exec(container: str, script: str, timeout: int = 60) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "exec", container, "sh", "-c", script],
                          capture_output=True, text=True, timeout=timeout)


def _read_json(container: str, path: str) -> dict | None:
    out = _exec(container, f"cat {path} 2>/dev/null || true").stdout.strip()
    if not out:
        return None
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return None


@dataclass
class Session:
    """One client application at one pinned release."""

    container: str
    release: str
    work: str
    process: subprocess.Popen | None = None
    application_id: str | None = None
    reported_version: str | None = None
    reported_commit: str | None = None
    seq: int = 0
    log_path: str = ""
    #: Set when the application can no longer be trusted (timed out mid-statement,
    #: failed its reset): the pool discards it.
    broken: bool = False
    history: list[dict] = field(default_factory=list)

    @classmethod
    def start(cls, ctx: StackContext, release: str, jars_dir: Path, tag: str) -> "Session":
        return cls.launch(ctx.spark_container, release,
                          jars_service.classpath(jars_dir, release), tag)

    @classmethod
    @timing.timed("spark_start")
    def launch(cls, container: str, release: str, jars: str, tag: str,
               extra_conf: list[str] | None = None) -> "Session":
        work = f"/tmp/iceberg-compat-session-{tag}"
        _exec(container, f"rm -rf {work} && mkdir -p {work}")
        command = [
            "docker", "exec", container,
            "/opt/spark/bin/spark-submit", "--master", "local[*]",
            "--jars", jars,
            *spark.catalog_conf(),
            *(extra_conf or []),
            SCRIPT, work,
        ]
        log_path = f"/tmp/iceberg-compat-session-{tag}.log"
        log = open(log_path, "w")
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, text=True)
        session = cls(container=container, release=release, work=work,
                      process=process, log_path=log_path)
        deadline = time.time() + READY_TIMEOUT_S
        while time.time() < deadline:
            ready = _read_json(container, f"{work}/ready.json")
            if ready:
                session.application_id = ready.get("application_id")
                session.reported_version = ready.get("iceberg_version")
                session.reported_commit = ready.get("git_commit")
                return session
            if process.poll() is not None:
                raise SessionError(f"session at {release} exited with {process.returncode} "
                                   f"before it was ready (log {log_path})")
            time.sleep(1.0)
        session.kill()
        raise SessionError(f"session at {release} not ready within {READY_TIMEOUT_S}s")

    def alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def identity(self) -> dict:
        return {"release": self.release, "application_id": self.application_id,
                "reported_iceberg_version": self.reported_version,
                "reported_git_commit": self.reported_commit, "alive": self.alive()}

    def matches(self, jars_dir: Path) -> bool:
        return jars_service.runtime_matches(
            jars_service.expected_runtime(jars_dir, self.release), self.reported_version,
            self.reported_commit)

    def run_sql(self, statements: list[str], timeout: int = STEP_TIMEOUT_S,
                reset: bool = False) -> spark.SqlResult:
        """Same contract as `spark.run_sql`, in this application. ``reset``: return the
        session to its start state after the batch (the pool's contract)."""
        with timing.client_call(pooled=True):
            return self._run_sql(statements, timeout, reset)

    def _run_sql(self, statements: list[str], timeout: int, reset: bool) -> spark.SqlResult:
        if not self.alive():
            raise SessionError(f"session {self.application_id} at {self.release} is not alive")
        self.seq += 1
        payload = json.dumps({"statements": list(statements), "reset": reset})
        _exec(self.container,
              f"cat > {self.work}/cmd-{self.seq}.json.tmp <<'CMDEOF'\n{payload}\nCMDEOF\n"
              f"mv {self.work}/cmd-{self.seq}.json.tmp {self.work}/cmd-{self.seq}.json")
        deadline = time.time() + timeout
        while time.time() < deadline:
            res = _read_json(self.container, f"{self.work}/res-{self.seq}.json")
            if res is not None:
                if res.get("application_id") != self.application_id:
                    raise SessionError("a different application answered")
                self.history.append({"seq": self.seq, "returncode": res["returncode"],
                                     "seconds": res.get("seconds")})
                if res.get("reset_failed"):
                    self.broken = True
                return spark.SqlResult(returncode=res["returncode"], stdout=res["stdout"],
                                       stderr=res["stderr"],
                                       rows=spark._parse_json_rows(res["stdout"]))
            if not self.alive():
                raise SessionError(f"session at {self.release} died during step {self.seq}")
            time.sleep(0.3)
        self.broken = True  # the statement may still be running in it
        raise subprocess.TimeoutExpired(cmd=f"session step {self.seq}", timeout=timeout)

    def stop(self) -> None:
        if not self.alive():
            return
        self.seq += 1
        _exec(self.container,
              f"echo '{{\"stop\": true}}' > {self.work}/cmd-{self.seq}.json")
        try:
            self.process.wait(timeout=120)
        except subprocess.TimeoutExpired:
            self.kill()

    def kill(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
        # The in-container JVM may outlive the docker exec client.
        # RL-0107 (auditor B-09): anchored, so pool-1 does not also kill pool-10..19.
        _exec(self.container, f"pkill -f '{SCRIPT} {self.work}( |$)' || true")


@dataclass
class SessionDriver:
    """The sessions of one plan. ``mode``: ``retained`` or ``multi_actor``."""

    ctx: StackContext
    jars_dir: Path
    mode: str
    tag: str
    actors: dict[str, Session] = field(default_factory=dict)
    current: str = "A"
    events: list[dict] = field(default_factory=list)

    def start(self, release: str) -> None:
        self.actors["A"] = Session.start(self.ctx, release, self.jars_dir, f"{self.tag}-A")
        self.current = "A"
        self.events.append({"event": "actor_started", "actor": "A",
                            **self.actors["A"].identity()})

    @property
    def session(self) -> Session:
        return self.actors[self.current]

    def run_sql(self, statements: list[str]) -> tuple[spark.SqlResult, dict]:
        session = self.session
        result = session.run_sql(statements)
        return result, {"lane": self.mode, "actor": self.current,
                        "application_id": session.application_id,
                        "release": session.release}

    @timing.timed("transition")
    def after_server_transition(self) -> dict:
        """Retained lane: the same application must still be live after the replacement
        AND must itself answer a catalog round trip through the new server.

        RL-0118 (auditor E-05): retention used to be proven by process liveness and the
        application id cached at start; most adapters then ran in their own process, so
        a retained plan could reach its end without the retained application ever
        talking to the new server. `Session.run_sql` refuses an answer from a different
        application, so a returned result proves this application answered.
        """
        ids = {name: s.identity() for name, s in self.actors.items()}
        probes: dict = {}
        retained = True
        for name, session in self.actors.items():
            if not session.alive():
                retained = False
                probes[name] = {"answered": False, "reason": "not alive"}
                continue
            try:
                res = session.run_sql(["SHOW NAMESPACES"])
                probes[name] = {"answered": True, "application_id": session.application_id,
                                "returncode": res.returncode,
                                "stderr_tail": (res.stderr or "")[-400:]
                                if res.returncode else ""}
            except SessionError as exc:
                retained = False
                probes[name] = {"answered": False, "reason": str(exc)[:300]}
        self.events.append({"event": "server_replaced", "actors": ids, "probes": probes})
        return {"client_application_retained": retained, "actors": ids,
                "post_transition_probe": probes}

    def join(self, release: str) -> dict:
        """Multi-actor: actor B joins at ``release``; A stays live."""
        self.actors["B"] = Session.start(self.ctx, release, self.jars_dir, f"{self.tag}-B")
        both = self.actors["A"].alive() and self.actors["B"].alive()
        distinct = self.actors["A"].application_id != self.actors["B"].application_id
        self.current = "B"
        evidence = {"actor_joined": "B", "both_live": both, "distinct_applications": distinct,
                    "actors": {n: s.identity() for n, s in self.actors.items()}}
        self.events.append({"event": "actor_join", **evidence})
        return evidence

    def back(self) -> dict:
        """Multi-actor: A acts again; it must be the same, still-live application."""
        a = self.actors["A"]
        evidence = {"actor_returned": "A", "a_still_live": a.alive(),
                    "b_still_live": self.actors.get("B") is not None and self.actors["B"].alive(),
                    "actors": {n: s.identity() for n, s in self.actors.items()}}
        self.current = "A"
        self.events.append({"event": "actor_return", **evidence})
        return evidence

    def close(self) -> list[dict]:
        for session in self.actors.values():
            try:
                session.stop()
            except Exception:  # noqa: BLE001 - teardown must not mask the verdict
                session.kill()
        return self.events
