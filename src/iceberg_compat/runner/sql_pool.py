"""Pooled client applications for `spark.run_sql` (Step 7, D22).

Every `spark.run_sql` call used to start a ``spark-sql`` JVM (10-20 s each, several per
step). With a pool installed, a call runs in a long-lived application for its exact
classpath (`infra/compose/spark/session_server.py`) instead, under a contract that keeps
the meaning of "a new client process per call":

* **same client**: one application per (client container, exact ``--jars``
  classpath); a different release is a different application;
* **no carried client state**: the Iceberg catalog cache is disabled in pooled
  applications, and after every call the session is reset (runtime SQL conf,
  temporary views, cached data, current catalog and namespace);
* **a new catalog client after a server change**: the key includes the catalog
  server's container id, so after a server replacement or restart every call talks to
  a newly initialised REST catalog client (config fetched from the new server), as a
  new process would;
* **failure is never retried**: a mutating statement must not run twice. An
  application that dies, times out or cannot reset is discarded and the call raises.

What a pool does NOT replace: the retained and multi-actor lanes keep their own
applications with default caching (that is what they test), adapter-specific runners
keep their own processes, and a client restart control forces a new application.

Equivalence with fresh processes is measured, not assumed (reports/dynamic_validation.json
``pool_equivalence``).
"""

from __future__ import annotations

import subprocess
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, field

from ..adapters import spark
from . import sessions

MAX_APPLICATIONS = 3


def split_sql(text: str) -> list[str]:
    """Top-level statements of a ``spark-sql -e`` script: split on ``;`` outside quotes
    (', ", `) and comments (-- and /* */). Optimizer hints (/*+ ... */) are kept."""
    out, buf = [], []
    quote = None
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if quote:
            buf.append(c)
            if c == "\\" and quote in "'\"" and i + 1 < n:
                buf.append(text[i + 1])
                i += 2
                continue
            if c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
            buf.append(c)
        elif text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        elif text.startswith("/*+", i):
            # An optimizer hint (e.g. /*+ COALESCE(1) */) is SQL, not a comment: keep it
            # verbatim. Phase 4.5 (RL-0127): stripping it made pooled fixtures write a
            # different number of files than a fresh spark-sql process (the Step 7
            # pool-vs-fresh divergence, DY.5194448a3670cec7150c).
            j = text.find("*/", i + 3)
            j = n if j < 0 else j + 2
            buf.append(text[i:j])
            i = j
            continue
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        elif c == ";":
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf = []
        else:
            buf.append(c)
        i += 1
    stmt = "".join(buf).strip()
    if stmt:
        out.append(stmt)
    return out


def _rest_container_id(spark_container: str) -> str | None:
    if not spark_container.endswith("-spark"):
        return None
    rest = spark_container[: -len("-spark")] + "-rest"
    done = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", rest],
                          capture_output=True, text=True, timeout=30)
    return done.stdout.strip() or None if done.returncode == 0 else None


@dataclass
class SqlPool:
    max_applications: int = MAX_APPLICATIONS
    apps: "OrderedDict[tuple, sessions.Session]" = field(default_factory=OrderedDict)
    started: int = 0
    calls: int = 0
    events: list[dict] = field(default_factory=list)

    def _key(self, container: str, jars: str) -> tuple:
        return (container, jars, _rest_container_id(container))

    def _discard(self, key) -> None:
        app = self.apps.pop(key, None)
        if app is not None:
            app.kill()
            self.events.append({"event": "discarded", "application_id": app.application_id})

    def _get(self, key) -> sessions.Session:
        app = self.apps.get(key)
        if app is not None and app.alive() and not app.broken:
            self.apps.move_to_end(key)
            return app
        if app is not None:
            self._discard(key)
        for stale in [k for k in self.apps if k[:2] == key[:2]]:
            self._discard(stale)  # same classpath, older catalog server
        while len(self.apps) >= self.max_applications:
            self._discard(next(iter(self.apps)))
        container, jars, _server = key
        app = sessions.Session.launch(
            container, release="pooled", jars=jars,
            tag=f"pool-{self.started}",
            extra_conf=["--conf", f"spark.sql.catalog.{spark.CATALOG}.cache-enabled=false"])
        self.started += 1
        self.apps[key] = app
        self.events.append({"event": "started", "application_id": app.application_id,
                            "jars": jars[-80:]})
        return app

    def run(self, container: str, statements: str, jars: str,
            timeout: int) -> spark.SqlResult:
        key = self._key(container, jars)
        app = self._get(key)
        self.calls += 1
        try:
            result = app.run_sql(split_sql(statements), timeout=timeout, reset=True)
        except (sessions.SessionError, subprocess.TimeoutExpired):
            self._discard(key)
            raise
        if app.broken:
            self._discard(key)
        return result

    def restart(self, container: str, jars: str) -> None:
        """Force a new application for this classpath (a client restart control)."""
        for key in [k for k in self.apps if k[:2] == (container, jars)]:
            self._discard(key)

    def application_for(self, container: str, jars: str) -> str | None:
        app = self.apps.get(self._key(container, jars))
        return app.application_id if app is not None else None

    def close(self) -> dict:
        for key in list(self.apps):
            app = self.apps.pop(key)
            try:
                app.stop()
            except Exception:  # noqa: BLE001 - teardown must not mask results
                app.kill()
        return {"applications_started": self.started, "calls": self.calls}


@contextmanager
def pooled(enabled: bool = True, max_applications: int = MAX_APPLICATIONS):
    """Install a pool for `spark.run_sql` for the duration of the block."""
    if not enabled:
        yield None
        return
    pool = SqlPool(max_applications=max_applications)
    previous = spark.set_pool(pool)
    try:
        yield pool
    finally:
        spark.set_pool(previous)
        pool.close()
