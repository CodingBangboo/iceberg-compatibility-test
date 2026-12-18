"""Per-case phase timing for Phase 4.5 benchmarks (P01, PERF-01).

Engineering measurement only: nothing here changes what a case does, how it is graded
or what its evidence says. With no recorder installed (every normal run) each hook is
a no-op.

Accounting is *exclusive*: the active phases form a stack and wall time is credited to
the innermost one, so the phase totals of a case add up to its wall time exactly. A
fixture preparation that clears a namespace is credited ``fixture`` for its own work
and ``cleanup`` for the clearing.

Client calls are an *overlay*, not a phase: each ``spark.run_sql`` is counted (calls,
seconds, fresh JVM starts) against the phase it ran in, without moving the phase
accounting. With a fresh ``spark-sql`` process per call the JVM start cannot be timed
from outside the process, so it is reported as a count; the benchmark multiplies it by
a separately measured calibration (`calibrate_jvm_start`), labelled as an estimate.

Durations use ``time.monotonic``; wall-clock timestamps are recorded only as labels.
"""

from __future__ import annotations

import functools
import time
from collections import defaultdict
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

#: The phase vocabulary (guide section 3). ``case`` is the remainder: time inside the
#: case not covered by a named phase (Python bookkeeping, log reads, grading).
PHASES = (
    "queue_wait", "server_setup", "plan", "attestation", "spark_start", "fixture",
    "operation",
    "transition", "oracle", "cleanup", "evidence", "case",
)


@dataclass
class Recorder:
    """Exclusive phase times and client-call counters for one case."""

    clock: object = time.monotonic
    self_s: dict = field(default_factory=lambda: defaultdict(float))
    entries: dict = field(default_factory=lambda: defaultdict(int))
    client: dict = field(default_factory=lambda: defaultdict(
        lambda: {"calls": 0, "seconds": 0.0, "fresh_jvm": 0, "pooled": 0}))
    events: list = field(default_factory=list)
    _stack: list = field(default_factory=list)
    _mark: float | None = None

    def _credit(self, now: float) -> None:
        if self._stack and self._mark is not None:
            self.self_s[self._stack[-1]] += now - self._mark
        self._mark = now

    def enter(self, name: str) -> None:
        self._credit(self.clock())
        self._stack.append(name)
        self.entries[name] += 1

    def exit(self, name: str) -> None:
        self._credit(self.clock())
        # Pop the matching frame even if an inner frame leaked through an exception.
        while self._stack:
            if self._stack.pop() == name:
                break

    @property
    def current(self) -> str | None:
        return self._stack[-1] if self._stack else None

    def client_call(self, seconds: float, *, pooled: bool) -> None:
        bucket = self.client[self.current or "unattributed"]
        bucket["calls"] += 1
        bucket["seconds"] += seconds
        bucket["pooled" if pooled else "fresh_jvm"] += 1

    def event(self, name: str, **data) -> None:
        self.events.append({"event": name, "phase": self.current, **data})

    def summary(self) -> dict:
        phases = {k: round(v, 3) for k, v in sorted(self.self_s.items()) if v}
        calls = {k: {"calls": v["calls"], "seconds": round(v["seconds"], 3),
                     "fresh_jvm": v["fresh_jvm"], "pooled": v["pooled"]}
                 for k, v in sorted(self.client.items())}
        return {
            "phases_self_s": phases,
            "total_s": round(sum(self.self_s.values()), 3),
            "phase_entries": dict(sorted(self.entries.items())),
            "client_calls": calls,
            "client_calls_total": sum(v["calls"] for v in self.client.values()),
            "client_call_s_total": round(sum(v["seconds"] for v in self.client.values()), 3),
            "fresh_jvm_starts": sum(v["fresh_jvm"] for v in self.client.values()),
            "events": self.events,
        }


_RECORDER: ContextVar[Recorder | None] = ContextVar("iceberg_compat_timing", default=None)


def current() -> Recorder | None:
    return _RECORDER.get()


@contextmanager
def recording(recorder: Recorder | None = None):
    """Install a recorder for the block; yields it."""
    recorder = recorder or Recorder()
    token = _RECORDER.set(recorder)
    try:
        yield recorder
    finally:
        _RECORDER.reset(token)


@contextmanager
def phase(name: str):
    """Credit the block's own time to ``name`` (a no-op without a recorder)."""
    rec = _RECORDER.get()
    if rec is None:
        yield
        return
    rec.enter(name)
    try:
        yield
    finally:
        rec.exit(name)


def timed(name: str):
    """Decorator form of `phase`."""
    def wrap(fn):
        @functools.wraps(fn)
        def inner(*args, **kwargs):
            if _RECORDER.get() is None:
                return fn(*args, **kwargs)
            with phase(name):
                return fn(*args, **kwargs)
        return inner
    return wrap


@contextmanager
def client_call(*, pooled: bool):
    """Overlay counter around one client call (does not move phase accounting)."""
    rec = _RECORDER.get()
    if rec is None:
        yield
        return
    start = rec.clock()
    try:
        yield
    finally:
        rec.client_call(rec.clock() - start, pooled=pooled)


def event(name: str, **data) -> None:
    rec = _RECORDER.get()
    if rec is not None:
        rec.event(name, **data)
