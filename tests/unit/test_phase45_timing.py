"""Phase 4.5 P01: per-case phase timing is exclusive, complete and inert when off."""

from __future__ import annotations

import subprocess

from iceberg_compat.adapters import spark
from iceberg_compat.runner import timing


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def advance(self, s: float) -> None:
        self.t += s


def test_exclusive_accounting_sums_to_wall_time():
    clock = FakeClock()
    with timing.recording(timing.Recorder(clock=clock)) as rec:
        with timing.phase("case"):
            clock.advance(1)
            with timing.phase("fixture"):
                clock.advance(2)
                with timing.phase("cleanup"):
                    clock.advance(3)
                clock.advance(4)
            with timing.phase("oracle"):
                clock.advance(5)
            clock.advance(6)
    s = rec.summary()
    assert s["phases_self_s"] == {"case": 7, "cleanup": 3, "fixture": 6, "oracle": 5}
    assert s["total_s"] == 21  # == wall time of the outer block


def test_exception_unwinds_the_phase_stack():
    clock = FakeClock()
    with timing.recording(timing.Recorder(clock=clock)) as rec:
        with timing.phase("case"):
            try:
                with timing.phase("operation"):
                    clock.advance(2)
                    raise RuntimeError
            except RuntimeError:
                pass
            clock.advance(1)
    assert rec.summary()["phases_self_s"] == {"case": 1, "operation": 2}
    assert rec.current is None


def test_client_calls_are_an_overlay_on_the_current_phase():
    clock = FakeClock()
    with timing.recording(timing.Recorder(clock=clock)) as rec:
        with timing.phase("oracle"):
            with timing.client_call(pooled=False):
                clock.advance(10)
            with timing.client_call(pooled=True):
                clock.advance(1)
    s = rec.summary()
    assert s["phases_self_s"] == {"oracle": 11}  # not moved by the overlay
    assert s["client_calls"]["oracle"] == {"calls": 2, "seconds": 11, "fresh_jvm": 1,
                                          "pooled": 1}
    assert s["fresh_jvm_starts"] == 1


def test_decorator_and_hooks_are_noops_without_a_recorder():
    calls = []

    @timing.timed("fixture")
    def f(x):
        calls.append(x)
        return x * 2

    assert timing.current() is None
    assert f(2) == 4
    with timing.phase("anything"), timing.client_call(pooled=False):
        timing.event("ignored")
    assert calls == [2]


def test_fresh_spark_call_is_counted_and_unchanged(monkeypatch):
    seen = {}

    def fake_run(cmd, **kw):
        seen["cmd"] = cmd
        return subprocess.CompletedProcess(cmd, 0, stdout='{"a": 1}\n', stderr="")

    monkeypatch.setattr(spark.subprocess, "run", fake_run)
    monkeypatch.setattr(spark, "_POOL", None)
    with timing.recording() as rec:
        with timing.phase("operation"):
            result = spark.run_sql("c-spark", "SELECT 1;", "/jars/x.jar")
    assert result.ok and result.rows == [{"a": 1}]
    assert seen["cmd"][:3] == ["docker", "exec", "c-spark"]
    assert rec.summary()["client_calls"]["operation"]["fresh_jvm"] == 1
    # Without a recorder the same call behaves identically.
    assert spark.run_sql("c-spark", "SELECT 1;", "/jars/x.jar").rows == [{"a": 1}]
