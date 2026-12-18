"""Phase 4.5 RL-0128: a streaming query that does not terminate within the phase
timeout must not be reported as a completed phase (MEASURED in p45-b1000-stage1:
STREAM.write_complete 1.10.2 x 1.11.0 V2, a ~587 s JVM stall, awaitTermination
returned False, the driver exited 0 and the half-run query was graded
FAIL_CORRECTNESS)."""

import importlib.util
from pathlib import Path

import pytest

from iceberg_compat.runner import v4_verdicts

DRIVER = Path(__file__).resolve().parents[2] / "infra/compose/spark/stream_driver.py"


def _driver():
    spec = importlib.util.spec_from_file_location("stream_driver_under_test", DRIVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeQuery:
    id = "q-1"

    def __init__(self, finished, error=None):
        self.finished, self.error, self.stopped = finished, error, False

    def awaitTermination(self, timeout):  # noqa: N802 - the PySpark name
        return self.finished

    def exception(self):
        return self.error

    def stop(self):
        self.stopped = True


def test_timeout_raises_with_the_marker_and_stops_the_query():
    driver = _driver()
    query = FakeQuery(finished=False)
    with pytest.raises(RuntimeError, match=driver.STREAM_TIMEOUT_MARKER):
        driver.await_finished(query, 600)
    assert query.stopped


def test_a_failed_query_raises():
    driver = _driver()
    with pytest.raises(RuntimeError, match="terminated with exception"):
        driver.await_finished(FakeQuery(finished=True, error="boom"), 600)


def test_a_finished_query_passes():
    _driver().await_finished(FakeQuery(finished=True), 600)


def test_the_marker_is_an_environment_failure_not_an_iceberg_answer():
    driver = _driver()
    message = f"RuntimeError: {driver.STREAM_TIMEOUT_MARKER}: streaming query q did not"
    assert v4_verdicts.infrastructure_failure([message]) is not None


# --- RL-0130: a catalog read that times out is an unreadable catalog, not a crash --------

def test_catalog_read_timeout_is_a_catalog_error(monkeypatch):
    import urllib.request

    from iceberg_compat.oracles import catalog

    def hang(*args, **kwargs):
        raise TimeoutError("timed out")

    monkeypatch.setattr(urllib.request, "urlopen", hang)
    with pytest.raises(catalog.CatalogError, match="no answer: TimeoutError"):
        catalog.load_table("http://localhost:1", "wg", "t")
