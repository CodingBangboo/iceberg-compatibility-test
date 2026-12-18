"""Phase 4.5 RL-0129: pooled sessions print what spark-sql prints.

MEASURED (p45-pooldiff-fresh vs p45-pooldiff-pooled, reproduced in p45-repro-pooled):
META.position_deletes 1.11.0 x 1.10.2 V3 passed fresh and was FAIL_CORRECTNESS pooled,
because the session server kept only rows that were a bare JSON object and dropped the
``BATCHC_ROW {json}`` rows the adapter parses (and every tab-separated text row).
"""

import importlib.util
from pathlib import Path

import pytest

from iceberg_compat.runner import v4_verdicts

SERVER = Path(__file__).resolve().parents[2] / "infra/compose/spark/session_server.py"


def _server():
    spec = importlib.util.spec_from_file_location("session_server_under_test", SERVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Obj:
    def __init__(self, **kw):
        self.__dict__.update(kw)


def _fake(lines, fail=False):
    plan = object()
    calls = []

    def hive_result_string(p):
        assert p is plan
        if fail:
            raise ValueError("py4j error")
        calls.append(p)
        return ("seq", lines)

    jvm = _Obj(org=_Obj(apache=_Obj(spark=_Obj(sql=_Obj(execution=_Obj(
        HiveResult=_Obj(hiveResultString=hive_result_string)))))),
        scala=_Obj(collection=_Obj(JavaConverters=_Obj(
            seqAsJavaList=lambda seq: list(seq[1])))))
    spark = _Obj(sparkContext=_Obj(_jvm=jvm))
    frame = _Obj(_jdf=_Obj(queryExecution=lambda: _Obj(executedPlan=lambda: plan)))
    return spark, frame, calls


def test_marker_rows_and_text_rows_are_kept_verbatim():
    rows = ['BATCHC_ROW {"file_path":"s3://w/d.parquet","pos":1}',
            "id\tint\tNULL", '{"a":1}']
    spark, frame, calls = _fake(rows)
    assert _server()._cli_lines(spark, frame) == rows
    assert len(calls) == 1  # the plan is rendered (executed) once


def test_a_rendering_failure_is_loud_and_an_environment_failure():
    server = _server()
    spark, frame, _ = _fake([], fail=True)
    with pytest.raises(RuntimeError, match=server.RENDER_FAILURE_MARKER) as info:
        server._cli_lines(spark, frame)
    assert v4_verdicts.infrastructure_failure([str(info.value)]) is not None


def test_marker_rows_reach_the_history_parser():
    from iceberg_compat.adapters.families import _history as h
    spark, frame, _ = _fake([h.MARKER + '{"pos": 1}'])
    stdout = "\n".join(_server()._cli_lines(spark, frame))
    assert h.marker_rows(stdout) == [{"pos": 1}]
