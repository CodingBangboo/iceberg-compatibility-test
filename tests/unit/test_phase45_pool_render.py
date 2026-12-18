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


# --- RL-0131: the per-call reset must not depend on a parseable current namespace -----

def _session(start=("ic", ""), after_reset=None):
    calls = []
    state = {"now": ("ic", "wg")}

    class Catalog:
        def clearCache(self):
            calls.append("clearCache")

        def currentCatalog(self):
            return state["now"][0]

        def currentDatabase(self):
            return state["now"][1]

        def listTables(self):  # what the old reset called: fails with namespace ""
            raise AssertionError("listTables parses the current namespace (RL-0131)")

    def manager_reset():
        calls.append("catalogManager.reset")
        state["now"] = after_reset or start

    session_state = _Obj(
        catalog=lambda: _Obj(clearTempTables=lambda: calls.append("clearTempTables")),
        catalogManager=lambda: _Obj(reset=manager_reset))
    spark = _Obj(sql=lambda q: calls.append(q), catalog=Catalog(),
                 _jsparkSession=_Obj(sessionState=lambda: session_state))
    return spark, calls


def test_reset_restores_the_start_state_without_listing_tables():
    spark, calls = _session()
    _server()._reset(spark, "ic", "")
    assert calls == ["RESET", "clearTempTables", "clearCache", "catalogManager.reset"]


def test_reset_that_does_not_reach_the_start_state_is_a_failure():
    spark, _ = _session(after_reset=("ic", "wg"))
    with pytest.raises(RuntimeError, match="not back at its start state"):
        _server()._reset(spark, "ic", "")


# --- RL-0132: a pooled failure names the failing statement as spark-sql does -----------

def test_pooled_failure_names_the_failing_statement_like_spark_sql():
    from iceberg_compat.runner import reconciliation

    statements = [
        "ALTER TABLE wg.t SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
        "INSERT INTO wg.t SELECT /*+ COALESCE(1) */ * FROM VALUES (504, 'd', 504, 'd504')",
        "DELETE FROM wg.t WHERE id = 504"]
    stderr = (_server().failed_in_line(statements[2]) + "\n"
              "java.lang.UnsupportedOperationException: Cannot add new delete files in v4")
    assert reconciliation.failing_statement_index(statements, stderr) == 2
    # the exact form spark-sql logs (MEASURED in p45-b1000-stage1 evidence)
    spark_sql = ("26/12/18 05:47:12 ERROR SparkSQLDriver: Failed in [DELETE FROM wg.t "
                 "WHERE id = 504]")
    assert reconciliation.failing_statement_index(statements, spark_sql) == 2


# --- RL-0138: an exception from executing the query is the statement's failure --------

def test_a_jvm_side_failure_is_not_a_rendering_failure():
    server = _server()

    JvmError = type("IllegalArgumentException", (Exception,),
                    {"__module__": "pyspark.errors.exceptions.captured"})

    def failing(p):
        raise JvmError("Missing required field: partition")

    spark, frame, _ = _fake([])
    spark.sparkContext._jvm.org.apache.spark.sql.execution.HiveResult.hiveResultString = failing
    with pytest.raises(JvmError):
        server._cli_lines(spark, frame)
    # py4j's own Java error type is JVM-side too; a plain Py4JError or Python error is not
    assert server._from_jvm(type("Py4JJavaError", (Exception,), {})())
    assert not server._from_jvm(type("Py4JError", (Exception,), {})())
    assert not server._from_jvm(AttributeError("no _jdf"))
