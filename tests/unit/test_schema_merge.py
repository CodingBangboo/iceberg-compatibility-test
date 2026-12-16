"""Acceptance: SCHEMA.schema_merge_add / _missing / _disabled on the DataFrame route.

They were NO_ADAPTER at the end of Step 4 (batch-b-dispositions.json): schema merge is a
DataFrameWriterV2 option, and the executor ran spark-sql only. They now run through the
existing DataFrame route (`run_statements` -> `_dataplane.run_pyspark`, the same pinned
Spark runtime and jars). Pinned here: the model (field ids, NULLs, rows), the compiled
program, fixture validation before use, the metadata oracle with a mutation control,
and grading through the real `execute_plan` (only I/O faked), including the registered
expected rejection ER-SCHEMA-006 for the disabled case.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from iceberg_compat.adapters import registry as family_registry
from iceberg_compat.adapters.families import _dataplane
from iceberg_compat.adapters.families.schema import ACCEPT_ANY_SCHEMA, SchemaMerge
from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.oracles import metadata_facts
from iceberg_compat.planner.operations import CapabilityEvidence, Registry, bind
from iceberg_compat.planner.workloads import Policy, initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]
OPS = ("SCHEMA.schema_merge_add", "SCHEMA.schema_merge_missing", "SCHEMA.schema_merge_disabled")
BASE = initial_state(2, seeded=True)
#: What PySpark prints for the analyzer's arity guard (str() of the captured exception).
PYSPARK_ARITY = (
    "Traceback (most recent call last):\n"
    '  File "/tmp/batch_a_df_driver.py", line 15, in <module>\n'
    "pyspark.errors.exceptions.captured.AnalysisException: "
    "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS] Cannot write to `ic`.`wg`.`t`, "
    "the reason is too many data columns:\n"
    "Table columns: `id`, `p`, `v`, `note`.\n"
    "Data columns: `id`, `p`, `v`, `note`, `extra`.\n"
)


def _adapter(op: str) -> SchemaMerge:
    found = {a.operation_id: a for a in family_registry.discover()}[op]
    assert isinstance(found, SchemaMerge)
    return found


# --------------------------------------------------------------------------- accounting

def test_the_three_operations_are_adapters_not_dispositions():
    discovered = {a.operation_id for a in family_registry.discover()}
    dispositions = json.loads((REPO / "spec/reconciliation/batches/batch-b-dispositions.json")
                              .read_text())["dispositions"]
    for op in OPS:
        assert op in discovered and op not in dispositions


def test_they_use_the_existing_dataframe_route(monkeypatch):
    seen = {}
    monkeypatch.setattr(_dataplane, "run_pyspark",
                        lambda ctx, statements, jars: seen.setdefault("s", statements) and None)
    adapter = _adapter("SCHEMA.schema_merge_add")
    adapter.run_statements(None, ["x = 1"], "cp")
    assert seen["s"] == ["x = 1"]


# --------------------------------------------------------------------------- the model

def test_add_new_field_id_old_rows_null_new_row_populated():
    adapter = _adapter("SCHEMA.schema_merge_add")
    assert adapter.structural_precondition(BASE, {}).is_applicable
    after = adapter.expected_effect(BASE, {}, "success").state
    extra = after.table.schema.by_name("extra")
    assert extra.field_id == BASE.table.schema.next_field_id == 5
    assert {f.name: f.field_id for f in after.table.schema.fields if f.name != "extra"} == \
        {f.name: f.field_id for f in BASE.table.schema.fields}
    rows = after.table.rows.as_dicts()
    old = [r for r in rows if r["id"] <= 4]
    assert len(old) == 4 and all(r["extra"] is None for r in old)
    assert {"id": 5, "p": "c", "v": 50, "note": "m5", "extra": "e5"} in rows
    assert len(after.table.snapshot_history) == len(BASE.table.snapshot_history) + 1
    facts = adapter.metadata_expectation(adapter._with_fixture(BASE), after, {})
    assert facts["after"]["properties"] == {ACCEPT_ANY_SCHEMA: "true"}
    assert facts["after"]["last_column_id"] == 5 and facts["after"]["schemas_added"] == 1
    assert facts["before"]["properties"] == {ACCEPT_ANY_SCHEMA: "true"}, \
        "the fixture (property) is validated before use"


def test_missing_optional_column_is_null_and_no_field_is_added():
    adapter = _adapter("SCHEMA.schema_merge_missing")
    after = adapter.expected_effect(BASE, {}, "success").state
    assert after.table.schema.names() == BASE.table.schema.names()
    assert after.table.schema.next_field_id == BASE.table.schema.next_field_id
    rows = after.table.rows.as_dicts()
    assert {"id": 6, "p": "c", "v": 60, "note": None} in rows
    assert [r for r in rows if r["id"] != 6] == BASE.table.rows.as_dicts()


def test_disabled_is_a_safe_negative_with_no_success_model():
    adapter = _adapter("SCHEMA.schema_merge_disabled")
    assert adapter.structural_precondition(BASE, {}).is_expected_negative
    assert adapter.expected_effect(BASE, {}, "success").is_unknown
    assert adapter.expected_effect(BASE, {}, "expected_rejection").state == BASE


def test_disabled_is_not_applicable_once_the_table_accepts_any_schema():
    enabled = _adapter("SCHEMA.schema_merge_add")._with_fixture(BASE)
    decision = _adapter("SCHEMA.schema_merge_disabled").structural_precondition(enabled, {})
    assert not decision.is_applicable and not decision.is_expected_negative


def test_compiled_programs_differ_exactly_in_the_merge_option():
    add = _adapter("SCHEMA.schema_merge_add").compile(BASE, {}, "A")
    disabled = _adapter("SCHEMA.schema_merge_disabled").compile(BASE, {}, "A")
    missing = _adapter("SCHEMA.schema_merge_missing").compile(BASE, {}, "A")
    assert any(".option('mergeSchema', 'true').append()" in s for s in add)
    assert any(".option('mergeSchema', 'true').append()" in s for s in missing)
    assert not any("mergeSchema" in s for s in disabled)
    assert any("'extra'" in s for s in add) and any("'extra'" in s for s in disabled)
    assert not any("'note'" in s for s in missing), "the source lacks the optional column"
    for program in (add, disabled, missing):
        compile("\n".join(program), "<df program>", "exec")  # valid Python


# --------------------------------------------------------------------------- fixture

class _Ctx:
    spark_container = "spark"


def test_fixture_is_validated_from_metadata_before_use(monkeypatch):
    adapter = _adapter("SCHEMA.schema_merge_add")
    monkeypatch.setattr("iceberg_compat.adapters.spark.run_sql",
                        lambda *a, **k: SqlResult(0, "", "", []))
    # Negative control: the ALTER "succeeded" but the property is not in metadata.json.
    monkeypatch.setattr(metadata_facts, "capture",
                        lambda ctx, ns, t: {"observed": {"properties": {}}, "errors": []})
    prepared = adapter.prepare_runtime(_Ctx(), BASE, {}, "cp")
    assert prepared["ok"] is False and "fixture validation failed" in prepared["reason"]
    monkeypatch.setattr(metadata_facts, "capture", lambda ctx, ns, t: {
        "observed": {"properties": {ACCEPT_ANY_SCHEMA: "true"}}, "errors": []})
    prepared = adapter.prepare_runtime(_Ctx(), BASE, {}, "cp")
    assert prepared["ok"] is True
    assert adapter.expected_effect(prepared["state"], {}, "success").state == \
        adapter.expected_effect(BASE, {}, "success").state, "fixture model is idempotent"


def test_disabled_fixture_requires_the_property_absent(monkeypatch):
    adapter = _adapter("SCHEMA.schema_merge_disabled")
    monkeypatch.setattr(metadata_facts, "capture", lambda ctx, ns, t: {
        "observed": {"properties": {ACCEPT_ANY_SCHEMA: "true"}}, "errors": []})
    assert adapter.prepare_runtime(_Ctx(), BASE, {}, "cp")["ok"] is False


# --------------------------------------------------------------------------- registry

def test_er_schema_006_matches_the_pyspark_arity_error_only():
    registry = er.load(REPO)
    entry = next(e for e in registry.expectations if e.id == "ER-SCHEMA-006")
    assert entry.applies(client="1.10.1", server="1.12.0",
                         operation="SCHEMA.schema_merge_disabled", table_format=2)
    assert entry.basis["class"] == "explicit_guard_in_source"
    assert entry.matches(v.exception_summary(PYSPARK_ARITY))
    # Not the by-name EXTRA_COLUMNS error, and not a generic failure.
    assert not entry.matches(v.exception_summary(
        "pyspark.errors.exceptions.captured.AnalysisException: "
        "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] Cannot write incompatible data\n"))


# --------------------------------------------------------------------------- executor

def _observed(state) -> dict:
    """metadata.json facts a correct server would show for `state` (test world)."""
    from iceberg_compat.adapters.families._evolution import evo
    table = state.table
    return {
        "format_version": table.format_version, "table_uuid": "u",
        "schema_count": 1 + table.schema.schema_id, "last_column_id": table.schema.next_field_id - 1,
        "fields": [{"name": f.name, "id": f.field_id, "type": f.type, "required": f.required,
                    "doc": None} for f in table.schema.fields],
        "identifier_field_ids": [], "default_spec_id": 0, "spec_ids": [0], "specs": {0: []},
        "current_spec_fields": [], "default_sort_order_id": 0, "sort_order_ids": [0],
        "sort_order_fields": [], "properties": dict(evo(table).properties),
        "snapshot_count": len(table.snapshot_history), "next_row_id": None,
    }


def _run(monkeypatch, op: str, *, program, metadata_after=None, rows_after=None,
         property_set=True):
    adapter = _adapter(op)
    world = {"state": adapter._with_fixture(BASE) if property_set else BASE,
             "rows": BASE.table.rows.as_dicts()}

    def run_sql(container, statements, jars, **kw):
        text = statements.strip()
        if text.startswith("SELECT"):
            return SqlResult(0, "", "", [dict(r) for r in world["rows"]])
        if text.startswith("ALTER TABLE"):
            return SqlResult(0, "", "", [])
        raise AssertionError(text[:80])

    def capture_meta(ctx, ns, t):
        return {"observed": _observed(world["state"]), "errors": [],
                "catalog_db_pointer": "m", "objects": []}

    def capture_commit(ctx, table, namespace):
        return {"table": table, "errors": [], "catalog_db_pointer": world.get("pointer", "m1"),
                "table_exists": True, "rest_pointer": "m1", "snapshot_ids": [1, 2],
                "objects": []}

    def pyspark(ctx, statements, jars):
        result = program(world)
        if result.ok and metadata_after is not None:
            world["state"] = metadata_after
            world["rows"] = rows_after
        return result

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(metadata_facts, "capture", capture_meta)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state", capture_commit)
    monkeypatch.setattr(execute.compose, "logs", lambda c, tail=400: "")
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")
    monkeypatch.setattr(_dataplane, "run_pyspark", pyspark)
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", bind(op, {})),), root=BASE,
        registry=Registry(inventory, list(family_registry.discover())),
        evidence=CapabilityEvidence(), jars_dir=Path("/nonexistent"), repo=REPO,
        initial_format=2, expectations=er.load(REPO))


def test_executor_disabled_registered_rejection_without_mutation(monkeypatch):
    result = _run(monkeypatch, "SCHEMA.schema_merge_disabled", property_set=False,
                  program=lambda w: SqlResult(1, "", PYSPARK_ARITY, []))
    step = result.steps[0]
    assert step.verdict == v.PASS_EXPECTED_REJECTION
    assert step.grading["expectation_id"] == "ER-SCHEMA-006"


def test_executor_disabled_with_another_error_is_not_expected(monkeypatch):
    result = _run(monkeypatch, "SCHEMA.schema_merge_disabled", property_set=False,
                  program=lambda w: SqlResult(1, "", "java.lang.RuntimeException: boom\n", []))
    assert result.steps[0].verdict != v.PASS_EXPECTED_REJECTION


def test_executor_disabled_that_succeeds_is_never_a_pass(monkeypatch):
    result = _run(monkeypatch, "SCHEMA.schema_merge_disabled", property_set=False,
                  program=lambda w: SqlResult(0, "", "", []))
    assert result.steps[0].verdict not in (v.PASS_SUPPORTED, v.PASS_EXPECTED_REJECTION)


def test_executor_add_passes_on_truth_and_catches_a_wrong_field_id(monkeypatch):
    adapter = _adapter("SCHEMA.schema_merge_add")
    after = adapter.expected_effect(BASE, {}, "success").state
    rows = after.table.rows.as_dicts()
    ok = _run(monkeypatch, "SCHEMA.schema_merge_add", program=lambda w: SqlResult(0, "", "", []),
              metadata_after=after, rows_after=rows)
    assert ok.steps[0].verdict == v.PASS_SUPPORTED, ok.steps[0].grading
    # Mutation: the server assigned the new column a reused id 3 -> metadata oracle fails.
    from iceberg_compat.planner.state import SchemaField
    wrong_fields = tuple(f if f.name != "extra" else SchemaField(3, "extra", "string")
                         for f in after.table.schema.fields)
    wrong = after.with_table(replace(after.table, schema=replace(after.table.schema,
                                                                 fields=wrong_fields)))
    bad = _run(monkeypatch, "SCHEMA.schema_merge_add", program=lambda w: SqlResult(0, "", "", []),
               metadata_after=wrong, rows_after=rows)
    assert bad.steps[0].verdict == v.FAIL_CORRECTNESS


def test_executor_add_with_old_rows_not_null_fails(monkeypatch):
    adapter = _adapter("SCHEMA.schema_merge_add")
    after = adapter.expected_effect(BASE, {}, "success").state
    rows = [dict(r, extra="leak") if r["id"] == 1 else r for r in after.table.rows.as_dicts()]
    bad = _run(monkeypatch, "SCHEMA.schema_merge_add", program=lambda w: SqlResult(0, "", "", []),
               metadata_after=after, rows_after=rows)
    assert bad.steps[0].verdict == v.FAIL_CORRECTNESS


def test_executor_blocks_when_the_property_does_not_take(monkeypatch):
    result = _run(monkeypatch, "SCHEMA.schema_merge_add", property_set=False,
                  program=lambda w: SqlResult(0, "", "", []))
    assert result.steps[0].verdict == v.BLOCKED_FIXTURE
