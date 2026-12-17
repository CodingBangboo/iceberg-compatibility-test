"""Phase 4 Step 4, Batch B: SCHEMA / TYPE / PART / SORT / FORMAT adapters.

What is pinned here, without Docker:

* the effect models predict Iceberg's metadata rules (field ids, spec-id reuse,
  partition field-id recycling, V1 void transforms, sort-order reuse, the write
  distribution property) as cited from source in the adapters;
* the independent partition-value computation reproduces the Iceberg spec's own test
  vectors (Appendix B);
* the metadata oracle passes a correct expectation, and catches a wrong one (the
  per-family mutation tests), refuses unknown keys and never passes a delta it
  cannot compute;
* the executor hook grades a metadata mismatch FAIL_CORRECTNESS through the real
  `execute_plan` (I/O faked), and adapters without the hook are untouched;
* every one of the 81 operations is an adapter or has exactly one disposition;
* the expected-rejection entries match what the adapters actually compile.
"""

from __future__ import annotations

import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from iceberg_compat.adapters import registry as family_registry
from iceberg_compat.adapters.families import _evolution as evo
from iceberg_compat.adapters.spark import SqlResult
from iceberg_compat.oracles import metadata_facts as mf
from iceberg_compat.planner.operations import CapabilityEvidence, CreateNamespace, Registry, bind
from iceberg_compat.planner.workloads import Policy, initial_state, load_curated
from iceberg_compat.runner import execute
from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]
FAMILIES = ("SCHEMA", "TYPE", "PART", "SORT", "FORMAT")


def _ops() -> list[dict]:
    return json.loads((REPO / "spec/phase1/operations.json").read_text())


def _reg() -> Registry:
    return Registry([o["operation_id"] for o in _ops()])


def _run(state, *steps):
    """Apply (op, args) steps through the adapters' own models."""
    reg = _reg()
    for op, args in steps:
        adapter = reg.get(op)
        if args is None:
            args = list(adapter.parameter_domain(state, Policy()))[0]
        decision = adapter.structural_precondition(state, args)
        assert decision.is_applicable, (op, decision.reason)
        state = adapter.expected_effect(state, args, "success").state
        assert state is not None, op
    return state


def _facts(state) -> dict:
    return evo.facts_from_state(state)


# ---------------------------------------------------------------------------
# Inventory accounting
# ---------------------------------------------------------------------------

def test_every_batch_b_operation_is_an_adapter_or_has_one_disposition():
    ours = {o["operation_id"] for o in _ops() if o["category"] in FAMILIES}
    assert len(ours) == 81
    adapters = {a.operation_id for a in family_registry.discover()} & ours
    dispositions = json.loads(
        (REPO / "spec/reconciliation/batches/batch-b-dispositions.json").read_text())["dispositions"]
    assert not adapters & set(dispositions), "an operation cannot be both"
    assert adapters | set(dispositions) == ours, "silent omission"
    allowed = {"NO_ADAPTER", "KNOWN_UNSUPPORTED", "BLOCKED_FIXTURE", "BLOCKED_ARTIFACT",
               "NOT_APPLICABLE", "UNKNOWN"}
    for op, record in dispositions.items():
        assert record["disposition"] in allowed, op
        assert len(record["evidence"]) > 40, f"{op}: disposition without evidence"
    # 60 + 3 after Step 4: SCHEMA.schema_merge_* moved from NO_ADAPTER to adapters on
    # the DataFrame route (harness-gap work; tests/unit/test_schema_merge.py).
    # + 13 by D20's Step 5 gap closure (nested, typed-key, V3 probes, UUID); the five
    # left are client-inexpressible types, a KMS and a transform with no Spark syntax.
    assert len(adapters) == 76 and len(dispositions) == 5


def test_negative_adapters_have_no_success_model():
    reg = _reg()
    base = initial_state(2, seeded=True)
    for op in ("SCHEMA.add_duplicate", "SCHEMA.rename_conflict", "SCHEMA.tighten_required",
               "SCHEMA.identifier_optional", "TYPE.case_collision", "FORMAT.format_downgrade"):
        adapter = reg.get(op)
        args = list(adapter.parameter_domain(base, Policy()))[0]
        assert adapter.structural_precondition(base, args).is_expected_negative, op
        assert adapter.expected_effect(base, args, "success").is_unknown, op
        assert adapter.expected_effect(base, args, "expected_rejection").state == base, op


# ---------------------------------------------------------------------------
# Effect models (SCHEMA, TYPE)
# ---------------------------------------------------------------------------

def test_add_optional_gets_a_fresh_id_and_old_rows_read_null():
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.add_optional", None))
    field = after.table.schema.by_name("c_add")
    assert field.field_id == 5 and not field.required
    assert all(r["c_add"] is None for r in after.table.rows.as_dicts())
    assert _facts(after)["last_column_id"] == 5


def test_add_first_and_after_positions_keep_existing_ids():
    base = initial_state(2, seeded=True)
    first = _run(base, ("SCHEMA.add_first", None))
    assert [f.name for f in first.table.schema.fields][0] == "c_first"
    after = _run(base, ("SCHEMA.add_after", None))
    assert [(f.name, f.field_id) for f in after.table.schema.fields] == [
        ("id", 1), ("c_after", 5), ("p", 2), ("v", 3), ("note", 4)]


def test_drop_readd_never_reuses_the_retired_id():
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.drop_readd", None))
    assert after.table.schema.by_name("note").field_id == 5
    assert all(r["note"] is None for r in after.table.rows.as_dicts())
    expectation = _reg().get("SCHEMA.drop_readd").metadata_expectation(base, after, {"name": "note"})
    assert expectation["after"]["field_ids_absent"] == [4]


def test_rename_keeps_the_field_id_and_binds_declared_parameters():
    reg = _reg()
    adapter = reg.get("SCHEMA.rename_top")
    assert adapter.declared_parameter_map == {"column": "from", "new_name": "to"}
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.rename_top", {"from": "p", "to": "p_new"}))
    assert after.table.schema.by_name("p_new").field_id == 2


def test_promote_int_writes_values_only_a_long_can_hold():
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.promote_int", None))
    assert after.table.schema.by_name("v").type == "long"
    assert after.table.schema.by_name("v").field_id == 3
    values = {r["v"] for r in after.table.rows.as_dicts()}
    assert {10, 20, 30, 40, 2147483648, -2147483649} <= values


def test_typed_columns_feed_promotions_and_round_trips():
    base = initial_state(2, seeded=True)
    with_float = _run(base, ("SCHEMA.add_optional", {"name": "c_flt", "type": "float"}))
    promoted = _run(with_float, ("SCHEMA.promote_float", None))
    assert promoted.table.schema.by_name("c_flt").type == "double"
    rt = _run(with_float, ("TYPE.float_special", None))
    assert {"NaN", "Infinity", "-Infinity"} <= {r["c_flt"] for r in rt.table.rows.as_dicts()}
    with_dec = _run(base, ("SCHEMA.add_optional", {"name": "c_dec", "type": "decimal(9,2)"}))
    assert _run(with_dec, ("SCHEMA.promote_decimal", None)).table.schema.by_name(
        "c_dec").type == "decimal(12,2)"
    reg = _reg()
    narrow = reg.get("SCHEMA.change_decimal_scale")
    assert narrow.structural_precondition(with_dec, {"column": "c_dec"}).is_expected_negative
    assert narrow.compile(with_dec, {"column": "c_dec"}, "A")[0].endswith("TYPE DECIMAL(9,3)")


def test_spark_json_forms_for_type_round_trips():
    from datetime import datetime, timezone
    assert evo.json_timestamp_utc(datetime(2024, 2, 29, 23, 59, 59, 999000, tzinfo=timezone.utc)) \
        == "2024-02-29T23:59:59.999Z"
    assert evo.json_timestamp_ntz(datetime(1970, 1, 1)) == "1970-01-01T00:00:00.000"
    assert evo.json_binary(b"\x00\xff\x7f\x80") == "AP9/gA=="


def test_identifier_set_and_drop():
    base = initial_state(2, seeded=True)
    with_id = _run(base, ("SCHEMA.identifier_single", None))
    assert _facts(with_id)["identifier_field_ids"] == [1]
    # An identifier must stay required: relax_required no longer applies to it.
    assert not list(_reg().get("SCHEMA.relax_required").parameter_domain(with_id, Policy()))
    dropped = _run(with_id, ("SCHEMA.identifier_drop", None))
    assert _facts(dropped)["identifier_field_ids"] == []


# ---------------------------------------------------------------------------
# PART: spec ids, field ids, V1 vs V2, partition values
# ---------------------------------------------------------------------------

def test_iceberg_spec_appendix_b_hash_vectors():
    # Iceberg spec, Appendix B "32-bit Hash Requirements".
    assert evo.bucket_hash(34) == 2017239379
    assert evo.bucket_hash("iceberg") == 1210000089
    assert evo.truncate_int(-1, 10) == -10 and evo.truncate_int(1, 10) == 0
    assert evo.human_partition_value("truncate[3]", "iceberg") == "ice"


def test_v2_drop_reuses_spec_0_and_readd_recycles_the_field_id():
    base = initial_state(2, seeded=True)
    added = _run(base, ("PART.add_identity", None))
    assert _facts(added)["default_spec_id"] == 1
    assert _facts(added)["current_spec_fields"] == [
        {"name": "p", "transform": "identity", "source-id": 2, "field-id": 1000}]
    dropped = _run(added, ("PART.drop", None))
    assert _facts(dropped)["default_spec_id"] == 0 and _facts(dropped)["spec_ids"] == [0, 1]
    readded = _run(dropped, ("PART.add_identity", None))
    assert _facts(readded)["default_spec_id"] == 1  # identical spec: id reused
    assert _facts(readded)["current_spec_fields"][0]["field-id"] == 1000


def test_v1_drop_voids_the_field_and_makes_a_new_spec():
    base = initial_state(1, seeded=True)
    dropped = _run(base, ("PART.add_identity", None), ("PART.drop", None))
    assert _facts(dropped)["default_spec_id"] == 2
    assert _facts(dropped)["current_spec_fields"] == [
        {"name": "p", "transform": "void", "source-id": 2, "field-id": 1000}]


def test_add_and_create_use_different_default_partition_names():
    base = initial_state(2, seeded=True)
    bucket = _run(base, ("PART.add_bucket", None))
    assert _facts(bucket)["current_spec_fields"][0]["name"] == "id_bucket_4"
    ns = CreateNamespace().expected_effect(initial_state(2), {}, "success").state
    created = _run(ns, ("PART.create_bucket", {"format_version": 2}))
    assert _facts(created)["current_spec_fields"] == [
        {"name": "id_bucket", "transform": "bucket[4]", "source-id": 1, "field-id": 1000}]
    expectation = _reg().get("PART.create_bucket").metadata_expectation(
        ns, created, {"format_version": 2})
    dirs = expectation["after"]["new_data_files_under"]
    # ids 1, 2, 3, 34: bucket(34) = 2017239379 % 4 = 3 (Appendix B value).
    assert "/data/id_bucket=3/" in dirs


def test_rename_source_keeps_spec_and_source_id():
    base = initial_state(2, seeded=True)
    part = _run(base, ("PART.add_identity", None))
    renamed = _run(part, ("PART.rename_source", None))
    assert _facts(renamed)["current_spec_fields"] == _facts(part)["current_spec_fields"]
    assert _facts(renamed)["default_spec_id"] == 1


def test_multi_spec_read_needs_files_under_two_specs():
    reg = _reg()
    base = initial_state(2, seeded=True)
    part = _run(base, ("PART.add_identity", None))
    assert not list(reg.get("PART.multi_spec_read").parameter_domain(part, Policy()))
    written = _run(part, ("PART.multi_spec_write", None))
    args = list(reg.get("PART.multi_spec_read").parameter_domain(written, Policy()))[0]
    sql = reg.get("PART.multi_spec_read").compile(written, args, "A")[0]
    assert "<=> 'b'" in sql and "NOT (p <=> 'b')" in sql and "UNION ALL" in sql


# ---------------------------------------------------------------------------
# SORT
# ---------------------------------------------------------------------------

def test_sort_order_ids_reuse_and_distribution_property():
    base = initial_state(2, seeded=True)
    g = _run(base, ("SORT.global", None))
    assert _facts(g)["default_sort_order_id"] == 1
    assert _facts(g)["properties"] == {"write.distribution-mode": "range"}
    assert _facts(g)["sort_order_fields"] == [
        {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]
    r = _run(g, ("SORT.replace", None))
    assert _facts(r)["default_sort_order_id"] == 2 and _facts(r)["sort_order_ids"] == [0, 1, 2]
    assert _facts(r)["sort_order_fields"][0]["null-order"] == "nulls-last"  # DESC default
    c = _run(g, ("SORT.clear", None))
    assert _facts(c)["default_sort_order_id"] == 0
    assert _facts(c)["properties"]["write.distribution-mode"] == "none"


def test_locally_ordered_leaves_the_distribution_property_alone():
    base = initial_state(2, seeded=True)
    local = _run(base, ("SORT.local", None))
    exp = _reg().get("SORT.local").metadata_expectation(base, local, {"order": "id"})
    assert exp["after"]["properties"] == {"write.distribution-mode": None}


def test_distributed_by_partition_without_order_clears_the_order():
    base = initial_state(2, seeded=True)
    state = _run(base, ("SORT.global", None), ("PART.add_identity", None),
                 ("SORT.partition_distribution", None))
    assert _facts(state)["default_sort_order_id"] == 0
    assert _facts(state)["properties"]["write.distribution-mode"] == "hash"


# ---------------------------------------------------------------------------
# FORMAT: explicit evolution only
# ---------------------------------------------------------------------------

def test_each_upgrade_binds_only_its_own_source_format():
    reg = _reg()
    v1, v2, v3 = (initial_state(f, seeded=True) for f in (1, 2, 3))
    up12, up23 = reg.get("FORMAT.upgrade_1_2"), reg.get("FORMAT.upgrade_2_3")
    assert list(up12.parameter_domain(v1, Policy())) == [{"to": 2}]
    assert not list(up12.parameter_domain(v2, Policy()))
    assert list(up23.parameter_domain(v2, Policy())) == [{"to": 3}]
    # Phase 3 bound upgrade_2_3 to 1 -> 2 on a V1 table; no longer.
    assert not list(up23.parameter_domain(v1, Policy()))
    assert not up23.structural_precondition(v1, {"to": 2}).is_applicable
    assert not list(up23.parameter_domain(v3, Policy()))


def test_format_evolution_v1_to_v3_keeps_initial_format():
    v1 = initial_state(1, seeded=True)
    state = _run(v1, ("FORMAT.upgrade_1_2", None), ("FORMAT.upgrade_2_3", None))
    assert state.table.format_version == 3 and state.initial_format == 1
    assert state.table.rows == v1.table.rows


def test_v2_delete_after_upgrade_needs_an_explicitly_upgraded_v1_table():
    reg = _reg()
    adapter = reg.get("FORMAT.v2_delete_after_upgrade")
    assert not list(adapter.parameter_domain(initial_state(2, seeded=True), Policy()))
    upgraded = _run(initial_state(1, seeded=True), ("FORMAT.upgrade_1_2", None))
    after = _run(upgraded, ("FORMAT.v2_delete_after_upgrade", None))
    exp = adapter.metadata_expectation(upgraded, after, list(adapter.parameter_domain(upgraded, Policy()))[0])
    assert exp["after"]["new_object_kinds"] == {"delete_file": 1}
    assert exp["after"]["format_version"] == 2


def test_curated_format_upgrade_compiles_at_v1():
    interactions = json.loads((REPO / "spec/phase2/interactions.json").read_text())
    workloads, rejections = load_curated(interactions, _reg(), Policy(), table_format=1)
    compiled = {w.origin_ids[0]: w for w in workloads}
    assert [a.operation_id for a in compiled["INT.format_upgrade"].actions] == [
        "FORMAT.upgrade_1_2", "FORMAT.v2_delete_after_upgrade"]


# ---------------------------------------------------------------------------
# Metadata oracle (pure) + per-family mutation tests
# ---------------------------------------------------------------------------

def _metadata_for(state) -> dict:
    """A metadata.json written the way Iceberg writes it, from an independent
    description of the state (the shape is from the Iceberg spec, not our model)."""
    f = _facts(state)
    fields = [{"id": x["id"], "name": x["name"], "required": x["required"],
               "type": x.get("type", "string"), **({"doc": x["doc"]} if "doc" in x else {})}
              for x in f["fields"]]
    specs = [{"spec-id": sid, "fields": [
        {"name": n, "transform": t, "source-id": s, "field-id": fid} for n, t, s, fid in spec]}
        for sid, spec in sorted(evo.all_specs(state.table).items())]
    orders = {0: ()}
    orders.update(dict(evo.evo(state.table).sort_orders))
    return {
        "format-version": f["format_version"], "table-uuid": "u-1",
        # One schema entry per schema change the model counted (older ones elided).
        "current-schema-id": state.table.schema.schema_id,
        "schemas": [{"schema-id": i, "fields": []} for i in range(state.table.schema.schema_id)]
        + [{"schema-id": state.table.schema.schema_id, "fields": fields,
            "identifier-field-ids": f["identifier_field_ids"]}],
        "last-column-id": f["last_column_id"], "default-spec-id": f.get("default_spec_id", 0),
        "partition-specs": specs, "default-sort-order-id": f["default_sort_order_id"],
        "sort-orders": [{"order-id": oid, "fields": [
            {"source-id": s, "transform": t, "direction": d, "null-order": n}
            for s, t, d, n in order]} for oid, order in sorted(orders.items())],
        "properties": f.get("properties", {}), "snapshots": [],
    }


FAMILY_CASES = {
    "SCHEMA": [("SCHEMA.drop_readd", None)],
    "TYPE": [("SCHEMA.add_optional", {"name": "c_bin", "type": "binary"}), ("TYPE.binary", None)],
    "PART": [("PART.add_identity", None), ("PART.add_bucket", None)],
    "SORT": [("SORT.null_order", None)],
    "FORMAT": [("FORMAT.upgrade_2_3", None)],
}


@pytest.mark.parametrize("family", sorted(FAMILY_CASES))
def test_metadata_oracle_passes_truth_and_catches_a_mutation(family):
    """One mutation test per family: the same oracle that passes the true metadata
    must fail when the expectation is deliberately wrong (WG-13 style)."""
    base = initial_state(2, seeded=True)
    after = _run(base, *FAMILY_CASES[family])
    expected = _facts(after)
    observed = mf.observe(_metadata_for(after))
    assert mf.check(expected, observed)["passed"], mf.check(expected, observed)
    wrong = mf.check(mf.mutate(expected), observed)
    assert not wrong["passed"] and wrong["mismatches"]


def test_metadata_oracle_catches_a_reassigned_field_id_on_rename():
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.rename_top", None))
    meta = _metadata_for(after)
    meta["schemas"][-1]["fields"][2]["id"] = 6  # a "rename" that re-assigned the id
    result = mf.check(_facts(after), mf.observe(meta))
    assert not result["passed"]
    assert result["mismatches"][0]["key"] == "fields"


def test_metadata_oracle_refuses_unknown_keys_and_uncomputable_deltas():
    with pytest.raises(mf.MetadataOracleError):
        mf.check({"field_idz": [1]}, {})
    result = mf.check({"schemas_added": 1}, {"schema_count": 2}, before=None)
    assert not result["passed"]
    result = mf.check({"new_data_files_under": ["/data/p=a/"]}, {}, object_delta=None)
    assert not result["passed"]


def test_new_data_files_must_all_lie_under_expected_partitions():
    good = {"added": ["wg/t/data/p=a/00000-x.parquet", "wg/t/metadata/v3.metadata.json"]}
    stray = {"added": ["wg/t/data/p=a/0.parquet", "wg/t/data/p=zz/1.parquet"]}
    want = {"new_data_files_under": ["/data/p=a/"]}
    assert mf.check(want, {}, object_delta=good)["passed"]
    assert not mf.check(want, {}, object_delta=stray)["passed"]
    assert not mf.check(want, {}, object_delta={"added": []})["passed"]


def test_evaluate_fails_when_the_fixture_does_not_match_the_model():
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.add_optional", None))
    expectation = _reg().get("SCHEMA.add_optional").metadata_expectation(
        base, after, {"name": "c_add", "type": "string"})
    wrong_fixture = _metadata_for(after)  # the "before" table already has c_add
    before = {"errors": [], "catalog_db_pointer": "m1", "observed": mf.observe(wrong_fixture),
              "objects": []}
    after_cap = {"errors": [], "catalog_db_pointer": "m2",
                 "observed": mf.observe(_metadata_for(after)), "objects": []}
    record = mf.evaluate(expectation, before, after_cap)
    assert not record["passed"] and not record["results"]["before"]["passed"]


# ---------------------------------------------------------------------------
# Executor hook (real execute_plan, I/O faked)
# ---------------------------------------------------------------------------

def _install(monkeypatch, rows, metadata_seq, calls):
    def run_sql(container, statements, jars, **kw):
        if statements.strip().startswith("SELECT"):
            return SqlResult(0, "", "", [dict(r) for r in rows])
        calls.append(statements)
        return SqlResult(0, "", "", [])

    def capture_commit(ctx, table, namespace):
        return {"table": table, "errors": [], "catalog_db_pointer": "m", "table_exists": True,
                "rest_pointer": "m", "snapshot_ids": [1], "objects": []}

    def capture_meta(ctx, namespace, table):
        calls.append("metadata-capture")
        return metadata_seq.pop(0)

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state", capture_commit)
    monkeypatch.setattr(execute.metadata_facts, "capture", capture_meta)
    monkeypatch.setattr(execute.compose, "logs", lambda c, tail=400: "x\n" * len(calls))
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")


def _exec(root, action, **kw):
    return execute.execute_plan(
        StackContext(client_release="1.12.0", server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", action),), root=root, registry=_reg(),
        evidence=CapabilityEvidence(), jars_dir=Path("."), repo=REPO, initial_format=2, **kw)


def _cap(state, pointer):
    return {"errors": [], "catalog_db_pointer": pointer,
            "observed": mf.observe(_metadata_for(state)), "objects": []}


def test_hook_passes_when_rows_and_metadata_agree(monkeypatch):
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.add_optional", None))
    calls: list = []
    _install(monkeypatch, after.table.rows.as_dicts(), [_cap(base, "m1"), _cap(after, "m2")], calls)
    result = _exec(base, bind("SCHEMA.add_optional", {"name": "c_add", "type": "string"}))
    step = result.steps[0]
    assert step.verdict == "PASS_SUPPORTED", step.reason
    oracle = step.grading["metadata_oracle"]
    assert oracle["passed"] and oracle["results"]["before"]["passed"]


def test_hook_fails_a_silently_wrong_field_id(monkeypatch):
    base = initial_state(2, seeded=True)
    after = _run(base, ("SCHEMA.add_optional", None))
    wrong = _cap(after, "m2")
    wrong["observed"]["fields"][-1]["id"] = 4  # server reused a retired/other id
    calls: list = []
    _install(monkeypatch, after.table.rows.as_dicts(), [_cap(base, "m1"), wrong], calls)
    result = _exec(base, bind("SCHEMA.add_optional", {"name": "c_add", "type": "string"}))
    assert result.steps[0].verdict == "FAIL_CORRECTNESS"
    assert result.steps[0].comparison["match"] is True  # rows alone would have passed


def test_hook_mutation_flag_perturbs_the_metadata_expectation(monkeypatch):
    base = initial_state(2, seeded=True)
    after = _run(base, ("SORT.global", None))
    calls: list = []
    _install(monkeypatch, after.table.rows.as_dicts(), [_cap(base, "m1"), _cap(after, "m2")], calls)
    result = _exec(base, bind("SORT.global", {"order": "id"}), inject_wrong_expectation=True)
    assert result.steps[0].verdict == "FAIL_CORRECTNESS"
    assert not result.steps[0].grading["metadata_oracle"]["passed"]


def test_adapters_without_the_hook_never_capture_metadata(monkeypatch):
    base = initial_state(2, seeded=True)
    after = _run(base, ("WRITE.insert_values", None))
    calls: list = []
    _install(monkeypatch, after.table.rows.as_dicts(), [], calls)
    result = _exec(base, bind("WRITE.insert_values", {"batch": 1, "start_id": 5}))
    assert result.steps[0].verdict == "PASS_SUPPORTED"
    assert "metadata-capture" not in calls
    assert "metadata_oracle" not in (result.steps[0].grading or {})


# ---------------------------------------------------------------------------
# Expected rejections: registered, and consistent with what the adapters compile
# ---------------------------------------------------------------------------

def test_batch_b_expected_rejections_load_and_match_the_compiled_variants():
    registry = er.load(REPO)
    # Step 8's V4 entries (ER-*-V4-*) are pinned in tests/unit/test_v4_lane.py.
    ours = {e.id: e for e in registry.expectations if e.source.split("/")[-1] in (
        "schema.json", "part.json", "format.json", "type.json") and "-V4-" not in e.id}
    assert sorted(ours) == ["ER-FORMAT-001", "ER-FORMAT-002", "ER-FORMAT-003", "ER-PART-001",
                            "ER-SCHEMA-001",
                            "ER-SCHEMA-002", "ER-SCHEMA-003", "ER-SCHEMA-004", "ER-SCHEMA-005",
                            "ER-SCHEMA-006", "ER-SCHEMA-007", "ER-TYPE-001"]
    # ER-SCHEMA-006 (schema_merge_disabled) runs on the DataFrame route, not through the
    # Batch B driver; its match is pinned in tests/unit/test_schema_merge.py.
    ours.pop("ER-SCHEMA-006")
    # ER-SCHEMA-007 (identifier_float, D20) is a data-plane adapter on the typed-key
    # auxiliary table; its match is pinned in tests/unit/test_d20_step5.py.
    ours.pop("ER-SCHEMA-007")
    sys.path.insert(0, str(REPO / "scripts"))
    import batch_b_execute as driver
    from iceberg_compat.planner import plan as plan_mod

    inputs = plan_mod.load_inputs(REPO)
    by_op = {}
    for fmt in (2, 3):
        entries, _ = driver.build_entries(sorted(driver.CASES), client="1.12.0", server="1.12.0",
                                          table_format=fmt, capability_policy="observe",
                                          inputs=inputs)
        for entry in entries:
            for kind, action in entry["schedule"]:
                if kind == "operation":
                    by_op.setdefault((action.operation_id, fmt), action)
    for expectation in ours.values():
        for op in expectation.operations:
            formats = expectation.table_formats or (2,)
            for fmt in formats:
                action = by_op[(op, fmt)]
                assert expectation.applies(client="1.12.0", server="1.12.0", operation=op,
                                           table_format=fmt)
                args = action.arg_dict
                # The message names exactly what the adapter binds.
                for value in args.values():
                    if isinstance(value, str) and len(value) <= 6 and value.isidentifier():
                        if f"`{value}`" in expectation.message or f" {value} " in expectation.message:
                            break
                else:
                    if op not in ("FORMAT.format_downgrade", "PART.invalid_transform"):
                        pytest.fail(f"{expectation.id}: message does not name a bound argument {args}")


def test_tighten_required_is_deliberately_not_registered():
    registry = er.load(REPO)
    assert not registry.find(client="1.12.0", server="1.12.0",
                             operation="SCHEMA.tighten_required", table_format=2)


# ---------------------------------------------------------------------------
# Driver: every case admits through the real planner functions (no Docker)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", [1, 2, 3])
def test_every_driver_case_admits(fmt):
    sys.path.insert(0, str(REPO / "scripts"))
    import batch_b_execute as driver
    from iceberg_compat.planner import plan as plan_mod

    entries, skipped = driver.build_entries(
        sorted(driver.CASES), client="1.12.0", server="1.12.0", table_format=fmt,
        capability_policy="observe", inputs=plan_mod.load_inputs(REPO))
    bad = [(n, r) for n, r in skipped if "formats" not in r]
    assert not bad, bad
    for entry in entries:
        assert entry["obligation"].status.startswith("ADMITTED")
        assert entry["obligation"].case_id, "a case id needs resolved pins"


def test_decimal_type_spelling_from_real_metadata_is_canonicalised():
    """RL-B-010: Iceberg writes 'decimal(9, 2)' (MEASURED in run-p4b-smoke-c1120-s1120-v2);
    the model says 'decimal(9,2)'. Same type must match; a different scale must not."""
    meta = {"format-version": 2, "current-schema-id": 0, "schemas": [{"schema-id": 0, "fields": [
        {"id": 5, "name": "c_dec", "required": False, "type": "decimal(9, 2)"}]}]}
    observed = mf.observe(meta)
    assert mf.check({"fields": [{"id": 5, "name": "c_dec", "type": "decimal(9,2)"}]}, observed)["passed"]
    assert not mf.check({"fields": [{"id": 5, "name": "c_dec", "type": "decimal(9,3)"}]},
                        observed)["passed"]
