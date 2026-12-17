"""Phase 4 Step 4, Batch C: SNAP / REF / META adapters, the history oracle, the hooks.

Positive controls, negative controls and mutation tests for each family, against
synthetic metadata.json documents (the oracle is a pure function of the two
documents and the step output), plus regression tests for the three opt-in
framework changes (RL-C-001..003). Live evidence is in docs/phase4/batches/batch-c.md.
"""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from pathlib import Path

import pytest

from iceberg_compat.adapters import registry
from iceberg_compat.adapters.families import _history as h
from iceberg_compat.adapters.families import meta as meta_family
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner.operations import CapabilityEvidence, Registry, bind
from iceberg_compat.planner.workloads import Policy, explore, initial_state
from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.runner import metadata_tables
from iceberg_compat.runner import v4_verdicts as v

REPO = Path(__file__).resolve().parents[2]
FAMILIES = ("SNAP", "REF", "META")


def inventory() -> list[dict]:
    return json.loads((REPO / "spec/phase1/operations.json").read_text())


def batch_ops() -> list[str]:
    return [o["operation_id"] for o in inventory() if o["category"] in FAMILIES]


def adapters() -> dict:
    return {a.operation_id: a for a in registry.discover()}


ROOT = initial_state(2, seeded=True)


# ---------------------------------------------------------------- synthetic metadata

def snap(sid, parent, op="append", ts=None, **summary) -> dict:
    return {"snapshot-id": sid, "parent-snapshot-id": parent, "timestamp-ms": ts or sid,
            "summary": {"operation": op, **{k.replace("_", "-"): str(v)
                                            for k, v in summary.items()}},
            "manifest-list": f"s3://warehouse/wg/t/metadata/snap-{sid}.avro"}


def meta_doc(snapshots, log, refs, uuid="u-1", **extra) -> dict:
    current = refs.get("main", {}).get("snapshot-id")
    return {"table-uuid": uuid, "location": "s3://warehouse/wg/t",
            "current-snapshot-id": current, "snapshots": snapshots,
            "snapshot-log": [{"snapshot-id": s, "timestamp-ms": s} for s in log],
            "refs": refs, **extra}


def branch(sid, **kw) -> dict:
    return {"snapshot-id": sid, "type": "branch", **kw}


def tag(sid, **kw) -> dict:
    return {"snapshot-id": sid, "type": "tag", **kw}


BASE_SNAPS = [snap(11, None, total_data_files=1, total_records=2, added_data_files=1),
              snap(22, 11, total_data_files=2, total_records=4, added_data_files=1)]
BASE_META = meta_doc(BASE_SNAPS, [11, 22], {"main": branch(22)})
BASE_IDS = {"s1": 11, "s2": 22}


def runtime_for(adapter, ids=None, rows_at=None) -> dict:
    table, fx = h.apply_fixture_model(adapter.args().get("fixture"), ROOT.table)
    return {"ids": dict(ids or BASE_IDS), "rows_at": dict(rows_at or fx.rows_at),
            "snapshots": {}, "ref_types": fx.ref_types}


def evaluate(op_id, meta_before, meta_after, ids, stdout="", objects=None, pointer=None):
    adapter = adapters()[op_id]
    args = adapter.args()
    table, fx = h.apply_fixture_model(args.get("fixture"), ROOT.table)
    before = ROOT.with_table(table)
    runtime = {"ids": ids, "rows_at": fx.rows_at, "snapshots": {}, "ref_types": fx.ref_types}
    after = adapter.expected_effect(before, dict(args, _runtime=runtime), "success").state
    return adapter.evaluate(before, after, args, meta_before, meta_after, runtime, stdout,
                            objects, pointer=pointer)


def failed(result) -> list[str]:
    return [c["check"] for c in result["checks"] if not c["passed"]]


# ---------------------------------------------------------------- inventory accounting

def test_every_batch_c_operation_has_an_adapter_in_its_family_module():
    found = registry.families()
    ops = batch_ops()
    assert len(ops) == 46
    for family in FAMILIES:
        expected = sorted(o for o in ops if o.startswith(family + "."))
        assert list(found[family]) == expected, family


@pytest.mark.parametrize("fmt", [1, 2, 3])
def test_every_adapter_binds_one_atomic_probe_from_the_seeded_root(fmt):
    root = initial_state(fmt, seeded=True)
    floors = {o["operation_id"]: o["format_constraint"]["minimum_candidate"] for o in inventory()}
    for op in batch_ops():
        domain = list(adapters()[op].parameter_domain(root, Policy()))
        if op == "META.files_v1":
            assert len(domain) == (1 if fmt == 1 else 0)
        elif floors[op] > fmt:
            assert domain == [], op
        else:
            assert len(domain) == 1, op
            # typed parameters: plain scalars, never a list (bindings are hashed)
            assert all(isinstance(v, (str, int)) for v in domain[0].values()), op


def test_fixture_bound_bindings_apply_only_at_the_seeded_base_root():
    adapter = adapters()["SNAP.rollback_id"]
    assert adapter.parameter_domain(ROOT, Policy())
    moved = ROOT.with_table(h.append(ROOT.table, [h.row(5, "c", 50, None)]))
    assert list(adapter.parameter_domain(moved, Policy())) == []
    assert not adapter.structural_precondition(moved, adapter.args()).is_applicable
    # Same token shape from the EMPTY root (two inserts) is not the base root.
    empty = initial_state(2, seeded=False)
    from iceberg_compat.planner.operations import CreateNamespace, CreateTable, InsertValues

    for a, args in ((CreateNamespace(), {}), (CreateTable(), {"format_version": 2}),
                    (InsertValues(), {"start_id": 1}), (InsertValues(), {"start_id": 2})):
        empty = a.expected_effect(empty, args, "success").state
    assert [t.token for t in empty.table.snapshot_history] == ["s1", "s2"]
    assert not h.is_base_root(empty)


def test_negative_variants_are_expected_negatives_each_with_one_registered_expectation():
    registry_ = er.load(REPO)
    negatives = {op for op, a in adapters().items()
                 if op.split(".")[0] in FAMILIES and getattr(a, "negative", False)}
    assert negatives == {"REF.branch_missing", "REF.branch_duplicate", "REF.tag_write",
                         "REF.main_drop", "SNAP.rollback_nonancestor", "SNAP.cherry_duplicate",
                         "SNAP.fast_forward_diverged"}
    for op in negatives:
        decision = adapters()[op].structural_precondition(ROOT, adapters()[op].args())
        assert decision.is_expected_negative
        matching = [e for e in registry_.expectations if op in e.operations]
        assert len(matching) == 1, op
        assert matching[0].basis_class == "explicit_guard_in_source"
        assert matching[0].registered["origin"] == "pre_observation"


def test_no_meta_operation_is_an_expected_rejection_f01_is_a_failure():
    """F-01's Jetty rejection is FAIL_COMPATIBILITY, never PASS_EXPECTED_REJECTION."""
    registry_ = er.load(REPO)
    assert not [e for e in registry_.expectations
                if any(op.startswith("META.") for op in e.operations)]
    assert not (REPO / "spec/expected_rejections/meta.json").exists()
    msg = ['org.apache.iceberg.exceptions.BadRequestException: Malformed request: '
           '{"message":"Suspicious Path Character"}']
    for op in [o for o in batch_ops() if o.startswith("META.")]:
        decision = adapters()[op].declare_capability(ROOT, {}, CapabilityEvidence())
        assert decision.is_supported
        graded = v.classify_step(
            operation=op, client="1.10.1", server="1.12.0", succeeded=False, messages=msg,
            registry=registry_, mutation={"mutated": False}, table_format=2,
            claimed=v.CLAIM_SUPPORTED)
        assert graded["verdict"] == v.FAIL_COMPATIBILITY, op


def test_meta_adapters_reuse_the_f01_operation_table():
    for op in [o for o in batch_ops() if o.startswith("META.")]:
        assert adapters()[op].spec is metadata_tables.OPERATIONS[op]
    sql = adapters()["META.metadata_log"].target_sql("wg.t", {}, {}, {})[0]
    assert "wg.t.metadata_log_entries" in sql  # the Iceberg name, from OPERATIONS


# ---------------------------------------------------------------- token mapping

def test_token_mapping_is_consistent_and_detects_misalignment():
    ids, problems = h.map_tokens(ROOT.table, BASE_META)
    assert ids == BASE_IDS and problems == []
    shifted = meta_doc(BASE_SNAPS, [11, 22, 22], {"main": branch(22)})
    assert h.map_tokens(ROOT.table, shifted)[1]
    # a rollback reuses a token: same token -> same id is required
    rolled = ROOT.with_table(h.move_main(ROOT.table, "s1", h.root_rows()["s1"], "rollback"))
    ok = meta_doc(BASE_SNAPS, [11, 22, 11], {"main": branch(11)})
    assert h.map_tokens(rolled.table, ok) == ({"s1": 11, "s2": 22}, [])
    bad = meta_doc(BASE_SNAPS, [11, 22, 22], {"main": branch(22)})
    assert any("two snapshots" in p for p in h.map_tokens(rolled.table, bad)[1])


# ---------------------------------------------------------------- REF: controls + mutations

def after_meta(refs_extra=None, snaps=None, log=None, main=22):
    refs = {"main": branch(main), **(refs_extra or {})}
    return meta_doc(snaps or BASE_SNAPS, log or [11, 22], refs)


def test_ref_branch_create_positive_negative_and_mutation():
    good = after_meta({"b_new": branch(22)})
    assert evaluate("REF.branch_create", BASE_META, good, BASE_IDS)["passed"]
    as_tag = after_meta({"b_new": tag(22)})                       # mutation: wrong type
    assert "ref b_new is a branch" in failed(evaluate("REF.branch_create", BASE_META, as_tag,
                                                      BASE_IDS))
    wrong = after_meta({"b_new": branch(11)})                     # mutation: wrong snapshot
    assert not evaluate("REF.branch_create", BASE_META, wrong, BASE_IDS)["passed"]
    missing = after_meta()                                        # negative: nothing created
    assert not evaluate("REF.branch_create", BASE_META, missing, BASE_IDS)["passed"]


def test_ref_retention_values_are_checked():
    ok = after_meta({"b_ret": branch(22, **{"max-ref-age-ms": 7 * 86_400_000,
                                            "min-snapshots-to-keep": 2,
                                            "max-snapshot-age-ms": 3 * 86_400_000})})
    assert evaluate("REF.branch_retention", BASE_META, ok, BASE_IDS)["passed"]
    off = copy.deepcopy(ok)
    off["refs"]["b_ret"]["min-snapshots-to-keep"] = 1
    assert failed(evaluate("REF.branch_retention", BASE_META, off, BASE_IDS)) == [
        "retention stored as requested: min-snapshots-to-keep"]


def tagged_metas():
    snaps = BASE_SNAPS + [snap(33, 22)]
    before = meta_doc(snaps, [11, 22, 33], {"main": branch(33), "fx_tag": tag(11)})
    return before, {"s1": 11, "s2": 22, "s3": 33}


def test_tag_replace_moves_only_the_tag_and_tag_if_leaves_it_alone():
    before, ids = tagged_metas()
    moved = copy.deepcopy(before)
    moved["refs"]["fx_tag"] = tag(22)
    assert evaluate("REF.tag_replace", before, moved, ids)["passed"]
    assert not evaluate("REF.tag_if", before, moved, ids)["passed"]   # mutation for tag_if
    assert evaluate("REF.tag_if", before, copy.deepcopy(before), ids)["passed"]
    main_moved = copy.deepcopy(moved)
    main_moved["refs"]["main"] = branch(22)
    main_moved["current-snapshot-id"] = 22
    assert not evaluate("REF.tag_replace", before, main_moved, ids)["passed"]


def test_branch_drop_requires_the_ref_to_be_gone():
    snaps = BASE_SNAPS + [snap(44, 22)]
    before = meta_doc(snaps, [11, 22], {"main": branch(22), "fx_branch": branch(44)})
    ids = {"s1": 11, "s2": 22, h.ref_token(h.BRANCH, 3): 44}
    gone = meta_doc(snaps, [11, 22], {"main": branch(22)})
    assert evaluate("REF.branch_drop", before, gone, ids)["passed"]
    assert not evaluate("REF.branch_drop", before, before, ids)["passed"]


def test_tag_create_phase3_binding_is_unchanged_and_now_has_an_oracle():
    a = adapters()["REF.tag_create"]
    assert list(a.parameter_domain(ROOT, Policy())) == [{"name": "audit"}]
    state = ROOT.with_table(h.append(ROOT.table, [h.row(5, "c", 50, None)]))
    assert list(a.parameter_domain(state, Policy())) == [{"name": "audit"}]  # natural binding
    after = a.expected_effect(ROOT, {"name": "audit"}, "success").state
    assert dict(after.table.refs)["audit"] == "s2"
    good = after_meta({"audit": tag(22)})
    runtime = {"ids": BASE_IDS, "rows_at": {}, "snapshots": {}}
    assert a.evaluate(ROOT, after, {"name": "audit"}, BASE_META, good, runtime, "")["passed"]
    wrong = after_meta({"audit": tag(11)})
    assert not a.evaluate(ROOT, after, {"name": "audit"}, BASE_META, wrong, runtime, "")["passed"]


# ---------------------------------------------------------------- SNAP: controls + mutations

def test_rollback_moves_main_back_without_a_new_snapshot():
    good = meta_doc(BASE_SNAPS, [11, 22, 11], {"main": branch(11)})
    out = "22\t11\n"
    assert evaluate("SNAP.rollback_id", BASE_META, good, BASE_IDS, out)["passed"]
    stayed = meta_doc(BASE_SNAPS, [11, 22], {"main": branch(22)})     # negative: no move
    assert not evaluate("SNAP.rollback_id", BASE_META, stayed, BASE_IDS, out)["passed"]
    extra = meta_doc(BASE_SNAPS + [snap(55, 11)], [11, 22, 55], {"main": branch(55)})
    assert not evaluate("SNAP.rollback_id", BASE_META, extra, BASE_IDS, out)["passed"]
    # mutation: procedure output disagrees with metadata.json
    assert not evaluate("SNAP.rollback_id", BASE_META, good, BASE_IDS, "22\t22\n")["passed"]


def test_rollback_time_picks_an_instant_strictly_between_the_ancestors():
    a = adapters()["SNAP.rollback_time"]
    rt = {"ids": BASE_IDS, "snapshots": {11: {"timestamp_ms": 1000}, 22: {"timestamp_ms": 1010}}}
    when = a.instant(rt, a.args())
    assert 1000 < when < 1010
    assert "1970-01-01 00:00:01.005" in a.target_sql("wg.t", a.args(), BASE_IDS, rt)[1]
    same = {"ids": BASE_IDS, "snapshots": {11: {"timestamp_ms": 7}, 22: {"timestamp_ms": 7}}}
    assert not all(c.passed for c in a.runtime_checks(same, a.args()))


def diverged_metas():
    audit = h.ref_token(h.AUDIT, 4)
    snaps = BASE_SNAPS + [snap(33, 22), snap(44, 11)]
    before = meta_doc(snaps, [11, 22, 33], {"main": branch(33), "fx_audit": branch(44)})
    return before, {"s1": 11, "s2": 22, "s3": 33, audit: 44}, audit, snaps


def test_cherry_pick_append_is_a_new_snapshot_with_source_id():
    before, ids, audit, snaps = diverged_metas()
    picked = snap(66, 33, source_snapshot_id=44)
    good = meta_doc(snaps + [picked], [11, 22, 33, 66],
                    {"main": branch(66), "fx_audit": branch(44)})
    assert evaluate("SNAP.cherry_append", before, good, ids)["passed"]
    no_source = copy.deepcopy(good)                                  # mutation
    no_source["snapshots"][-1]["summary"].pop("source-snapshot-id")
    assert failed(evaluate("SNAP.cherry_append", before, no_source, ids)) == [
        "new snapshot records source-snapshot-id = the picked snapshot"]
    fast_forwarded = meta_doc(snaps, [11, 22, 33, 44], {"main": branch(44),
                                                         "fx_audit": branch(44)})
    assert not evaluate("SNAP.cherry_append", before, fast_forwarded, ids)["passed"]


def test_set_current_moves_main_to_the_non_ancestor():
    before, ids, audit, snaps = diverged_metas()
    good = meta_doc(snaps, [11, 22, 33, 44], {"main": branch(44), "fx_audit": branch(44)})
    assert evaluate("SNAP.set_current", before, good, ids)["passed"]
    assert not evaluate("SNAP.set_current", before, before, ids)["passed"]


def test_publish_wap_fast_forwards_to_the_staged_snapshot():
    staged = snap(77, 22, wap_id="fxwap")
    staged["summary"]["wap.id"] = staged["summary"].pop("wap-id")
    before = meta_doc(BASE_SNAPS + [staged], [11, 22], {"main": branch(22)})
    ids = {"s1": 11, "s2": 22, "w_fxwap": 77}
    good = meta_doc(BASE_SNAPS + [staged], [11, 22, 77], {"main": branch(77)})
    assert evaluate("SNAP.publish_wap", before, good, ids)["passed"]
    copied = snap(88, 22, published_wap_id="fxwap")                  # mutation: not a fast-forward
    wrong = meta_doc(BASE_SNAPS + [staged, copied], [11, 22, 88], {"main": branch(88)})
    assert not evaluate("SNAP.publish_wap", before, wrong, ids)["passed"]


def test_fast_forward_and_ancestors():
    snaps = BASE_SNAPS + [snap(44, 22)]
    tok = h.ref_token(h.BRANCH, 3)
    before = meta_doc(snaps, [11, 22], {"main": branch(22), "fx_branch": branch(44)})
    ids = {"s1": 11, "s2": 22, tok: 44}
    good = meta_doc(snaps, [11, 22, 44], {"main": branch(44), "fx_branch": branch(44)})
    assert evaluate("SNAP.fast_forward", before, good, ids, "main\t22\t44\n")["passed"]
    assert not evaluate("SNAP.fast_forward", before, good, ids, "main\t22\t22\n")["passed"]
    out = "22\t22\n11\t11\n"
    assert evaluate("SNAP.ancestors", BASE_META, BASE_META, BASE_IDS, out)["passed"]
    assert not evaluate("SNAP.ancestors", BASE_META, BASE_META, BASE_IDS, "22\t22\n")["passed"]


# ---------------------------------------------------------------- META: controls + mutations

def rows(*dicts) -> str:
    return "\n".join(h.MARKER + json.dumps(d) for d in dicts) + "\n"


def test_meta_snapshots_rows_must_equal_metadata_json():
    good = rows({"snapshot_id": 11, "parent_id": None, "operation": "append"},
                {"snapshot_id": 22, "parent_id": 11, "operation": "append"})
    assert evaluate("META.snapshots", BASE_META, BASE_META, BASE_IDS, good)["passed"]
    bad = rows({"snapshot_id": 11, "parent_id": None, "operation": "append"},
               {"snapshot_id": 22, "parent_id": None, "operation": "append"})
    assert not evaluate("META.snapshots", BASE_META, BASE_META, BASE_IDS, bad)["passed"]
    assert not evaluate("META.snapshots", BASE_META, BASE_META, BASE_IDS, "")["passed"]


def test_meta_history_and_refs():
    good = rows({"snapshot_id": 11, "parent_id": None, "is_current_ancestor": True},
                {"snapshot_id": 22, "parent_id": 11, "is_current_ancestor": True})
    assert evaluate("META.history", BASE_META, BASE_META, BASE_IDS, good)["passed"]
    bad = good.replace('"is_current_ancestor": true}', '"is_current_ancestor": false}', 1)
    assert not evaluate("META.history", BASE_META, BASE_META, BASE_IDS, bad)["passed"]
    snaps = BASE_SNAPS + [snap(44, 22)]
    meta = meta_doc(snaps, [11, 22], {"main": branch(22), "fx_branch": branch(44)})
    ids = {"s1": 11, "s2": 22, h.ref_token(h.BRANCH, 3): 44}
    refs_ok = rows({"name": "main", "type": "BRANCH", "snapshot_id": 22},
                   {"name": "fx_branch", "type": "BRANCH", "snapshot_id": 44})
    assert evaluate("META.refs", meta, meta, ids, refs_ok)["passed"]
    assert not evaluate("META.refs", meta, meta, ids, refs_ok.replace("44", "22"))["passed"]


def test_meta_files_counts_and_object_existence():
    s3 = snap(33, 22, total_data_files=3, total_records=6, added_data_files=1)
    s4 = snap(44, 33, op="overwrite", total_data_files=2, total_delete_files=1,
              total_records=4, total_position_deletes=1, added_delete_files=1)
    meta = meta_doc(BASE_SNAPS + [s3, s4], [11, 22, 33, 44], {"main": branch(44)})
    ids = {"s1": 11, "s2": 22, "s3": 33, "s4": 44}
    files = ["s3://warehouse/wg/t/data/a.parquet", "s3://warehouse/wg/t/data/b.parquet",
             "s3://warehouse/wg/t/data/d-deletes.parquet"]
    out = rows({"content": 0, "file_path": files[0], "record_count": 2},
               {"content": 0, "file_path": files[1], "record_count": 2},
               {"content": 1, "file_path": files[2], "record_count": 1})
    assert evaluate("META.files", meta, meta, ids, out, objects=set(files))["passed"]
    assert not evaluate("META.files", meta, meta, ids, out, objects=set(files[:2]))["passed"]
    assert not evaluate("META.files", meta, meta, ids, out, objects=None)["passed"]
    short = out.rsplit(h.MARKER, 1)[0]                                 # mutation: delete file lost
    assert not evaluate("META.files", meta, meta, ids, short, objects=set(files))["passed"]


def test_meta_metadata_log_uses_the_pointer():
    meta = dict(BASE_META, **{"metadata-log": [{"metadata-file": "s3://w/m0.json"}]})
    good = rows({"file": "s3://w/m0.json", "latest_snapshot_id": 11},
                {"file": "s3://w/m1.json", "latest_snapshot_id": 22})
    assert evaluate("META.metadata_log", meta, meta, BASE_IDS, good,
                    pointer="s3://w/m1.json")["passed"]
    assert not evaluate("META.metadata_log", meta, meta, BASE_IDS, good,
                        pointer="s3://w/m2.json")["passed"]


def test_meta_read_must_not_change_history():
    moved = meta_doc(BASE_SNAPS + [snap(33, 22)], [11, 22, 33], {"main": branch(33)})
    good = rows({"snapshot_id": 11, "parent_id": None, "operation": "append"},
                {"snapshot_id": 22, "parent_id": 11, "operation": "append"},
                {"snapshot_id": 33, "parent_id": 22, "operation": "append"})
    assert not evaluate("META.snapshots", BASE_META, moved, BASE_IDS, good)["passed"]


def test_dataframe_operation_checks_both_access_forms():
    triples = [{"snapshot_id": 11, "parent_id": None, "operation": "append"},
               {"snapshot_id": 22, "parent_id": 11, "operation": "append"}]
    both = rows(*[dict(t, form=f) for f in meta_family.FORMS for t in triples])
    assert evaluate("META.metadata_df", BASE_META, BASE_META, BASE_IDS, both)["passed"]
    one = rows(*[dict(t, form="spark_table") for t in triples])
    assert not evaluate("META.metadata_df", BASE_META, BASE_META, BASE_IDS, one)["passed"]


# ---------------------------------------------------------------- fixtures

def test_fixture_models_match_their_recipes():
    table, fx = h.apply_fixture_model("diverged", ROOT.table)
    refs = dict(table.refs)
    assert refs["main"] == "s3" and refs[h.AUDIT] == h.ref_token(h.AUDIT, 4)
    assert {r["id"] for r in table.rows.as_dicts()} == {1, 2, 3, 4, 101}
    assert {r["id"] for r in fx.rows_at[h.ref_token(h.AUDIT, 4)]} == {1, 2, 102}
    table, fx = h.apply_fixture_model("tagged", ROOT.table)
    assert dict(table.refs)[h.TAG] == "s1" and len(table.snapshot_history) == 3
    table, _ = h.apply_fixture_model("staged", ROOT.table)
    assert table == ROOT.table  # staging leaves main and refs alone
    with pytest.raises(ValueError):
        h.fixture_model("nonexistent", ROOT.table)


def test_fixture_validation_refuses_a_fixture_that_did_not_take():
    fx = h.fixture_model("tagged", ROOT.table)
    step = fx.steps[0]
    no_tag = meta_doc(BASE_SNAPS + [snap(33, 22)], [11, 22, 33], {"main": branch(33)})
    assert not all(c.passed for c in step.validate(BASE_META, no_tag, BASE_IDS))
    good = copy.deepcopy(no_tag)
    good["refs"]["fx_tag"] = tag(11)
    assert all(c.passed for c in step.validate(BASE_META, good, BASE_IDS))


# ---------------------------------------------------------------- framework changes

@pytest.mark.slow
def test_representative_plans_without_operations_is_unchanged():
    inputs = planner.load_inputs(REPO)
    default = planner.representative_plans(inputs, client="1.12.0", server="1.12.0")
    explicit = planner.representative_plans(inputs, client="1.12.0", server="1.12.0",
                                            operations=None)
    assert [e["obligation"].case_id for e in default] == [
        e["obligation"].case_id for e in explicit]
    atomic = [e for e in default if e["kind"] == "atomic"]
    assert len(atomic) == 1 and atomic[0]["workload"].actions[0].operation_id == \
        "MERGE.duplicate_source"


@pytest.mark.slow
def test_representative_plans_with_operations_gives_one_probe_per_binding():
    inputs = planner.load_inputs(REPO)
    ops = ("SNAP.rollback_id", "REF.main_drop", "META.position_deletes")
    selected = planner.representative_plans(inputs, client="1.10.1", server="1.12.0",
                                            table_format=1, operations=ops)
    atomic = [e["workload"].actions[0].operation_id for e in selected if e["kind"] == "atomic"]
    # META.position_deletes needs format 2: no binding at V1, so no probe.
    assert atomic == ["SNAP.rollback_id", "REF.main_drop"]


@pytest.mark.slow
def test_read_only_adapters_count_as_reads_in_the_search():
    from iceberg_compat.adapters.registry import discover
    from iceberg_compat.planner import coverage_search
    inv = [o["operation_id"] for o in inventory()]
    full = Registry(inv)
    reads = {op for op, a in full.adapters.items()
             if op.startswith("READ.") or getattr(a, "read_only", False)}

    def no_three_reads(histories):
        for w in histories:
            ids = [a.operation_id for a in w.actions]
            assert not any(x in reads and y in reads and z in reads
                           for x, y, z in zip(ids, ids[1:], ids[2:])), ids

    # Exhaustive DFS at depth 3 over the families with read-only adapters (D19: with
    # all 318 adapters this enumeration is what the coverage search replaces).
    families = ("READ", "META", "SNAP", "REF", "WRITE")
    reg = Registry(inv, adapters=[a for a in discover()
                                  if a.operation_id.split(".")[0] in families])
    policy = Policy(max_semantic_operations=3, max_consecutive_reads=1,
                    search_mode="exhaustive")
    workloads, _ = explore(ROOT, reg, policy, CapabilityEvidence(), table_format=2,
                           root_fixture="base")
    no_three_reads(workloads)
    # The default coverage-guided search over every adapter applies the same bound.
    kept, _stats, _goals = coverage_search.search(
        ROOT, full, Policy(max_consecutive_reads=1), root_fixture="base",
        max_histories=300, max_evaluations=10**7)
    no_three_reads(kept)


def _fake_world(monkeypatch, *, prepare=None, verify=None):
    from iceberg_compat.runner import execute
    from iceberg_compat.adapters.spark import SqlResult

    seen = []

    def run_sql(container, statements, jars, **kw):
        seen.append(statements)
        if statements.strip().startswith("SELECT"):
            return SqlResult(0, "", "", [dict(r) for r in h.root_rows()["s2"]])
        return SqlResult(0, "", "", [])

    monkeypatch.setattr(execute.spark, "run_sql", run_sql)
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state",
                        lambda ctx, t, n: {"errors": [], "catalog_db_pointer": "p",
                                           "rest_pointer": "p", "snapshot_ids": [],
                                           "objects": []})
    monkeypatch.setattr(execute.compose, "logs", lambda c, tail=400: "x\ny")
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")
    adapter = adapters()["SNAP.ancestors"]
    if prepare is not None:
        monkeypatch.setattr(type(adapter), "prepare_runtime", prepare)
    if verify is not None:
        monkeypatch.setattr(type(adapter), "verify_runtime", verify)
    return execute, seen


def _execute(execute, ops):
    from iceberg_compat.services.state import StackContext

    inv = [o["operation_id"] for o in inventory()]
    return execute.execute_plan(
        StackContext(project="t", client_release="1.12.0", server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=tuple(("operation", bind(op, adapters()[op].args())) for op in ops),
        root=ROOT, registry=Registry(inv), evidence=CapabilityEvidence(),
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2)


def test_hook_a_fixture_that_does_not_validate_blocks_the_step_and_the_suffix(monkeypatch):
    def prepare(self, ctx, state, args, jars):
        return {"ok": False, "reason": "fixture step did not validate", "evidence": {"x": 1}}

    execute, seen = _fake_world(monkeypatch, prepare=prepare)
    result = _execute(execute, ["SNAP.ancestors", "SNAP.ancestors"])
    assert [s.verdict for s in result.steps] == ["BLOCKED_FIXTURE", "NOT_RUN"]
    assert result.verdict == "BLOCKED_FIXTURE"
    assert seen == []  # the target operation never ran


def test_hook_a_failed_state_oracle_fails_the_step_even_when_rows_match(monkeypatch):
    def prepare(self, ctx, state, args, jars):
        return {"ok": True, "state": state, "runtime": {"ids": {}}, "evidence": {}}

    def verify(self, ctx, before, after, args, run, prepared):
        return {"passed": False, "checks": [{"check": "refs", "passed": False}]}

    execute, _ = _fake_world(monkeypatch, prepare=prepare, verify=verify)
    result = _execute(execute, ["SNAP.ancestors"])
    step = result.steps[0]
    assert step.comparison["match"] is True       # the rows agreed...
    assert step.verdict == v.FAIL_CORRECTNESS      # ...the history did not
    assert step.grading["state_oracle"]["passed"] is False


def test_hook_a_passing_state_oracle_is_recorded_with_the_verdict(monkeypatch):
    def prepare(self, ctx, state, args, jars):
        return {"ok": True, "state": state, "runtime": {"ids": {}}, "evidence": {"b": 2}}

    def verify(self, ctx, before, after, args, run, prepared):
        assert args["_runtime"] == {"ids": {}}
        return {"passed": True, "checks": []}

    execute, _ = _fake_world(monkeypatch, prepare=prepare, verify=verify)
    result = _execute(execute, ["SNAP.ancestors"])
    assert result.steps[0].verdict == v.PASS_SUPPORTED
    assert result.steps[0].grading["runtime_preparation"] == {"b": 2}


def test_hook_run_statements_replaces_spark_sql_only_for_that_adapter(monkeypatch):
    from iceberg_compat.adapters.spark import SqlResult

    calls = []

    def prepare(self, ctx, state, args, jars):
        return {"ok": True, "state": state, "runtime": {"ids": {}}, "evidence": {}}

    def verify(self, ctx, before, after, args, run, prepared):
        return {"passed": "from-dataframe" in run.stdout, "checks": []}

    execute, seen = _fake_world(monkeypatch)
    df = type(adapters()["META.metadata_df"])
    monkeypatch.setattr(df, "prepare_runtime", prepare)
    monkeypatch.setattr(df, "verify_runtime", verify)
    monkeypatch.setattr(df, "run_statements",
                        lambda self, ctx, st, jars: calls.append(st) or SqlResult(
                            0, "from-dataframe", "", []))
    result = _execute(execute, ["META.metadata_df"])
    assert calls and calls[0][0].startswith("DATAFRAME ")
    assert result.steps[0].verdict == v.PASS_SUPPORTED
    assert not any("DATAFRAME" in s for s in seen)


def test_position_deleted_fixture_refuses_a_metadata_delete_regression():
    """RL-C-010: run-p4c-v2-*-s1120 deleted a row that filled a whole file, Spark
    committed a metadata delete (deleted-data-files=1, total-position-deletes=0) and
    the fixture validation refused it. The recipe now deletes one row of a two-row
    file; the validation still refuses a metadata delete."""
    fx = h.fixture_model("position_deleted", ROOT.table)
    sql = fx.steps[0].sql("wg.t", BASE_IDS)
    assert "COALESCE(1)" in sql[1] and sql[2].endswith("WHERE id = 12")
    table, _ = h.apply_fixture_model("position_deleted", ROOT.table)
    assert {r["id"] for r in table.rows.as_dicts()} == {1, 2, 3, 4, 11}
    assert [t.token for t in table.snapshot_history] == ["s1", "s2", "s3", "s4"]
    add = snap(33, 22, added_data_files=1)
    row_level = snap(44, 33, op="overwrite", total_position_deletes=1, total_delete_files=1)
    good = meta_doc(BASE_SNAPS + [add, row_level], [11, 22, 33, 44], {"main": branch(44)})
    assert all(c.passed for c in fx.steps[0].validate(BASE_META, good, BASE_IDS))
    metadata_delete = snap(44, 33, op="delete", total_position_deletes=0,
                           total_delete_files=0, deleted_data_files=1)
    bad = meta_doc(BASE_SNAPS + [add, metadata_delete], [11, 22, 33, 44], {"main": branch(44)})
    assert not all(c.passed for c in fx.steps[0].validate(BASE_META, bad, BASE_IDS))
