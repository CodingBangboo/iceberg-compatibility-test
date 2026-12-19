"""D20 Step 5 gap closure: materialisation vs admission, export, revalidation links,
parameter map, new adapters' models, binding-scoped expected rejections, and the
offline completeness audit as a regression check."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from iceberg_compat.adapters.families._evolution import (
    bucket_hash,
    human_partition_value,
    truncate_decimal,
)
from iceberg_compat.planner import atomic_suite as A
from iceberg_compat.planner import export as plan_export
from iceberg_compat.planner import parameter_map as M
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner import revalidate
from iceberg_compat.runner import expected_rejections as er

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def ctx():
    inputs = planner.load_inputs(REPO)
    return A.build_context(REPO, inputs, A.Settings(capability_policy="measured"),
                           clients=("1.12.0",), servers=("1.12.0",))


@pytest.fixture(scope="module")
def records(ctx):
    return list(A.iter_obligations(ctx))


def _one(records, op, fmt, **binding):
    for r in records:
        if (r["operation_id"] == op and r["initial_format"] == fmt
                and all((r["binding"] or {}).get(k) == v for k, v in binding.items())):
            return r
    raise AssertionError(f"no record {op} V{fmt} {binding}")


def test_tests_import_this_checkout():
    """RL-0065: the shared venv's editable install points at the main checkout; a test
    run in a side worktree without PYTHONPATH=src would silently test other code."""
    import iceberg_compat

    assert Path(iceberg_compat.__file__).resolve().is_relative_to((REPO / "src").resolve()), (
        f"iceberg_compat imported from {iceberg_compat.__file__}, not {REPO / 'src'}: "
        "run with PYTHONPATH=src")


# --- Iceberg spec Appendix B: the hash the bucket oracle computes -------------------

@pytest.mark.parametrize("value,expected", [
    (34, 2017239379),                                     # int and long
    (Decimal("14.20"), -500754589),                       # decimal(4,2)
    (date(2017, 11, 16), -653330422),                     # date
    (datetime(2017, 11, 16, 22, 31, 8), -2047944441),     # timestamp (no zone)
    (datetime(2017, 11, 16, 14, 31, 8, tzinfo=timezone(timedelta(hours=-8))),
     -2047944441),                                        # timestamptz
    ("iceberg", 1210000089),                              # string
    (bytes([0, 1, 2, 3]), -188683207),                    # binary / fixed
])
def test_bucket_hash_matches_the_spec_test_vectors(value, expected):
    assert bucket_hash(value) == expected


def test_typed_truncate_and_time_transforms_follow_the_spec():
    assert truncate_decimal(Decimal("10.65"), 50) == Decimal("10.50")    # spec example
    assert truncate_decimal(Decimal("-10.25"), 10) == Decimal("-10.30")  # floor on unscaled
    assert human_partition_value("truncate[3]", "iceberg") == "ice"
    assert human_partition_value("truncate[3]", b"iceberg") == "aWNl"    # base64(b"ice")
    assert human_partition_value("month", date(2024, 2, 29)) == "2024-02"
    # A timestamp without zone keeps its local fields; timestamptz is read in UTC.
    assert human_partition_value("hour", datetime(2024, 2, 29, 23, 0)) == "2024-02-29-23"
    assert human_partition_value(
        "hour", datetime(2024, 3, 1, 1, 0, tzinfo=timezone(timedelta(hours=2)))) == "2024-02-29-23"
    assert human_partition_value("identity", date(2024, 2, 29)) == "2024-02-29"


# --- materialisation is separate from execution admission -------------------------

def test_blocked_tests_are_specified_and_exportable_but_not_executable(ctx, records):
    # Since Step 8 (RL-0080) every V4 cell the V4-R01 operation audit covers is a probe,
    # so the blocked example is built the way any genuine unknown arises: a V4 cell with
    # no standing (here, evidence without the operation audit loaded).
    import copy
    unaudited = copy.copy(ctx)
    unaudited.evidence = ctx.evidence.copy()
    unaudited.evidence.v4_standing = None
    unaudited._templates = {}
    # An operation with no measured V4 record (measured ones are admitted on evidence).
    # Phase 4.5: which cells are measured grows as runs record capability, so the first
    # unmeasured one is used rather than a fixed name.
    r = None
    for op in ("SCHEMA.drop_top", "PART.create_bucket", "SCHEMA.rename_top", "SORT.global",
               "WRITE.append", "MAINT.expire_time", "REF.tag_create", "SNAP.rollback_id"):
        templates = A.templates(unaudited, op, 4)
        if not templates:
            continue
        candidate = A.obligation(unaudited, templates[0], "stable", "1.12.0", "1.12.0")
        if candidate["status"] == "BLOCKED_CAPABILITY_UNKNOWN":
            r = candidate
            break
    assert r is not None and r["workload_identity"], "no unmeasured V4 cell left to test"
    ctx = unaudited
    spec = A.specify(ctx, r)
    assert spec["executable"] is False
    with pytest.raises(A.NotAdmitted):
        A.materialize(ctx, r)
    out = A.export_record(ctx, r, A.export_refs(REPO))
    assert out["executable"] is False and out["test"]["steps"][0]["sql"]


def test_an_obligation_without_a_test_exports_its_reason(ctx, records):
    r = next(r for r in records if r["status"] == "KNOWN_UNSUPPORTED" and not r["workload_identity"])
    with pytest.raises(A.NoTest):
        A.specify(ctx, r)
    out = A.export_record(ctx, r, A.export_refs(REPO))
    assert out["test"] is None and out["no_test_reason"]


def test_export_is_deterministic_and_complete(ctx, records):
    refs = A.export_refs(REPO)
    sample = [r for r in records if r["operation_id"] in (
        "SNAP.rollback_id", "PART.create_bucket", "SCHEMA.identifier_float",
        "DELETE.position_read", "TYPE.uuid")]
    first = plan_export.checksum(A.export_record(ctx, r, refs) for r in sample)
    second = plan_export.checksum(A.export_record(ctx, r, A.export_refs(REPO)) for r in sample)
    assert first == second
    rollback = A.export_record(ctx, _one(records, "SNAP.rollback_id", 2), refs)
    step = rollback["test"]["steps"][0]
    assert step["runtime_bindings"] == ["id:s1"], "runtime ids stay symbolic"
    assert rollback["version_bindings"]["client"]["pin"]


# --- the new adapters and cells -----------------------------------------------------

@pytest.mark.parametrize("op", [
    "SCHEMA.add_nested", "SCHEMA.add_array_element_field", "SCHEMA.add_map_value_field",
    "SCHEMA.drop_nested", "SCHEMA.rename_nested", "TYPE.nested_null",
    "SCHEMA.identifier_composite", "TYPE.uuid"])
def test_former_fixture_dispositions_are_now_admitted_tests(records, op):
    for fmt in (1, 2, 3):
        assert _one(records, op, fmt)["status"].startswith("ADMITTED"), (op, fmt)


@pytest.mark.parametrize("op", ["FORMAT.v3_default_read", "FORMAT.v3_default_write",
                                "FORMAT.v3_row_lineage", "FORMAT.v3_unknown"])
def test_v3_features_are_probes_without_a_claim(records, op):
    # A probe, unless a recorded measurement admitted it (D11; Phase 4.5 tiers measure).
    r = _one(records, op, 3)
    assert r["status"] == "ADMITTED_AS_PROBE" or (
        r["status"] == "ADMITTED" and r["reason"].startswith("PASS_SUPPORTED atomic probe")), r
    assert _one(records, op, 2)["status"] == "NOT_APPLICABLE"


def test_identifier_float_is_a_registered_safe_rejection(records):
    r = _one(records, "SCHEMA.identifier_float", 2)
    assert r["status"] == "ADMITTED_EXPECTED_NEGATIVE"
    e = er.load(REPO).find(client="1.12.0", server="1.12.0",
                           operation="SCHEMA.identifier_float", table_format=2, args={})
    assert e.id == "ER-SCHEMA-007" and " f " in e.message


def test_v3_position_delete_cells_use_the_inherited_fixture(records):
    for op in ("DELETE.position_read", "DELETE.position_sequence"):
        r = _one(records, op, 3)
        assert r["binding"] == {"inherited_from": 2} and r["status"] == "ADMITTED"
        assert _one(records, op, 2)["binding"] == {}


def test_part_create_is_no_longer_refused_at_v4(records):
    assert _one(records, "PART.create_bucket", 4)["status"] != "NOT_APPLICABLE"


def test_nested_flat_schema_reads_list_and_map_ids():
    from iceberg_compat.adapters.families._nested import flat_schema

    struct = {"type": "struct", "fields": [
        {"id": 5, "name": "a", "required": False, "type": "int"}]}
    meta = {"current-schema-id": 0, "schemas": [{"schema-id": 0, "fields": [
        {"id": 2, "name": "la", "required": False,
         "type": {"type": "list", "element-id": 7, "element-required": False,
                  "element": struct}},
        {"id": 3, "name": "ms", "required": False,
         "type": {"type": "map", "key-id": 8, "key": "string", "value-id": 9,
                  "value-required": False, "value": struct}}]}]}
    flat = flat_schema(meta)
    assert flat["la.element"]["id"] == 7 and flat["la.element.a"]["id"] == 5
    assert flat["ms.key"]["id"] == 8 and flat["ms.value.a"]["id"] == 5


# --- binding-scoped expected rejections ----------------------------------------------

def test_skip_downgrade_has_its_own_registered_message():
    reg = er.load(REPO)
    adjacent = reg.find(client="1.12.0", server="1.12.0", operation="FORMAT.format_downgrade",
                        table_format=3, args={"to": 2})
    skip = reg.find(client="1.12.0", server="1.12.0", operation="FORMAT.format_downgrade",
                    table_format=3, args={"to": 1})
    assert (adjacent.id, skip.id) == ("ER-FORMAT-002", "ER-FORMAT-003")
    assert skip.message.endswith("v3 table to v1")


# --- the parameter map --------------------------------------------------------------

def test_every_parameter_is_classified_and_every_domain_axis_is_generated(ctx):
    for op, (key, _basis) in M.DOMAIN_AXES.items():
        widths = []
        for fmt in (2, 3):
            ts = [t for t in A.templates(ctx, op, fmt) if t.action is not None]
            widths.append(len({dict(t.action.args).get(key) for t in ts}))
        assert max(widths) >= 2, f"{op}: domain axis {key!r} is not expanded"
    record = json.loads((REPO / "spec/reconciliation/parameter_map.json").read_text())
    assert record["summary"]["unclassified"] == 0
    assert set(record["summary"]["parameter_keys_by_class"]) <= set(M.CLASSES)


def test_parameter_map_record_is_current():
    out = subprocess.run([sys.executable, "scripts/parameter_map.py", "--check"], cwd=REPO,
                         capture_output=True, text=True,
                         env={"PYTHONPATH": str(REPO / "src"), "PATH": "/usr/bin:/bin"})
    assert out.returncode == 0, out.stdout + out.stderr


# --- D20 revalidation and links -----------------------------------------------------

def test_revalidation_diff_reports_admission_changes_and_refuses_drift():
    old = [{"candidate_id": "A", "status": "BLOCKED_PENDING_ATOMIC_EVIDENCE", "case_id": None},
           {"candidate_id": "B", "status": "ADMITTED", "case_id": "CASE.B"}]
    new = [{"candidate_id": "A", "status": "ADMITTED", "case_id": "CASE.A"},
           {"candidate_id": "B", "status": "BLOCKED", "case_id": None}]
    d = revalidate.diff(old, new)
    assert d["same_candidate_set"] and d["newly_admitted"] == 1 and d["newly_blocked"] == 1
    assert d["case_ids_minted"] == 1
    drift = revalidate.diff(old, new[:1])
    assert not drift["same_candidate_set"] and drift["missing_count"] == 1


def test_pending_steps_link_to_existing_atomic_candidates(ctx, records):
    ids = {r["candidate_id"] for r in records}
    links = A.atomic_links(ctx, "WRITE.insert_values", "1.12.0", "1.12.0", 2)
    assert links and set(links) <= ids
    na = A.atomic_links(ctx, "NS.create", "1.12.0", "1.12.0", 2)
    assert na and all(_r["initial_format"] is None for _r in records
                      if _r["candidate_id"] in set(na))


# --- the completeness audit is a regression check -------------------------------------

def test_atomic_completeness_audit_finds_no_implementation_gap_in_a_slice(ctx):
    sys.path.insert(0, str(REPO / "scripts"))
    import atomic_completeness

    report = atomic_completeness.audit(ctx)
    assert report["implementation_gaps"] == []
    assert report["fully_specified"] > 0


def test_committed_atomic_completeness_report_is_current():
    out = subprocess.run([sys.executable, "scripts/atomic_completeness.py", "--check"],
                         cwd=REPO, capture_output=True, text=True,
                         env={"PYTHONPATH": str(REPO / "src"), "PATH": "/usr/bin:/bin"})
    assert out.returncode == 0, out.stdout + out.stderr
