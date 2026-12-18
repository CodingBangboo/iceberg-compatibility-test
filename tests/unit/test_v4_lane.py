"""Phase 4 Step 8 (P4-07): the V4 experimental lane on the shared suites.

RL-0080: before Step 8, Batch B-E adapters carried their adopted-format documentation
claim into format 4 (atomic V4 cells ADMITTED on "documented Spark DDL"), while Batch A
(`DataPlaneAdapter`, evidenced_formats (1, 2, 3)) had no standing at V4 at all, so its
2,144 V4 atomic cells and the stateful/dynamic histories through them were permanent
genuine unknowns. One rule replaces both: at the draft format no documentation claim
applies, and probe standing comes from the V4-R01 operation audit.
"""

from __future__ import annotations

import dataclasses
import json
import subprocess
import sys
from pathlib import Path

import pytest

from iceberg_compat.adapters import capability
from iceberg_compat.adapters import v4_standing as V
from iceberg_compat.adapters.base import (
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    CapabilityKey,
)
from iceberg_compat.planner import atomic_suite as A
from iceberg_compat.planner import plan as planner
from iceberg_compat.runner import expected_rejections as er

REPO = Path(__file__).resolve().parents[2]
MAIN = "main-3c9c63e64aea"


@pytest.fixture(scope="module")
def ctx():
    return A.build_context(REPO, planner.load_inputs(REPO), A.Settings(capability_policy="measured"),
                           clients=("1.12.0",), servers=("1.12.0",))


def _template(ctx, op, fmt):
    return next(t for t in A.templates(ctx, op, fmt) if t.refusal is None)


def _at(state, client, server):
    return dataclasses.replace(state, client_pin=client, server_pin=server)


def _resolve(ctx, op, fmt, evidence, tier, client="1.12.0", server="1.12.0"):
    t = _template(ctx, op, fmt)
    adapter = ctx.registry.get(op)
    state = _at(t.fixture_state, client, server)
    return capability.resolve(adapter, state, dict(t.action.arg_dict), evidence, tier), adapter, state


# --- one rule for every family at the draft format -----------------------------------

@pytest.mark.parametrize("op", ["WRITE.insert_values",      # Batch A: had no standing
                                "PART.create_bucket",        # Batch B: carried a claim
                                "REF.branch_create"])        # Batch C: carried a claim
def test_no_documentation_claim_at_v4_but_the_same_claim_holds_at_v3(ctx, op):
    adapter = ctx.registry.get(op)

    def claim(fmt):  # keyed by the format the step acts at, as resolve() keys it
        t = _template(ctx, op, fmt)
        args = dict(t.action.arg_dict)
        keyed = adapter.evidence_state(_at(t.fixture_state, "1.12.0", "1.12.0"), args)
        return adapter.capability(keyed, args, CapabilityEvidence())

    claim_v3 = claim(3)
    assert claim_v3.capability is Capability.SUPPORTED, "adopted formats are unchanged"
    claim_v4 = claim(4)
    assert claim_v4.capability is Capability.UNKNOWN
    assert "draft format" in claim_v4.reason


def test_measured_evidence_at_v4_still_speaks(ctx):
    t = _template(ctx, "WRITE.insert_values", 4)
    evidence = CapabilityEvidence({CapabilityKey("WRITE.insert_values", "1.12.0", "1.12.0", 4):
                                   CapabilityDecision(Capability.SUPPORTED, "measured probe",
                                                      basis="measured")})
    decision = ctx.registry.get("WRITE.insert_values").capability(
        _at(t.fixture_state, "1.12.0", "1.12.0"), dict(t.action.arg_dict), evidence)
    assert decision.capability is Capability.SUPPORTED and decision.basis == "measured"


def test_with_standing_a_v4_cell_is_a_probe_and_without_it_a_genuine_unknown(ctx):
    standing = V.V4Standing({("WRITE.insert_values", "stable/stable"):
                             V.Standing(True, "implemented_in_stable", "test")})
    with_audit = CapabilityEvidence(v4_standing=standing)
    t = _template(ctx, "WRITE.insert_values", 4)
    adapter = ctx.registry.get("WRITE.insert_values")
    state = _at(t.fixture_state, "1.12.0", "1.12.0")
    unknown = CapabilityDecision(Capability.UNKNOWN, "x")
    assert capability.probe_admissible(unknown, capability.PROBE, last_operation=True,
                                       adapter=adapter, state=state, evidence=with_audit)
    assert not capability.probe_admissible(unknown, capability.PROBE, last_operation=True,
                                           adapter=adapter, state=state,
                                           evidence=CapabilityEvidence())
    # The standing is per release configuration: stable/stable says nothing about main.
    assert not capability.probe_admissible(unknown, capability.PROBE, last_operation=True,
                                           adapter=adapter, state=_at(state, MAIN, MAIN),
                                           evidence=with_audit)


def test_measured_tier_v4_step_is_pending_with_standing_and_unknown_without(ctx):
    standing = V.V4Standing({("WRITE.insert_values", "stable/stable"):
                             V.Standing(True, "implemented_in_stable", "test")})
    pending, _, _ = _resolve(ctx, "WRITE.insert_values", 4,
                             CapabilityEvidence(v4_standing=standing), capability.MEASURED)
    assert pending.capability is Capability.UNKNOWN and pending.pending_measurement
    genuine, _, _ = _resolve(ctx, "WRITE.insert_values", 4, CapabilityEvidence(),
                             capability.MEASURED)
    assert genuine.capability is Capability.UNKNOWN and not genuine.pending_measurement


def test_format_independent_operations_keep_their_claim_inside_a_v4_history(ctx):
    adapter = ctx.registry.get("NS.create")
    assert adapter.format_independent
    t = _template(ctx, "WRITE.insert_values", 4)  # any V4 state
    state = _at(t.fixture_state, "1.12.0", "1.12.0")
    plain = dataclasses.replace(state, table=dataclasses.replace(state.table, format_version=3))
    at_v3 = adapter.capability(plain, {}, CapabilityEvidence())
    at_v4 = adapter.capability(state, {}, CapabilityEvidence())
    assert at_v4.capability is at_v3.capability


def test_a_synthetic_format_stays_out_of_range():
    """The V4 rule must not open formats beyond 4 (extensibility contract)."""
    class Op:
        operation_id = "WRITE.insert_values"
        evidenced_formats = (1, 2, 3, 4)
        format_independent = False
    from iceberg_compat.planner.workloads import initial_state
    s = initial_state(2, seeded=True)
    at99 = dataclasses.replace(s, table=dataclasses.replace(s.table, format_version=99))
    assert not capability.probe_admissible(CapabilityDecision(Capability.UNKNOWN), capability.PROBE,
                                           last_operation=True, adapter=Op(), state=at99,
                                           evidence=CapabilityEvidence())


# --- the committed audit drives the suites --------------------------------------------

def test_committed_operation_audit_is_current():
    out = subprocess.run([sys.executable, "scripts/v4_audit.py", "--check"], cwd=REPO,
                         capture_output=True, text=True,
                         env={"PYTHONPATH": str(REPO / "src"), "PATH": "/usr/bin:/bin"})
    assert out.returncode == 0, out.stdout + out.stderr


def test_operation_audit_covers_every_table_operation_in_every_configuration(ctx):
    audit = json.loads((REPO / V.AUDIT_PATH).read_text())
    ops = {o["operation_id"]: o for o in audit["operations"]}
    assert set(ops) == set(ctx.inputs.inventory_ids) | set(ctx.v4_variant_ids)
    assert {o for o, e in ops.items() if "v4_variant" in e} == set(ctx.v4_variant_ids)
    for op, entry in ops.items():
        if entry["scope"] == A.SCOPE_FORMAT_INDEPENDENT:
            assert entry["standing"] == {}
            continue
        assert set(entry["standing"]) == set(V.CELL_KINDS), op
        for cell in entry["standing"].values():
            assert isinstance(cell["probe"], bool) and cell["reason"]


def test_loaded_evidence_carries_the_audit_and_provenance_records_it():
    evidence, record = capability.load_with_provenance(REPO)
    assert evidence.v4_standing is not None and evidence.v4_standing.entries
    assert record["v4_operation_audit"]["present"] is True
    assert evidence.copy().v4_standing is evidence.v4_standing


def test_a_malformed_audit_is_refused(tmp_path):
    (tmp_path / "v4").mkdir()
    (tmp_path / V.AUDIT_PATH).write_text(json.dumps(
        {"operations": [{"operation_id": "X.y", "standing": {"stable/stable": {"probe": "yes"}}}]}))
    with pytest.raises(V.V4AuditError):
        V.load(tmp_path)


def test_no_audit_means_no_standing(tmp_path):
    standing = V.load(tmp_path)
    assert not standing.allows_probe("WRITE.insert_values", "1.12.0", "1.12.0")
    assert "no entry" in standing.get("WRITE.insert_values", "1.12.0", "1.12.0").reason


def test_v4_lane_atomic_cells_are_probes_not_claims(ctx):
    # Operations with no measured V4 record at 1.12.0 x 1.12.0 (recorded ones are
    # ADMITTED on their measurement, which is D11 working, not a claim).
    # Phase 4.5: which V4 cells are measured changes as runs record capability (the
    # 1,000 tier measured REF.branch_create at V4), so the invariant is checked rather
    # than a list of cells assumed unmeasured: never ADMITTED without a measurement.
    probes = 0
    for op in ("PART.create_bucket", "REF.branch_create", "SCHEMA.drop_top"):
        t = _template(ctx, op, 4)
        r = A.obligation(ctx, t, "stable", "1.12.0", "1.12.0")
        assert r["lane"] == A.LANE_V4
        assert r["case_id"]
        if r["status"] == A.S_PROBE:
            probes += 1
        else:
            assert r["reason"].startswith("PASS_SUPPORTED atomic probe"), (op, r)
    assert probes >= 1


def test_cell_kinds():
    assert V.cell_kind("1.12.0", "1.10.1") == "stable/stable"
    assert V.cell_kind("1.12.0", MAIN) == "stable/main"
    assert V.cell_kind(MAIN, "1.12.0") == "main/stable"
    assert V.cell_kind(MAIN, MAIN) == "main/main"


# --- V4 expected rejections on the frozen main client ---------------------------------

@pytest.mark.parametrize("op,message", [
    ("DELETE.row_cow", "Cannot remove data files in v4"),
    ("DELETE.metadata_partition", "Cannot remove data files in v4"),
    ("DELETE.row_mor", "Cannot add new delete files in v4"),
    ("UPDATE.cow", "Cannot remove data files in v4"),
    ("UPDATE.mor", "Cannot add new delete files in v4"),
    ("MERGE.cow", "Cannot remove data files in v4"),
    ("MERGE.mor", "Cannot add new delete files in v4"),
])
def test_main_v4_producer_rejections_are_scoped_to_main_clients_at_v4(op, message):
    registry = er.load(REPO)
    hit = registry.find(client=MAIN, server="1.12.0", operation=op, table_format=4)
    assert hit is not None and hit.message == message
    assert hit.exception == "java.lang.UnsupportedOperationException"
    assert hit.basis_class == "explicit_guard_in_source"
    assert hit.basis["ref"] == "3c9c63e64aea7c51fc8d824cf27e14a312fccba6"
    # Not a stable client at V4, and not main at an adopted format.
    stable = registry.find(client="1.12.0", server=MAIN, operation=op, table_format=4)
    assert stable is None or "v4" not in stable.message
    adopted = registry.find(client=MAIN, server=MAIN, operation=op, table_format=3)
    assert adopted is None or "v4" not in adopted.message


# --- RL-0082: the helper's child-snapshot JSON (found by the Step 8 runtime campaign) ----

def test_fixture_helper_rewrites_pretty_printed_snapshot_json(tmp_path):
    """SnapshotParser.toJson pretty-prints; the first helper version matched only
    compact JSON, so the child kept its parent's id ('Snapshot already exists').
    The helper's own self-test pins the fix; it needs only javac and a client jar."""
    import shutil
    javac, java = shutil.which("javac"), shutil.which("java")
    jars = sorted((REPO / "infra" / "jars" / "1.12.0").glob("iceberg-spark-runtime-*.jar"))
    if not (javac and java and jars):
        pytest.skip("needs a JDK and the pinned 1.12.0 runtime jar (infra/jars)")
    source = REPO / "infra" / "fixture-helper" / "FixtureHelper.java"
    built = subprocess.run([javac, "-nowarn", "-cp", str(jars[0]), "-d", str(tmp_path), str(source)],
                           capture_output=True, text=True)
    assert built.returncode == 0, built.stderr[-800:]
    out = subprocess.run([java, "-cp", f"{tmp_path}:{jars[0]}", "FixtureHelper", "self-test"],
                         capture_output=True, text=True)
    payload = json.loads(out.stdout.strip().splitlines()[-1])
    assert payload["status"] == "OK", payload


def test_helper_statement_is_one_concrete_command(ctx):
    t = _template(ctx, "FORMAT.v4_snapshot_timestamp_behind", 4)
    adapter = ctx.registry.get("FORMAT.v4_snapshot_timestamp_behind")
    statements = adapter.compile(t.fixture_state, dict(t.action.arg_dict), "A")
    assert statements == ["FIXTURE-HELPER snapshot-timestamp --namespace wg --table t "
                          "--offset-ms -1"]


# --- RL-0083: the layout observation counts only what the commit wrote ----------------

def test_manifest_layout_counts_only_objects_the_commit_wrote():
    from iceberg_compat.adapters import v4_variants as VV

    class Probe:
        class ctx:
            client_release = "1.12.0"
        def objects(self, prefix):
            return ["wg/t/metadata/snap-1-1-a.avro", "wg/t/metadata/aaa-m0.avro",   # stale
                    "wg/t/metadata/snap-2-1-b.avro", "wg/t/metadata/bbb-m0.parquet",  # new
                    "wg/t/metadata/00003-x.metadata.json"]
        def metadata(self, ns, t):
            return {"current-snapshot-id": 2,
                    "snapshots": [{"snapshot-id": 2, "manifest-list": "s3://w/snap-2-1-b.avro"}]}

    class Op:
        probe = Probe()
        fixture = {"captured": {"target": {"objects": ["wg/t/metadata/snap-1-1-a.avro",
                                                       "wg/t/metadata/aaa-m0.avro"]}}}
        class after:
            namespace, table_name = "wg", "t"

    from iceberg_compat.adapters.families._dataplane import Observed
    obs = Observed()
    VV._layout_observation(Op(), obs)
    layout = obs.evidence["manifest_layout"]
    assert layout["observed"] == {"pointer_layer": [".avro"], "leaf_manifest_layer": [".parquet"],
                                  "pointer_field": "manifest-list"}
    assert layout["matches_v4_r01"] is True
    assert layout["written_by_this_commit"]["leaf_files"] == ["bbb-m0.parquet"]
    assert obs.expected == [] and obs.actual == [], "an observation, never graded"


# --- RL-0084: Parquet leaf manifests (1.12.0 at V4) are observable -------------------

def test_parquet_manifest_rows_project_like_avro_entries():
    """Spark's to_json of a 1.12.0 Parquet leaf manifest (MEASURED shape) must project to
    exactly what the Avro path yields: hex bounds, inherited sequence number None."""
    from iceberg_compat.adapters.families import _maint_physical as mp
    spark_row = {"status": 1, "snapshot_id": 67, "data_file": {
        "content": 0, "file_path": "s3://warehouse/wg/t/data/a.parquet", "file_format": "PARQUET",
        "record_count": 1, "file_size_in_bytes": 1038, "sort_order_id": 0,
        "lower_bounds": {"1": "AQAAAA==", "2": "YQ=="}, "upper_bounds": {"1": "AQAAAA=="},
        "partition": {"d": "1970-01-02"}}}
    avro_entry = {"status": 1, "snapshot_id": 67, "data_file": {
        "content": 0, "file_path": "s3://warehouse/wg/t/data/a.parquet", "file_format": "PARQUET",
        "record_count": 1, "file_size_in_bytes": 1038, "sort_order_id": 0,
        "lower_bounds": [{"key": 1, "value": b"\x01\x00\x00\x00"}, {"key": 2, "value": b"a"}],
        "upper_bounds": [{"key": 1, "value": b"\x01\x00\x00\x00"}],
        "partition": {"d": 1}}}
    (entry,) = mp.parquet_rows_to_entries([spark_row])
    assert mp._project_entry(entry) == mp._project_entry(avro_entry)


def test_observer_routes_parquet_manifests_away_from_the_avro_decoder(monkeypatch):
    from iceberg_compat.adapters.families import _maint_physical as mp
    from iceberg_compat.runner import reconciliation
    meta = {"format-version": 4, "current-snapshot-id": 7, "snapshots": [
        {"snapshot-id": 7, "sequence-number": 1, "manifest-list": "s3://warehouse/wg/t/metadata/snap-7.avro"}]}
    monkeypatch.setattr(reconciliation, "_catalog_db_pointer",
                        lambda ctx, t, ns: (True, "s3://warehouse/wg/t/metadata/00001.metadata.json"))
    monkeypatch.setattr(mp, "list_with_mtime", lambda ctx, prefix: {})
    blobs = {"wg/t/metadata/00001.metadata.json": json.dumps(meta).encode(),
             "wg/t/metadata/snap-7.avro": b"LIST", "wg/t/metadata/x-m0.parquet": b"PAR1...."}
    monkeypatch.setattr(mp, "fetch_bytes", lambda ctx, key: blobs[key])
    monkeypatch.setattr(mp, "read_avro", lambda data: ({}, [
        {"manifest_path": "s3://warehouse/wg/t/metadata/x-m0.parquet", "content": 0,
         "added_snapshot_id": 7}]) if data == b"LIST" else (_ for _ in ()).throw(mp.AvroError("not avro")))
    seen = {}
    def fake_reader(ctx, files):
        seen.update(files)
        return {k: [{"status": 1, "snapshot_id": 7, "data_file": {"file_path": "s3://d"}}] for k in files}
    monkeypatch.setattr(mp, "read_parquet_manifests", fake_reader)
    obs = mp.observe(object(), "wg", "t")
    assert obs["errors"] == []
    assert list(seen) == ["wg/t/metadata/x-m0.parquet"]
    assert obs["manifests"]["s3://warehouse/wg/t/metadata/x-m0.parquet"][0]["file"]["file_path"] == "s3://d"


def test_main_root_manifest_rows_project_to_live_files():
    """MEASURED row shape of main's V4 root manifest (3c9c63e): tracked files with typed
    content_stats; the projection must feed live_files like any manifest entry."""
    from iceberg_compat.adapters.families import _maint_physical as mp
    row = {"tracking": {"status": 1, "snapshot_id": 53, "sequence_number": 2,
                        "file_sequence_number": 2, "first_row_id": 2},
           "content_type": 0, "location": "s3://warehouse/n/t/data/00000-2-a.parquet",
           "file_format": "parquet", "record_count": 1, "file_size_in_bytes": 1030,
           "content_stats": {"id": {"lower_bound": 3, "upper_bound": 3, "value_count": 1,
                                    "null_value_count": 0}},
           "tight_stats": False, "sort_order_id": 0, "split_offsets": [4]}
    (entry,) = mp.tracked_rows_to_entries([row])
    projected = mp._project_entry(entry)
    assert projected["status"] == 1 and projected["snapshot_id"] == 53
    assert projected["sequence_number"] == 2
    assert projected["file"] == {"content": 0, "file_path": row["location"],
                                 "file_format": "PARQUET", "record_count": 1,
                                 "file_size_in_bytes": 1030, "sort_order_id": 0}
    obs = {"metadata": {"current_snapshot_id": 53},
           "manifest_lists": {"53": [{"manifest_path": "s3://r", "root_manifest": True}]},
           "manifests": {"s3://r": [projected]}}
    assert list(mp.live_data(obs)) == ["n/t/data/00000-2-a.parquet"]
    assert not mp._is_manifest_location(row["location"])
    assert mp._is_manifest_location("s3://warehouse/n/t/metadata/leaf-1.parquet")


def test_v4_f02_rejection_is_expected_where_the_release_puts_the_check():
    """Main client: client-local (ER-FORMAT-V4-001). Stable client through a main server:
    server-side 400 (ER-FORMAT-V4-002). Stable/stable: no V4-F02 check exists, nothing
    is expected (measured: accepted)."""
    registry = er.load(REPO)
    op = "FORMAT.v4_snapshot_timestamp_behind"
    assert registry.find(client=MAIN, server="1.12.0", operation=op, table_format=4).id == "ER-FORMAT-V4-001"
    assert registry.find(client=MAIN, server=MAIN, operation=op, table_format=4).id == "ER-FORMAT-V4-001"
    server_side = registry.find(client="1.10.1", server=MAIN, operation=op, table_format=4)
    assert server_side.id == "ER-FORMAT-V4-002"
    assert server_side.exception == "org.apache.iceberg.exceptions.BadRequestException"
    assert server_side.registered["origin"] == "post_observation"
    assert registry.find(client="1.12.0", server="1.12.0", operation=op, table_format=4) is None


def test_fixture_failure_keeps_the_root_cause():
    """RL-0085: a failed fixture's reason must name the root cause, not only Spark's
    first generic 'aborting' lines (main/main V4 single-file fixture, run-s8-atomic-smain)."""
    from iceberg_compat.adapters.families._dataplane import fixture_failure_causes
    causes = ["ERROR OverwriteByExpressionExec: ... is aborting.",
              "ERROR OverwriteByExpressionExec: ... aborted.",
              "ERROR SparkSQLDriver: Failed in [INSERT OVERWRITE ...]",
              "org.apache.spark.SparkException: Writing job aborted",
              "Caused by: java.lang.UnsupportedOperationException: Cannot remove data files in v4"]
    out = fixture_failure_causes(causes)
    assert out[:3] == causes[:3]
    assert "Caused by: java.lang.UnsupportedOperationException: Cannot remove data files in v4" in out


def test_geo_bounds_normalise_every_representation_to_the_spec_serialisation():
    import base64
    import struct
    from iceberg_compat.adapters import v4_variants as VV
    want = {"lower": VV.GEO_LOWER_HEX, "upper": VV.GEO_UPPER_HEX}
    assert VV.GEO_LOWER_HEX == struct.pack("<dd", 1.0, 2.0).hex()
    assert VV.typed_geo_bounds({"lower_bound": {"x": 1, "y": 2}, "upper_bound": {"x": 3, "y": 4}}) == want
    assert VV.typed_geo_bounds({"geo_lower": [1.0, 2.0], "geo_upper": [3.0, 4.0]}) == want
    b64 = lambda x, y: base64.b64encode(struct.pack("<dd", x, y)).decode()
    assert VV.typed_geo_bounds({"lower_bound": b64(1, 2), "upper_bound": b64(3, 4)}) == want
    assert VV.typed_geo_bounds({"value_count": 2}) is None
    assert VV.typed_geo_bounds(None) is None


def test_root_causes_are_read_from_raw_stderr():
    from iceberg_compat.adapters.families._dataplane import root_causes
    stderr = "\n".join(["ERROR x is aborting."] * 20 + [
        "org.apache.spark.SparkException: Writing job aborted",
        "\tat org.apache.spark.Foo(Foo.scala:1)",
        "Caused by: java.lang.UnsupportedOperationException: Cannot remove data files in v4",
        "\tat org.apache.iceberg.RootManifestProducer.deleteDataFile(RootManifestProducer.java:89)",
        "Caused by: java.lang.UnsupportedOperationException: Cannot remove data files in v4"])
    assert root_causes(stderr) == [
        "Caused by: java.lang.UnsupportedOperationException: Cannot remove data files in v4"]


def test_root_causes_keep_bare_exception_lines():
    """MEASURED main/main V4: Spark prints the v4 producer's refusal as a bare line."""
    from iceberg_compat.adapters.families._dataplane import root_causes
    stderr = "\n".join(["ERROR OverwriteByExpressionExec: ... is aborting.",
                        "org.apache.spark.SparkException: Writing job aborted",
                        "java.lang.UnsupportedOperationException: Cannot remove data files in v4",
                        "\tat org.apache.iceberg.RootManifestProducer.deleteDataFile(X.java:89)",
                        "java.lang.UnsupportedOperationException: Cannot remove data files in v4"])
    assert root_causes(stderr) == [
        "java.lang.UnsupportedOperationException: Cannot remove data files in v4"]


def test_leftover_table_is_cleared_by_the_harness_not_the_client_under_test():
    """RL-0087: a stable client cannot load (hence DROP) a table main wrote at V4, so
    the previous case's table is removed from the catalog database by the harness."""
    from iceberg_compat.runner import execute as X
    sql = X.clear_leftover_sql("wg", "t")
    assert sql == ("DELETE FROM iceberg_tables WHERE table_namespace = 'wg' AND "
                   "table_name = 't' RETURNING metadata_location")
    assert "o''x" in X.clear_leftover_sql("wg", "o'x")


def test_admitted_stateful_tests_with_the_main_build_get_a_case_id(monkeypatch):
    """RL-0088: plan._obligation knew only stable pins, so an admitted stateful test with
    the frozen main build had case_id None and was never executable (543 such tests in
    the Step 7 manifest). Stable case ids must not change."""
    from iceberg_compat.planner import stateful_suite as S
    from iceberg_compat.planner.workloads import Workload
    from iceberg_compat.planner.operations import bind
    sctx = S.build_context(REPO, planner.load_inputs(REPO), pools=False)
    wl = Workload(actions=(bind("WRITE.insert_values", {"batch": 1, "start_id": 5}),),
                  initial_format=4, root_fixture="base", provenance=("test",))
    # Force admission regardless of evidence: the property is about case-id minting.
    forced = CapabilityEvidence(v4_standing=sctx.evidence.v4_standing)
    for c, s in ((MAIN, MAIN), ("1.12.0", MAIN), ("1.12.0", "1.12.0")):
        forced.set(CapabilityKey("WRITE.insert_values", c, s, 4),
                   CapabilityDecision(Capability.SUPPORTED, "test", basis="measured"))
    monkeypatch.setattr(sctx, "evidence", forced)
    for client, server in ((MAIN, MAIN), ("1.12.0", MAIN), ("1.12.0", "1.12.0")):
        obligation, _, _ = S.admit(sctx, wl, client, server)
        assert obligation.status.startswith("ADMITTED"), (client, server, obligation.reasons)
        assert obligation.case_id, (client, server)
