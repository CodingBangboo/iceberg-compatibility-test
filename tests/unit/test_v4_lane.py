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
    for op in ("WRITE.insert_values", "PART.create_bucket", "DELETE.row_cow"):
        t = _template(ctx, op, 4)
        r = A.obligation(ctx, t, "stable", "1.12.0", "1.12.0")
        assert r["lane"] == A.LANE_V4
        assert r["status"] == A.S_PROBE, (op, r["status"], r["reason"])
        assert r["case_id"]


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
