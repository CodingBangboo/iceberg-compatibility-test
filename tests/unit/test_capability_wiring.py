"""Phase 4 Step 4 (Batch A, first deliverable): capability evidence wired into planning.

Pins, against the real planner, executor and CLI (I/O faked where needed):

* every planning entry point loads ``spec/capability/`` and records which evidence
  it used; a malformed file fails loudly and is never read as empty;
* the precedence between an adapter's ``declare_capability`` claim and a recorded
  entry (`adapters.capability.resolve`, D11);
* the ``observe`` / ``measured`` admission policy (D11, refining A-P4-1); the
  default ``observe`` changes no output;
* UNKNOWN never becomes an expected rejection, and KNOWN_UNSUPPORTED from evidence
  never yields PASS_EXPECTED_REJECTION;
* the deterministic recorder (``iceberg-compat capability-record``).
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import shutil
from pathlib import Path

import pytest

from iceberg_compat import cli
from iceberg_compat.adapters import capability, capability_recorder as recorder
from iceberg_compat.adapters.base import (
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    CapabilityKey,
)
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner.admission import (
    BLOCKED_CAPABILITY_UNKNOWN,
    BLOCKED_PENDING_ATOMIC_EVIDENCE,
    EXPECTED_NEGATIVE,
    validate_stepwise,
)
from ._emulated_overwrite import ConditionalOverwrite
from iceberg_compat.planner.operations import (
    DeleteRowsMor,
    InsertValues,
    Registry,
    UpgradeFormat,
    bind,
)
from iceberg_compat.planner.releases import compile_schedule
from iceberg_compat.planner.workloads import Policy, initial_state
from iceberg_compat.runner import execute
from iceberg_compat.runner import v4_verdicts as v
from iceberg_compat.services.state import StackContext
from tests.unit.test_execute_grading import (
    MERGE_STDERR,
    World,
    _install,
    ok_insert,
    rejected,
    seeded_world,
)

REPO = Path(__file__).resolve().parents[2]
INVENTORY = [o["operation_id"] for o in json.loads(
    (REPO / "spec/phase1/operations.json").read_text())]
SMALL = dict(policy=Policy(max_semantic_operations=3, max_binary_transitions=1),
             max_workloads=2, max_transitions_for_paths=1)


def pinned(table_format: int = 2, client: str = "1.12.0", server: str = "1.12.0"):
    state = initial_state(table_format, seeded=True)
    return dataclasses.replace(state, client_pin=client, server_pin=server)


def measured(capability_value: Capability = Capability.SUPPORTED, basis: str = "measured"):
    return CapabilityDecision(capability_value, "recorded", evidence=f"{basis}: run",
                              basis=basis)


# --- loading: every entry point, loudly -------------------------------------------

@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A planning-capable copy of the repo's spec inputs."""
    shutil.copytree(REPO / "spec", tmp_path / "spec")
    shutil.copy(REPO / "resolved-lock.json", tmp_path)
    # Step 8: the V4 operation variants (and the operation audit) are planning inputs
    # too; spec/capability holds measured entries for variants such as
    # FORMAT.v4_geo_bounds, which validate only against v4/V4-operations.json.
    (tmp_path / "v4").mkdir()
    for name in ("V4-operations.json", "V4-R01-operation-audit.json"):
        shutil.copy(REPO / "v4" / name, tmp_path / "v4" / name)
    # These tests use WRITE as their synthetic family and need its file empty, as every
    # file was when they were written. Batches now record real WRITE entries (Batch A:
    # WRITE.insert_select), so the sandbox copy starts with WRITE's entries cleared;
    # the other families' real entries stay, and the tests assert they are untouched.
    write = tmp_path / "spec/capability/write.json"
    data = json.loads(write.read_text())
    data["entries"] = []
    write.write_text(json.dumps(data, indent=2) + "\n")
    return tmp_path


def test_load_inputs_loads_the_evidence_files_and_their_provenance():
    inputs = planner.load_inputs(REPO)
    assert isinstance(inputs.capability_evidence, CapabilityEvidence)
    record = inputs.capability_provenance
    files = sorted((REPO / capability.CAPABILITY_DIR).glob("*.json"))
    assert len(record["files"]) == len(files) == 21
    for path in files:
        rel = str(path.relative_to(REPO))
        assert record["files"][rel]["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert record["entries_total"] == sum(f["entries"] for f in record["files"].values())


@pytest.mark.slow
def test_the_ledger_records_which_evidence_and_policy_planned_it():
    ledger, _ = planner.generate(planner.load_inputs(REPO), **SMALL)
    record = ledger.as_dict()["capability_evidence"]
    assert record["source"] == "spec/capability"
    assert record["policy"] == "observe"
    # D13: atomic cases are capability probes under every policy.
    assert record["tiers"] == {"atomic": "probe", "stateful": "observe",
                               "dynamic": "observe"}
    assert len(record["files"]) == 21 and "combined_sha256" in record


def test_the_ledger_provenance_follows_the_file_content(repo):
    before = planner.load_inputs(repo).capability_provenance
    path = repo / "spec/capability/write.json"
    data = json.loads(path.read_text())
    data["entries"].append(MEASURED_ENTRY)
    path.write_text(json.dumps(data, indent=2) + "\n")
    after = planner.load_inputs(repo).capability_provenance
    assert after["files"]["spec/capability/write.json"]["entries"] == 1
    assert after["entries_total"] == before["entries_total"] + 1
    assert after["combined_sha256"] != before["combined_sha256"]


@pytest.mark.parametrize("damage, message", [
    (lambda p: p.write_text("{not json"), "unreadable JSON"),
    (lambda p: p.write_text(json.dumps({"family": "WRITE", "entries": ["x"]})),
     "must be an object"),
    (lambda p: p.write_text(json.dumps([])), "top level"),
    (lambda p: p.write_text(json.dumps({"family": "WRITE"})), "entries must be a list"),
])
def test_a_malformed_file_fails_planning_loudly(repo, damage, message):
    damage(repo / "spec/capability/write.json")
    with pytest.raises(capability.CapabilityFileError, match=message):
        planner.load_inputs(repo)


def test_a_missing_evidence_directory_is_not_read_as_empty(repo):
    shutil.rmtree(repo / capability.CAPABILITY_DIR)
    with pytest.raises(capability.CapabilityFileError, match="missing"):
        planner.load_inputs(repo)


def test_hand_built_inputs_without_evidence_are_refused():
    inputs = dataclasses.replace(planner.load_inputs(REPO), capability_evidence=None)
    with pytest.raises(ValueError, match="no capability evidence"):
        planner.generate(inputs, **SMALL)
    with pytest.raises(ValueError, match="no capability evidence"):
        planner.representative_plans(inputs, client="1.12.0", server="1.12.0")


@pytest.mark.slow
def test_planning_uses_the_file_evidence(repo):
    """A recorded KNOWN_UNSUPPORTED changes admission: the files really are wired."""
    path = repo / "spec/capability/read.json"
    data = json.loads(path.read_text())
    data["entries"].append({
        "key": {"operation_id": "READ.scan", "client": None, "server": None,
                "table_format": None},
        "capability": "KNOWN_UNSUPPORTED", "reason": "test",
        "evidence": {"basis": "spec_text", "reference": "test fixture"},
    })
    path.write_text(json.dumps(data, indent=2) + "\n")
    _, baseline = planner.generate(planner.load_inputs(REPO), **SMALL)
    _, changed = planner.generate(planner.load_inputs(repo), **SMALL)
    reads = lambda obs: [  # noqa: E731
        d for o in obs for d in o.step_decisions if d["label"].startswith("READ.scan")]
    assert any(d["status"] == "ADMITTED" for d in reads(baseline))
    assert reads(changed) and all(
        d["capability"] == "KNOWN_UNSUPPORTED" for d in reads(changed)
        if d["status"] not in ("NOT_RUN_BLOCKED_PREFIX",))


@pytest.mark.slow
def test_representative_entries_carry_their_tier_and_evidence_record():
    entries = planner.representative_plans(
        planner.load_inputs(REPO), client="1.10.1", server="1.10.1",
        upgrade_to_server="1.12.0")
    assert entries
    for entry in entries:
        # D13: atomic plans are probes; stateful/dynamic stay observe by default.
        expected = "probe" if entry["obligation"].mode == "atomic" else "observe"
        assert entry["capability_tier"] == expected
        assert entry["capability_evidence"]["source"] == "spec/capability"


def test_extensibility_bases_synthetic_evidence_on_the_files():
    from iceberg_compat.runner import extensibility

    base = CapabilityEvidence({"X.op": measured()})
    synthetic = extensibility.build_synthetic(with_mock_capability=True)
    merged = extensibility._evidence_with(synthetic, base)
    assert merged.size() == base.size() + len(synthetic.capabilities)
    assert base.size() == 1, "the synthetic entries must not leak into the base"


# --- precedence (D11) ---------------------------------------------------------------

def test_rule1_the_format_floor_beats_a_measured_supported_entry():
    state = pinned(1)
    evidence = CapabilityEvidence({"DELETE.row_mor": measured()})
    decision = capability.resolve(DeleteRowsMor(), state, {}, evidence, "measured")
    assert decision.capability is Capability.KNOWN_UNSUPPORTED
    assert "format" in decision.reason


def test_rule1_the_format_floor_beats_a_recorded_blocked_entry():
    evidence = CapabilityEvidence({"DELETE.row_mor": measured(
        Capability.BLOCKED_FIXTURE, "spec_text")})
    decision = capability.resolve(DeleteRowsMor(), pinned(1), {}, evidence, "observe")
    assert decision.capability is Capability.KNOWN_UNSUPPORTED
    assert "format" in decision.reason


def test_rule2_a_recorded_limitation_also_beats_a_binding_specific_unknown():
    adapter = UpgradeFormat()
    evidence = CapabilityEvidence({adapter.operation_id: measured(
        Capability.KNOWN_UNSUPPORTED, "spec_text")})
    assert adapter.capability(pinned(3), {"to": 4}, CapabilityEvidence()).capability \
        is Capability.UNKNOWN
    decision = capability.resolve(adapter, pinned(3), {"to": 4}, evidence, "observe")
    assert decision.capability is Capability.KNOWN_UNSUPPORTED


@pytest.mark.parametrize("recorded", [
    Capability.KNOWN_UNSUPPORTED, Capability.BLOCKED_FIXTURE, Capability.BLOCKED_ARTIFACT])
@pytest.mark.parametrize("tier", ["observe", "measured"])
def test_rule2_a_recorded_limitation_beats_an_adapter_supported_claim(recorded, tier):
    state = pinned()
    assert InsertValues().capability(state, {}, CapabilityEvidence()).is_supported
    evidence = CapabilityEvidence({"WRITE.insert_values": measured(recorded, "spec_text")})
    assert capability.resolve(InsertValues(), state, {}, evidence, tier).capability is recorded


def test_rule3_measured_support_replaces_the_documentation_claim():
    evidence = CapabilityEvidence({"WRITE.insert_values": measured()})
    decision = capability.resolve(InsertValues(), pinned(), {}, evidence, "observe")
    assert decision.capability is Capability.SUPPORTED and decision.basis == "measured"


def test_rule3_recorded_support_never_overrides_a_binding_specific_refusal():
    state = pinned(3)
    adapter = UpgradeFormat()
    evidence = CapabilityEvidence({adapter.operation_id: measured()})
    claim = adapter.capability(state, {"to": 4}, CapabilityEvidence())
    assert claim.capability is Capability.UNKNOWN
    decision = capability.resolve(adapter, state, {"to": 4}, evidence, "observe")
    assert decision.capability is Capability.UNKNOWN


def test_rule4_observe_tier_keeps_the_adapter_claim_without_evidence():
    decision = capability.resolve(InsertValues(), pinned(), {}, CapabilityEvidence(), "observe")
    assert decision == InsertValues().capability(pinned(), {}, CapabilityEvidence())


def test_rule4_measured_tier_does_not_admit_a_documentation_claim():
    decision = capability.resolve(InsertValues(), pinned(), {}, CapabilityEvidence(), "measured")
    assert decision.capability is Capability.UNKNOWN
    assert "measured tier" in decision.reason


def test_rule4_measured_tier_does_not_admit_non_measured_support():
    evidence = CapabilityEvidence({"WRITE.insert_values": CapabilityDecision(
        Capability.SUPPORTED, "mock", evidence="synthetic")})
    decision = capability.resolve(InsertValues(), pinned(), {}, evidence, "measured")
    assert decision.capability is Capability.UNKNOWN


@pytest.mark.parametrize("adapter", [InsertValues(), ConditionalOverwrite()])  # emulation: test-only (D16)
def test_rule4_measured_tier_admits_a_measured_entry(adapter):
    evidence = CapabilityEvidence({
        CapabilityKey(adapter.operation_id, "1.12.0", "1.12.0", 2): measured()})
    assert capability.resolve(adapter, pinned(), {}, evidence, "measured").is_supported
    other = pinned(client="1.10.1")
    assert capability.resolve(adapter, other, {}, evidence, "measured").capability \
        is Capability.UNKNOWN


def test_unknown_tiers_and_policies_are_refused():
    with pytest.raises(ValueError):
        capability.resolve(InsertValues(), pinned(), {}, CapabilityEvidence(), "strict")
    with pytest.raises(ValueError):
        capability.tier_for("strict", "stateful")
    with pytest.raises(ValueError):
        planner.generate(planner.load_inputs(REPO), capability_policy="strict", **SMALL)


def test_policies_are_as_decided():
    assert capability.DEFAULT_POLICY == "observe"
    # D13 (user, 2026-12-16): atomic cases are capability probes under every policy.
    assert capability.POLICIES["observe"] == {
        "atomic": "probe", "stateful": "observe", "dynamic": "observe"}
    assert capability.POLICIES["measured"] == {
        "atomic": "probe", "stateful": "measured", "dynamic": "measured"}


# --- admission: UNKNOWN never becomes an expected rejection --------------------------

def test_measured_tier_blocks_and_never_turns_unknown_into_expected_negative():
    schedule = compile_schedule((bind("WRITE.insert_values", {"start_id": 3}),
                                 bind("READ.scan")), (), ())
    result = validate_stepwise(schedule, initial_state(2, seeded=True), Registry(INVENTORY),
                               CapabilityEvidence(), client="1.12.0", server="1.12.0",
                               tier="measured")
    assert result.admitted is False
    # D20: a documented claim without a measured record is *pending atomic evidence*,
    # not a genuine unknown; admission keeps modelling the success path, so BOTH steps
    # are named, and the plan is blocked by nothing else.
    assert [s.status for s in result.steps] == [BLOCKED_PENDING_ATOMIC_EVIDENCE] * 2
    assert [k["operation_id"] for k in result.pending] == ["WRITE.insert_values", "READ.scan"]
    assert all(k["table_format"] == 2 and k["client"] == "1.12.0" for k in result.pending)
    assert result.pending_only
    assert all(s.status != EXPECTED_NEGATIVE for s in result.steps)


def test_a_genuine_unknown_still_blocks_the_suffix():
    """D20 changes only measured-tier pending claims: an adapter with no claim at all
    (UNKNOWN) still blocks, and the suffix is not run."""
    from iceberg_compat.planner.admission import NOT_RUN_BLOCKED_PREFIX

    schedule = compile_schedule((bind("FORMAT.v3_row_lineage"), bind("READ.scan")), (), ())
    # V4 is outside the probe adapter's evidenced formats: no standing, a genuine unknown.
    result = validate_stepwise(schedule, initial_state(4, seeded=True), Registry(INVENTORY),
                               CapabilityEvidence(), client="1.12.0", server="1.12.0",
                               tier="measured")
    assert result.steps[0].status == BLOCKED_CAPABILITY_UNKNOWN
    assert result.steps[1].status == NOT_RUN_BLOCKED_PREFIX
    assert not result.pending_only
    # Inside them, a no-claim probe is pending: its atomic probe would supply the record.
    result = validate_stepwise(schedule, initial_state(3, seeded=True), Registry(INVENTORY),
                               CapabilityEvidence(), client="1.12.0", server="1.12.0",
                               tier="measured")
    assert result.steps[0].status == BLOCKED_PENDING_ATOMIC_EVIDENCE


def test_known_unsupported_evidence_is_a_safe_negative_obligation_only():
    evidence = CapabilityEvidence({"WRITE.insert_values": measured(
        Capability.KNOWN_UNSUPPORTED, "spec_text")})
    schedule = compile_schedule((bind("WRITE.insert_values", {"start_id": 3}),), (), ())
    result = validate_stepwise(schedule, initial_state(2, seeded=True), Registry(INVENTORY),
                               evidence, client="1.12.0", server="1.12.0")
    assert result.steps[0].status == EXPECTED_NEGATIVE


# --- the default policy changes nothing; the measured policy drops plans --------------

@pytest.fixture(scope="module")
def plans():
    inputs = planner.load_inputs(REPO)
    implicit = planner.generate(inputs, **SMALL)[1]
    observe = planner.generate(inputs, capability_policy="observe", **SMALL)[1]
    strict = planner.generate(inputs, capability_policy="measured", **SMALL)[1]
    return implicit, observe, strict


@pytest.mark.slow
def test_default_policy_equals_explicit_observe(plans):
    implicit, observe, _ = plans
    assert [o.as_dict() for o in implicit] == [o.as_dict() for o in observe]


@pytest.mark.slow
def test_measured_policy_registers_the_same_obligations_and_admits_a_subset(plans):
    _, observe, strict = plans
    assert [o.candidate_id for o in observe] == [o.candidate_id for o in strict]
    admitted = lambda o: o.status.startswith("ADMITTED")  # noqa: E731
    for a, b in zip(observe, strict):
        assert not (admitted(b) and not admitted(a)), "measured tier must only remove"
        if a.mode == "atomic":
            assert a.as_dict() == b.as_dict(), "atomic probes stay in the observe tier"
    dropped = [a for a, b in zip(observe, strict) if admitted(a) and not admitted(b)]
    assert dropped and {o.mode for o in dropped} <= {"stateful", "dynamic"}


@pytest.mark.slow
def test_with_empty_files_measured_admits_only_floor_negative_sequences(plans):
    """Nothing is measured yet: a stateful/dynamic plan survives only when every
    operation step is a format-floor safe negative (rule 1, spec not evidence)."""
    _, _, strict = plans
    for obligation in strict:
        if obligation.mode == "atomic" or not obligation.status.startswith("ADMITTED"):
            continue
        for step in obligation.step_decisions:
            if step["kind"] == "operation":
                assert step["status"] == EXPECTED_NEGATIVE
                assert step["capability"] == "KNOWN_UNSUPPORTED"


# --- executor --------------------------------------------------------------------------

def run_plan(monkeypatch, world, root, actions, *, evidence, tier="observe",
             provenance=None):
    _install(monkeypatch, world)
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=tuple(("operation", a) for a in actions),
        root=root, registry=Registry(INVENTORY), evidence=evidence,
        jars_dir=Path("/nonexistent"), repo=REPO, initial_format=2,
        capability_tier=tier, capability_provenance=provenance,
    )


def test_known_unsupported_evidence_never_yields_pass_expected_rejection(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": rejected(MERGE_STDERR)}
    evidence = CapabilityEvidence({"WRITE.insert_values": measured(
        Capability.KNOWN_UNSUPPORTED, "spec_text")})
    result = run_plan(monkeypatch, world, root,
                      [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})],
                      evidence=evidence)
    assert result.steps[0].grading["claimed"] == v.CLAIM_REJECTION
    assert result.steps[0].verdict != v.PASS_EXPECTED_REJECTION
    assert result.verdict != v.PASS_EXPECTED_REJECTION


def test_executor_resolves_with_the_admission_tier(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    actions = [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})]
    observe = run_plan(monkeypatch, world, root, actions, evidence=CapabilityEvidence())
    assert observe.verdict == v.PASS_SUPPORTED
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    strict = run_plan(monkeypatch, world, root, actions, evidence=CapabilityEvidence(),
                      tier="measured")
    assert strict.steps[0].verdict == v.BLOCKED_CAPABILITY_UNKNOWN


def test_execution_result_records_the_evidence_and_tier(monkeypatch):
    world, root = seeded_world()
    world.behaviour = {"INSERT INTO": ok_insert}
    record = {"source": "spec/capability", "files": {"spec/capability/write.json":
                                                      {"sha256": "x", "entries": 0}}}
    result = run_plan(monkeypatch, world, root,
                      [bind("WRITE.insert_values", {"batch": 1, "start_id": 3})],
                      evidence=CapabilityEvidence(), provenance=record)
    assert result.as_dict()["capability_evidence"] == dict(record, tier="observe")


def test_run_provenance_binds_the_files_to_head():
    record = capability.run_provenance(REPO, planner.load_inputs(REPO).capability_provenance)
    assert "git_head_at_run_start" in record and isinstance(record["committed_at_head"], bool)


# --- recorder ----------------------------------------------------------------------------

MEASURED_ENTRY = {
    "key": {"operation_id": "WRITE.insert_values", "client": "1.12.0", "server": "1.12.0",
            "table_format": 2},
    "capability": "SUPPORTED", "reason": "measured",
    "evidence": {"basis": "measured", "run": "artifacts/r/execution/x.json"},
}


def result_payload(**changes) -> dict:
    """An `iceberg-compat execute` result file for a passing atomic probe."""
    payload = {
        "mode": "atomic", "kind": "atomic", "candidate_id": "AT.1", "case_id": "CASE.1",
        "client": "1.12.0", "server": "1.12.0", "initial_format": 2,
        "verdict": "PASS_SUPPORTED", "mutation_test": False,
        "root_preparation": {"prepared": True},
        "expectation_registry": {"registry_committed_at_head": True},
        "capability_evidence": {"committed_at_head": True},
        "steps": [{
            "index": 1, "kind": "operation", "label": "WRITE.insert_values(batch=1)",
            "verdict": "PASS_SUPPORTED", "comparison": {"match": True},
            "request_evidence": {"request_observed_at_server": True},
            "grading": {"operation": "WRITE.insert_values"},
        }],
    }
    payload.update(changes)
    return payload


@pytest.fixture
def artifacts(tmp_path: Path) -> Path:
    path = tmp_path / "artifacts"
    (path / "run-1" / "execution").mkdir(parents=True)
    return path


def put(artifacts: Path, name: str, payload: dict) -> None:
    (artifacts / "run-1" / "execution" / name).write_text(json.dumps(payload))


def snapshot(repo: Path) -> dict:
    return {p.name: p.read_bytes() for p in (repo / capability.CAPABILITY_DIR).glob("*.json")}


def test_recorder_writes_measured_supported_from_a_passing_atomic_probe(repo, artifacts):
    put(artifacts, "atomic_AT.1.json", result_payload())
    # Entries batches have already recorded in other families are left alone; the
    # recorder adds exactly one WRITE entry (was `counts == {"WRITE": 1}` while every
    # family file was empty; Batch C recorded the first REF/META entries).
    _, baseline = capability.load(repo)
    outcome = recorder.record_run(repo, artifacts, "run-1")
    assert [r["key"] for r in outcome["recorded"]] == [MEASURED_ENTRY["key"]]
    entry = json.loads((repo / "spec/capability/write.json").read_text())["entries"][0]
    assert entry["capability"] == "SUPPORTED"
    assert entry["evidence"]["basis"] == "measured"
    assert entry["evidence"]["run"] == "artifacts/run-1/execution/atomic_AT.1.json"
    evidence, counts = capability.load(repo)
    assert counts == {**baseline, "WRITE": baseline.get("WRITE", 0) + 1}
    decision = capability.resolve(InsertValues(), pinned(), {}, evidence, "measured")
    assert decision.is_supported and decision.basis == "measured"


def test_recorder_is_deterministic_and_idempotent(repo, artifacts):
    put(artifacts, "atomic_AT.1.json", result_payload())
    recorder.record_run(repo, artifacts, "run-1")
    first = snapshot(repo)
    again = recorder.record_run(repo, artifacts, "run-1")
    assert again["recorded"] == [] and len(again["already_recorded"]) == 1
    assert snapshot(repo) == first


@pytest.mark.parametrize("changes, reason", [
    ({"mode": "stateful"}, "not an atomic case"),
    ({"mode": "dynamic"}, "not an atomic case"),
    ({"steps": result_payload()["steps"] * 2}, "single-operation"),
    ({"steps": [dict(result_payload()["steps"][0], kind="transition")]}, "single-operation"),
    ({"mutation_test": True}, "mutation"),
    ({"mutation_test": None}, "mutation"),
    ({"expectation_registry": {"registry_committed_at_head": False}}, "not committed"),
    ({"expectation_registry": None}, "not committed"),
    ({"capability_evidence": {"committed_at_head": False}}, "capability evidence"),
    ({"verdict": "PASS_EXPECTED_REJECTION"}, "SUPPORTED only"),
    ({"root_preparation": {"prepared": False}}, "root fixture"),
])
def test_recorder_skips_what_is_not_a_committed_atomic_pass(repo, artifacts, changes, reason):
    put(artifacts, "a.json", result_payload(**changes))
    before = snapshot(repo)
    outcome = recorder.record_run(repo, artifacts, "run-1")
    assert outcome["recorded"] == []
    assert reason in outcome["skipped"][0]["reason"]
    assert snapshot(repo) == before


def test_recorder_never_records_a_client_local_rejection(repo, artifacts):
    step = dict(result_payload()["steps"][0], verdict="BLOCKED_CAPABILITY_UNKNOWN",
                request_evidence={"request_observed_at_server": False})
    put(artifacts, "a.json", result_payload(verdict="BLOCKED_CAPABILITY_UNKNOWN",
                                            steps=[step]))
    outcome = recorder.record_run(repo, artifacts, "run-1")
    assert outcome["recorded"] == []
    assert "client-local" in outcome["skipped"][0]["reason"]


def test_recorder_never_records_a_rejection_even_one_seen_by_the_server(repo, artifacts):
    step = dict(result_payload()["steps"][0], verdict="BLOCKED_CAPABILITY_UNKNOWN")
    put(artifacts, "a.json", result_payload(verdict="BLOCKED_CAPABILITY_UNKNOWN",
                                            steps=[step]))
    assert recorder.record_run(repo, artifacts, "run-1")["recorded"] == []


def test_recorder_needs_the_server_to_have_seen_a_pass(repo, artifacts):
    step = dict(result_payload()["steps"][0],
                request_evidence={"request_observed_at_server": False})
    put(artifacts, "a.json", result_payload(steps=[step]))
    outcome = recorder.record_run(repo, artifacts, "run-1")
    assert outcome["recorded"] == [] and "client-local" in outcome["skipped"][0]["reason"]


def test_recorder_needs_a_data_oracle_match(repo, artifacts):
    step = dict(result_payload()["steps"][0], comparison=None)
    put(artifacts, "a.json", result_payload(steps=[step]))
    assert recorder.record_run(repo, artifacts, "run-1")["recorded"] == []


def test_recorder_skips_phase3_artifacts_without_provenance(repo, artifacts):
    payload = result_payload()
    for key in ("expectation_registry", "capability_evidence", "mutation_test"):
        payload.pop(key)
    put(artifacts, "a.json", payload)
    assert recorder.record_run(repo, artifacts, "run-1")["recorded"] == []


@pytest.mark.parametrize("existing_key", [
    MEASURED_ENTRY["key"],
    {"operation_id": "WRITE.insert_values", "client": None, "server": "1.12.0",
     "table_format": None},
])
def test_recorder_refuses_to_overwrite_a_conflicting_entry(repo, artifacts, existing_key):
    path = repo / "spec/capability/write.json"
    data = json.loads(path.read_text())
    data["entries"].append({
        "key": existing_key, "capability": "KNOWN_UNSUPPORTED", "reason": "cited",
        "evidence": {"basis": "spec_text", "reference": "doc"}})
    path.write_text(json.dumps(data, indent=2) + "\n")
    before = snapshot(repo)
    put(artifacts, "a.json", result_payload())
    with pytest.raises(recorder.RecorderError, match="conflicts"):
        recorder.record_run(repo, artifacts, "run-1")
    assert snapshot(repo) == before


def test_recorder_refuses_a_missing_run(repo, artifacts):
    with pytest.raises(recorder.RecorderError, match="does not exist"):
        recorder.record_run(repo, artifacts, "no-such-run")


def test_recorder_restores_files_when_a_recorded_entry_is_invalid(repo, artifacts):
    put(artifacts, "a.json", result_payload(client="9.9.9"))  # not in the lock
    before = snapshot(repo)
    with pytest.raises(recorder.RecorderError, match="restored"):
        recorder.record_run(repo, artifacts, "run-1")
    assert snapshot(repo) == before


def test_capability_record_cli(repo, artifacts, monkeypatch, capsys):
    monkeypatch.setattr(cli, "REPO", repo)
    put(artifacts, "atomic_AT.1.json", result_payload())
    put(artifacts, "stateful_ST.1.json", result_payload(mode="stateful"))
    base = ["capability-record", "--run", "run-1", "--artifacts", str(artifacts)]
    assert cli.main(base + ["--dry-run"]) == cli.EXIT_OK
    assert json.loads((repo / "spec/capability/write.json").read_text())["entries"] == []
    assert cli.main(base) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "recorded 1" in out and "skipped 1" in out and "re-freeze" in out
    assert len(json.loads((repo / "spec/capability/write.json").read_text())["entries"]) == 1
