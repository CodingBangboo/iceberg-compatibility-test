"""Guards for the V4 verdict classification (decision D9, ADR-0007).

The negative tests are the point: an unknown capability must never become
PASS_EXPECTED_REJECTION, an unreconciled commit must never become BLOCKED, and a
draft format must not excuse a violated adopted contract.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from iceberg_compat.runner import v4_slice
from iceberg_compat.runner import v4_verdicts as v

MAIN = "main-3c9c63e64aea"
REMOVE = ["java.lang.UnsupportedOperationException: Cannot remove data files in v4"]
NO_MUTATION = {"mutated": False}
COMMIT_UNKNOWN_500 = [
    "26/12/15 WARN ErrorHandlers: Unable to parse error response",
    "java.lang.IllegalArgumentException: Cannot parse missing field: error",
    "org.apache.iceberg.exceptions.CommitStateUnknownException: Service failed: 500: {",
    '"message":"java.lang.IllegalArgumentException: Cannot parse missing list: manifests",',
    "Cannot determine whether the commit was successful or not, ...",
    "Caused by: org.apache.iceberg.exceptions.ServiceFailureException: Service failed: 500: {",
]
ABORTED = {"outcome": v.ABORTED, "removed_objects": [], "orphan_count": 3}


def _registry(**overrides) -> v.Registry:
    entry = dict(
        id="T-1", feature="V4-F05", client="main-*", server="any",
        operations=("delete_copy_on_write",),
        exception="java.lang.UnsupportedOperationException",
        message="Cannot remove data files in v4",
        basis_class="explicit_guard_in_source", basis={}, registered={},
    )
    entry.update(overrides)
    return v.Registry(expectations=[v.Expectation(**entry)], sha256="x")


def classify(**kwargs) -> dict:
    base = dict(operation="delete_copy_on_write", client=MAIN, server=MAIN,
                succeeded=False, messages=REMOVE, registry=_registry(),
                mutation=NO_MUTATION)
    base.update(kwargs)
    return v.classify_step(**base)


# --- the positive rule ------------------------------------------------------------

def test_registered_expectation_matched_with_no_mutation_is_expected_rejection():
    out = classify()
    assert out["verdict"] == v.PASS_EXPECTED_REJECTION
    assert out["expectation_id"] == "T-1"
    assert "does NOT establish feature support" in out["reason"]


# --- an unknown capability never becomes an expected rejection ---------------------

def test_unpredicted_explicit_unsupported_stays_blocked():
    out = classify(registry=v.Registry())
    assert out["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN
    assert out["verdict"] != v.PASS_EXPECTED_REJECTION
    assert out["observed"] == "EXPLICIT_UNSUPPORTED_NOT_PREDECLARED"
    assert out["candidate_expectation"]["message"]


def test_expectation_out_of_scope_does_not_apply():
    """V4-X0x are scoped to the main client: a stable client is never 'expected'."""
    assert classify(client="1.12.0")["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN
    assert classify(operation="delete_merge_on_read")["verdict"] == (
        v.BLOCKED_CAPABILITY_UNKNOWN)


def test_rejection_with_a_different_message_is_not_expected():
    out = classify(messages=["java.lang.UnsupportedOperationException: something else"])
    assert out["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN
    assert out["drift"] == "EXPECTATION_MISMATCH"


def test_right_message_wrong_exception_type_is_not_expected():
    out = classify(messages=["java.lang.IllegalStateException: Cannot remove data files in v4"])
    assert out["verdict"] != v.PASS_EXPECTED_REJECTION


def test_expected_rejection_that_succeeds_is_drift_not_a_pass():
    out = classify(succeeded=True, messages=[], data_correct=True)
    assert out["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN
    assert out["drift"] == "EXPECTED_REJECTION_DID_NOT_OCCUR"


def test_success_with_wrong_data_is_correctness_failure_even_if_expected():
    assert classify(succeeded=True, messages=[], data_correct=False)["verdict"] == (
        v.FAIL_CORRECTNESS)


def test_success_requires_a_data_oracle():
    with pytest.raises(ValueError):
        classify(succeeded=True, messages=[], registry=v.Registry())


# --- no forbidden mutation ---------------------------------------------------------

def test_expected_rejection_that_mutated_state_is_unsafe():
    out = classify(mutation={"mutated": True})
    assert out["verdict"] == v.FAIL_UNSAFE_REJECTION


def test_rejection_without_a_mutation_check_is_never_graded_as_pass():
    for mutation in (None, {"mutated": None}):
        out = classify(mutation=mutation)
        assert out["verdict"] == v.INCONCLUSIVE_COMMIT


# --- an unreconciled commit never becomes BLOCKED ----------------------------------

@pytest.mark.parametrize("reconciliation", [None, {"outcome": v.UNKNOWN}])
def test_unreconciled_commit_is_inconclusive_not_blocked(reconciliation):
    out = classify(messages=COMMIT_UNKNOWN_500, registry=v.Registry(), mutation=None,
                   reconciliation=reconciliation, operation="append")
    assert out["verdict"] == v.INCONCLUSIVE_COMMIT
    assert not out["verdict"].startswith("BLOCKED")
    assert out["rejection_class"] == v.REJECTION_COMMIT_STATE_UNKNOWN


def test_commit_reconciled_committed_without_data_check_stays_inconclusive():
    out = classify(messages=COMMIT_UNKNOWN_500, registry=v.Registry(), mutation=None,
                   reconciliation={"outcome": v.COMMITTED}, operation="append")
    assert out["verdict"] == v.INCONCLUSIVE_COMMIT


# --- draft status does not excuse a violated adopted contract ----------------------

def test_500_for_an_unparseable_request_that_did_not_commit_violates_the_rest_contract():
    out = classify(messages=COMMIT_UNKNOWN_500, registry=v.Registry(), mutation=None,
                   reconciliation=ABORTED, operation="append")
    assert out["verdict"] == v.FAIL_COMPATIBILITY
    (violation,) = out["contract_violations"]
    assert violation["contract"] == "REST.BAD_REQUEST_IS_400"
    assert violation["document"] == "open-api/rest-catalog-open-api.yaml"
    assert any(c["ref"] == "apache-iceberg-1.12.0" for c in violation["clauses"])
    assert violation["observed"]["client_could_not_parse_error_body"] is True


def test_contract_needs_reconciliation_proving_no_commit():
    """A 5xx is exactly what the contract allows for a genuinely unknown outcome."""
    assert v.rest_contract_violations(COMMIT_UNKNOWN_500, None) == []
    assert v.rest_contract_violations(COMMIT_UNKNOWN_500, {"outcome": v.UNKNOWN}) == []
    assert v.rest_contract_violations(COMMIT_UNKNOWN_500, {"outcome": v.COMMITTED}) == []


def test_clients_own_error_body_parse_failure_is_not_the_servers_parse_failure():
    only_client_side = [
        "java.lang.IllegalArgumentException: Cannot parse missing field: error",
        "org.apache.iceberg.exceptions.CommitStateUnknownException: Service failed: 500: {",
        '"message":"java.lang.NullPointerException",',
    ]
    assert v.rest_contract_violations(only_client_side, ABORTED) == []


def test_aborted_commit_without_a_parse_failure_is_an_ordinary_rejection():
    messages = [
        "org.apache.iceberg.exceptions.CommitStateUnknownException: Service failed: 503",
        "Cannot determine whether the commit was successful",
    ]
    out = classify(messages=messages, registry=v.Registry(), mutation=None,
                   reconciliation=ABORTED, operation="append")
    assert out["verdict"] == v.BLOCKED_CAPABILITY_UNKNOWN


# --- folding -------------------------------------------------------------------------

def test_fold_never_reports_a_case_with_an_expected_rejection_as_supported():
    assert v.fold([v.PASS_SUPPORTED, v.PASS_EXPECTED_REJECTION]) == v.PASS_EXPECTED_REJECTION


def test_fold_unknown_commit_outranks_blocked_and_failures_outrank_all():
    assert v.fold([v.BLOCKED_CAPABILITY_UNKNOWN, v.INCONCLUSIVE_COMMIT]) == v.INCONCLUSIVE_COMMIT
    assert v.fold([v.INCONCLUSIVE_COMMIT, v.FAIL_COMPATIBILITY]) == v.FAIL_COMPATIBILITY
    assert v.fold([v.FAIL_COMPATIBILITY, v.FAIL_UNSAFE_REJECTION]) == v.FAIL_UNSAFE_REJECTION
    assert v.fold([v.NOT_RUN]) == v.NOT_RUN


# --- the registry ---------------------------------------------------------------------

def _write_registry(tmp_path: Path, basis: dict) -> Path:
    (tmp_path / "v4").mkdir()
    (tmp_path / v.REGISTRY_RELATIVE_PATH).write_text(json.dumps({"expectations": [{
        "id": "T-1", "feature": "V4-F05",
        "scope": {"client": "main-*", "operations": ["x"]},
        "expected_rejection": {"exception": "E", "message": "m"},
        "basis": basis, "registered": {"origin": "post_observation"},
    }]}))
    return tmp_path


@pytest.mark.parametrize("basis", [
    {"class": "observed"},
    {"class": "execution_result"},
    {"class": "explicit_guard_in_source", "ref": "abc"},  # no path/line
])
def test_registry_refuses_a_basis_that_is_not_independent_of_execution(tmp_path, basis):
    with pytest.raises(v.RegistryError):
        v.load_registry(_write_registry(tmp_path, basis))


def test_committed_registry_is_valid_and_scoped_to_main(repo_root):
    registry = v.load_registry(repo_root)
    assert registry.expectations, "the committed registry must load"
    for expectation in registry.expectations:
        assert expectation.basis_class in v.ALLOWED_BASIS
        assert expectation.client.startswith("main-"), expectation.id
        assert expectation.registered.get("origin") in ("pre_observation", "post_observation")


def test_registry_edited_after_head_is_not_used(tmp_path):
    """An uncommitted registry could encode a prediction written after the result."""
    repo = _write_registry(tmp_path, {"class": "spec_text"})
    run = lambda *a: subprocess.run(["git", "-C", str(repo), *a], check=True,
                                    capture_output=True)
    run("init", "-q")
    run("-c", "user.email=t@t", "-c", "user.name=t", "add", "-A")
    run("-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "r")
    assert v4_slice.registry_provenance(repo)["registry_committed_at_head"] is True
    (repo / v.REGISTRY_RELATIVE_PATH).write_text(
        (repo / v.REGISTRY_RELATIVE_PATH).read_text() + " ")
    assert v4_slice.registry_provenance(repo)["registry_committed_at_head"] is False


# --- reconciliation from independent evidence ---------------------------------------

def _state(pointer="m1.json", snaps=(1,), objects=("ns/t/metadata/m1.json",), **extra):
    return {"catalog_db_pointer": pointer, "rest_pointer": pointer, "table_exists": True,
            "snapshot_ids": list(snaps), "objects": list(objects), "errors": [], **extra}


def test_reconcile_unchanged_pointer_is_aborted_and_lists_orphans():
    before = _state()
    after = _state(objects=("ns/t/metadata/m1.json", "ns/t/data/00000-x.parquet",
                            "ns/t/metadata/root-abc.parquet"))
    out = v4_slice.reconcile(before, after)
    assert out["outcome"] == v.ABORTED
    assert out["orphans_by_kind"] == {"data_file": ["00000-x.parquet"],
                                      "root_manifest": ["root-abc.parquet"]}
    assert v4_slice.mutation_from(out)["mutated"] is False


def test_reconcile_moved_pointer_with_new_snapshot_is_committed():
    out = v4_slice.reconcile(_state(), _state(pointer="m2.json", snaps=(1, 2)))
    assert out["outcome"] == v.COMMITTED
    assert v4_slice.mutation_from(out)["mutated"] is True


@pytest.mark.parametrize("after", [
    _state(errors=["catalog database unreadable"]),
    _state(rest_pointer="other.json"),
    _state(pointer="m2.json", snaps=(2,)),          # history lost
    _state(rest_pointer=None, rest_error="503"),    # C-12: REST cannot confirm
])
def test_reconcile_never_guesses(after):
    out = v4_slice.reconcile(_state(), after)
    assert out["outcome"] == v.UNKNOWN
    assert v4_slice.mutation_from(out)["mutated"] is None


def test_moved_pointer_without_a_snapshot_is_a_metadata_only_commit():
    """RL-0101 (auditor F-04): before Step 9 this was UNKNOWN, so a rejected DDL that
    changed the table anyway graded INCONCLUSIVE_COMMIT, not FAIL_UNSAFE_REJECTION."""
    out = v4_slice.reconcile(_state(), _state(pointer="m2.json", snaps=(1,)))
    assert out["outcome"] == v.COMMITTED and out["commit_kind"] == "metadata"
    assert v4_slice.mutation_from(out)["mutated"] is True


def test_removed_preexisting_object_is_a_forbidden_mutation():
    out = v4_slice.reconcile(_state(objects=("a", "b")), _state(objects=("a",)))
    assert out["outcome"] == v.ABORTED
    assert v4_slice.mutation_from(out)["mutated"] is True


# --- record settlement ----------------------------------------------------------------

def test_assertions_on_a_rejected_steps_output_are_not_double_counted():
    record = v4_slice.SliceRecord(case_id="c", mode="m", cell="x", cell_kind="k")
    record.steps["read_after_transition"] = {"succeeded": False,
                                             "verdict": v.PASS_EXPECTED_REJECTION}
    record.assertions = {
        "rows": v4_slice._check(False, 1, 0, derived_from="read_after_transition"),
        "durable": v4_slice._check(True, 1, 1),
    }
    assert record.settle().verdict == v.PASS_EXPECTED_REJECTION


def test_failed_fixture_validity_is_blocked_fixture_not_a_finding():
    record = v4_slice.SliceRecord(case_id="c", mode="m", cell="x", cell_kind="k")
    record.assertions = {"layout": v4_slice._check(False, 1, 2, fixture_validity=True)}
    assert record.settle().verdict == v.BLOCKED_FIXTURE


# --- DELETE physical path, from storage ----------------------------------------------

@pytest.mark.parametrize("new, summary, path", [
    ({"deletion_vector_file": ["d.puffin"]}, {}, "merge_on_read_deletion_vector"),
    ({"delete_file": ["x-deletes.parquet"]}, {}, "merge_on_read_position_delete"),
    ({"data_file": ["n.parquet"]}, {"deleted-data-files": "1"}, "copy_on_write_rewrite"),
    ({}, {"deleted-data-files": "1"}, "metadata_delete"),
    ({}, {}, "unrecognised"),
])
def test_delete_path_classification(new, summary, path):
    assert v4_slice.classify_delete_path({"new_objects_by_kind": new}, summary)["path"] == path


# --- the committed ledger obeys the policy ---------------------------------------------

def test_committed_v4_ledger_obeys_the_classification_policy(repo_root):
    ledger = json.loads((repo_root / "v4" / "V4-R05-experimental-ledger.json").read_text())
    assert ledger["is_pass"] is False
    assert "verdict_policy" in ledger, "ledger predates D9; regenerate it"
    registry_ids = {e.id for e in v.load_registry(repo_root).expectations}
    for case in ledger["cases"]:
        steps = case.get("steps") or {}
        for name, step in steps.items():
            where = f"{case['case_id']}::{name}"
            if step.get("rejection_class") == v.REJECTION_COMMIT_STATE_UNKNOWN:
                assert step["verdict"] == v.INCONCLUSIVE_COMMIT or step["verdict"].startswith(
                    "FAIL"), where
                assert step.get("reconciliation"), f"{where}: unknown commit not reconciled"
            if step.get("verdict") == v.PASS_EXPECTED_REJECTION:
                assert step.get("expectation_id") in registry_ids, where
                assert (step.get("mutation") or {}).get("mutated") is False, where
        if case["verdict"] == v.PASS_EXPECTED_REJECTION:
            assert any(s.get("verdict") == v.PASS_EXPECTED_REJECTION for s in steps.values())
        if case["verdict"].startswith("FAIL_COMPATIBILITY"):
            assert any(s.get("contract_violations") or s.get("verdict") == v.FAIL_COMPATIBILITY
                       for s in steps.values()), case["case_id"]


def _run_write(monkeypatch, *, creator_rows=None, pointer_present=True):
    from types import SimpleNamespace

    ptr = "v4slice/t/metadata/snap-2.avro"
    after = _state(pointer="m2.json", snaps=(1, 2),
                   objects=("ns/t/metadata/m1.json",) + ((ptr,) if pointer_present else ()),
                   snapshot_files=["s3://warehouse/" + ptr])
    states = iter([_state(), _state(), after])
    monkeypatch.setattr(v4_slice, "capture_commit_state", lambda ctx, t: next(states))
    good = v4_slice._dicts(v4_slice.BASE_A + v4_slice.BASE_B)

    def fake_run_sql(container, sql, classpath, **kw):
        if sql.startswith("INSERT"):
            return SimpleNamespace(ok=True, returncode=0, rows=[], stderr="")
        if classpath == "old":  # the writer cannot read the table
            return SimpleNamespace(ok=False, returncode=1, rows=[],
                                   stderr="java.lang.UnsupportedOperationException: "
                                          "Custom types are not yet supported")
        rows = creator_rows if (classpath == "new" and creator_rows is not None) else good
        return SimpleNamespace(ok=True, returncode=0, rows=rows, stderr="")

    monkeypatch.setattr(v4_slice.spark, "run_sql", fake_run_sql)
    monkeypatch.setattr(v4_slice, "_grade_rejection",
                        lambda record, *a, **k: record.steps.setdefault(
                            k["step"], {"succeeded": False,
                                        "verdict": v.BLOCKED_CAPABILITY_UNKNOWN}))
    record = v4_slice.SliceRecord(case_id="c", mode="m", cell="x", cell_kind="k")
    v4_slice._read_then_write(record, SimpleNamespace(spark_container="s"), "t",
                              classpath="old", client="1.10.1", server="1.12.0",
                              registry=v.Registry(), verifier_classpath="new",
                              verifier="1.12.0", extra_readers=[("main", "main")])
    return record.steps["write_after_transition"]


def test_a_committed_write_whose_readback_fails_is_not_an_unsafe_rejection(monkeypatch):
    """Regression: INSERT and SELECT used to run as ONE graded step, so client
    1.10.1's committed INSERT followed by a refused SELECT was graded
    FAIL_UNSAFE_REJECTION. The write is now graded alone and its rows verified by
    the table's creator, plus extra readers."""
    write = _run_write(monkeypatch)
    assert write["verdict"] == v.PASS_SUPPORTED
    assert write["committed_rows_verified_by"] == "1.12.0"
    assert write["writer_could_not_read_back"] is True
    assert write["cross_reader_verification"]["main"]["all_rows_exact"] is True
    assert write["metadata_well_formed"]["every_snapshot_pointer_file_exists"] is True


def test_a_write_its_creator_cannot_read_back_exactly_is_a_correctness_failure(monkeypatch):
    """Draft or not: a write that damages data for the table's creator is FAIL_CORRECTNESS."""
    lost_one = v4_slice._dicts(v4_slice.BASE_A + v4_slice.BASE_B)[:-1]
    assert _run_write(monkeypatch, creator_rows=lost_one)["verdict"] == v.FAIL_CORRECTNESS


def test_a_write_leaving_a_dangling_snapshot_pointer_is_a_correctness_failure(monkeypatch):
    assert _run_write(monkeypatch, pointer_present=False)["verdict"] == v.FAIL_CORRECTNESS


def test_orphans_after_an_aborted_attempt_are_listed_with_the_reason_they_are_allowed():
    out = v4_slice.reconcile(_state(), _state(objects=("ns/t/metadata/m1.json",
                                                       "ns/t/data/x-deletes.puffin")))
    mutation = v4_slice.mutation_from(out)
    assert mutation["mutated"] is False
    assert mutation["orphans_by_kind"] == {"deletion_vector_file": ["x-deletes.puffin"]}
    assert "unreferenced files may remain" in mutation[
        "why_orphans_are_not_a_forbidden_mutation"]


def test_rest_contract_records_why_not_unsafe_rejection_and_the_attribution():
    contract = v.CONTRACTS["REST.BAD_REQUEST_IS_400"]
    assert "not FAIL_UNSAFE_REJECTION" in contract["verdict_rationale"]
    assert "1.10.1, 1.12.0 and" in contract["attribution"]


def test_layout_check_ignores_files_left_by_an_earlier_dropped_table():
    """Regression: DROP TABLE without PURGE leaves old files under the prefix; the
    second slice run graded every DELETE probe BLOCKED_FIXTURE because of them."""
    stale = "v4slice/t/data/00000-old.parquet"
    before = _state(objects=(stale, "v4slice/t/metadata/m1.json"))
    after = _state(objects=(stale, "v4slice/t/metadata/m1.json",
                            "v4slice/t/data/00000-new.parquet"))
    assert v4_slice.seeded_data_files(before, after) == ["v4slice/t/data/00000-new.parquet"]
