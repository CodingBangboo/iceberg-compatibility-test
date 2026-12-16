"""F-01's scope is computed from per-operation evidence, never stated by analogy.

The first version of the finding said "every metadata table is rejected" and scoped
the verdict to "the META.* family" after testing six of the sixteen inventory
operations. These guards make the scope a function of what was executed: an
operation not run, one that passed on the failing cell, or one whose controls were
not clean can never appear in it.
"""

from __future__ import annotations

import json
from pathlib import Path

from iceberg_compat.runner import metadata_tables as mt

FAILING = "client 1.10.1 x server 1.12.0"
OTHERS = (
    ("client 1.10.1 x server 1.10.1", True),
    ("client 1.12.0 x server 1.12.0", True),
    ("client 1.12.0 x server 1.10.1", False),
)


def _ok():
    return {"ran": True, "ok": True, "suspicious_path_character": False}


def _rejected():
    return {"ran": True, "ok": False, "suspicious_path_character": True}


def _evidence(failing_ops: dict, other_overrides: dict | None = None) -> dict:
    """Every op OK everywhere, except as overridden."""
    other_overrides = other_overrides or {}
    cells = []
    for cell, control in OTHERS:
        reads = {op: _ok() for op in mt.OPERATIONS}
        reads.update(other_overrides.get(cell, {}))
        cells.append({"cell": cell, "is_same_version_control": control,
                      "verdict": "NOT_REPRODUCED", "metadata_tables": reads,
                      "ordinary_operations": {"ok": True}})
    reads = {op: _ok() for op in mt.OPERATIONS}
    reads.update(failing_ops)
    cells.append({"cell": FAILING, "is_same_version_control": False,
                  "verdict": "REPRODUCED", "metadata_tables": reads,
                  "ordinary_operations": {"ok": True}})
    return {
        "cells": cells,
        "server_path_probes": {
            "1.10.1": {"forms": {"unit_separator_ns": {"suspicious_path_character": False}}},
            "1.12.0": {"forms": {"unit_separator_ns": {"suspicious_path_character": True}}},
        },
        "jdbc_control": {"setup_ok": True,
                         "metadata_tables": {op: _ok() for op in mt.OPERATIONS}},
    }


def test_the_inventory_has_sixteen_meta_operations_and_all_are_executable(repo_root):
    """The catalogue must match the inventory exactly: a META.* operation added to the
    inventory and not to the runner would silently fall outside every future run."""
    ops = json.loads((repo_root / "spec" / "phase1" / "operations.json").read_text())
    inventory = {o["operation_id"] for o in ops if o["operation_id"].startswith("META.")}
    assert len(inventory) == 16
    assert set(mt.OPERATIONS) == inventory


def test_all_sixteen_rejected_gives_the_full_scope():
    result = mt.classify(_evidence({op: _rejected() for op in mt.OPERATIONS}))
    assert result["verdict"] == "FAIL_COMPATIBILITY"
    assert result["scope"].startswith("All 16 `META.*` operations")
    assert set(result["operation_scope"]["in_scope"]) == set(mt.OPERATIONS)


def test_only_the_original_six_rejected_never_claims_the_family():
    six = {f"META.{t}": _rejected() for t in mt.ORIGINAL_SIX}
    result = mt.classify(_evidence(six))
    assert result["verdict"] == "FAIL_COMPATIBILITY"
    assert result["scope"].startswith("6 of the 16")
    assert "family" not in result["scope"]
    assert set(result["operation_scope"]["in_scope"]) == set(six)
    # The ten that passed on the failing cell are named as NOT affected.
    assert "META.position_deletes" in result["operation_scope"]["unaffected"]
    assert "NOT affected on that cell" in result["scope"]


def test_an_operation_that_was_not_run_is_never_in_scope():
    failing = {op: _rejected() for op in mt.OPERATIONS}
    failing["META.metadata_time_travel"] = {"ran": False, "ok": None,
                                            "reason": "no snapshot id"}
    result = mt.classify(_evidence(failing))
    scope = result["operation_scope"]
    assert "META.metadata_time_travel" not in scope["in_scope"]
    assert "META.metadata_time_travel" in scope["excluded"]
    assert any("META.metadata_time_travel" in c for c in result["not_claimed"])


def test_a_control_failing_one_operation_removes_only_that_operation():
    failing = {op: _rejected() for op in mt.OPERATIONS}
    control_breaks = {"client 1.12.0 x server 1.12.0": {
        "META.position_deletes": {"ran": True, "ok": False,
                                  "suspicious_path_character": False}}}
    result = mt.classify(_evidence(failing, control_breaks))
    scope = result["operation_scope"]
    assert result["verdict"] == "FAIL_COMPATIBILITY"
    assert "META.position_deletes" not in scope["in_scope"]
    assert scope["excluded"]["META.position_deletes"] == "INCONCLUSIVE_CONTROLS_NOT_CLEAN"
    assert len(scope["in_scope"]) == 15


def test_a_failure_for_another_reason_is_not_attributed_to_the_path_rejection():
    failing = {op: _rejected() for op in mt.OPERATIONS}
    failing["META.metadata_df"] = {"ran": True, "ok": False,
                                   "suspicious_path_character": False}
    result = mt.classify(_evidence(failing))
    assert "META.metadata_df" not in result["operation_scope"]["in_scope"]
    assert (result["operation_scope"]["excluded"]["META.metadata_df"]
            == "FAILS_ONLY_ON_ONE_CELL_OTHER_CAUSE")


def test_every_control_failing_everything_is_inconclusive_not_a_verdict():
    failing = {op: _rejected() for op in mt.OPERATIONS}
    broken = {"client 1.10.1 x server 1.10.1": {op: _rejected() for op in mt.OPERATIONS}}
    result = mt.classify(_evidence(failing, broken))
    assert result["verdict"] == "INCONCLUSIVE_INFRA"
    assert result["scope"] is None


def test_an_unrelated_lakekeeper_failure_does_not_flip_the_attribution():
    """A control failing an operation OUTSIDE the scope says nothing about the scope."""
    six = {f"META.{t}": _rejected() for t in mt.ORIGINAL_SIX}
    lk = {op: _ok() for op in mt.OPERATIONS}
    lk["META.position_deletes"] = {"ran": True, "ok": False,
                                   "suspicious_path_character": False}
    result = mt.classify(_evidence(six) | {"second_rest_implementation": {
        "available": True, "usable_as_control": True, "setup_ok": True,
        "metadata_tables": lk, "metadata_tables_failed": ["META.position_deletes"],
    }})
    assert result["attribution"]["layer"] == "apache_rest_fixture_http_layer"


def test_committed_q2_evidence_scope_matches_its_own_cells(repo_root):
    """The committed finding's scope must be recomputable from its committed cells."""
    path = repo_root / "findings" / "Q2-metadata-table-rejection.json"
    evidence = json.loads(path.read_text())
    recomputed = mt.classify(evidence)
    assert recomputed["scope"] == evidence["classification"]["scope"]
    assert recomputed["verdict"] == evidence["classification"]["verdict"]


def test_findings_readme_does_not_overstate_f01(repo_root):
    text = (repo_root / "findings" / "README.md").read_text()
    start = text.index("## F-01")
    end = text.index("\n## ", start + 1)
    section = text[start:end]
    heading = section.splitlines()[0]
    assert "every metadata table" not in heading
    # The verdict paragraph, not the correction note that quotes the old wording.
    verdict = section[section.index("**Verdict:**"):section.index("**Attribution:**")]
    assert "family" not in verdict
    assert "16" in verdict or "sixteen" in verdict


def test_a_rejection_reported_only_on_stdout_is_still_recognised():
    """spark-submit puts the PySpark traceback on stdout. The first full run missed the
    DataFrame read's path rejection because only stderr was scanned."""
    from iceberg_compat.adapters.spark import SqlResult

    result = SqlResult(
        returncode=1,
        stdout="py4j.protocol.Py4JJavaError: ...\n: org.apache.iceberg.exceptions."
               'BadRequestException: Malformed request: {\n"message":"Suspicious Path '
               'Character",',
        stderr="WARN ErrorHandlers: Unable to parse error response\n"
               "java.lang.IllegalArgumentException: Cannot parse missing field: error",
        rows=[],
    )
    outcome = mt._outcome(result)
    assert outcome["suspicious_path_character"] is True
    assert outcome["bad_request"] is True
