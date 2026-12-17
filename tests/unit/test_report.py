"""`iceberg-compat report`: populations stay apart (Phase 4 O3 and RL-0010)."""

from __future__ import annotations

import json
from pathlib import Path

from iceberg_compat.reports import matrix


def _repo(tmp_path: Path, *, v4: bool = True) -> Path:
    run = tmp_path / "artifacts" / "run-1"
    (run / "attestation").mkdir(parents=True)
    (run / "attestation" / "a.json").write_text(json.dumps({
        "client_release": "1.10.2", "server_release": "1.11.0", "table_format": 2,
        "attested": True, "status": "RESOLVED",
    }))
    (run / "execution").mkdir()
    (run / "execution" / "atomic_x.json").write_text(json.dumps({
        "kind": "atomic", "verdict": "PASS_SUPPORTED", "client": "1.10.1",
        "server": "1.10.1", "initial_format": 2, "mode": "atomic",
    }))
    if v4:
        (tmp_path / "v4").mkdir()
        (tmp_path / "v4" / "V4-R05-experimental-ledger.json").write_text(json.dumps({
            "requirement": "V4-R05", "is_pass": False, "table_format": 4, "total_cases": 2,
            "cases": [
                {"case_id": "V4.A", "cell": "1.12.0 x 1.12.0", "verdict": "PASS_SUPPORTED",
                 "table_format": 4, "mode": "atomic"},
                {"case_id": "V4.B", "cell": "main-abc x 1.12.0",
                 "verdict": "FAIL_COMPATIBILITY", "table_format": 4, "mode": "atomic"},
            ],
        }))
    return tmp_path


def test_report_reads_the_v4_ledger_into_its_own_section(tmp_path):
    report = matrix.build(_repo(tmp_path))
    v4 = report["experimental_v4_ledger"]
    assert v4["executed_cases"] == 2 and v4["is_pass"] is False
    assert v4["by_lane"]["experimental_v4"]["PASS"] == 1
    assert v4["by_lane"]["experimental_v4_main"]["COMPATIBILITY_FAILURE"] == 1
    # never folded into the main populations, buckets or adopted matrix
    assert report["populations"]["executed_cases"] == 1
    assert sum(report["buckets_overall"].values()) == 1
    assert "1.12.0" not in report["compatibility_matrix_adopted"]
    assert "Experimental V4 ledger" in matrix.render_markdown(report)
    assert "v4-ledger" in matrix.render_csv(report)


def test_report_without_a_v4_ledger_still_builds(tmp_path):
    report = matrix.build(_repo(tmp_path, v4=False))
    assert report["experimental_v4_ledger"] is None


def test_attestation_is_not_a_compatibility_result(tmp_path):
    """An attested pair must not appear as a passing matrix cell (RL-0010)."""
    report = matrix.build(_repo(tmp_path))
    assert report["pin_attestations"]["pairs_attested"] == 1
    assert "1.10.2" not in report["compatibility_matrix_adopted"]
    assert all(c["gate"] != "gate2" for c in report["cases"])
    assert report["compatibility_matrix_adopted"]["1.10.1"]["1.10.1"]["PASS"] == 1


def test_committed_v4_ledger_is_read(repo_root):
    report = matrix.build(repo_root)
    ledger = json.loads((repo_root / matrix.V4_LEDGER).read_text())
    assert report["experimental_v4_ledger"]["executed_cases"] == len(ledger["cases"])
