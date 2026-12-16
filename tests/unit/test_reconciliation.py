"""Gate P4-01: the reconciliation artifacts are complete, consistent and current."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RECON = REPO / "spec" / "reconciliation"
LEDGER_COLUMNS = {"id", "classification", "record_ids", "source_paths", "prior_claim",
                  "current_evidence_or_decision", "resolution", "affected_artifacts",
                  "verification_test", "status"}


def _load(name: str) -> dict:
    return json.loads((RECON / name).read_text())


def _exists(path: str) -> bool:
    # Gitignored run evidence is named with its tracked summary; check the tracked part.
    path = path.split(" (")[0].split("::")[0]
    return path.startswith("artifacts") or (REPO / path).exists()


def test_crosswalk_covers_every_deck_slide_and_paths_exist():
    crosswalk = _load("crosswalk.json")
    ids = [r["id"] for r in crosswalk["requirements"]]
    assert len(ids) == len(set(ids))
    statuses = set(crosswalk["status_vocabulary"])
    covered = set()
    for row in crosswalk["requirements"]:
        assert row["phase4_status"] in statuses, row["id"]
        for key in ("spec", "code", "tests", "evidence"):
            for path in row[key]:
                assert _exists(path), f"{row['id']} {key}: {path}"
        for number in row["deck_slides"].replace("display", "").replace("(", " ").replace(
                ")", " ").replace(",", " ").split():
            if "-" in number:
                lo, hi = number.split("-")
                covered |= set(range(int(lo), int(hi) + 1))
            elif number.isdigit():
                covered.add(int(number))
    # slide 1 is the title slide
    assert set(range(2, 23)) <= covered


def test_ledger_entries_have_every_column_and_a_known_class():
    ledger = _load("correction_ledger.json")
    ids = [e["id"] for e in ledger["entries"]]
    assert len(ids) == len(set(ids))
    for entry in ledger["entries"]:
        assert LEDGER_COLUMNS <= set(entry), entry["id"]
        assert entry["classification"] in ledger["classifications"], entry["id"]
        for path in entry["source_paths"]:
            assert _exists(path), f"{entry['id']}: {path}"
        if entry["status"].startswith("RESOLVED"):
            test = entry["verification_test"].split(",")[0].strip()
            assert _exists(test), f"{entry['id']}: {test}"


def test_ledger_refs_in_the_crosswalk_resolve():
    ledger_ids = {e["id"] for e in _load("correction_ledger.json")["entries"]}
    for row in _load("crosswalk.json")["requirements"]:
        assert set(row["ledger_refs"]) <= ledger_ids, row["id"]


def test_curated_audit_is_current_and_drops_nothing():
    result = subprocess.run([sys.executable, str(REPO / "scripts/curated_audit.py"), "--check"],
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    audit = _load("curated_interactions_audit.json")
    interactions = json.loads((REPO / "spec/phase2/interactions.json").read_text())
    assert [r["interaction_id"] for r in audit["interactions"]] == [
        i["interaction_id"] for i in interactions]
    assert audit["after"]["compiled"] + audit["after"]["retained"] == 44
    for record in audit["interactions"]:
        assert record["disposition"] in {"COMPILED", "UNFINISHED_PHASE4_WORK"}
        if record["disposition"] != "COMPILED":
            assert record["blockers"] and record["owners"]


def test_spec_matches_the_frozen_revision():
    spec = importlib.util.spec_from_file_location("spec_freeze", REPO / "scripts/spec_freeze.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    record = json.loads(module.RECORD.read_text())
    problems, _added = module.check(record)
    assert not problems, problems
    revisions = [h["revision"] for h in record["history"]]
    assert len(revisions) == len(set(revisions)) and record["revision"] == revisions[-1]


def test_step4_accounting_is_current_and_complete():
    """P4-02: every inventory operation has exactly one of: an adapter, a disposition."""
    result = subprocess.run([sys.executable, str(REPO / "scripts/step4_accounting.py"), "--check"],
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    accounting = _load("step4_accounting.json")
    inventory = json.loads((REPO / "spec/phase1/operations.json").read_text())
    assert [r["operation_id"] for r in accounting["operations"]] == sorted(
        o["operation_id"] for o in inventory)
    assert sum(accounting["after"].values()) == accounting["total"] == 342
    for row in accounting["operations"]:
        if row["status"] != "ADAPTER":
            assert row["evidence"], row["operation_id"]
