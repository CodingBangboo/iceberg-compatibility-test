#!/usr/bin/env python3
"""Phase 4 Step 9: machine-readable evidence for HARNESS_RELIABILITY_AUDIT.md.

    PYTHONPATH=src .venv/bin/python scripts/step9_audit_evidence.py [--artifacts DIR]

Reads every Step 9 result file (``artifacts/s9-*/execution/*.json``), the hand-written
attribution annotations (``reports/step9/annotations.json``), the Step 9 ledger entries
(RL-0089 onward) and the auditors' findings index (``reports/step9/findings.json``),
and writes ``reports/step9/harness_reliability_audit.json``. Offline: runs nothing.

Every non-pass result must carry an annotation (classification from the instruction-4
attribution list); the script exits non-zero if one is missing, so an unexplained
failure cannot reach the report.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / "reports" / "step9" / "harness_reliability_audit.json"
ANNOTATIONS = REPO / "reports" / "step9" / "annotations.json"
FINDINGS = REPO / "reports" / "step9" / "findings.json"

#: Instruction 4's attribution list, spelled once.
ATTRIBUTIONS = (
    "harness_implementation", "infrastructure_or_environment", "fixture_preparation",
    "incorrect_capability_assumption", "expected_unsupported_behaviour",
    "genuine_iceberg_incompatibility", "genuine_iceberg_correctness_failure",
    "insufficient_evidence", "attribution_control", "measured_behaviour",
)
PASSES = {"PASS_SUPPORTED", "PASS_EXPECTED_REJECTION"}


def _suite(doc: dict) -> str:
    return doc.get("suite") or doc.get("kind") or "?"


def _paths(doc: dict) -> set[str]:
    """The harness implementation paths a result exercised (instruction 3)."""
    out: set[str] = set()
    suite = _suite(doc)
    out.add(f"suite:{suite}")
    record = doc.get("manifest_record") or {}
    if record.get("lane"):
        out.add(f"lane:{record['lane']}")
    if suite == "atomic":
        out.add(f"atomic_family:{record.get('family')}")
        out.add(f"atomic_fixture:{record.get('inventory_fixture')}")
        out.add(f"atomic_status:{record.get('status')}")
    if suite == "dynamic":
        out.add(f"dynamic_kind:{record.get('kind')}")
        out.add(f"session_mode:{record.get('session_mode')}")
    prep = doc.get("root_preparation") or {}
    if prep.get("root_fixture"):
        out.add(f"root:{prep['root_fixture']}")
    for step in doc.get("steps") or []:
        grading = step.get("grading") or {}
        verdict = step.get("verdict")
        if step.get("kind") == "transition":
            ev = step.get("transition_evidence") or {}
            out.add(f"transition:{ev.get('component', 'client' if 'effective_runtime_reported' in ev else '?')}")
            if ev.get("image_running"):
                out.add("transition:server_image_attested")
            if ev.get("effective_runtime_reported"):
                out.add("transition:client_runtime_attested")
            if (step.get("durability") or {}).get("passed") is not None:
                out.add("oracle:transition_durability")
            if "application" in json.dumps(ev):
                out.add("session:application_identity")
            continue
        if step.get("comparison") is not None:
            out.add("oracle:rows")
        if step.get("oracle"):
            out.add("oracle:adapter_observe_success")
        if grading.get("metadata_oracle"):
            out.add("oracle:metadata_facts")
        if grading.get("state_oracle"):
            out.add("oracle:state_or_history_or_physical")
        if grading.get("reconciliation"):
            out.add(f"reconciliation:{grading['reconciliation'].get('outcome')}")
        if grading.get("expectation_id"):
            out.add("grading:registered_expectation")
        if grading.get("infra"):
            out.add("grading:infra_check")
        if grading.get("claim_basis"):
            out.add(f"grading:claim_basis:{grading['claim_basis']}")
        if (grading.get("runtime_preparation") or {}):
            out.add("fixture:runtime_preparation")
        if verdict:
            out.add(f"step_verdict:{verdict}")
    if doc.get("mutation_test"):
        out.add("control:mutation")
    if doc.get("injected_fault"):
        out.add(f"control:fault:{doc['injected_fault']}")
    if doc.get("server_attestation"):
        out.add("stack:server_attested_before_case")
    return out


def collect(artifacts: Path) -> list[dict]:
    rows = []
    for path in sorted(artifacts.glob("s9-*/execution/*.json")):
        doc = json.loads(path.read_text())
        record = doc.get("manifest_record") or {}
        rows.append({
            "run": path.parent.parent.name,
            "file": f"artifacts/{path.parent.parent.name}/execution/{path.name}",
            "suite": _suite(doc),
            "candidate_id": doc.get("candidate_id"),
            "case_id": doc.get("case_id"),
            "operation_or_path": record.get("operation_id") or " ".join(record.get("path") or [])
            or record.get("workload_identity"),
            "client": doc.get("client"), "server": doc.get("server"),
            "initial_format": doc.get("initial_format"),
            "lane": record.get("lane"),
            "verdict": doc.get("verdict"),
            "mutation_test": bool(doc.get("mutation_test")),
            "injected_fault": doc.get("injected_fault"),
            "git_head": (doc.get("replay") or {}).get("git_head")
            or (doc.get("capability_evidence") or {}).get("git_head_at_run_start"),
            "paths": sorted(_paths(doc)),
        })
    return rows


def build(artifacts: Path) -> dict:
    rows = collect(artifacts)
    annotations = json.loads(ANNOTATIONS.read_text()) if ANNOTATIONS.exists() else {}
    missing = []
    for row in rows:
        key = f"{row['candidate_id']}@{row['run']}"
        note = annotations.get(key)
        if note:
            assert note["attribution"] in ATTRIBUTIONS, (key, note["attribution"])
            row["attribution"] = note["attribution"]
            row["mechanism"] = note.get("mechanism")
        elif row["verdict"] in PASSES and not row["mutation_test"] and not row["injected_fault"]:
            row["attribution"] = "measured_behaviour"
        else:
            missing.append(key)
    counted = [r for r in rows if not r["mutation_test"] and not r["injected_fault"]
               and r.get("attribution") != "harness_implementation"]
    by = defaultdict(Counter)
    for r in rows:
        by["suite"][r["suite"]] += 1
        by["suite_x_format"][f"{r['suite']} V{r['initial_format']}"] += 1
        by["configuration"][f"{r['client']} x {r['server']}"] += 1
        by["verdict"][r["verdict"]] += 1
        by["attribution"][r.get("attribution", "UNANNOTATED")] += 1
        by["lane"][str(r["lane"])] += 1
    paths = Counter(p for r in rows for p in r["paths"])
    ledger = json.loads((REPO / "spec/reconciliation/correction_ledger.json").read_text())
    s9 = [e for e in ledger["entries"] if int(e["id"].split("-")[1]) >= 89]
    return {
        "generated_by": "scripts/step9_audit_evidence.py",
        "results": len(rows), "counted_results": len(counted),
        "controls": sum(1 for r in rows if r["mutation_test"] or r["injected_fault"]),
        "unannotated_non_pass": missing,
        "counts": {k: dict(sorted(v.items())) for k, v in by.items()},
        "implementation_paths": dict(sorted(paths.items())),
        "ledger_step9": [{"id": e["id"], "classification": e["classification"],
                          "status": e["status"], "verification_test": e["verification_test"]}
                         for e in s9],
        "findings": json.loads(FINDINGS.read_text()) if FINDINGS.exists() else None,
        "rows": rows,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts", type=Path, default=REPO / "artifacts")
    args = parser.parse_args()
    out = build(args.artifacts)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    print(json.dumps({k: out[k] for k in ("results", "counted_results", "controls")}))
    print(json.dumps(out["counts"], indent=1))
    if out["unannotated_non_pass"]:
        print("UNANNOTATED non-pass results:", *out["unannotated_non_pass"], sep="\n  ",
              file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
