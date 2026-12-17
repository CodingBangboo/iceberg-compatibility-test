#!/usr/bin/env python3
"""V4-R05: the Phase 4 Step 8 section of the experimental ledger (P4-07).

    PYTHONPATH=src .venv/bin/python scripts/v4_ledger.py            # write the section
    PYTHONPATH=src .venv/bin/python scripts/v4_ledger.py --check    # fail if stale

Writes ``phase4_step8`` into ``v4/V4-R05-experimental-ledger.json`` and leaves every
Phase 3 key of that file untouched (the slice's 22 cases keep their own verdicts and
are never relabelled). The section holds:

* ``suite_coverage``: the V4 lanes of the three shared suites, from their committed
  summaries (generated, admitted, pending atomic evidence, blocked, no test), by lane,
  with the operation audit's coverage by batch and path class. Planned coverage only;
  nothing here is a result;
* ``feature_ledger``: one entry per V4-R01 feature in the ledger contract of
  ``spec/phase2/v4_experimental_requirements.json`` (operation ids, client and server
  capability evidence, implementation status, fixtures, oracle, binding status,
  blocker, case ids, result artifacts);
* ``executed``: every Step 8 run case, from its result file under ``artifacts/``,
  with its canonical verdict and an explicit **classification** (measured behaviour,
  expected unsupported behaviour, suspected mechanism, confirmed mechanism,
  unresolved, harness defect), taken from ``v4/V4-R05-step8-annotations.json`` where a
  person-written mechanism note exists, else derived mechanically from the verdict;
* ``separate_from_adopted_results``: always true; nothing here enters an adopted
  denominator.

``--check`` rebuilds from committed files and the run results under ``artifacts/``
(``ICEBERG_COMPAT_ARTIFACTS`` may point at the primary checkout's); a missing run is
an error, never an empty section.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LEDGER = REPO / "v4" / "V4-R05-experimental-ledger.json"
ANNOTATIONS = REPO / "v4" / "V4-R05-step8-annotations.json"
AUDIT = REPO / "v4" / "V4-R01-operation-audit.json"
FEATURES = REPO / "v4" / "V4-R01-feature-audit.json"
VARIANTS = REPO / "v4" / "V4-operations.json"
V4_LANES = ("experimental_v4", "experimental_main")

#: Mechanical classification of a verdict when no person-written note exists.
DEFAULT_CLASS = {
    "PASS_SUPPORTED": "measured_behaviour",
    "PASS_EXPECTED_REJECTION": "expected_unsupported_behaviour",
    "BLOCKED_CAPABILITY_UNKNOWN": "unresolved",
    "BLOCKED_FIXTURE": "unresolved",
    "INCONCLUSIVE_COMMIT": "unresolved",
    "FAIL_COMPATIBILITY": "unresolved",
    "FAIL_CORRECTNESS": "unresolved",
    "FAIL_UNSAFE_REJECTION": "unresolved",
}
CLASSES = ("measured_behaviour", "expected_unsupported_behaviour", "suspected_mechanism",
           "confirmed_mechanism", "unresolved", "harness_defect", "mutation_control")


def _artifacts() -> Path:
    return Path(os.environ.get("ICEBERG_COMPAT_ARTIFACTS") or REPO / "artifacts")


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def suite_coverage() -> dict:
    out: dict = {}
    atomic = json.loads((REPO / "reports" / "atomic_suite.json").read_text())
    out["atomic"] = {"suite_sha256": atomic["sha256"],
                     **{lane: atomic["summary"]["by_lane"].get(lane) for lane in V4_LANES},
                     "v4_variant_operations": atomic["summary"].get(
                         "v4_variant_operations_registered")}
    stateful = json.loads((REPO / "reports" / "stateful_suite.json").read_text())
    out["stateful"] = {"suite_sha256": stateful["sha256"],
                       **{lane: stateful["summary"]["by_lane"].get(lane) for lane in V4_LANES}}
    dynamic = json.loads((REPO / "reports" / "dynamic_suite.json").read_text())
    by = dynamic["summary"]["by"]
    out["dynamic"] = {"suite_sha256": dynamic["sha256"],
                      **{lane: by["lane"].get(lane) for lane in V4_LANES}}
    audit = json.loads(AUDIT.read_text())
    out["operation_audit"] = audit["summary"]
    out["note"] = ("Generated, admitted, pending and blocked coverage of the shared suites' "
                   "V4 lanes. Planned coverage, never results: executed coverage is "
                   "'executed' below only (D21).")
    return out


def feature_ledger() -> list[dict]:
    features = json.loads(FEATURES.read_text())
    audit = json.loads(AUDIT.read_text())
    variants = json.loads(VARIANTS.read_text())["operations"]
    by_feature_ops: dict[str, set[str]] = {}
    for op in audit["operations"]:
        for cells in (op.get("features") or {}).values():
            for f in cells:
                by_feature_ops.setdefault(f["feature"], set()).add(op["operation_id"])
    corrected = {c["feature_id"]: c for c in features.get("corrections_from_execution") or []}
    out = []
    for f in features["features"]:
        fid = f["feature_id"]
        own = [v for v in variants if fid in v["feature"].replace(" ", "").split("/")]
        blockers = [{"operation_id": v["operation_id"], **v["disposition"]}
                    for v in own if v.get("disposition")]
        ops = sorted(by_feature_ops.get(fid, set()) | {v["operation_id"] for v in own})
        status = f["classification"]
        if fid in corrected:
            status = corrected[fid]["classification_change"].split("->")[-1].strip()
        implementation = {"implemented_in_stable": "implemented",
                          "implemented_on_main_only": "implemented (main only)",
                          "specified_not_implemented": "not_implemented",
                          "unresolved": "unknown"}.get(status.split(" ")[0], status)
        out.append({
            "feature_id": fid,
            "name": f["name"],
            "draft_spec_source_and_revision": f"{f['spec_reference']} @ {features['frozen_commit']}",
            "implementation_source_and_commit": [
                {k: e.get(k) for k in ("path", "ref", "symbol_or_line")} for e in f["evidence"]][:3],
            "implementation_status": implementation,
            "v4_r01_classification": status,
            "stable_tags_present": f.get("stable_tags_present"),
            "operation_ids": ops,
            "operation_count": len(ops),
            "binding_status": ("blocked: " + "; ".join(b["status"] for b in blockers)
                               if blockers and not any(not v.get("disposition") for v in own)
                               else "bound" if ops else "no operation"),
            "blocker_reason_if_any": blockers or None,
            "required_scenario_types": ["atomic", "stateful", "dynamic"] if ops and not blockers
            else ["atomic"] if ops else [],
            "client_capability_evidence": "spec/capability entries at table_format 4 "
                                          "(measured), else pending atomic evidence",
            "server_capability_evidence": "same; per release configuration in the V4-R01 "
                                          "operation audit",
        })
    return out


def _result_files(run: str) -> list[Path]:
    directory = _artifacts() / run / "execution"
    if not directory.is_dir():
        raise SystemExit(f"run {run}: {directory} is missing")
    return sorted(p for p in directory.glob("*.json") if p.is_file())


def executed(runs: list[str], annotations: dict) -> list[dict]:
    out = []
    for run in runs:
        for path in _result_files(run):
            data = json.loads(path.read_text())
            if "verdict" not in data:
                continue
            case = data.get("case_id") or data.get("candidate_id")
            # A case may run in more than one run (before and after a fix): a note keyed
            # "<case>@<run>" wins over one keyed by the case alone.
            cand = data.get("candidate_id")
            note = (annotations.get(f"{case}@{run}") or annotations.get(f"{cand}@{run}")
                    or annotations.get(case) or annotations.get(cand) or {})
            if data.get("mutation_test"):
                # A mutation control: FAIL_CORRECTNESS is the expected detection.
                note = {"classification": "mutation_control",
                        "mechanism": "wrong expectation injected (--mutate); detected"
                        if data["verdict"] == "FAIL_CORRECTNESS" else "NOT detected"}
            klass = note.get("classification") or DEFAULT_CLASS.get(data["verdict"], "unresolved")
            if klass not in CLASSES:
                raise SystemExit(f"{case}: unknown classification {klass!r}")
            record = data.get("manifest_record") or {}
            steps = data.get("steps") or []
            last = steps[-1] if steps else {}
            out.append({
                "run": run, "case_id": case, "mode": data.get("mode"),
                "operation": data.get("workload"),
                "client": data.get("client"), "server": data.get("server"),
                "initial_format": data.get("initial_format", record.get("initial_format")),
                "lane": record.get("lane"),
                "verdict": data["verdict"],
                "reason": (data.get("reason") or last.get("reason") or "")[:400],
                "expectation_id": (last.get("grading") or {}).get("expectation_id"),
                "classification": klass,
                "mechanism": note.get("mechanism"),
                "is_compatibility_failure": note.get("is_compatibility_failure", False),
                # Contaminated or otherwise invalid runs stay listed, never counted.
                "invalid": bool(note.get("invalid")),
                "result": {"path": str(path.relative_to(_artifacts().parent))
                           if _artifacts().parent in path.parents else str(path),
                           "sha256": _sha(path)},
            })
    return out


def build(runs: list[str]) -> dict:
    annotations = json.loads(ANNOTATIONS.read_text()) if ANNOTATIONS.exists() else {"cases": {}}
    rows = executed(runs, annotations.get("cases") or {})
    counts: dict = {"by_verdict": {}, "by_classification": {}, "by_cell_kind": {}}
    counts["invalid_excluded"] = sum(1 for r in rows if r["invalid"])
    controls = [r for r in rows if r["classification"] == "mutation_control"]
    counts["mutation_controls"] = {"run": len(controls), "detected": sum(
        1 for r in controls if r["verdict"] == "FAIL_CORRECTNESS")}
    for r in rows:
        if r["invalid"] or r["classification"] == "mutation_control":
            continue
        kind = (f"{'main' if str(r['client']).startswith('main-') else 'stable'}/"
                f"{'main' if str(r['server']).startswith('main-') else 'stable'}")
        for key, value in (("by_verdict", r["verdict"]), ("by_classification", r["classification"]),
                           ("by_cell_kind", kind)):
            counts[key][value] = counts[key].get(value, 0) + 1
    return {
        "requirement": "V4-R05 (Phase 4 Step 8, P4-07)",
        "separate_from_adopted_results": True,
        "is_pass": False,
        "classification_vocabulary": {
            "measured_behaviour": "what a release did, measured, with no claim beyond it",
            "expected_unsupported_behaviour": "a registered expected rejection matched "
                                              "(independent basis, committed before the run)",
            "suspected_mechanism": "a cause consistent with the evidence, not yet proven",
            "confirmed_mechanism": "a cause proven by the evidence (source guard, message, "
                                   "control)",
            "unresolved": "measured but not explained, or not graded",
            "harness_defect": "the harness, not Iceberg, produced the outcome; fixed and "
                              "rerun",
            "mutation_control": "a deliberately wrong expectation; FAIL_CORRECTNESS means "
                                "the oracle detected it",
        },
        "runs": runs,
        "suite_coverage": suite_coverage(),
        "feature_ledger": feature_ledger(),
        "executed": rows,
        "executed_counts": counts,
        "findings": annotations.get("findings") or [],
        "annotations": {"path": str(ANNOTATIONS.relative_to(REPO)),
                        "sha256": _sha(ANNOTATIONS) if ANNOTATIONS.exists() else None},
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    ledger = json.loads(LEDGER.read_text())
    annotations = json.loads(ANNOTATIONS.read_text()) if ANNOTATIONS.exists() else {}
    runs = annotations.get("runs") or []
    section = build(runs)
    if args.check:
        if ledger.get("phase4_step8") != json.loads(json.dumps(section)):
            print("v4/V4-R05-experimental-ledger.json phase4_step8 is stale: rerun "
                  "scripts/v4_ledger.py", file=sys.stderr)
            return 1
        print("phase4_step8 up to date")
        return 0
    ledger["phase4_step8"] = section
    LEDGER.write_text(json.dumps(ledger, indent=1, sort_keys=True) + "\n")
    print(json.dumps(section["executed_counts"], indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
