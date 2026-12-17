#!/usr/bin/env python3
"""Summarise representative Dynamic-suite runs into reports/dynamic_validation.json.

Executed coverage only (D21): which tests ran, under which strata, with which verdicts,
and what each transition proved (binary replaced, runtime attested, client application
retained where required, state preserved before the next mutation). It is never added
to generated or admitted coverage.

    PYTHONPATH=src .venv/bin/python scripts/dynamic_validation.py \
        --run run-s7-dynamic [--run ...] [--mutation-run run-s7-dynamic-mutation] \
        [--defects defects.json]
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import dynamic_suite as D  # noqa: E402

OUT = REPO / "reports" / "dynamic_validation.json"


def _transition_proof(step: dict) -> dict:
    ev = step.get("transition_evidence") or {}
    dur = step.get("durability") or {}
    return {
        "label": step.get("label"),
        "verdict": step.get("verdict"),
        "container_replaced": ev.get("container_actually_replaced"),
        "volumes": ev.get("preserved_volumes"),
        "runtime_matches_pin": ev.get("effective_runtime_matches_pin"),
        "reported_runtime": ev.get("effective_runtime_reported")
        or ev.get("reported_iceberg_version"),
        "client_application_retained": ev.get("client_application_retained"),
        "both_actors_live": ev.get("both_live"),
        "closing_read_by_first_actor": (ev.get("closing_read_by_first_actor") or {}).get("match"),
        "state_preserved": dur.get("passed"),
    }


def summarise(runs: list[str], mutation_runs: list[str], defects: list[dict],
              workloads: dict) -> dict:
    tests = []
    for run in runs:
        for path in sorted((REPO / "artifacts" / run / "execution").glob("dynamic_*.json")):
            p = json.loads(path.read_text())
            r = p["manifest_record"]
            strata = [name for name, pred in D.STRATA + D.V4_STRATA if pred(r, workloads)]
            tests.append({
                "run": run, "candidate_id": r["candidate_id"], "case_id": p.get("case_id"),
                "kind": r["kind"], "session_mode": r["session_mode"], "lane": r["lane"],
                "start": [r["client"], r["server"]], "initial_format": r["initial_format"],
                "path": r["path"], "placements": r["placements"], "strata": strata,
                "verdict": p["verdict"], "reason": (p.get("reason") or "")[:300],
                "steps": [{"index": s["index"], "kind": s["kind"], "label": s["label"][:80],
                           "verdict": s["verdict"]} for s in p.get("steps") or []],
                "transitions": [_transition_proof(s) for s in p.get("steps") or []
                                if s["kind"] == "transition"],
                "evidence": str(path.relative_to(REPO)),
            })
    mutation = []
    for run in mutation_runs:
        for path in sorted((REPO / "artifacts" / run / "execution").glob("dynamic_*.json")):
            p = json.loads(path.read_text())
            mutation.append({"run": run, "candidate_id": p["candidate_id"],
                             "verdict": p["verdict"],
                             "detected": p["verdict"] == "FAIL_CORRECTNESS"})
    # The latest run of a candidate is its result; earlier ones stay as history.
    latest: dict = {}
    for t in tests:
        latest[t["candidate_id"]] = t
    return {
        "record": "reports/dynamic_validation.json",
        "generator": "scripts/dynamic_validation.py",
        "coverage_kind": "executed (representative validation; never suite coverage)",
        "runs": runs,
        "executed": len(latest),
        "executions_including_reruns": len(tests),
        "by_verdict": dict(sorted(Counter(t["verdict"] for t in latest.values()).items())),
        "strata_covered": sorted({s for t in latest.values() for s in t["strata"]}),
        "strata_missing": sorted({n for n, _ in D.STRATA + D.V4_STRATA}
                                 - {s for t in latest.values() for s in t["strata"]}),
        "tests": list(latest.values()),
        "history": [t for t in tests if latest[t["candidate_id"]] is not t],
        "mutation": {"runs": mutation_runs, "tests": mutation,
                     "detected": sum(m["detected"] for m in mutation), "total": len(mutation)},
        "harness_defects_found": defects,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="append", required=True)
    parser.add_argument("--mutation-run", action="append", default=[])
    parser.add_argument("--defects", type=Path, default=None)
    parser.add_argument("--dir", type=Path, default=REPO / D.DEFAULT_DIR)
    args = parser.parse_args()
    defects = json.loads(args.defects.read_text()) if args.defects else []
    report = summarise(args.run, args.mutation_run, defects, D.read_workloads(args.dir))
    OUT.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: report[k] for k in ("executed", "by_verdict", "strata_missing")},
                     indent=1))
    print(f"mutation: {report['mutation']['detected']}/{report['mutation']['total']} detected")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
