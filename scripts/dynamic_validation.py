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


def _payloads(run: str) -> dict[str, dict]:
    out = {}
    for path in sorted((REPO / "artifacts" / run / "execution").glob("dynamic_*.json")):
        p = json.loads(path.read_text())
        out[p["candidate_id"]] = p
    return out


def _run_seconds(run: str) -> float | None:
    """Wall clock of a run, from its evidence files' modification times and the
    timestamps written around it (scratch records: pooled_start/pooled_end)."""
    files = sorted((REPO / "artifacts" / run / "execution").glob("dynamic_*.json"),
                   key=lambda p: p.stat().st_mtime)
    if len(files) < 2:
        return None
    return round(files[-1].stat().st_mtime - files[0].stat().st_mtime, 1)


def equivalence(pooled_run: str, fresh_runs: list[str]) -> dict:
    """D22: the same tests pooled and in fresh processes, verdict by verdict."""
    fresh: dict = {}
    for run in fresh_runs:
        fresh.update(_payloads(run))
    pooled = _payloads(pooled_run)
    rows, same = [], 0
    for cid, p in sorted(pooled.items()):
        f = fresh.get(cid)
        if f is None:
            rows.append({"candidate_id": cid, "pooled": p["verdict"], "fresh": None})
            continue
        steps_p = [s["verdict"] for s in p["steps"]]
        steps_f = [s["verdict"] for s in f["steps"]]
        equal = p["verdict"] == f["verdict"] and steps_p == steps_f
        same += equal
        rows.append({"candidate_id": cid, "pooled": p["verdict"], "fresh": f["verdict"],
                     "steps_equal": steps_p == steps_f, "equal": equal,
                     **({} if equal else {"pooled_steps": steps_p, "fresh_steps": steps_f})})
    compared = sum(1 for r in rows if r["fresh"] is not None)
    return {"pooled_run": pooled_run, "fresh_runs": fresh_runs, "compared": compared,
            "identical": same, "rows": rows,
            "pooled_mode_recorded": sorted({p.get("execution_mode") for p in pooled.values()})}


def summarise(runs: list[str], mutation_runs: list[str], defects: list[dict],
              workloads: dict) -> dict:
    tests = []
    for run in runs:
        for path in sorted((REPO / "artifacts" / run / "execution").glob("dynamic_*.json")):
            p = json.loads(path.read_text())
            r = p["manifest_record"]
            in_suite = r["workload_identity"] in workloads
            # A test whose workload a later contract fix removed (RL-0078) keeps its
            # result as history but no longer maps to a stratum of the final suite.
            strata = ([name for name, pred in D.STRATA + D.V4_STRATA if pred(r, workloads)]
                      if in_suite else [])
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
                "in_final_suite": in_suite,
                "execution_mode": p.get("execution_mode") or "a new spark-sql process per call",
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
    parser.add_argument("--pooled-run", default=None)
    parser.add_argument("--fresh-run", action="append", default=[])
    parser.add_argument("--timing", type=Path, default=None,
                        help="JSON {run_id: seconds} measured around the runs")
    parser.add_argument("--dir", type=Path, default=REPO / D.DEFAULT_DIR)
    args = parser.parse_args()
    defects = json.loads(args.defects.read_text()) if args.defects else []
    report = summarise(args.run, args.mutation_run, defects, D.read_workloads(args.dir))
    if args.pooled_run:
        report["pool_equivalence"] = equivalence(args.pooled_run, args.fresh_run)
        timing = json.loads(args.timing.read_text()) if args.timing else {}
        report["pool_equivalence"]["wall_clock_s"] = {
            run: timing.get(run, _run_seconds(run))
            for run in [args.pooled_run, *args.fresh_run]}
    OUT.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: report[k] for k in ("executed", "by_verdict", "strata_missing")},
                     indent=1))
    print(f"mutation: {report['mutation']['detected']}/{report['mutation']['total']} detected")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
