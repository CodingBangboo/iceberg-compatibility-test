#!/usr/bin/env python3
"""Offline completeness audit of the Stateful suite (Phase 4 Step 6), as for Step 5.

Audits the COMMITTED suite: the manifest must hash to reports/stateful_suite.json's
sha256. Every line is rebuilt and exported exactly as the executor would consume it
(`stateful_suite.export_record`: replay, admission, plan-export/1), then classified:

* ``specified_executable``: a complete test admitted for execution (D11);
* ``specified_pending``: complete, blocked only by missing measured atomic evidence,
  with the atomic candidates that unblock it (D20);
* ``specified_blocked``: complete, blocked otherwise (a genuine unknown, an
  unregistered rejection, a V4/main cell without standing);
* ``inapplicable`` / ``other_lane`` / ``technically_blocked``: curated interactions
  with no stateful test, by their recorded blockers;
* ``implementation_gap``: a curated interaction that should compile and does not, or
  an exported test missing something (pins, root SQL, step SQL without a stated
  run-time computation, expected outcome, expected state for a success, a specific
  assertion).

    PYTHONPATH=src .venv/bin/python scripts/stateful_completeness.py [--manifest P]
    PYTHONPATH=src .venv/bin/python scripts/stateful_completeness.py --check
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import atomic_suite  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402
from iceberg_compat.planner import stateful_suite as S  # noqa: E402

OUT = REPO / "reports" / "stateful_completeness.json"
SUMMARY = REPO / "reports" / "stateful_suite.json"
DEFAULT_MANIFEST = REPO / "artifacts" / "stateful" / "stateful-manifest.jsonl"
GENERIC = {"request_boundary", "inventory_assertion", "fixture_validation"}
BLOCKED_PREFIX = "NOT_RUN_BLOCKED_PREFIX"


def problems(exported: dict) -> list[str]:
    out = []
    for side in ("client", "server"):
        if not ((exported.get("version_bindings") or {}).get(side) or {}).get("pin"):
            out.append(f"no resolved {side} pin")
    test = exported["test"]
    if not (test.get("fixture") or {}).get("root_sql"):
        out.append("no root SQL")
    for step in test["steps"]:
        if step["kind"] != "operation":
            if not step.get("instructions"):
                out.append(f"transition {step.get('label')}: no instructions")
            continue
        op = step["operation_id"]
        if not step.get("sql") and not step.get("sql_deferred"):
            out.append(f"{op}: no SQL and no stated run-time computation")
        outcome = step.get("expected_outcome")
        if outcome == "not_run":
            if step.get("status") != BLOCKED_PREFIX:
                out.append(f"{op}: no expected outcome")
        elif outcome not in ("success", "expected_rejection", "probe"):
            out.append(f"{op}: no expected outcome")
        if outcome in ("success", "probe") and not step.get("expected_state"):
            out.append(f"{op}: no expected state")
        kinds = {a.get("kind") for a in step.get("assertions") or []}
        if not kinds - GENERIC:
            out.append(f"{op}: no specific assertion")
    return out


def audit(manifest: Path) -> dict:
    committed = json.loads(SUMMARY.read_text())
    digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    if digest != committed["sha256"]:
        raise SystemExit(f"{manifest} (sha256 {digest}) is not the committed suite "
                         f"({committed['sha256']}): regenerate it first")
    ctx = S.build_context(REPO, planner.load_inputs(REPO), pools=False)
    refs = atomic_suite.export_refs(REPO)
    counts: Counter = Counter()
    by_lane: dict = defaultdict(Counter)
    gaps: dict = defaultdict(set)
    no_test: dict = defaultdict(lambda: defaultdict(set))
    blocked_by_status: Counter = Counter()
    deferred: Counter = Counter()
    steps_total = fixture_steps = transitions = 0
    for record in S.read_manifest(manifest):
        exported = S.export_record(ctx, record, refs)
        if exported["test"] is None:
            cat = record["category"]
            for b in record.get("blockers") or [{"class": "?", "detail": ""}]:
                no_test[cat][f"{b['class']}: {b['detail'][:160]}"].add(record["origin_ids"][0])
            if cat == "implementation_gap":
                gaps[f"curated not compiled: {record['blockers'][0]['class']}"].add(
                    record["origin_ids"][0])
        elif "NOT_APPLICABLE" in (record.get("step_statuses") or []):
            # A specified test that cannot apply to THIS pair (e.g. a client upgrade
            # into the same release): inapplicable here, with its reason.
            cat = "inapplicable"
            no_test[cat][f"step NOT_APPLICABLE for the pair: {record['reasons'][0][:160]}"
                         ].add(record["origin_ids"][0] if record["origin_ids"]
                               else record["candidate_id"])
        else:
            found = problems(exported)
            if found:
                cat = "implementation_gap"
                for p in found:
                    gaps[p].add(record["candidate_id"])
            elif exported["executable"]:
                cat = "specified_executable"
            elif record["status"] == "BLOCKED_PENDING_ATOMIC_EVIDENCE":
                cat = "specified_pending"
            else:
                cat = "specified_blocked"
                blocked_by_status[record["status"]] += 1
            steps_total += len(exported["test"]["steps"])
            fixture_steps += record.get("fixture_steps") or 0
            transitions += len(exported["test"]["transitions"])
            for step in exported["test"]["steps"]:
                if step.get("sql_deferred"):
                    deferred[step["operation_id"]] += 1
        counts[cat] += 1
        by_lane[record["lane"]][cat] += 1
    total = sum(counts.values())
    return {
        "record": "reports/stateful_completeness.json",
        "generator": "scripts/stateful_completeness.py (offline; runs nothing)",
        "suite_sha256": digest,
        "obligations": total,
        "materializable_tests": counts["specified_executable"] + counts["specified_pending"]
        + counts["specified_blocked"],
        "by_category": dict(sorted(counts.items())),
        "by_lane": {k: dict(sorted(v.items())) for k, v in sorted(by_lane.items())},
        "specified_blocked_by_status": dict(sorted(blocked_by_status.items())),
        "steps_in_tests": steps_total,
        "fixture_production_steps": fixture_steps,
        "runtime_computed_sql": dict(sorted(deferred.items())),
        "no_test": {cat: [{"blocker": k, "interactions": sorted(v)}
                          for k, v in sorted(reasons.items())]
                    for cat, reasons in sorted(no_test.items())},
        "implementation_gaps": [{"problem": k, "items": sorted(v)[:40], "count": len(v)}
                                for k, v in sorted(gaps.items())],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    report = audit(args.manifest)
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    test_gaps = [g for g in report["implementation_gaps"]
                 if not g["problem"].startswith("curated not compiled")]
    if args.check:
        stale = not OUT.exists() or OUT.read_text() != text
        if stale:
            print(f"STALE: {OUT.relative_to(REPO)}")
        if test_gaps:
            print(f"INCOMPLETE TESTS: {json.dumps(test_gaps, indent=1)}")
        if stale or test_gaps:
            return 1
        print(f"PASS: {report['materializable_tests']} of {report['obligations']} "
              "obligations are fully specified tests; every exported test is complete")
        return 0
    OUT.write_text(text)
    print(json.dumps({k: report[k] for k in ("obligations", "materializable_tests",
                                             "by_category")}, indent=1))
    print(json.dumps(report["implementation_gaps"], indent=1)[:3000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
