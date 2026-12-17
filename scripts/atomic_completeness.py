#!/usr/bin/env python3
"""Offline completeness audit of the Atomic suite (D20): is every obligation a fully
specified, executor-consumable test, and if not, why not?

Every obligation is exported exactly as `atomic-suite export` writes it
(planner/export.py), then classified:

* ``specified_executable``: a complete test, admitted for execution (D11/D13);
* ``specified_blocked``: a complete test, registered but not admitted (by status);
* ``inapplicable``: no test can exist (NOT_APPLICABLE, with its reason);
* ``unsupported_by_client``: KNOWN_UNSUPPORTED dispositions (the pinned client cannot
  express the feature), with their reason;
* ``technically_blocked``: no producible fixture/artifact or no client surface
  (BLOCKED_FIXTURE, BLOCKED_ARTIFACT, UNKNOWN with no expressible statement), with
  their reason;
* ``implementation_gap``: an obligation that should be a test and is not, or a test
  that is incomplete (NO_ADAPTER; no fixture SQL; no SQL and no stated runtime
  deferral; no expected outcome; no expected state for a success; no assertion beyond
  the generic ones; missing version pins).

Writes reports/atomic_completeness.json; ``--check`` fails if the committed report is
stale or if any implementation gap is not in the declared allowance (none).

    PYTHONPATH=src .venv/bin/python scripts/atomic_completeness.py           # write
    PYTHONPATH=src .venv/bin/python scripts/atomic_completeness.py --check   # verify
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import atomic_suite as A  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402

OUT = REPO / "reports" / "atomic_completeness.json"
GENERIC_ASSERTIONS = {"request_boundary", "inventory_assertion", "fixture_validation"}
#: Implementation gaps tolerated by --check. Empty: every gap fails the check.
ALLOWED_GAPS: frozenset[str] = frozenset()


def test_problems(record: dict) -> list[str]:
    """What an exported test lacks, if anything."""
    problems = []
    bindings = record.get("version_bindings") or {}
    for side in ("client", "server"):
        if not (bindings.get(side) or {}).get("pin"):
            problems.append(f"no resolved {side} pin")
    test = record["test"]
    fixture = test.get("fixture") or {}
    if not fixture.get("root_sql"):
        problems.append("no root fixture SQL")
    for step in fixture.get("setup") or []:
        if not step.get("sql"):
            problems.append(f"setup {step.get('operation_id')} has no SQL")
    for step in test.get("steps") or []:
        if step.get("kind") != "operation":
            continue
        if not step.get("sql") and not step.get("sql_deferred"):
            problems.append(f"{step.get('operation_id')}: no SQL and no stated runtime deferral")
        outcome = step.get("expected_outcome")
        if outcome not in ("success", "expected_rejection", "probe"):
            problems.append(f"{step.get('operation_id')}: no expected outcome")
        if outcome in ("success", "probe") and not step.get("success_model"):
            problems.append(f"{step.get('operation_id')}: no success model")
        if outcome in ("success", "probe") and not step.get("expected_state"):
            problems.append(f"{step.get('operation_id')}: no expected state")
        kinds = {a.get("kind") for a in step.get("assertions") or []}
        if not kinds - GENERIC_ASSERTIONS:
            problems.append(f"{step.get('operation_id')}: no specific assertion")
    return problems


def category(record: dict, problems: list[str]) -> str:
    if record["test"] is not None:
        if problems:
            return "implementation_gap"
        return "specified_executable" if record["executable"] else "specified_blocked"
    status = record["status"]
    if status == "NOT_APPLICABLE":
        return "inapplicable"
    if status == "KNOWN_UNSUPPORTED":
        return "unsupported_by_client"
    if status in ("BLOCKED_FIXTURE", "BLOCKED_ARTIFACT", "BLOCKED_CAPABILITY_UNKNOWN"):
        return "technically_blocked"
    return "implementation_gap"


def audit(ctx) -> dict:
    refs = A.export_refs(REPO)
    counts: Counter = Counter()
    by_lane: dict = defaultdict(Counter)
    blocked_by_status: Counter = Counter()
    reasons: dict = defaultdict(lambda: defaultdict(set))
    gaps: dict = defaultdict(set)
    deferred: Counter = Counter()
    admitted = 0
    for record in A.iter_obligations(ctx):
        exported = A.export_record(ctx, record, refs)
        problems = test_problems(exported) if exported["test"] is not None else []
        cat = category(exported, problems)
        counts[cat] += 1
        by_lane[record["lane"]][cat] += 1
        if exported["executable"]:
            admitted += 1
        if cat == "specified_blocked":
            blocked_by_status[record["status"]] += 1
        if cat in ("inapplicable", "unsupported_by_client", "technically_blocked"):
            reasons[cat][record["reason"][:240]].add(record["operation_id"])
        if cat == "implementation_gap":
            for p in problems or [f"{record['status']}: {record['reason'][:160]}"]:
                gaps[p].add(record["operation_id"])
        if exported["test"] is not None:
            for step in exported["test"]["steps"]:
                if step.get("sql_deferred"):
                    deferred[step["operation_id"]] += 1
    total = sum(counts.values())
    return {
        "record": "reports/atomic_completeness.json",
        "generator": "scripts/atomic_completeness.py (offline; runs nothing)",
        "definition": "D20: a fully specified test has version bindings with pins, a "
                      "fixture (root and setup SQL), concrete operation SQL (runtime "
                      "identities as placeholders, or a stated runtime computation), an "
                      "expected outcome, the expected modelled state for a success, and "
                      "at least one specific assertion",
        "obligations": total,
        "fully_specified": counts["specified_executable"] + counts["specified_blocked"],
        "admitted_for_execution": admitted,
        "by_category": dict(sorted(counts.items())),
        "by_lane": {lane: dict(sorted(c.items())) for lane, c in sorted(by_lane.items())},
        "specified_blocked_by_status": dict(sorted(blocked_by_status.items())),
        "runtime_computed_sql": dict(sorted(deferred.items())),
        "no_test_reasons": {cat: [{"reason": r, "operations": sorted(ops)}
                                  for r, ops in sorted(rs.items())]
                            for cat, rs in sorted(reasons.items())},
        "implementation_gaps": [{"problem": p, "operations": sorted(ops)}
                                for p, ops in sorted(gaps.items())],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    ctx = A.build_context(REPO, planner.load_inputs(REPO), A.Settings(capability_policy="measured"))
    report = audit(ctx)
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    unexpected = [g for g in report["implementation_gaps"] if g["problem"] not in ALLOWED_GAPS]
    if args.check:
        stale = not OUT.exists() or OUT.read_text() != text
        if stale:
            print(f"STALE: {OUT.relative_to(REPO)}; rerun scripts/atomic_completeness.py")
        if unexpected:
            print(f"IMPLEMENTATION GAPS: {json.dumps(unexpected, indent=1)}")
        if stale or unexpected:
            return 1
        print(f"PASS: {report['fully_specified']} of {report['obligations']} obligations are "
              f"fully specified tests; no implementation gaps")
        return 0
    OUT.write_text(text)
    print(json.dumps({k: report[k] for k in ("obligations", "fully_specified",
                                             "admitted_for_execution", "by_category")},
                     indent=1))
    if unexpected:
        print(f"implementation gaps: {json.dumps(unexpected, indent=1)}")
    print(f"wrote {OUT.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
