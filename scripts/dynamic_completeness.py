#!/usr/bin/env python3
"""Offline completeness audit of the Dynamic suite (Phase 4 Step 7), as for Steps 5-6.

Audits the COMMITTED suite: every shard must hash to reports/dynamic_suite.json. Every
line is rebuilt and exported exactly as the executor would consume it
(`dynamic_suite.export_record`: replay from the workload table, admission at every
step with the client, server and format in force, plan-export/1), then classified:

* ``specified_executable``: a complete test admitted for execution (D11);
* ``specified_pending``: complete, blocked only by missing measured atomic evidence;
  its evidence keys are linked to atomic candidates (pending-links.jsonl, D20);
* ``specified_blocked``: complete, blocked otherwise (a genuine unknown, a known
  limitation, an unregistered rejection, a V4/main cell without standing);
* ``implementation_gap``: an exported test missing something (pins for any release in
  its path, root SQL, an operation's SQL without a stated run-time computation, its
  expected outcome or state, a specific assertion, or a transition's instructions,
  attestation requirements, artifacts, expected state before/after, actor).

The export itself is checksummed per shard (sha256 over canonical plan-export/1 lines)
rather than written: at ~1.1M tests it is reproducible on demand
(`iceberg-compat dynamic-suite export`), never committed.

Curated interactions with no Stateful test (Step 6 dispositions) have no workload, so
they have no dynamic test either; they are carried over with their categories.

    PYTHONPATH=src .venv/bin/python scripts/dynamic_completeness.py [--dir D] [--workers N]
    PYTHONPATH=src .venv/bin/python scripts/dynamic_completeness.py --check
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

from iceberg_compat.model.pins import canonical_json  # noqa: E402
from iceberg_compat.planner import dynamic_suite as D  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402

OUT = REPO / "reports" / "dynamic_completeness.json"
SUMMARY = REPO / "reports" / "dynamic_suite.json"
STATEFUL_COMPLETENESS = REPO / "reports" / "stateful_completeness.json"
GENERIC = {"request_boundary", "inventory_assertion", "fixture_validation"}
TRANSITION_FIELDS = ("instructions", "attestation", "artifacts", "expected_state_before",
                     "expected_state_after", "placement_after_operation", "actor_after")


def problems(exported: dict) -> list[str]:
    out = []
    bindings = exported.get("version_bindings") or {}
    for side in ("client", "server"):
        if not (bindings.get(side) or {}).get("pin"):
            out.append(f"no resolved {side} pin")
        for release, pin in ((bindings.get("all_releases_in_path") or {}).get(side)
                             or {}).items():
            if not pin:
                out.append(f"no resolved {side} pin for {release} in the path")
    test = exported["test"]
    if not (test.get("fixture") or {}).get("root_sql"):
        out.append("no root SQL")
    for step in test["steps"]:
        if step["kind"] == "transition":
            for field in TRANSITION_FIELDS:
                if step.get(field) in (None, [], {}):
                    out.append(f"transition {step.get('transition_kind')}: no {field}")
            continue
        op = step["operation_id"]
        if not step.get("actor") or not step.get("session"):
            out.append(f"{op}: no actor/session")
        if not step.get("sql") and not step.get("sql_deferred"):
            out.append(f"{op}: no SQL and no stated run-time computation")
        outcome = step.get("expected_outcome")
        if outcome not in ("success", "expected_rejection", "probe"):
            out.append(f"{op}: no expected outcome")
        if outcome in ("success", "probe") and not step.get("expected_state"):
            out.append(f"{op}: no expected state")
        kinds = {a.get("kind") for a in step.get("assertions") or []}
        if not kinds - GENERIC:
            out.append(f"{op}: no specific assertion")
    controls = exported.get("controls") or {}
    if not controls.get("baseline"):
        out.append("no baseline control")
    if exported.get("kind") == D.KIND_TRANSITION and not controls.get("restart"):
        out.append("no restart control")
    return out


def _audit_shard(args) -> dict:
    out_dir, shard = args
    ctx = D.build_context(REPO, planner.load_inputs(REPO))
    workloads = D.read_workloads(out_dir)
    refs = D.export_refs(REPO, out_dir)
    lines_digest, export_digest = hashlib.sha256(), hashlib.sha256()
    counts, by_lane, blocked = Counter(), defaultdict(Counter), Counter()
    gaps: dict = defaultdict(list)
    steps = transitions = 0
    deferred = Counter()
    for record in D.read_jsonl(out_dir / "shards" / shard["file"]):
        lines_digest.update((canonical_json(record) + "\n").encode())
        exported = D.export_record(ctx, record, workloads, refs)
        export_digest.update((canonical_json(exported) + "\n").encode())
        found = problems(exported)
        if found:
            cat = "implementation_gap"
            for p in found:
                if len(gaps[p]) < 20:
                    gaps[p].append(record["candidate_id"])
                counts[f"gap::{p}"] += 1
        elif exported["executable"]:
            cat = "specified_executable"
        elif record["status"] == "BLOCKED_PENDING_ATOMIC_EVIDENCE":
            cat = "specified_pending"
        else:
            cat = "specified_blocked"
            blocked[record["status"]] += 1
        counts[cat] += 1
        by_lane[record["lane"]][cat] += 1
        steps += len(exported["test"]["steps"])
        transitions += len(exported["test"]["transitions"])
        for step in exported["test"]["steps"]:
            if step.get("sql_deferred"):
                deferred[step["operation_id"]] += 1
    return {"file": shard["file"], "lines_sha256": lines_digest.hexdigest(),
            "export_sha256": export_digest.hexdigest(), "counts": counts,
            "by_lane": by_lane, "blocked": blocked, "gaps": dict(gaps), "steps": steps,
            "transitions": transitions, "deferred": deferred}


def audit(out_dir: Path, workers: int | None) -> dict:
    from concurrent.futures import ProcessPoolExecutor
    import os

    committed = json.loads(SUMMARY.read_text())
    index = json.loads((out_dir / "index.json").read_text())
    if D.committed_summary(index) != committed:
        raise SystemExit(f"{out_dir} is not the committed suite (reports/dynamic_suite.json); "
                         "regenerate it first")
    jobs = [(out_dir, s) for s in index["shards"]]
    workers = workers or max(1, min(len(jobs), (os.cpu_count() or 2) - 1))
    with ProcessPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(_audit_shard, jobs))
    counts, by_lane, blocked, deferred = Counter(), defaultdict(Counter), Counter(), Counter()
    gaps: dict = defaultdict(list)
    steps = transitions = 0
    shard_digests = []
    for shard, res in zip(index["shards"], results):
        if res["lines_sha256"] != shard["sha256"]:
            raise SystemExit(f"shard {shard['file']} does not match its index checksum")
        counts.update(res["counts"])
        for lane, c in res["by_lane"].items():
            by_lane[lane].update(c)
        blocked.update(res["blocked"])
        deferred.update(res["deferred"])
        for p, ids in res["gaps"].items():
            gaps[p].extend(ids[: max(0, 20 - len(gaps[p]))])
        steps += res["steps"]
        transitions += res["transitions"]
        shard_digests.append({"file": res["file"], "export_sha256": res["export_sha256"]})
    combined = hashlib.sha256("".join(d["export_sha256"] for d in shard_digests).encode())
    categories = {k: v for k, v in counts.items() if not k.startswith("gap::")}
    total = sum(categories.values())
    stateful = json.loads(STATEFUL_COMPLETENESS.read_text())
    return {
        "record": "reports/dynamic_completeness.json",
        "generator": "scripts/dynamic_completeness.py (offline; runs nothing)",
        "suite_sha256": index["sha256"],
        "export": {"format": "plan-export/1", "sha256": combined.hexdigest(),
                   "per_shard": shard_digests,
                   "note": "every test exported in memory and checksummed; reproduce with "
                           "`iceberg-compat dynamic-suite export`"},
        "obligations": total,
        "materializable_tests": categories.get("specified_executable", 0)
        + categories.get("specified_pending", 0) + categories.get("specified_blocked", 0),
        "by_category": dict(sorted(categories.items())),
        "by_lane": {k: dict(sorted(v.items())) for k, v in sorted(by_lane.items())},
        "specified_blocked_by_status": dict(sorted(blocked.items())),
        "steps_in_tests": steps,
        "transition_steps": transitions,
        "runtime_computed_sql": dict(sorted(deferred.items())),
        "implementation_gaps": [
            {"problem": p, "count": counts[f"gap::{p}"], "examples": ids}
            for p, ids in sorted(gaps.items())],
        "no_workload_carried_from_stateful": {
            "note": "curated interactions with no Stateful test have no dynamic test; "
                    "their categories are Step 6's (reports/stateful_completeness.json)",
            "no_test": stateful.get("no_test"),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", type=Path, default=REPO / D.DEFAULT_DIR)
    parser.add_argument("--workers", type=int, default=None)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    report = audit(args.dir, args.workers)
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.check:
        stale = not OUT.exists() or OUT.read_text() != text
        if stale:
            print(f"STALE: {OUT.relative_to(REPO)}")
        if report["implementation_gaps"]:
            print(f"INCOMPLETE TESTS: {json.dumps(report['implementation_gaps'], indent=1)}")
        if stale or report["implementation_gaps"]:
            return 1
        print(f"PASS: {report['materializable_tests']} of {report['obligations']} dynamic "
              "obligations are fully specified tests; every exported test is complete")
        return 0
    OUT.write_text(text)
    print(json.dumps({k: report[k] for k in ("obligations", "materializable_tests",
                                             "by_category")}, indent=1))
    print(json.dumps(report["implementation_gaps"], indent=1)[:3000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
