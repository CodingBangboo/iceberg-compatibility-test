#!/usr/bin/env python3
"""Coverage of the V4 lanes of the three shared suites (Phase 4 Step 8, P4-07).

    PYTHONPATH=src .venv/bin/python scripts/v4_coverage.py           # write the report
    PYTHONPATH=src .venv/bin/python scripts/v4_coverage.py --check   # fail if stale

Reads the generated manifests (Atomic JSONL, Stateful JSONL, Dynamic gzip shards; none
committed, each reproducible and checksummed in its committed summary) and writes
``reports/v4_lane_coverage.json``: for the experimental lanes (``experimental_v4``:
stable pairs at V4; ``experimental_main``: any pair with the frozen main build), and for
the V4 cells of the main lane separately,

* by operation: operations with a registered test, an admitted test, a test pending
  atomic evidence, and only blocked or no-test cells; by family and batch;
* by release configuration: stable/stable, stable/main, main/stable, main/main;
* by workload pattern (Stateful predicates; Dynamic inherits them through the pool);
* by transition direction, ordering, placement class, tier and session lane (Dynamic);
* by status.

Generated coverage only; executed coverage is the V4-R05 ledger's ``executed``.
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / "reports" / "v4_lane_coverage.json"
ATOMIC = REPO / "artifacts" / "atomic" / "atomic-manifest.jsonl"
STATEFUL = REPO / "artifacts" / "stateful" / "stateful-manifest.jsonl"
DYNAMIC = REPO / "artifacts" / "dynamic"
LANES = ("experimental_v4", "experimental_main")
BATCH = {f: b for b, fs in {"A": ("TABLE", "NS", "WRITE", "READ", "DELETE", "UPDATE", "MERGE"),
                            "B": ("SCHEMA", "TYPE", "PART", "SORT", "FORMAT"),
                            "C": ("SNAP", "REF", "META"), "D": ("MAINT", "CDC"),
                            "E": ("VIEW", "STREAM", "MIG", "CAT")}.items() for f in fs}
ADMITTED = {"ADMITTED", "ADMITTED_AS_PROBE", "ADMITTED_EXPECTED_NEGATIVE",
            "ADMITTED_WITH_EXPECTED_NEGATIVE"}
PENDING = "BLOCKED_PENDING_ATOMIC_EVIDENCE"


def kind(client: str, server: str) -> str:
    return (f"{'main' if str(client).startswith('main-') else 'stable'}/"
            f"{'main' if str(server).startswith('main-') else 'stable'}")


def _bucket(lane: str, fmt) -> str | None:
    if lane == "experimental_v4":
        return "experimental_v4"
    if lane == "experimental_main":
        return "experimental_main_v4" if fmt == 4 else "experimental_main_adopted_formats"
    return None


def _sorted(c) -> dict:
    return dict(sorted(c.items()))


def _ops_summary(per_op: dict[str, Counter]) -> dict:
    out = {"operations": len(per_op), "with_admitted_test": 0, "with_pending_test": 0,
           "blocked_or_no_test_only": 0, "by_family": defaultdict(Counter),
           "by_batch": defaultdict(Counter)}
    for op, statuses in per_op.items():
        family = op.split(".")[0]
        if any(s in ADMITTED for s in statuses):
            key = "with_admitted_test"
        elif statuses.get(PENDING):
            key = "with_pending_test"
        else:
            key = "blocked_or_no_test_only"
        out[key] += 1
        out["by_family"][family][key] += 1
        out["by_batch"][BATCH.get(family, "?")][key] += 1
    out["by_family"] = {k: _sorted(v) for k, v in sorted(out["by_family"].items())}
    out["by_batch"] = {k: _sorted(v) for k, v in sorted(out["by_batch"].items())}
    return out


def atomic() -> dict:
    per = defaultdict(lambda: {"status": Counter(), "kind": Counter(), "ops": defaultdict(Counter),
                               "variants": Counter()})
    with ATOMIC.open() as handle:
        for line in handle:
            r = json.loads(line)
            bucket = _bucket(r["lane"], r["initial_format"])
            if bucket is None:
                continue
            b = per[bucket]
            b["status"][r["status"]] += 1
            b["kind"][kind(r["client"], r["server"])] += 1
            b["ops"][r["operation_id"]][r["status"]] += 1
            if r.get("v4_variant"):
                b["variants"][f"{r['operation_id']}:{r['status']}"] += 1
    return {k: {"total": sum(v["status"].values()), "by_status": _sorted(v["status"]),
                "by_release_configuration": _sorted(v["kind"]),
                "by_operation": _ops_summary(v["ops"]),
                "v4_variants": _sorted(v["variants"])}
            for k, v in sorted(per.items())}


def stateful() -> dict:
    per = defaultdict(lambda: {"status": Counter(), "kind": Counter(), "pattern": Counter(),
                               "ops": defaultdict(Counter), "source": Counter()})
    with STATEFUL.open() as handle:
        for line in handle:
            r = json.loads(line)
            bucket = _bucket(r["lane"], r["initial_format"])
            if bucket is None:
                continue
            b = per[bucket]
            b["status"][r["status"]] += 1
            b["kind"][kind(r["client"], r["server"])] += 1
            b["source"][r.get("source")] += 1
            for p in r.get("patterns") or []:
                b["pattern"][p] += 1
            for op in r.get("covered_operations") or []:
                b["ops"][op][r["status"]] += 1
    return {k: {"total": sum(v["status"].values()), "by_status": _sorted(v["status"]),
                "by_release_configuration": _sorted(v["kind"]),
                "by_source": _sorted(v["source"]),
                "by_pattern": _sorted(v["pattern"]),
                "by_operation": _ops_summary(v["ops"])}
            for k, v in sorted(per.items())}


def dynamic() -> dict:
    index = json.loads((DYNAMIC / "index.json").read_text())
    patterns: dict[str, list[str]] = {}
    with (DYNAMIC / "workloads.jsonl").open() as handle:
        for line in handle:
            w = json.loads(line)
            key = w.get("workload_identity") or w.get("identity")
            if key:
                patterns[key] = w.get("patterns") or []
    per = defaultdict(lambda: defaultdict(Counter))
    for shard in index["shards"]:
        with gzip.open(DYNAMIC / "shards" / shard["file"], "rt") as handle:
            for line in handle:
                r = json.loads(line)
                bucket = _bucket(r["lane"], r["initial_format"])
                if bucket is None:
                    continue
                b = per[bucket]
                f = r.get("features") or {}
                b["status"][r["status"]] += 1
                b["start_configuration"][kind(r["client"], r["server"])] += 1
                b["end_configuration"][kind(*_end(r))] += 1
                b["kind"][r["kind"]] += 1
                b["tier"][r["tier"]] += 1
                b["session"][r["session_mode"]] += 1
                b["ordering"][f.get("ordering") or "none"] += 1
                b["binary_transitions"][str(f.get("binary_transitions", 0))] += 1
                for d in set(f.get("directions") or []):
                    b["direction"][d] += 1
                for p in set(f.get("placement_classes") or []):
                    b["placement"][p] += 1
                for p in patterns.get(r.get("workload_identity"), []):
                    b["pattern"][p] += 1
                if f.get("rollback_after_format_change"):
                    b["flags"]["rollback_after_format_change"] += 1
                if r["status"] in ADMITTED:
                    for d in set(f.get("directions") or []):
                        b["direction_admitted"][d] += 1
                elif r["status"] == PENDING:
                    for d in set(f.get("directions") or []):
                        b["direction_pending"][d] += 1
    return {k: {"total": sum(v["status"].values()), **{a: _sorted(c) for a, c in sorted(v.items())}}
            for k, v in sorted(per.items())}


_RELEASE = r"(main-[0-9a-f]{12}|\d+\.\d+\.\d+)"
_EDGE = re.compile(rf"^(?P<direction>[a-z_]+)\[{_RELEASE}(?P<sep>[\^v=+-]){_RELEASE}\]$")


def _end(r: dict) -> tuple[str, str]:
    """(client, server) at the end of the walk: each path edge names its target,
    ``direction[from^to]`` (upgrade), ``[fromvto]`` (rollback), ``[x=x]`` (restart),
    ``client_actor_join[a+b]`` (a second live client at b) and ``client_actor_return[b-a]``
    (back to a). The release in force afterwards is always the second one."""
    client, server = r["client"], r["server"]
    for edge in r.get("path") or []:
        m = _EDGE.match(edge)
        if not m:
            raise SystemExit(f"unparseable dynamic path edge {edge!r}")
        target = m.group(4)
        if m.group("direction").startswith("client"):
            client = target
        else:
            server = target
    return client, server


def build() -> dict:
    for path in (ATOMIC, STATEFUL, DYNAMIC / "index.json"):
        if not path.exists():
            raise SystemExit(f"{path} is missing: generate the suites first")
    return {
        "generator": "scripts/v4_coverage.py (offline; executes nothing)",
        "inputs": {
            "atomic": json.loads((REPO / "reports/atomic_suite.json").read_text())["sha256"],
            "stateful": json.loads((REPO / "reports/stateful_suite.json").read_text())["sha256"],
            "dynamic": json.loads((REPO / "reports/dynamic_suite.json").read_text())["sha256"],
        },
        "buckets": {
            "experimental_v4": "stable client x stable server at format 4",
            "experimental_main_v4": "a pair with the frozen main build, initial format 4",
            "experimental_main_adopted_formats": "a pair with the frozen main build at V1-V3 "
                                                 "(main-only lane, not the V4 draft)",
        },
        "kind": "generated coverage (admitted / pending / blocked); never executed coverage",
        "atomic": atomic(),
        "stateful": stateful(),
        "dynamic": dynamic(),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    report = build()
    text = json.dumps(report, indent=1, sort_keys=True) + "\n"
    if args.check:
        if not OUT.exists() or OUT.read_text() != text:
            print("reports/v4_lane_coverage.json is stale: rerun scripts/v4_coverage.py",
                  file=sys.stderr)
            return 1
        print("reports/v4_lane_coverage.json up to date")
        return 0
    OUT.write_text(text)
    print(json.dumps({k: {b: v.get("total") for b, v in report[k].items()}
                      for k in ("atomic", "stateful", "dynamic")}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
