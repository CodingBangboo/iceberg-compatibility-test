#!/usr/bin/env python3
"""Phase 4 Step 4 accounting (gate P4-02): every inventory operation, adapter or disposition.

Built from the sources of truth, never retyped:

* the live adapter registry (READY / NO_ADAPTER);
* dispositions declared in code (Batch A: each family module's ``DISPOSITIONS``),
  in Batch B's ``spec/reconciliation/batches/batch-b-dispositions.json`` and in Batch
  E's ledger ``operations`` table;
* recorded capability entries (``spec/capability/<family>.json``): measured SUPPORTED
  cells, and non-SUPPORTED entries (KNOWN_UNSUPPORTED / BLOCKED_*) on READY adapters;
* registered expected rejections (``spec/expected_rejections/``).

Fails if an operation has both an adapter and a disposition, neither, or conflicting
dispositions. A READY adapter is not a compatibility result.

    .venv/bin/python scripts/step4_accounting.py           # write
    .venv/bin/python scripts/step4_accounting.py --check   # fail if stale
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.adapters import registry as family_registry  # noqa: E402
from iceberg_compat.planner.operations import Registry  # noqa: E402

OUT = REPO / "spec" / "reconciliation" / "step4_accounting.json"
BATCH = {
    **dict.fromkeys(["TABLE", "NS", "WRITE", "READ", "DELETE", "UPDATE", "MERGE"], "A"),
    **dict.fromkeys(["SCHEMA", "TYPE", "PART", "SORT", "FORMAT"], "B"),
    **dict.fromkeys(["SNAP", "REF", "META"], "C"),
    **dict.fromkeys(["MAINT", "CDC"], "D"),
    **dict.fromkeys(["VIEW", "STREAM", "MIG", "CAT"], "E"),
}


def _dispositions() -> dict[str, dict]:
    found: dict[str, dict] = {}

    def add(op: str, disposition: str, evidence: str, source: str) -> None:
        if op in found and found[op]["disposition"] != disposition:
            raise SystemExit(f"conflicting dispositions for {op}: {found[op]} vs {disposition}")
        found[op] = {"disposition": disposition, "evidence": evidence, "source": source}

    for module in family_registry.family_modules():
        for d in getattr(module, "DISPOSITIONS", ()) or ():
            add(d.operation_id, d.disposition, f"{d.reason}. Evidence: {d.evidence}",
                module.__name__.replace(".", "/") + ".py")
    b = json.loads((REPO / "spec/reconciliation/batches/batch-b-dispositions.json").read_text())
    for op, d in b["dispositions"].items():
        add(op, d["disposition"], d["evidence"], "spec/reconciliation/batches/batch-b-dispositions.json")
    e = json.loads((REPO / "spec/reconciliation/batches/batch-e-ledger.json").read_text())
    for row in e["operations"]:
        if row.get("status") != "ADAPTER":
            add(row["operation_id"], row["status"],
                row.get("evidence") or row.get("reason") or "",
                "spec/reconciliation/batches/batch-e-ledger.json")
    return found


def build() -> dict:
    operations = json.loads((REPO / "spec/phase1/operations.json").read_text())
    category = {o["operation_id"]: o["category"] for o in operations}
    readiness = Registry(category).readiness()
    dispositions = _dispositions()

    measured: Counter = Counter()
    recorded_blockers: dict[str, list] = {}
    for path in sorted((REPO / "spec/capability").glob("*.json")):
        for entry in json.loads(path.read_text()).get("entries") or []:
            op = entry["key"]["operation_id"]
            if entry["capability"] == "SUPPORTED":
                measured[op] += 1
            else:
                recorded_blockers.setdefault(op, []).append(
                    {"capability": entry["capability"], "key": entry["key"],
                     "reason": entry.get("reason")})
    expected = Counter()
    for path in sorted((REPO / "spec/expected_rejections").glob("*.json")):
        for entry in json.loads(path.read_text()).get("expectations") or []:
            for op in entry["scope"]["operations"]:
                expected[op] += 1

    rows, problems = [], []
    for op in sorted(category):
        ready = readiness[op] == "READY"
        disp = dispositions.get(op)
        if ready and disp:
            problems.append(f"{op}: has an adapter AND a disposition")
        if not ready and not disp:
            problems.append(f"{op}: neither an adapter nor a disposition")
        row = {"operation_id": op, "category": category[op], "batch": BATCH[category[op]],
               "status": "ADAPTER" if ready else disp["disposition"]}
        if disp:
            row.update(evidence=disp["evidence"], source=disp["source"])
        if measured[op]:
            row["measured_supported_cells"] = measured[op]
        if op in recorded_blockers:
            row["recorded_capability_limits"] = recorded_blockers[op]
        if expected[op]:
            row["registered_expected_rejections"] = expected[op]
        rows.append(row)
    if problems:
        raise SystemExit("accounting failed:\n  " + "\n  ".join(problems))

    by_status = Counter(r["status"] for r in rows)
    by_batch = {}
    for r in rows:
        by_batch.setdefault(r["batch"], Counter())[r["status"]] += 1
    return {
        "accounting": "Phase 4 Step 4: every inventory operation has an adapter or an "
                      "evidence-backed disposition (gate P4-02)",
        "generator": "scripts/step4_accounting.py",
        "total": len(rows),
        "before": {"ADAPTER": 14, "NO_ADAPTER": 328,
                   "source": "end of Phase 3 / Step 3 (docs/phase4/STEP3_PURE_MOVE.md)"},
        "after": dict(sorted(by_status.items())),
        "by_batch": {b: dict(sorted(c.items())) for b, c in sorted(by_batch.items())},
        "measured_supported_cells": sum(measured.values()),
        "operations_with_measured_evidence": sum(1 for r in rows if r.get("measured_supported_cells")),
        "registered_expected_rejection_entries": sum(
            len(json.loads(p.read_text()).get("expectations") or [])
            for p in (REPO / "spec/expected_rejections").glob("*.json")),
        "rules": [
            "ADAPTER means implemented and unit-tested; it is not a compatibility result. "
            "Live smoke coverage is in docs/phase4/STEP4_SUMMARY.md and the batch write-ups.",
            "NO_ADAPTER is unfinished work, never a blocker.",
            "A disposition carries its evidence; none is a statement about Iceberg capability "
            "unless it is KNOWN_UNSUPPORTED with a cited source.",
        ],
        "operations": rows,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    text = json.dumps(build(), indent=2, sort_keys=True) + "\n"
    if args.check:
        if not OUT.exists() or OUT.read_text() != text:
            print(f"STALE: {OUT.relative_to(REPO)}; rerun scripts/step4_accounting.py")
            return 1
        print(f"PASS: {OUT.relative_to(REPO)} is current")
        return 0
    OUT.write_text(text)
    print(f"wrote {OUT.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
