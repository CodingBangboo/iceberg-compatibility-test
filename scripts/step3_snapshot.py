"""Capture everything Phase 4 Step 3 (adapter split) must leave byte-identical.

Usage: .venv/bin/python scripts/step3_snapshot.py OUTDIR   (cwd = repo root)
Diff two snapshots with: diff -r BEFORE AFTER  (see docs/phase4/STEP3_PURE_MOVE.md)
"""
import json, subprocess, sys, inspect
from pathlib import Path
from dataclasses import asdict, is_dataclass

out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
repo = Path('.').resolve()
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner import operations as ops_mod
from iceberg_compat.planner.operations import Registry, PHASE3_ADAPTERS
from iceberg_compat.planner.workloads import Policy, load_curated
from iceberg_compat.model.pins import canonical_json

inv = [o["operation_id"] for o in json.loads((repo/"spec/phase1/operations.json").read_text())]
reg = Registry(inv)
# 1. readiness report (342 entries)
(out/"readiness.json").write_text(json.dumps(reg.readiness(), indent=1, sort_keys=True))
# 2. adapter identity: id, class name, minimum_format, evidenced_formats, tags, PHASE3 order
(out/"adapters.json").write_text(json.dumps([
    {"operation_id": a.operation_id, "class": type(a).__name__,
     "minimum_format": a.minimum_format, "evidenced_formats": a.evidenced_formats,
     "tags": a.tags} for a in PHASE3_ADAPTERS], indent=1))
# 3. full plan ledger + obligations (default CLI settings) and full atomic
# exactly `iceberg-compat plan` with its CLI defaults, with and without --full-atomic
for label, kw in (("default", {}), ("full_atomic", {"full_atomic": True})):
    inputs = planner.load_inputs(repo, execution_subset=2)
    ledger, obligations = planner.generate(
        inputs, policy=Policy(max_semantic_operations=4, max_binary_transitions=2),
        max_workloads=4, max_transitions_for_paths=2, **kw)
    (out/f"ledger_{label}.json").write_text(json.dumps(ledger.as_dict(), indent=1, sort_keys=True))
    (out/f"obligations_{label}.jsonl").write_text("\n".join(canonical_json(o.as_dict()) for o in obligations))
# 4. representative plans for every mode, two configurations
inputs = planner.load_inputs(repo)
rep = []
for c, s, up in (("1.10.1", "1.10.1", "1.12.0"), ("1.12.0", "1.10.1", None)):
    for fmt in (1, 2, 3):
        for e in planner.representative_plans(inputs, client=c, server=s, upgrade_to_server=up, table_format=fmt):
            rep.append({"cfg": [c, s, up, fmt], "kind": e["kind"], "case_id": e["obligation"].case_id,
                        "schedule": [(k, i.describe()) for k, i in e["schedule"]]})
(out/"representative.json").write_text(json.dumps(rep, indent=1))
# 5. curated compilation
w, r = load_curated(json.loads((repo/"spec/phase2/interactions.json").read_text()), reg, Policy())
(out/"curated.json").write_text(json.dumps({"compiled": [[a.describe() for a in x.actions] for x in w], "rejected": r}, indent=1, sort_keys=True))
# 6. test ids
ids = subprocess.run([sys.executable, "-m", "pytest", "tests", "--collect-only", "-q", "-p", "no:cacheprovider"],
                     capture_output=True, text=True).stdout
(out/"test_ids.txt").write_text("\n".join(l for l in ids.splitlines() if "::" in l))
print("snapshot written to", out)
