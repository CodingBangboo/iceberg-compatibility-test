#!/usr/bin/env python3
"""Phase 4 exit: reconcile the three suites against the contracts and freeze them.

Offline; runs nothing. Reads the committed suite summaries and completeness audits,
the authoritative contract (`spec/phase2/workload_transition_contract.json`, synchronised
to the v0.6 deck), the lockfile and the artifact pins, and writes:

* ``reports/phase4_exit.json``: every exit requirement with its evidence and whether
  it is met, the remaining blockers (ledger entries not RESOLVED, and suite categories
  with no test), and the generated / admitted / executed counts kept apart;
* ``spec/reconciliation/suite-freeze.json``: the suite definitions Phase 4.5 starts
  from: each suite's generator, policy, checksum and line count, the export checksum,
  the artifact pins (lockfile, server images, client jar manifests) and the frozen main
  commit. It is under ``spec/``, so the next spec revision freezes it too.

    PYTHONPATH=src .venv/bin/python scripts/phase4_exit.py [--check]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner.releases import ALL_DIRECTIONS, census_from_lock  # noqa: E402

OUT = REPO / "reports" / "phase4_exit.json"
FREEZE = REPO / "spec" / "reconciliation" / "suite-freeze.json"
PATTERNS = ("data_evolution", "schema_evolution", "partition_evolution", "format_evolution",
            "historical_state", "maintenance")


def _load(rel: str) -> dict:
    return json.loads((REPO / rel).read_text())


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def requirement(rid: str, text: str, source: str, met: bool, evidence) -> dict:
    return {"id": rid, "requirement": text, "source": source, "met": bool(met),
            "evidence": evidence}


def _adopted_v4_records() -> int:
    """Adopted-lane Atomic records at format 4 or for a V4 variant (must be 0)."""
    leaked = 0
    with (REPO / "artifacts" / "atomic" / "atomic-manifest.jsonl").open() as handle:
        for line in handle:
            if '"lane":"adopted"' in line and ('"initial_format":4' in line
                                               or '"v4_variant":true' in line):
                leaked += 1
    return leaked


def reconcile() -> tuple[dict, dict]:
    contract = _load("spec/phase2/workload_transition_contract.json")
    lock = _load("resolved-lock.json")
    atomic, atomic_c = _load("reports/atomic_suite.json"), _load("reports/atomic_completeness.json")
    stateful, stateful_c = (_load("reports/stateful_suite.json"),
                            _load("reports/stateful_completeness.json"))
    dynamic, dynamic_c = (_load("reports/dynamic_suite.json"),
                          _load("reports/dynamic_completeness.json"))
    validation_path = REPO / "reports" / "dynamic_validation.json"
    validation = json.loads(validation_path.read_text()) if validation_path.exists() else None
    ledger = _load("spec/reconciliation/correction_ledger.json")
    census = census_from_lock(lock)
    raw = contract["raw_stable_counts"]
    ds = dynamic["summary"]
    by = ds["by"]
    reqs = []

    # --- census (deck / contract) -----------------------------------------------------
    reqs.append(requirement(
        "C1", "Full stable census registered: pairs, configuration-format cells, directed "
        "edges, edges per direction", "contract raw_stable_counts",
        census["release_pairs"] == raw["stable_pairs"]
        and census["configuration_format_cells"] == raw["configuration_format"]
        and census["directed_edges"] == raw["directed_binary_edges"]
        and all(v == raw["edges_per_direction"] for v in census["edges_per_direction"].values()),
        {"measured": {k: census[k] for k in ("release_pairs", "configuration_format_cells",
                                             "directed_edges", "edges_per_direction")},
         "contract": raw}))
    reqs.append(requirement(
        "C2", "Pinned-main configurations registered separately (stable/main and main/main)",
        "contract release_policy; guide 6",
        (census.get("experimental_main") or {}).get("pairs_with_main") == 9,
        census.get("experimental_main")))

    # --- Atomic -------------------------------------------------------------------------
    a_census = atomic["census"]
    reqs.append(requirement(
        "A1", "Atomic suite covers every stable pair x V1-V4 and every main pair",
        "guide 5.1; A-P4-7",
        a_census["stable_pair_format_cells"] == 64 and a_census["experimental_main_pairs"] == 9,
        a_census))
    reqs.append(requirement(
        "A2", "Every exported atomic test is complete (offline audit)",
        "D20; reports/atomic_completeness.json", not atomic_c["implementation_gaps"],
        {"obligations": atomic_c["obligations"], "by_category": atomic_c["by_category"]}))

    # --- Stateful -----------------------------------------------------------------------
    st_sum = stateful["summary"]
    reqs.append(requirement(
        "S1", "Stateful suite covers 25 pairs x V1-V4", "guide 5.3; D20",
        stateful["generator"]["pairs"] == 25 and set(st_sum["by_initial_format"]) ==
        {"V1", "V2", "V3", "V4"}, {"pairs": stateful["generator"]["pairs"],
                                   "by_initial_format": st_sum["by_initial_format"]}))
    unmet = {f: stateful["coverage"][f]["selected"]["patterns_unmet"]
             for f in stateful["coverage"]}
    reqs.append(requirement(
        "S2", "The six mandatory patterns are satisfied by selected histories at every format",
        "guide 5.3; patterns.py", all(not v for v in unmet.values()), {"patterns_unmet": unmet}))
    st_test_gaps = [g for g in stateful_c["implementation_gaps"]
                    if not g["problem"].startswith("curated not compiled")]
    reqs.append(requirement(
        "S3", "Every exported stateful test is complete (offline audit)",
        "D20; reports/stateful_completeness.json", not st_test_gaps,
        {"obligations": stateful_c["obligations"],
         "materializable_tests": stateful_c["materializable_tests"],
         "by_category": stateful_c["by_category"]}))

    # --- Dynamic ------------------------------------------------------------------------
    t1_keys = by.get("t1_edge_format") or {}
    formats = (1, 2, 3, 4)
    edges_needed = []
    from iceberg_compat.planner.releases import directed_edges

    stable = census["clients"]
    main = (census.get("experimental_main") or {}).get("release")
    edges = directed_edges(stable + [main], census["servers"] + [main]) if main else []
    for e in edges:
        for f in formats:
            key = f"C{e.source.client}/S{e.source.server} {e.describe()} V{f}"
            if key not in t1_keys:
                edges_needed.append(key)
    reqs.append(requirement(
        "D1", "Every directed edge (all four directions, adjacent and skip, stable and main) "
        "appears as a one-edge dynamic test at every format", "contract bounds.coverage_rule",
        not edges_needed, {"edges": len(edges), "edge_format_cells": len(edges) * 4,
                           "missing": edges_needed[:20]}))
    reqs.append(requirement(
        "D2", "All four binary directions generated", "contract transition_types",
        set(by["direction"]) == set(ALL_DIRECTIONS), by["direction"]))
    orderings = set(by["ordering"])
    reqs.append(requirement(
        "D3", "Both mixed orders, loops (round trips), repeated and partial-reverse 2-edge "
        "walks, and closed 4-transition walks are generated", "contract transition_policy, bounds",
        {"mixed_client_first", "mixed_server_first", "loop", "repeated", "partial_reverse"}
        <= orderings and any(o.startswith("closed_4") for o in orderings),
        {o: v["generated"] for o, v in by["ordering"].items()}))
    reqs.append(requirement(
        "D4", "Transitions at distinct meaningful placements, including after the root / "
        "fixture, interior and before the last operation", "contract bounds.placement",
        {"after_root", "after_fixture", "interior", "before_last"} <= set(by["placement_class"]),
        {k: v["generated"] for k, v in by["placement_class"].items()}))
    reqs.append(requirement(
        "D5", "Retained-session and fresh-session lanes kept distinct; restart controls and the "
        "multi-actor lane generated", "contract persistence; guide 5.4; PLAN Step 7",
        {"fresh", "retained", "multi_actor"} <= set(by["session_mode"])
        and {"transition", "restart_control", "multi_actor"} <= set(by["kind"]),
        {"session_mode": {k: v["generated"] for k, v in by["session_mode"].items()},
         "kind": {k: v["generated"] for k, v in by["kind"].items()}}))
    reqs.append(requirement(
        "D6", "Dynamic suite spans every start pair and V1-V4, with V4 and main in their own "
        "lanes", "contract coverage; guide 6", len(by["release_pair"]) == 25
        and set(by["initial_format"]) == {"V1", "V2", "V3", "V4"}
        and {"adopted", "experimental_v4", "experimental_main"} == set(by["lane"]),
        {"release_pairs": len(by["release_pair"]),
         "lanes": {k: v["generated"] for k, v in by["lane"].items()}}))
    reqs.append(requirement(
        "D7", "Within the approved bounds (<= 4 binary transitions; generated histories <= 6 "
        "semantic operations)", "contract bounds; D21",
        max(int(k) for k in by["binary_transitions"]) <= contract["bounds"]["max_binary_transitions"]
        and stateful["generator"]["policy"]["max_semantic_operations"]
        <= contract["bounds"]["generated_workload_max_operations"],
        {"binary_transitions": sorted(by["binary_transitions"]),
         "max_semantic_operations": stateful["generator"]["policy"]["max_semantic_operations"]}))
    reqs.append(requirement(
        "D8", "Every exported dynamic test is complete (offline audit)",
        "D20; reports/dynamic_completeness.json", not dynamic_c["implementation_gaps"],
        {"obligations": dynamic_c["obligations"],
         "materializable_tests": dynamic_c["materializable_tests"],
         "by_category": dynamic_c["by_category"]}))
    reqs.append(requirement(
        "D9", "Generation independent of admission: pending plans generated, linked to atomic "
        "candidates, revalidated without identity change", "D20",
        ds["pending_atomic_evidence"] > 0 and dynamic["pending_links"]["lines"] > 0,
        {"pending_atomic_evidence": ds["pending_atomic_evidence"],
         "distinct_evidence_keys": ds["distinct_evidence_keys_pending"]}))
    reqs.append(requirement(
        "V1", "Representative dynamic runtime validation recorded (bounded; never suite "
        "coverage)", "Step 7 instruction 4", validation is not None,
        None if validation is None else {k: validation[k] for k in (
            "executed", "by_verdict", "strata_covered", "harness_defects_found")
            if k in validation}))

    # --- V4 experimental lane (P4-07, Step 8) ------------------------------------------
    v4_audit = _load("v4/V4-R01-operation-audit.json")
    v4_ops = {o["operation_id"]: o for o in v4_audit["operations"]}
    table_ops = [o for o in v4_ops.values() if o["scope"] != "format_independent"]
    reqs.append(requirement(
        "V4-1", "V4-R01 operation audit covers every table operation and V4 variant in all "
        "four release configurations (stable/stable, stable/main, main/stable, main/main)",
        "guide section 6; A-P4-12",
        bool(table_ops) and all(set(o["standing"]) == {"stable/stable", "stable/main",
                                                       "main/stable", "main/main"}
                                for o in table_ops),
        {"operations": len(v4_ops), "table_operations": len(table_ops),
         "v4_variants": v4_audit["summary"].get("v4_variants")}))
    lanes = atomic["summary"]["by_lane"]
    leaked = _adopted_v4_records()
    reqs.append(requirement(
        "V4-2", "V4 kept outside every adopted-format denominator: no adopted-lane obligation "
        "is at format 4 or a V4 variant (Atomic manifest scanned)", "guide section 6; V4-R05",
        leaked == 0 and "experimental_v4" in lanes,
        {"adopted_records_at_v4_or_variant": leaked, "adopted_total": lanes["adopted"]["total"],
         "experimental_v4_total": lanes["experimental_v4"]["total"],
         "experimental_main_total": lanes["experimental_main"]["total"]}))
    v4_ledger = _load("v4/V4-R05-experimental-ledger.json").get("phase4_step8") or {}
    executed = [r for r in v4_ledger.get("executed") or [] if not r.get("invalid")]
    kinds = set((v4_ledger.get("executed_counts") or {}).get("by_cell_kind") or {})
    reqs.append(requirement(
        "V4-3", "Representative V4 runtime validation recorded in the separate V4-R05 ledger: "
        "every release configuration executed, mechanisms classified", "Step 8 instruction 5",
        len(executed) > 0 and kinds >= {"stable/stable", "stable/main", "main/stable",
                                        "main/main"}
        and any(f.get("classification") == "confirmed_mechanism"
                for f in v4_ledger.get("findings") or []),
        {"executed": len(executed), "by_cell_kind": sorted(kinds),
         "findings": len(v4_ledger.get("findings") or [])}))
    variants = _load("v4/V4-operations.json")["operations"]
    reqs.append(requirement(
        "V4-4", "Every V4 draft feature without an inventory operation is a registered V4 "
        "variant with an adapter or an evidence-backed disposition (no NO_ADAPTER)",
        "V4-R03; D-P4-4", all((v.get("disposition") or {}).get("status") != "NO_ADAPTER"
                              for v in variants),
        {"variants": len(variants),
         "dispositions": sorted((v["operation_id"], v["disposition"]["status"])
                                for v in variants if v.get("disposition"))}))

    open_items = [{"id": e["id"], "classification": e["classification"],
                   "status": e["status"], "subject": e["prior_claim"][:200]}
                  for e in ledger["entries"] if e["status"] != "RESOLVED"]
    report = {
        "record": "reports/phase4_exit.json",
        "generator": "scripts/phase4_exit.py (offline; runs nothing)",
        "requirements": reqs,
        "all_met": all(r["met"] for r in reqs),
        "coverage_kinds": {
            "atomic": {"generated": atomic_c["obligations"],
                       "admitted": atomic_c["by_category"].get("specified_executable", 0)},
            "stateful": {"generated": stateful_c["obligations"],
                         "materializable": stateful_c["materializable_tests"],
                         "admitted": st_sum["admitted"],
                         "pending_atomic_evidence": st_sum["pending_atomic_evidence"]},
            "dynamic": {"generated": ds["generated"],
                        "materializable": dynamic_c["materializable_tests"],
                        "admitted": ds["admitted"],
                        "pending_atomic_evidence": ds["pending_atomic_evidence"],
                        "selected": "Phase 4.5 (none selected here)",
                        "executed": None if validation is None else validation.get("executed")},
            "note": "generated, selected, admitted and executed coverage are distinct; no "
                    "unexecuted candidate is empirical coverage (D21)",
        },
        "remaining_blockers": {
            "open_ledger_entries": open_items,
            "stateful_no_test": {k: v for k, v in stateful_c["by_category"].items()
                                 if k in ("implementation_gap", "inapplicable", "other_lane",
                                          "technically_blocked")},
            "dynamic_blocked_other": ds["blocked_other"],
        },
    }
    freeze = {
        "record": "spec/reconciliation/suite-freeze.json",
        "purpose": "suite definitions, candidate identities and artifact pins Phase 4.5 starts "
                   "from (Phase 4 exit)",
        "suites": {
            "atomic": {"generator": atomic["generator"].get("generator"),
                       "sha256": atomic["sha256"], "lines": atomic["lines"]},
            "stateful": {"generator": stateful["generator"]["generator"],
                         "policy_version": stateful["generator"]["policy"]["policy_version"],
                         "sha256": stateful["sha256"], "lines": stateful["lines"]},
            "dynamic": {"generator": dynamic["generator"]["generator"],
                        "decision": dynamic["generator"]["decision"],
                        "sha256": dynamic["sha256"], "lines": dynamic["lines"],
                        "shards": [{"file": s["file"], "sha256": s["sha256"],
                                    "lines": s["lines"]} for s in dynamic["shards"]],
                        "workloads_sha256": dynamic["workloads"]["sha256"],
                        "pending_links_sha256": dynamic["pending_links"]["sha256"],
                        "export_sha256": dynamic_c["export"]["sha256"]},
        },
        "artifact_pins": {
            "resolved_lock_sha256": _sha(REPO / "resolved-lock.json"),
            "server_images_sha256": _sha(REPO / "infra" / "server" / "built-images.json"),
            "client_jar_manifests": {p.parent.name: _sha(p) for p in sorted(
                (REPO / "infra" / "jars").glob("*/MANIFEST.json"))},
            "frozen_main_commit": (lock.get("experimental_v4") or {}).get("client_source_commit"),
        },
        "capability_evidence_sha256": {p.name: _sha(p) for p in sorted(
            (REPO / "spec" / "capability").glob("*.json"))},
    }
    return report, freeze


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    report, freeze = reconcile()
    texts = {OUT: json.dumps(report, indent=2, sort_keys=True) + "\n",
             FREEZE: json.dumps(freeze, indent=2, sort_keys=True) + "\n"}
    if args.check:
        stale = [p for p, t in texts.items() if not p.exists() or p.read_text() != t]
        for p in stale:
            print(f"STALE: {p.relative_to(REPO)}")
        return 1 if stale else 0
    for p, t in texts.items():
        p.write_text(t)
    for r in report["requirements"]:
        print(f"[{'MET' if r['met'] else 'NOT MET':7}] {r['id']} {r['requirement']}")
    print(f"open ledger entries: {[e['id'] for e in report['remaining_blockers']['open_ledger_entries']]}")
    return 0 if report["all_met"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
