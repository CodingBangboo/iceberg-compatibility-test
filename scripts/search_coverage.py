#!/usr/bin/env python3
"""D19: the generated-history search's coverage, contracts and unexplored coverage.

Writes ``spec/reconciliation/search_coverage.json``: the record the correction ledger
points to for "every adapter eligible, growth bounded by budget and justified
pruning". It holds, for every root x initial format:

* the declared budget, why the search stopped, and how much it evaluated;
* coverage of the EXPLORED histories and of the SELECTED ones (``--max-workloads``
  per format, chosen by `coverage_search.select`), by goal tier: operations, the six
  pattern predicates, mixed patterns, meaningful family interactions, operation
  interactions;
* every step pruned by a model contract, by class and operation, and every
  operation that never became viable, with the reason;

and, per adapter, the contracts that apply to it (`adapter_contracts`).

    .venv/bin/python scripts/search_coverage.py                # regenerate
    .venv/bin/python scripts/search_coverage.py --check        # fail if stale

Wall-clock measurements are kept apart (``measurement``) and ignored by ``--check``:
the search's decisions use only deterministic budgets, so everything else must
reproduce exactly.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import replace
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.adapters.contracts import (  # noqa: E402
    CONTRACT_CLASSES,
    SUCCESSOR_CLASSES,
)
from iceberg_compat.adapters.base import BaseAdapter  # noqa: E402
from iceberg_compat.adapters.families._dataplane import DataPlaneAdapter  # noqa: E402
from iceberg_compat.planner import coverage_search, patterns  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402
from iceberg_compat.planner.operations import Registry  # noqa: E402
from iceberg_compat.planner.workloads import Policy, initial_state  # noqa: E402

OUT = REPO / "spec" / "reconciliation" / "search_coverage.json"
#: The selection size the record is generated for: the Step 6 scale the budget was
#: calibrated against (docs/phase4/STEP6_SEARCH.md). `iceberg-compat plan` defaults
#: to 4, which explores proportionately less.
DEFAULT_SELECTED = 50


def adapter_contracts(registry: Registry) -> dict:
    root = initial_state(2, seeded=True)
    out = {}
    for adapter in registry.ready_adapters():
        entry: dict = {"class": type(adapter).__name__}
        if isinstance(adapter, DataPlaneAdapter):
            entry["schema_binding"] = adapter.schema_bound
            entry["fixture_components"] = [
                {"component": name, "rule": rule.__name__ if rule else None}
                for name, rule in adapter.fixture_components]
            entry["operation_contract"] = bool(adapter.spec.contract)
            entry["physical_change_needed"] = sorted(
                {getattr(o, "needs_change") for o in adapter.spec.oracles
                 if getattr(o, "needs_change", None)})
        else:
            bound = getattr(adapter, "schema_bound", None)
            entry["schema_binding"] = bool(bound)
            entry["own_model_contract"] = (
                type(adapter).model_contract is not BaseAdapter.model_contract)
        limit = adapter.successor_limitation(root, {})
        entry["successor_limitation"] = limit
        out[adapter.operation_id] = entry
    return out


def generate(max_selected: int) -> tuple[dict, dict]:
    inputs = planner.load_inputs(REPO)
    registry = Registry(inputs.inventory_ids)
    policy = Policy()
    universe = {a.operation_id for a in registry.ready_adapters()}
    deadline = coverage_search.Deadline(policy.hard_timeout_s)
    memo: dict = {}
    by_format, timing = {}, {}
    started = time.monotonic()
    for fmt in inputs.formats:
        t0 = time.monotonic()
        pool, ledger, _rejections = planner.build_workload_pool(
            registry, policy, None, inputs, table_format=fmt, max_workloads=max_selected,
            deadline=deadline, memo=memo)
        search_pool = [w for w in pool if "curated" not in w.provenance and len(w) >= 2]
        selected = coverage_search.select(search_pool, max_selected)
        searches = []
        for record in ledger.searches:
            record = dict(record)
            timing[f"{record['root_fixture']}/V{fmt}"] = record.pop("elapsed_s")
            searches.append(record)
        by_format[str(fmt)] = {
            "searches": searches,
            "explored": coverage_search.coverage_of(search_pool, universe),
            "selected": coverage_search.coverage_of(selected, universe),
        }
        timing[f"format V{fmt} total"] = round(time.monotonic() - t0, 3)
    record = {
        "generator": "scripts/search_coverage.py",
        "decision": "D19 (user, 2026-12-16): limiting the number of generated histories "
                    "is approved; excluding operation types from the search is not",
        "eligible_operations": len(universe),
        "excluded_by_flag": [],
        "max_workloads_selected_per_format": max_selected,
        "policy": {k: v for k, v in vars(policy).items()},
        "contract_classes": CONTRACT_CLASSES,
        "successor_classes": SUCCESSOR_CLASSES,
        "pattern_registry": patterns.registry(),
        "empty_root_note": "the empty root is the same abstract state for every initial "
                           "format (the create step binds the format), so it is searched "
                           "once and reused (reused_from_identical_root)",
        "by_format": by_format,
        "operations_never_explored_any_format": sorted(
            set.intersection(*(set(f["explored"]["operations_uncovered"])
                               for f in by_format.values()))),
        "adapter_contracts": adapter_contracts(registry),
    }
    measurement = {
        "elapsed_s_by_search": timing,
        "elapsed_s_total": round(time.monotonic() - started, 3),
        "hard_timeout_hit": deadline.hit_at is not None,
        "note": "wall-clock, machine dependent; not compared by --check",
    }
    return record, measurement


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--max-workloads", type=int, default=DEFAULT_SELECTED)
    args = parser.parse_args()
    record, measurement = generate(args.max_workloads)
    if args.check:
        current = json.loads(OUT.read_text())
        current.pop("measurement", None)
        fresh = json.loads(json.dumps(record, default=str))
        if current != fresh:
            print(f"STALE: {OUT.relative_to(REPO)}; rerun scripts/search_coverage.py")
            return 1
        print("OK: search coverage record is current")
        return 0
    OUT.write_text(json.dumps(dict(record, measurement=measurement), indent=1,
                              sort_keys=False, default=str) + "\n")
    print(f"wrote {OUT.relative_to(REPO)} in {measurement['elapsed_s_total']} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
