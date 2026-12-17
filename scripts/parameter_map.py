#!/usr/bin/env python3
"""Write (or --check) spec/reconciliation/parameter_map.json from the live adapters.

For every inventory operation and atomic cell: the bindings the atomic suite generates,
every parameter key's class (planner/parameter_map.py), the declared domain axes with
their basis, and the candidate axes reviewed and not expanded. D20, Step 4 open item
"a declared-parameter map".

    PYTHONPATH=src .venv/bin/python scripts/parameter_map.py           # write
    PYTHONPATH=src .venv/bin/python scripts/parameter_map.py --check   # fail if stale
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import atomic_suite as A  # noqa: E402
from iceberg_compat.planner import parameter_map as M  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402

OUT = REPO / "spec" / "reconciliation" / "parameter_map.json"


def build() -> dict:
    inputs = planner.load_inputs(REPO)
    ctx = A.build_context(REPO, inputs, A.Settings(capability_policy="measured"))
    operations = {}
    classes: Counter = Counter()
    widths: Counter = Counter()
    for op in sorted(inputs.inventory_ids):
        cells = {}
        keys: dict[str, str] = {}
        for fmt in list(inputs.formats) + [None]:
            if fmt is None and A.scope_of(ctx, op) != A.SCOPE_FORMAT_INDEPENDENT:
                continue
            if fmt is not None and A.scope_of(ctx, op) == A.SCOPE_FORMAT_INDEPENDENT:
                continue
            ts = A.templates(ctx, op, fmt)
            bindings = [dict(t.action.args) for t in ts if t.action is not None]
            cells["N/A" if fmt is None else f"V{fmt}"] = bindings
            for b in bindings:
                for k, v in b.items():
                    keys.setdefault(k, M.classify(op, k, v))
        width = max((len(b) for b in cells.values()), default=0)
        widths[width] += 1
        for c in keys.values():
            classes[c] += 1
        operations[op] = {
            "max_bindings_per_cell": width,
            "bindings_by_cell": cells,
            "parameter_classes": dict(sorted(keys.items())),
            "domain_axis": (dict(zip(("key", "basis"), M.DOMAIN_AXES[op]))
                            if op in M.DOMAIN_AXES else None),
        }
    return {
        "record": "spec/reconciliation/parameter_map.json",
        "decision": "D20 (user, 2026-12-16): resolve the Step 4 parameter-map gap against "
                    "the approved specification; do not assume one binding per operation",
        "generator": "scripts/parameter_map.py from planner/parameter_map.py and the live "
                     "adapters",
        "classes": M.CLASSES,
        "domain_axes": {op: {"key": k, "basis": b} for op, (k, b) in sorted(M.DOMAIN_AXES.items())},
        "reviewed_not_expanded": [dict(operation_id=op, key=k, **v) for (op, k), v
                                  in sorted(M.REVIEWED_NOT_EXPANDED.items())],
        "summary": {
            "operations": len(operations),
            "operations_by_max_bindings_per_cell": {str(k): v for k, v in sorted(widths.items())},
            "parameter_keys_by_class": dict(sorted(classes.items())),
            "unclassified": 0,
        },
        "operations": operations,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    text = json.dumps(build(), indent=2, sort_keys=True, default=str) + "\n"
    if args.check:
        if not OUT.exists() or OUT.read_text() != text:
            print(f"STALE: {OUT.relative_to(REPO)}; rerun scripts/parameter_map.py")
            return 1
        print(f"PASS: {OUT.relative_to(REPO)} is current")
        return 0
    OUT.write_text(text)
    print(f"wrote {OUT.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
