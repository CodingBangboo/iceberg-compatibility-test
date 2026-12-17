#!/usr/bin/env python3
"""Generate the complete Stateful suite (Phase 4 Step 6) and its committed summary.

    PYTHONPATH=src .venv/bin/python scripts/stateful_suite.py generate [--manifest P]
    PYTHONPATH=src .venv/bin/python scripts/stateful_suite.py export --manifest P --output E
    PYTHONPATH=src .venv/bin/python scripts/stateful_suite.py verify   # slow: regenerates

``generate`` writes the manifest (JSON Lines, not committed: tens of MB) and
reports/stateful_suite.json (counts, coverage, settings, sha256 of the manifest, and a
``measurement`` block: generation time and peak memory, ignored by ``verify``).
"""

from __future__ import annotations

import argparse
import json
import resource
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import atomic_suite  # noqa: E402
from iceberg_compat.planner import export as plan_export  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402
from iceberg_compat.planner import stateful_suite as S  # noqa: E402

SUMMARY = REPO / "reports" / "stateful_suite.json"
DEFAULT_MANIFEST = REPO / "artifacts" / "stateful" / "stateful-manifest.jsonl"
COMPARED = ("sha256", "lines", "summary", "coverage", "generator")


def _peak_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(peak / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)


def generate(manifest: Path) -> dict:
    t0 = time.perf_counter()
    ctx = S.build_context(REPO, planner.load_inputs(REPO))
    summary = S.write_manifest(ctx, manifest)
    summary["measurement"] = dict(ctx.measurement,
                                  total_s=round(time.perf_counter() - t0, 1),
                                  peak_rss_mb=_peak_mb(),
                                  note="wall clock and memory of this machine; not "
                                       "compared by verify")
    summary["manifest_path_hint"] = "artifacts/stateful/stateful-manifest.jsonl"
    return summary


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["generate", "export", "verify"])
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--no-summary", action="store_true")
    args = parser.parse_args()
    if args.action == "generate":
        summary = generate(args.manifest)
        if not args.no_summary:
            SUMMARY.write_text(json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n")
        print(json.dumps({k: summary[k] for k in ("lines", "sha256", "measurement")}, indent=1))
        print(json.dumps(summary["summary"], indent=1))
        return 0
    if args.action == "verify":
        committed = json.loads(SUMMARY.read_text())
        fresh = generate(args.manifest)
        same = all(committed.get(k) == json.loads(json.dumps(fresh.get(k), default=str))
                   for k in COMPARED)
        print("IDENTICAL" if same else "DIFFERS: regenerate the summary")
        return 0 if same else 1
    # export: rebuild every test from the manifest lines
    ctx = S.build_context(REPO, planner.load_inputs(REPO), pools=False)
    refs = atomic_suite.export_refs(REPO)
    out = args.output or args.manifest.with_name("stateful-export.jsonl")
    digest, lines = plan_export.write(
        (S.export_record(ctx, r, refs) for r in S.read_manifest(args.manifest)), out)
    print(f"exported {lines} stateful records sha256 {digest} -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
