#!/usr/bin/env python3
"""Freeze the canonical spec revision: every file under spec/ with its SHA-256.

Phase 4 guide section 2: "Persist the reconciliation report and a canonical spec
revision/hash before suite generation." The record is
``spec/reconciliation/spec-freeze.json``; it hashes every file under ``spec/``
except itself, so it is also the index of the Phase 4 canonical files that are not
part of the immutable v0.6 package (expected_rejections, reconciliation, capability).

    .venv/bin/python scripts/spec_freeze.py --revision phase4-r1 --note "..."
    .venv/bin/python scripts/spec_freeze.py --check

A new revision appends to ``history``; earlier revisions are never rewritten.
``--check`` fails if any frozen file changed or disappeared, and lists files added
since the freeze (which a later revision must take in before a suite uses them).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SPEC = REPO / "spec"
RECORD = SPEC / "reconciliation" / "spec-freeze.json"


def file_hashes() -> dict[str, str]:
    out = {}
    for path in sorted(SPEC.rglob("*")):
        if path.is_file() and path != RECORD and "__pycache__" not in path.parts:
            out[str(path.relative_to(REPO))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return out


def combined(hashes: dict[str, str]) -> str:
    text = "\n".join(f"{path}\0{digest}" for path, digest in sorted(hashes.items()))
    return hashlib.sha256(text.encode()).hexdigest()


def check(record: dict) -> tuple[list[str], list[str]]:
    """(problems, unfrozen additions)."""
    current = file_hashes()
    frozen = record["files"]
    problems = [
        f"changed since {record['revision']}: {path}"
        for path, digest in frozen.items() if current.get(path) not in (None, digest)
    ] + [f"missing since {record['revision']}: {path}"
         for path in frozen if path not in current]
    if combined(frozen) != record["spec_sha256"]:
        problems.append("spec_sha256 does not match the frozen file list")
    added = sorted(set(current) - set(frozen))
    return problems, added


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision")
    parser.add_argument("--note", default="")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()

    previous = json.loads(RECORD.read_text()) if RECORD.exists() else None
    if args.check:
        if previous is None:
            print("FAIL: no spec freeze recorded")
            return 1
        problems, added = check(previous)
        for line in problems:
            print(f"FAIL: {line}")
        for path in added:
            print(f"note: not yet frozen (take into the next revision): {path}")
        if not problems:
            print(f"PASS: spec matches frozen revision {previous['revision']} "
                  f"({previous['spec_sha256'][:16]}...)")
        return 1 if problems else 0

    if not args.revision:
        parser.error("--revision is required to freeze")
    if previous and args.revision in {h["revision"] for h in previous["history"]}:
        parser.error(f"revision {args.revision} already exists; revisions are immutable")
    hashes = file_hashes()
    head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"],
                          capture_output=True, text=True).stdout.strip()
    entry = {
        "revision": args.revision,
        "date": date.today().isoformat(),
        "git_parent_commit": head,
        "spec_sha256": combined(hashes),
        "file_count": len(hashes),
        "note": args.note,
    }
    record = {
        "record": "canonical spec revision and SHA-256 (Phase 4 guide section 2)",
        "generator": "scripts/spec_freeze.py",
        "scope": "every file under spec/ except this record",
        "hash_rule": "sha256 over sorted lines 'path\\0sha256(file)'",
        "revision": args.revision,
        "spec_sha256": entry["spec_sha256"],
        "files": hashes,
        "history": (previous["history"] if previous else []) + [entry],
    }
    RECORD.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    print(f"froze {args.revision}: {entry['spec_sha256']} ({len(hashes)} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
