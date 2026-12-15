#!/usr/bin/env python3
"""Import the research specification into spec/ with verified provenance.

Copies the 23 active JSON/CSV files listed in
``handover/MACHINE_READABLE_INDEX.json``, verifying each against the SHA-256 that
index already records. The index is the authority; this is a check, not a new
source of truth, and it keeps a single inventory owner (handover section 6).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DEFAULT_PACKAGE = REPO / "docs" / "iceberg_compatibility_research_v0.6"
DEFAULT_SPEC = REPO / "spec"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, default=DEFAULT_PACKAGE)
    parser.add_argument("--spec", type=Path, default=DEFAULT_SPEC)
    parser.add_argument(
        "--check",
        action="store_true",
        help="verify spec/ against PROVENANCE.json without copying",
    )
    args = parser.parse_args()

    index_path = args.package / "handover" / "MACHINE_READABLE_INDEX.json"
    if not index_path.exists():
        print(f"FAIL: index not found: {index_path}", file=sys.stderr)
        return 2
    index = json.loads(index_path.read_text())

    if args.check:
        return check(args.spec)

    entries = []
    failures = []
    for record in index["files"]:
        source = args.package / record["source"]
        if not source.exists():
            failures.append(f"missing source file: {record['source']}")
            continue
        actual = sha256(source)
        if actual != record["sha256"]:
            failures.append(
                f"{record['source']}: sha256 {actual} != index {record['sha256']}"
            )
            continue
        destination = args.spec / record["source"]
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        entries.append(
            {
                "path": record["source"],
                "sha256": record["sha256"],
                "bytes": record["bytes"],
                "source": str(source.relative_to(REPO)),
            }
        )

    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1

    if len(entries) != index["file_count"]:
        print(
            f"FAIL: imported {len(entries)} files, index declares {index['file_count']}",
            file=sys.stderr,
        )
        return 1

    provenance = {
        "description": (
            "Imported copies of the active research specification. Verified against "
            "handover/MACHINE_READABLE_INDEX.json by SHA-256. Do not edit these files; "
            "edit the research package and re-import."
        ),
        "package_revision": index["revision"],
        "deck_sha256": index["authority"]["deck_sha256"],
        "authority": index["authority"]["source"],
        "index": str(index_path.relative_to(REPO)),
        "file_count": len(entries),
        "files": sorted(entries, key=lambda e: e["path"]),
    }
    (args.spec / "PROVENANCE.json").write_text(
        json.dumps(provenance, indent=2, sort_keys=True) + "\n"
    )
    print(f"PASS: imported {len(entries)} spec files, all SHA-256 verified against the index.")
    return 0


def check(spec_dir: Path) -> int:
    provenance_path = spec_dir / "PROVENANCE.json"
    if not provenance_path.exists():
        print(f"FAIL: {provenance_path} not found; run import first", file=sys.stderr)
        return 2
    provenance = json.loads(provenance_path.read_text())

    failures = []
    for record in provenance["files"]:
        path = spec_dir / record["path"]
        if not path.exists():
            failures.append(f"missing: {record['path']}")
            continue
        actual = sha256(path)
        if actual != record["sha256"]:
            failures.append(
                f"{record['path']}: drifted (sha256 {actual} != {record['sha256']})"
            )

    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1
    print(f"PASS: {len(provenance['files'])} spec files match PROVENANCE.json.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
