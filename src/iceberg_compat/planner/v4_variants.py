"""V4 operation variants (V4-R03, Phase 4 Step 8): operations that exist only at format 4.

``spec/phase1/operations.json`` is an imported, hash-checked copy of the research
package's adopted inventory and is never edited here. V4 draft features with no
operation in it (V4-F02's rejection path, the physical manifest layout, and the
features that cannot be built) are registered in ``v4/V4-operations.json``:

* they belong to an existing inventory category, so the family registries
  (``spec/capability``, ``spec/expected_rejections``) accept them;
* the Atomic suite registers them in **format-4 cells only** (`atomic_suite`), so no
  adopted-format count changes;
* their adapters live in `adapters.v4_variants`, which is not a discovered family, so
  the Stateful search pool (and with it the Dynamic pool) is unchanged.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

PATH = "v4/V4-operations.json"
#: The only format a variant has cells in.
FORMAT = 4


class VariantError(Exception):
    """The variant registry is malformed. Never treated as empty."""


def load(repo: Path) -> list[dict]:
    path = repo / PATH
    if not path.is_file():
        return []
    data = json.loads(path.read_text())
    out, seen = [], set()
    for entry in data.get("operations") or []:
        op = entry.get("operation_id")
        category = entry.get("category")
        if not op or not category or not op.startswith(category + "."):
            raise VariantError(f"{PATH}: {op!r} needs a category that prefixes its id")
        if op in seen:
            raise VariantError(f"{PATH}: duplicate {op}")
        seen.add(op)
        disposition = entry.get("disposition")
        if disposition is not None and not (disposition.get("status")
                                            and disposition.get("evidence")):
            raise VariantError(f"{PATH}: {op} disposition needs status and evidence")
        out.append(entry)
    return out


def ids(repo: Path) -> tuple[str, ...]:
    return tuple(sorted(e["operation_id"] for e in load(repo)))


def categories(repo: Path) -> dict[str, str]:
    return {e["operation_id"]: e["category"] for e in load(repo)}


def fixtures(repo: Path) -> dict[str, str | None]:
    return {e["operation_id"]: (e.get("preconditions") or {}).get("fixture_id")
            for e in load(repo)}


def cells(repo: Path) -> dict[str, int]:
    """The format cell each variant's atomic case starts in (default 4)."""
    return {e["operation_id"]: int(e.get("cell_format", FORMAT)) for e in load(repo)}


def dispositions(repo: Path) -> dict[str, dict]:
    return {e["operation_id"]: {"status": e["disposition"]["status"],
                                "evidence": e["disposition"]["evidence"],
                                "source": e["disposition"].get("source", PATH)}
            for e in load(repo) if e.get("disposition")}


def provenance(repo: Path) -> dict:
    path = repo / PATH
    if not path.is_file():
        return {"path": PATH, "present": False}
    return {"path": PATH, "present": True, "operations": len(load(repo)),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
