"""Per-family capability evidence: ``spec/capability/<family>.json``.

Phase 4 Step 3 gives every inventory category its own evidence file, so batches can
record measured capability without touching a shared file. Entries are keyed exactly
like `CapabilityKey` (operation id, client pin, server pin, table format; ``null``
means "any"), and load into the existing `CapabilityEvidence`, whose most specific
match wins and whose default stays UNKNOWN.

Rules (assumption A-P4-1, DECISIONS.md, from PLAN.md D-P4-1):

* No entry means UNKNOWN. An explicit ``UNKNOWN`` entry is refused: it would add
  nothing, and absence is already the honest default.
* ``SUPPORTED`` needs ``basis: measured`` and a ``run`` reference. Stateful and Dynamic
  admission rely only on measured evidence; a citation cannot claim support.
* ``KNOWN_UNSUPPORTED`` needs a basis (``measured``, ``spec_text`` or
  ``explicit_guard_in_source``) and a reference. It never creates
  ``PASS_EXPECTED_REJECTION``; only ``spec/expected_rejections/`` does that.
* ``BLOCKED_ARTIFACT`` / ``BLOCKED_FIXTURE`` need a reason and a reference.
* Operation ids must be in the inventory and in the file's family. Pins must be in
  the lockfile (stable axes or the pinned-main release). Formats must be registered.

Nothing loads these files by default yet. Step 3 is a pure move, so the planner
still starts from an empty `CapabilityEvidence`; Step 4 batches wire their
measured entries into admission (A-P4-1).
"""

from __future__ import annotations

import json
from pathlib import Path

from .base import Capability, CapabilityDecision, CapabilityEvidence, CapabilityKey

CAPABILITY_DIR = "spec/capability"
_ALLOWED = {
    Capability.SUPPORTED.value: {"measured"},
    Capability.KNOWN_UNSUPPORTED.value: {"measured", "spec_text", "explicit_guard_in_source"},
    Capability.BLOCKED_ARTIFACT.value: {"measured", "spec_text", "explicit_guard_in_source"},
    Capability.BLOCKED_FIXTURE.value: {"measured", "spec_text", "explicit_guard_in_source"},
}


class CapabilityFileError(Exception):
    """A capability evidence file is malformed. Never treated as empty."""


def _known_pins(repo: Path) -> set[str]:
    lock = json.loads((repo / "resolved-lock.json").read_text())
    pins = {
        p["iceberg_version"]
        for axis in (lock.get("axes") or {}).values() for p in axis
    }
    v4 = lock.get("experimental_v4") or {}
    commit = v4.get("client_source_commit")
    if commit:
        pins.add(f"main-{commit[:12]}")
    return pins


def load(repo: Path) -> tuple[CapabilityEvidence, dict[str, int]]:
    """Every family file into one `CapabilityEvidence`; also entries per family."""
    operations = json.loads((repo / "spec/phase1/operations.json").read_text())
    category = {o["operation_id"]: o["category"] for o in operations}
    formats = set(json.loads((repo / "resolved-lock.json").read_text())
                  .get("table_format_versions") or [])
    pins = _known_pins(repo)
    evidence = CapabilityEvidence()
    seen: dict[CapabilityKey, str] = {}
    counts: dict[str, int] = {}
    directory = repo / CAPABILITY_DIR
    for path in sorted(directory.glob("*.json")) if directory.is_dir() else []:
        rel = str(path.relative_to(repo))
        data = json.loads(path.read_text())
        family = data.get("family")
        if not isinstance(family, str) or path.stem != family.lower():
            raise CapabilityFileError(f"{rel}: family must match the file name")
        if family not in set(category.values()):
            raise CapabilityFileError(f"{rel}: {family} is not an inventory category")
        entries = data.get("entries")
        if not isinstance(entries, list):
            raise CapabilityFileError(f"{rel}: entries must be a list")
        for index, entry in enumerate(entries):
            where = f"{rel} entry {index}"
            key = entry.get("key") or {}
            operation = key.get("operation_id")
            if category.get(operation) != family:
                raise CapabilityFileError(
                    f"{where}: {operation!r} is not a {family} inventory operation")
            for side in ("client", "server"):
                if key.get(side) is not None and key[side] not in pins:
                    raise CapabilityFileError(f"{where}: {side} {key[side]!r} not in lock")
            if key.get("table_format") is not None and key["table_format"] not in formats:
                raise CapabilityFileError(f"{where}: format {key['table_format']} unknown")
            capability = entry.get("capability")
            if capability not in _ALLOWED:
                raise CapabilityFileError(
                    f"{where}: capability {capability!r} not recordable "
                    f"(allowed {sorted(_ALLOWED)}; absence already means UNKNOWN)")
            basis = (entry.get("evidence") or {}).get("basis")
            if basis not in _ALLOWED[capability]:
                raise CapabilityFileError(
                    f"{where}: {capability} needs basis in {sorted(_ALLOWED[capability])}")
            reference = (entry.get("evidence") or {}).get(
                "run" if basis == "measured" else "reference")
            if not reference or not entry.get("reason"):
                raise CapabilityFileError(f"{where}: reason and a run/reference required")
            capability_key = CapabilityKey(
                operation, key.get("client"), key.get("server"), key.get("table_format"))
            if capability_key in seen:
                raise CapabilityFileError(f"{where}: duplicate key (also {seen[capability_key]})")
            seen[capability_key] = where
            evidence.set(capability_key, CapabilityDecision(
                Capability(capability), entry["reason"], evidence=f"{basis}: {reference}"))
            counts[family] = counts.get(family, 0) + 1
    return evidence, counts
