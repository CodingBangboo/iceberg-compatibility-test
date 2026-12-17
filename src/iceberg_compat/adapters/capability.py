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

Wiring (Phase 4 Step 4, Batch A first deliverable). Every planner and executor
entry point loads these files through `load_with_provenance` (``planner.load_inputs``,
``plan.generate``, ``representative_plans``, ``iceberg-compat plan`` / ``execute`` /
``gate5``, ``extensions.run``, the extensibility check). A malformed file, a missing
directory or unparseable JSON raises `CapabilityFileError`; it is never read as
empty. Each coverage ledger and execution result records which evidence it used
(`provenance`: per-file sha256 and entry counts, plus the admission policy).

Precedence between an adapter's own ``declare_capability`` claim and a recorded
entry (`resolve`, D11; regression tests in ``tests/unit/test_capability_wiring.py``):

1. The inventory format floor (``minimum_format``) always wins. It is spec, not
   evidence, and yields KNOWN_UNSUPPORTED as before.
2. A recorded entry that is not SUPPORTED (KNOWN_UNSUPPORTED, BLOCKED_ARTIFACT,
   BLOCKED_FIXTURE) beats an adapter's SUPPORTED claim: a measured or cited
   limitation outranks a documentation claim.
3. A recorded SUPPORTED entry replaces an adapter's SUPPORTED claim (the decision
   then cites the measured run), but never overrides an adapter's binding-specific
   refusal (UNKNOWN for particular arguments): evidence keys are not per-binding.
4. With no recorded entry, the tier decides. ``observe``: the adapter's claim stands
   (Phase 3 behaviour). ``measured``: an adapter SUPPORTED claim, or any SUPPORTED
   whose basis is not ``measured``, becomes UNKNOWN, so the step blocks.
5. UNKNOWN is never turned into anything else, and in particular never into an
   expected rejection. KNOWN_UNSUPPORTED from evidence makes a safe-negative
   obligation whose executor claim is ``rejection``; that never yields
   ``PASS_EXPECTED_REJECTION`` (only ``spec/expected_rejections/`` does, D9/D10).

Admission policy (D11, refining A-P4-1). ``observe`` is the default during Step 4:
every mode is in the observe tier. ``measured`` puts atomic cases in the observe
tier (they are the capability probes) and stateful/dynamic cases in the measured
tier; it becomes the policy for suite generation from Step 5. The policy is a
recorded setting (``--capability-policy``), never inferred.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

from .base import DRAFT_FORMAT, Capability, CapabilityDecision, CapabilityEvidence, CapabilityKey

#: Tiers (A-P4-1).
OBSERVE = "observe"
MEASURED = "measured"
#: Atomic capability probe (D13, user 2026-12-16): like ``observe``, and in addition an
#: operation whose capability is UNKNOWN may run as the LAST operation of an atomic
#: case, graded with no prior claim. A correct success is PASS_SUPPORTED and becomes
#: recordable measured evidence; a rejection nobody registered stays
#: BLOCKED_CAPABILITY_UNKNOWN. UNKNOWN never becomes an expected rejection.
PROBE = "probe"
TIERS = (OBSERVE, MEASURED, PROBE)
#: Admission policies: tier per obligation mode. ``observe`` is the default (D11).
#: Atomic cases are capability probes under every policy (D-P4-1, D13).
POLICIES: dict[str, dict[str, str]] = {
    "observe": {"atomic": PROBE, "stateful": OBSERVE, "dynamic": OBSERVE},
    "measured": {"atomic": PROBE, "stateful": MEASURED, "dynamic": MEASURED},
}
DEFAULT_POLICY = "observe"
PRECEDENCE = (
    "1 inventory format floor wins; 2 recorded non-SUPPORTED entry beats an adapter "
    "SUPPORTED claim; 3 recorded SUPPORTED replaces an adapter SUPPORTED claim but "
    "never overrides an adapter's binding-specific refusal; 4 no entry: observe tier "
    "keeps the adapter claim, measured tier turns any non-measured SUPPORTED into "
    "UNKNOWN; 5 UNKNOWN never becomes an expected rejection (D11, "
    "adapters/capability.py)"
)


def tier_for(policy: str, mode: str) -> str:
    """The tier an obligation of ``mode`` is admitted under ``policy``."""
    if policy not in POLICIES:
        raise ValueError(f"unknown capability policy {policy!r} (known {sorted(POLICIES)})")
    if mode not in POLICIES[policy]:
        raise ValueError(f"unknown mode {mode!r}")
    return POLICIES[policy][mode]


def probe_admissible(decision: CapabilityDecision, tier: str, *, last_operation: bool,
                     adapter, state, evidence: CapabilityEvidence | None = None) -> bool:
    """May this step run as an atomic capability probe (D13)?

    Only an UNKNOWN capability, only in the probe tier, only as the last operation of
    its schedule (no later step is built on an unverified effect), and only on a table
    format inside the adapter's ``evidenced_formats``. Outside that range the adapter
    has no standing at all (`BaseAdapter.capability`), so there is nothing meaningful
    to probe; this keeps, for example, a synthetic format permanently blocked.
    BLOCKED_ARTIFACT, BLOCKED_FIXTURE and NO_ADAPTER are never probed: they are
    reasons the operation cannot run, not missing knowledge.
    """
    current = state.table.format_version
    evidenced = getattr(adapter, "evidenced_formats", None)
    in_range = evidenced is None or current is None or current in evidenced
    if in_range and current == DRAFT_FORMAT and not getattr(adapter, "format_independent", False):
        # P4-07: at the draft format, standing comes from the V4-R01 operation audit
        # for this exact release configuration. No audit loaded: no standing.
        standing = getattr(evidence, "v4_standing", None)
        in_range = standing is not None and standing.allows_probe(
            adapter.operation_id, state.client_pin, state.server_pin)
    return (tier == PROBE and last_operation and in_range
            and decision.capability is Capability.UNKNOWN)


def _below_floor(adapter, state) -> bool:
    current = state.table.format_version
    floor = getattr(adapter, "minimum_format", None)
    return floor is not None and current is not None and current < floor


def resolve(adapter, state, args: dict, evidence: CapabilityEvidence,
            tier: str = OBSERVE) -> CapabilityDecision:
    """The capability decision admission and execution use (precedence above)."""
    if tier not in TIERS:
        raise ValueError(f"unknown capability tier {tier!r}")
    # RL-0069: key evidence by the format the step acts at (a create: the format it
    # creates), exactly as the recorder keys it.
    keyed = getattr(adapter, "evidence_state", lambda s, a: s)(state, args)
    claim = adapter.capability(keyed, args, evidence)
    if _below_floor(adapter, keyed):
        return claim  # rule 1
    recorded = evidence.find(adapter.operation_id, keyed)
    if recorded is not None and recorded.capability is not Capability.SUPPORTED:
        return recorded  # rule 2
    if recorded is not None and claim.capability is Capability.SUPPORTED:
        decision = recorded  # rule 3
    else:
        decision = claim  # rule 3 (binding-specific refusal) / rule 4
    if (tier == MEASURED and recorded is None
            and decision.capability is Capability.UNKNOWN
            and probe_admissible(decision, PROBE, last_operation=True, adapter=adapter,
                                 state=keyed, evidence=evidence)):
        # D20: no claim and no record, but the operation is probe-able here: its atomic
        # probe is exactly what would supply the measured record. Pending, not a
        # genuine unknown. (Outside evidenced_formats it stays a genuine unknown.)
        from dataclasses import replace as _replace
        return _replace(decision, pending_measurement=True)
    if (tier == MEASURED and decision.capability is Capability.SUPPORTED
            and decision.basis != "measured"):
        return CapabilityDecision(  # rule 4, measured tier
            Capability.UNKNOWN,
            f"measured tier: no measured capability evidence for {adapter.operation_id} "
            f"at client={state.client_pin} server={state.server_pin} "
            f"format=V{state.table.format_version} (claim not admissible: "
            f"{decision.reason or 'unstated'})",
            evidence="D11 / A-P4-1: stateful and dynamic admission need a measured "
                     "spec/capability entry",
            pending_measurement=True,  # D20: pending atomic evidence, not a real unknown
        )
    return decision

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
    from ..planner import v4_variants as _variants  # V4-R03 variants are recordable too
    category.update(_variants.categories(repo))
    formats = set(json.loads((repo / "resolved-lock.json").read_text())
                  .get("table_format_versions") or [])
    pins = _known_pins(repo)
    from . import v4_standing as _v4  # P4-07: probe standing at the draft format
    evidence = CapabilityEvidence(v4_standing=_v4.load(repo))
    seen: dict[CapabilityKey, str] = {}
    counts: dict[str, int] = {}
    directory = repo / CAPABILITY_DIR
    if not directory.is_dir():
        raise CapabilityFileError(
            f"{CAPABILITY_DIR} is missing; refusing to plan as if no evidence existed")
    for path in sorted(directory.glob("*.json")):
        rel = str(path.relative_to(repo))
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError) as exc:
            raise CapabilityFileError(f"{rel}: unreadable JSON ({exc})") from exc
        if not isinstance(data, dict):
            raise CapabilityFileError(f"{rel}: top level must be an object")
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
            if not isinstance(entry, dict) or not isinstance(entry.get("key"), dict):
                raise CapabilityFileError(f"{where}: an entry must be an object with a key")
            key = entry["key"]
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
                Capability(capability), entry["reason"], evidence=f"{basis}: {reference}",
                basis=basis))
            counts[family] = counts.get(family, 0) + 1
    return evidence, counts


def provenance(repo: Path, counts: dict[str, int] | None = None) -> dict:
    """Content-addressed record of the evidence files, for a ledger or result.

    Deterministic (no git state, no time), so a plan stays reproducible from its
    inputs. ``run_provenance`` adds the git binding for execution results.
    """
    if counts is None:
        _, counts = load(repo)
    files: dict[str, dict] = {}
    digests: list[str] = []
    for path in sorted((repo / CAPABILITY_DIR).glob("*.json")):
        rel = str(path.relative_to(repo))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        family = json.loads(path.read_text())["family"]
        files[rel] = {"sha256": digest, "entries": counts.get(family, 0)}
        digests.append(f"{rel}:{digest}")
    from . import v4_standing as _v4
    v4 = _v4.provenance(repo)
    if v4.get("present"):
        # The V4-R01 operation audit decides V4 probe standing, so it is a planning
        # input like the evidence files (P4-07).
        digests.append(f"{v4['path']}:{v4['sha256']}")
    return {
        "path": CAPABILITY_DIR,
        "files": files,
        "entries_total": sum(counts.values()),
        "v4_operation_audit": v4,
        "combined_sha256": hashlib.sha256("\n".join(digests).encode()).hexdigest(),
    }


def load_with_provenance(repo: Path) -> tuple[CapabilityEvidence, dict]:
    """The evidence planning uses, and the provenance that records it."""
    evidence, counts = load(repo)
    return evidence, provenance(repo, counts)


def run_provenance(repo: Path, record: dict) -> dict:
    """``record`` plus whether the evidence files were committed at HEAD (execution)."""

    def git(*args: str) -> str | None:
        completed = subprocess.run(
            ["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30,
        )
        return completed.stdout.strip() if completed.returncode == 0 else None

    head = git("rev-parse", "HEAD")
    dirty = git("status", "--porcelain", "--untracked-files=all", "--", CAPABILITY_DIR)
    tracked = set((git("ls-files", "--", CAPABILITY_DIR) or "").splitlines())
    out = dict(record)
    out["git_head_at_run_start"] = head
    out["committed_at_head"] = bool(head) and dirty == "" and all(
        f in tracked for f in record.get("files", {}))
    return out
