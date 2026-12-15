"""Blocker ledger rendering.

Reporting may never reinterpret a blocked or unknown obligation as a pass
(handover section 2 dependency boundaries; correctness_verdicts.json#/support_rule).
Everything here is derived from the lockfile JSON -- no handcrafted values.
"""

from __future__ import annotations

from typing import Iterator

from ..model.pins import LEDGER_ONLY_STATUSES, Status

_BLOCKED_NAMES = {s.value for s in LEDGER_ONLY_STATUSES}


def iter_blockers(lockfile: dict) -> Iterator[dict[str, object]]:
    """Yield every blocked entry in the lockfile, from all sections."""
    for axis, pins in (lockfile.get("axes") or {}).items():
        for pin in pins:
            if pin.get("status") in _BLOCKED_NAMES:
                yield {
                    "subject": f"{axis} {pin.get('iceberg_version')}",
                    "status": pin.get("status"),
                    "reason": pin.get("blocker_reason"),
                    "evidence": pin.get("blocker_evidence") or {},
                    "gap_ids": pin.get("gap_ids") or [],
                }

    infrastructure = lockfile.get("supporting_infrastructure") or {}
    for section in ("images", "jars"):
        for name, entry in (infrastructure.get(section) or {}).items():
            if entry.get("status") in _BLOCKED_NAMES:
                yield {
                    "subject": f"supporting_infrastructure.{section}.{name}",
                    "status": entry.get("status"),
                    "reason": entry.get("blocker_reason"),
                    "evidence": {
                        k: v for k, v in entry.items() if k in {"repository", "tag", "coordinate"}
                    },
                    "gap_ids": ["G01"],
                }

    v4 = lockfile.get("experimental_v4") or {}
    if v4.get("status") in _BLOCKED_NAMES:
        yield {
            "subject": "experimental_v4 (format 4)",
            "status": v4.get("status"),
            "reason": v4.get("blocker_reason"),
            "evidence": {"build_recipe": v4.get("build_recipe")},
            "gap_ids": v4.get("gap_ids") or [],
        }


def assert_no_blocked_pass(lockfile: dict) -> None:
    """Guard: nothing blocked may ever be marked as passing.

    Deliberately defensive. handover section 7 gate 10 and the V4 contract both
    require that a blocked gate cannot be reported as a pass, so the invariant is
    enforced in code rather than left to reviewer discipline.
    """
    v4 = lockfile.get("experimental_v4") or {}
    if v4.get("status") in _BLOCKED_NAMES and v4.get("is_pass"):
        raise AssertionError("blocked V4 gate reported as pass")
    for pins in (lockfile.get("axes") or {}).values():
        for pin in pins:
            if pin.get("status") in _BLOCKED_NAMES and pin.get("is_executable"):
                raise AssertionError(
                    f"blocked pin {pin.get('iceberg_version')} reported as executable"
                )


def render_markdown(lockfile: dict, run_id: str) -> str:
    blockers = list(iter_blockers(lockfile))
    counts = lockfile.get("counts") or {}
    lines = [
        "# Blocker ledger",
        "",
        f"**Run:** `{run_id}` · **Platform:** `{lockfile.get('platform')}` · "
        f"**Release floor:** `{lockfile.get('release_floor')}`",
        "",
        "Blocked obligations are retained, never pruned from the census "
        "(`workload_transition_contract.json#/generation_rule`). "
        "**No entry here is a pass, a failure, or a compatibility finding.**",
        "",
        "## Resolution summary",
        "",
        "| Axis | Candidates | Resolved | Blocked |",
        "|---|---|---|---|",
        f"| Iceberg client release | {counts.get('client_candidates')} | "
        f"{counts.get('client_resolved')} | "
        f"{(counts.get('client_candidates') or 0) - (counts.get('client_resolved') or 0)} |",
        f"| Iceberg catalog server release | {counts.get('server_candidates')} | "
        f"{counts.get('server_resolved')} | "
        f"{(counts.get('server_candidates') or 0) - (counts.get('server_resolved') or 0)} |",
        "",
        f"Registered configuration obligations (C x S x format): "
        f"**{counts.get('configuration_obligations')}** — registered, not executable, not results.",
        "",
    ]

    if not blockers:
        lines += ["## Blockers", "", "None.", ""]
        return "\n".join(lines)

    lines += ["## Blockers", ""]
    for blocker in blockers:
        lines += [
            f"### {blocker['subject']} — `{blocker['status']}`",
            "",
            f"{blocker['reason']}",
            "",
        ]
        if blocker["gap_ids"]:
            lines += [f"Research gaps: {', '.join(blocker['gap_ids'])}", ""]
        evidence = blocker.get("evidence") or {}
        if evidence:
            lines += ["<details><summary>Evidence</summary>", ""]
            for key, value in sorted(evidence.items()):
                lines.append(f"- `{key}`: {value}")
            lines += ["", "</details>", ""]
    return "\n".join(lines)
