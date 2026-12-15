"""Run manifest: what ran, on what, pinned to what.

Platform disclosure is mandatory, not cosmetic (handover section 5: "Support x86_64
first with platform disclosure"). When the target platform differs from the host
architecture the manifest says so explicitly, so a reader never has to infer whether
emulation was in play.
"""

from __future__ import annotations

import platform
import subprocess
from datetime import datetime, timezone

_ARCH_ALIASES = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64", "amd64": "amd64"}


def _docker(*args: str) -> str | None:
    try:
        completed = subprocess.run(
            ["docker", *args], capture_output=True, text=True, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout.strip() if completed.returncode == 0 else None


def host_environment(target_platform: str) -> dict[str, object]:
    host_arch = _ARCH_ALIASES.get(platform.machine(), platform.machine())
    _, _, target_arch = target_platform.partition("/")
    return {
        "host_machine": platform.machine(),
        "host_arch_normalised": host_arch,
        "host_system": platform.system(),
        "host_release": platform.release(),
        "python": platform.python_version(),
        "target_platform": target_platform,
        "emulated": host_arch != target_arch,
        "emulation_note": (
            f"target {target_arch} differs from host {host_arch}: images run under "
            "emulation. Disclosed per handover section 5; results remain comparable to "
            "the declared primary platform but timing is not."
            if host_arch != target_arch
            else "target architecture matches the host; no emulation."
        ),
        "docker_version": _docker("version", "--format", "{{.Server.Version}}"),
        "docker_arch": _docker("info", "--format", "{{.Architecture}}"),
        "compose_version": _docker("compose", "version", "--short"),
    }


def build(run_id: str, lockfile: dict, command: str) -> dict[str, object]:
    target_platform = str(lockfile.get("platform", "linux/amd64"))
    return {
        "run_id": run_id,
        # The only timestamp in the run record. It is deliberately NOT part of any
        # canonical hash, so lockfile determinism is unaffected.
        "created_at": datetime.now(timezone.utc).isoformat(),
        "command": command,
        "environment": host_environment(target_platform),
        "release_floor": lockfile.get("release_floor"),
        "counts": lockfile.get("counts"),
        "scope_authority": {
            "deck": "docs/iceberg_compatibility_research_v0.6/deck/"
            "iceberg_compatibility_framework_plan_v0.6.pptx",
            "rule": "The deck governs scope; the package elaborates it.",
        },
        "claims": {
            "compatibility_results": "none",
            "executed_obligations": 0,
            "note": (
                "Pin resolution and attestation only. No obligation in the coverage "
                "ledger is satisfied by this run."
            ),
        },
    }
