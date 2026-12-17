"""Compose project lifecycle.

Scoped to one project name so a case can never disturb another stack. There is no
prune, no global cleanup and no operation that touches a volume outside this
project's own namespace -- handover section 2: "No global Docker prune."
"""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent.parent.parent
COMPOSE_FILE = REPO / "infra" / "compose" / "docker-compose.yml"
ENV_FILE = REPO / "infra" / "compose" / ".env"


class ComposeError(Exception):
    pass


def _compose(project: str, *args: str, timeout: int = 600) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            "docker", "compose",
            "-f", str(COMPOSE_FILE),
            "--env-file", str(ENV_FILE),
            "-p", project,
            *args,
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def up(project: str, *services: str, timeout: int = 600) -> None:
    result = _compose(project, "up", "-d", *services, timeout=timeout)
    if result.returncode != 0:
        raise ComposeError(f"up failed: {result.stderr.strip()[:400]}")


def recreate(project: str, service: str, timeout: int = 600) -> None:
    """Replace one service's container, leaving volumes and other services alone.

    This is the same-pin restart control: the container is destroyed and rebuilt
    from the identical image, so anything that survives did so through the volume,
    not through the container.
    """
    result = _compose(project, "up", "-d", "--force-recreate", service, timeout=timeout)
    if result.returncode != 0:
        raise ComposeError(f"recreate {service} failed: {result.stderr.strip()[:400]}")


def down(project: str, *, volumes: bool = False, timeout: int = 300) -> None:
    args = ["down", "--remove-orphans"]
    if volumes:
        args.append("-v")
    _compose(project, *args, timeout=timeout)


def container_id(container: str) -> str | None:
    result = subprocess.run(
        ["docker", "inspect", container, "--format", "{{.Id}}"],
        capture_output=True, text=True, timeout=30,
    )
    return result.stdout.strip() if result.returncode == 0 else None


def wait_healthy(container: str, attempts: int = 60, delay: float = 2.0) -> bool:
    for _ in range(attempts):
        result = subprocess.run(
            ["docker", "inspect", container, "--format", "{{.State.Health.Status}}"],
            capture_output=True, text=True, timeout=30,
        )
        if result.stdout.strip() == "healthy":
            return True
        time.sleep(delay)
    return False


def remove_volume(name: str, *, project: str) -> None:
    """Remove a volume belonging to this project only.

    The project-prefix guard is deliberate: this machine hosts unrelated Compose
    projects, and a mistyped volume name would destroy someone else's state.
    """
    if not name.startswith(f"{project}_"):
        raise ComposeError(
            f"refusing to remove volume {name!r}: not owned by project {project!r}"
        )
    subprocess.run(["docker", "volume", "rm", "-f", name], capture_output=True, timeout=60)


def volume_exists(name: str) -> bool:
    result = subprocess.run(
        ["docker", "volume", "inspect", name], capture_output=True, timeout=30
    )
    return result.returncode == 0


def logs(container: str, tail: int | str = 200) -> str:
    """``docker logs --tail <tail>``; ``tail="all"`` returns the whole log."""
    result = subprocess.run(
        ["docker", "logs", "--tail", str(tail), container],
        capture_output=True, text=True, timeout=60,
    )
    return result.stdout + result.stderr
