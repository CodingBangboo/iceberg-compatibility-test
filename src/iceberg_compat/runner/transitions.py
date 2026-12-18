"""Binary transitions -- replacing a component while state persists.

Implements `replace_component` from the handover interface contract. A transition
returns old and new pins, database and bucket identity, readiness and
snapshot-preservation evidence.

Hard rules, taken straight from the contract and enforced here:

* the catalog database and warehouse volumes are **never** touched -- rolling back by
  restoring a database snapshot is disaster recovery, not downgrade compatibility;
* a server-only transition leaves the client **process** alone, so the retained-session
  lane is genuinely retained;
* the table format is never implicitly changed by a binary replacement;
* state is compared **before** any post-transition mutation, because a write would
  create new state that could mask a loss.
"""

from __future__ import annotations

import json
import re
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

from ..services import compose
from . import timing
from ..services.state import StackContext

ENV_FILE = compose.ENV_FILE
#: Inside the spark container.
PLAN_PATH = "/tmp/retained_plan.json"
OUT_PATH = "/tmp/retained_out.jsonl"
BARRIER_PATH = "/tmp/retained_barrier"
SCRIPT_PATH = "/opt/stack/retained_session.py"


@dataclass
class TransitionEvidence:
    component: str
    from_pin: str
    to_pin: str
    container_before: str | None = None
    container_after: str | None = None
    readiness: bool = False
    preserved_volumes: dict[str, str | None] = field(default_factory=dict)
    client_process_unchanged: bool | None = None
    #: RL-0090: the image Docker reports the new container runs, and the image the pin
    #: resolves to. Without these a failed recreate left the old server running while
    #: the transition was graded on durability alone.
    image_expected: str | None = None
    image_running: str | None = None
    errors: list[str] = field(default_factory=list)

    @property
    def replaced(self) -> bool:
        return bool(self.container_before and self.container_after
                    and self.container_before != self.container_after)

    @property
    def runtime_matches_pin(self) -> bool:
        return bool(self.image_expected) and self.image_running == self.image_expected

    @property
    def succeeded(self) -> bool:
        """The binary replacement provably happened: replaced, ready, pinned image."""
        return (not self.errors and self.readiness and self.replaced
                and self.runtime_matches_pin
                # RL-0114: a recreated volume is a stack failure, never a pass.
                and all(v == "preserved" for v in self.preserved_volumes.values()))

    def as_dict(self) -> dict:
        return {
            "component": self.component,
            "from_pin": self.from_pin,
            "to_pin": self.to_pin,
            "container_before": (self.container_before or "")[:12],
            "container_after": (self.container_after or "")[:12],
            "container_actually_replaced": self.replaced,
            "readiness": self.readiness,
            "image_expected": self.image_expected,
            "image_running": self.image_running,
            "effective_runtime_matches_pin": self.runtime_matches_pin,
            "preserved_volumes": self.preserved_volumes,
            "client_process_unchanged": self.client_process_unchanged,
            "errors": self.errors,
        }


def _read_env(project: str = "icebergcompat") -> dict[str, str]:
    values: dict[str, str] = {}
    for line in compose.env_file(project).read_text().splitlines():
        if line.strip() and not line.startswith("#") and "=" in line:
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    return values


def _set_env(key: str, value: str, project: str = "icebergcompat") -> None:
    """Rewrite exactly one line of the project's env file.

    Deliberately surgical: a server-only transition must not be able to alter the
    client pin or any supporting image as a side effect.
    """
    path = compose.env_file(project)
    text = path.read_text()
    if re.search(rf"^{re.escape(key)}=", text, re.MULTILINE):
        text = re.sub(rf"^{re.escape(key)}=.*$", f"{key}={value}", text, flags=re.MULTILINE)
    else:
        text = text.rstrip("\n") + f"\n{key}={value}\n"
    path.write_text(text)


def server_image_for(release: str, repo: Path) -> str:
    """Resolve a server release to the image reference the stack should run."""
    built = json.loads((repo / "infra" / "server" / "built-images.json").read_text())
    entry = (built.get("images") or {}).get(release) or {}
    if entry.get("status") == "RESOLVED":
        return str(entry["image"])
    lock = json.loads((repo / "resolved-lock.json").read_text())
    for pin in lock["axes"]["iceberg_catalog_server_release"]:
        if pin["iceberg_version"] == release and pin["status"] == "RESOLVED":
            return str(pin["image_ref"])
    raise compose.ComposeError(f"no resolved server image for release {release}")


@timing.timed("attestation")
def attest_server(ctx: StackContext, release: str, repo: Path) -> dict:
    """RL-0094: which server image the stack runs, asked of Docker, against the pin.

    Atomic and Stateful runs never replace the server; before Step 9 they assumed the
    stack ran the record's server release, although a Dynamic case (or a failed
    transition) can leave it on another one.
    """
    try:
        expected = server_image_for(release, repo)
    except compose.ComposeError as exc:
        expected, error = None, str(exc)
    else:
        error = None
    running = compose.running_image(ctx.rest_container)
    return {"release": release, "image_expected": expected, "image_running": running,
            "matches_pin": bool(expected) and running == expected, "error": error}


def replace_server(
    ctx: StackContext, to_release: str, repo: Path, *, from_release: str | None = None
) -> TransitionEvidence:
    """Replace only the catalog server, preserving all state and the client process."""
    env = _read_env(ctx.project)
    evidence = TransitionEvidence(
        component="iceberg_catalog_server_release",
        from_pin=env.get("ICEBERG_SERVER_IMAGE", from_release or "unknown"),
        to_pin=to_release,
    )
    evidence.container_before = compose.container_id(ctx.rest_container)
    spark_before = compose.container_id(ctx.spark_container)

    # Record volume identity before and after: a transition that silently recreated a
    # volume would be indistinguishable from a preserved one without this.
    volumes_before = {
        name: _volume_mountpoint(name)
        for name in (ctx.catalog_db_volume, ctx.warehouse_volume)
    }

    try:
        evidence.image_expected = server_image_for(to_release, repo)
        _set_env("ICEBERG_SERVER_IMAGE", evidence.image_expected, ctx.project)
        # Only the rest service is named, so compose leaves spark, postgres and the
        # object store running untouched.
        compose.recreate(ctx.project, "rest")
    except compose.ComposeError as exc:
        evidence.errors.append(str(exc))
        return evidence

    evidence.readiness = compose.wait_healthy(ctx.rest_container)
    evidence.container_after = compose.container_id(ctx.rest_container)
    evidence.image_running = compose.running_image(ctx.rest_container)
    evidence.to_pin = to_release

    volumes_after = {
        name: _volume_mountpoint(name)
        for name in (ctx.catalog_db_volume, ctx.warehouse_volume)
    }
    evidence.preserved_volumes = {
        name: ("preserved" if volumes_before[name] == volumes_after[name] else "CHANGED")
        for name in volumes_before
    }
    evidence.client_process_unchanged = (
        spark_before is not None and spark_before == compose.container_id(ctx.spark_container)
    )
    return evidence


def _volume_mountpoint(name: str) -> str | None:
    """Volume identity: mountpoint AND creation time. RL-0114 (auditor E-09): a
    volume deleted and recreated under the same name keeps its mountpoint, so the
    mountpoint alone could not tell a recreated volume from a preserved one."""
    result = subprocess.run(
        ["docker", "volume", "inspect", name, "--format",
         "{{.Mountpoint}}|{{.CreatedAt}}"],
        capture_output=True, text=True, timeout=30,
    )
    return result.stdout.strip() if result.returncode == 0 else None


# --------------------------------------------------------------------------------
# Retained session lane
# --------------------------------------------------------------------------------


def start_retained_session(ctx: StackContext, plan: dict, jars: str) -> subprocess.Popen:
    """Launch a Spark session that will block on a barrier mid-plan."""
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c", f"rm -f {BARRIER_PATH} {OUT_PATH}"],
        capture_output=True, timeout=60,
    )
    subprocess.run(
        [
            "docker", "exec", ctx.spark_container, "sh", "-c",
            f"cat > {PLAN_PATH} <<'PLANEOF'\n{json.dumps(plan)}\nPLANEOF",
        ],
        capture_output=True, text=True, timeout=60,
    )
    from ..adapters import spark as spark_adapter

    command = [
        "docker", "exec", ctx.spark_container,
        "/opt/spark/bin/spark-submit",
        "--master", "local[*]",
        "--jars", jars,
        *spark_adapter.catalog_conf(),
        SCRIPT_PATH, PLAN_PATH, OUT_PATH, BARRIER_PATH,
    ]
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def read_session_events(ctx: StackContext) -> list[dict]:
    result = subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c", f"cat {OUT_PATH} 2>/dev/null || true"],
        capture_output=True, text=True, timeout=60,
    )
    events = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def wait_for_event(ctx: StackContext, event: str, timeout: int = 600) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if any(e.get("event") == event for e in read_session_events(ctx)):
            return True
        time.sleep(2)
    return False


def release_barrier(ctx: StackContext) -> None:
    subprocess.run(
        ["docker", "exec", ctx.spark_container, "sh", "-c", f"touch {BARRIER_PATH}"],
        capture_output=True, timeout=60,
    )
