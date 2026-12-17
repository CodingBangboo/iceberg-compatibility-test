"""Pinned Java fixture helper: build fixtures Spark SQL cannot produce.

Gate 8's criterion contemplates this directly -- "prove actual position/equality
delete or DV representation using Spark and, **if necessary, a pinned Java fixture
helper**". Spark SQL will not write an equality delete: given ``DELETE FROM t WHERE
id = 4`` it plans a position delete or a copy-on-write rewrite. So the equality-delete
representation was unreachable from the client axis, and research gap G07 stayed open
not because Iceberg could not do it but because our only actor could not ask.

**Provenance.** The helper compiles and runs against the *same checksum-attested client
jars* as the client version axis, not a separate dependency tree. Iceberg does not
relocate its own ``org.apache.iceberg.*`` packages in the Spark runtime jar -- Spark has
to find ``SparkCatalog`` by name -- so the public API is reachable from it directly. A
fixture is therefore built by exactly the release under test, and `release` selects
which. A second dependency tree would have been a third, unattested version axis.

**The helper writes; it never grades.** It reports what the Iceberg API did and nothing
more. Every assertion is made by the Python oracles against object storage and the
catalog, independently. A helper that both produced and judged a fixture would be
checking its own work, which is the failure mode this project keeps finding.

Compilation is cached per release under ``/tmp`` in the client container, and the
compile step is itself evidence: a release whose API has moved will fail to compile,
which is a finding about that release rather than a crash to work around.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path

#: Where the helper source and its classes live inside the client container.
CONTAINER_DIR = "/tmp/fixture-helper"
#: Spark's own jars supply slf4j and the Hadoop/Parquet runtime. They come AFTER the
#: Iceberg jars so the pinned Iceberg classes always win; the stock Spark image ships
#: no Iceberg of its own, which the quickstart inspection verified.
SPARK_JARS = "/opt/spark/jars/*"


class HelperError(RuntimeError):
    """The helper could not be built or run. Never silently swallowed."""


@dataclass
class HelperResult:
    """One helper invocation. `status` is the helper's own word for what happened."""

    command: str
    ok: bool
    status: str
    payload: dict
    returncode: int
    stderr_tail: str = ""

    @property
    def is_unsupported(self) -> bool:
        """The helper declined rather than failed -- a capability statement."""
        return self.status in ("UNSUPPORTED_BY_HELPER", "ENFORCEMENT_ABSENT")

    def as_dict(self) -> dict:
        return {
            "command": self.command,
            "ok": self.ok,
            "status": self.status,
            "returncode": self.returncode,
            "payload": self.payload,
            "stderr_tail": self.stderr_tail,
        }


def classpath(jars_dir_in_container: str, release: str, *, with_classes: bool) -> str:
    """Iceberg jars for `release`, then Spark's runtime. Order matters."""
    parts = []
    if with_classes:
        parts.append(f"{CONTAINER_DIR}/{release}/classes")
    parts.append(f"{jars_dir_in_container}/{release}/*")
    parts.append(SPARK_JARS)
    return ":".join(parts)


def build(
    container: str, source: Path, release: str,
    *, jars_dir_in_container: str = "/opt/iceberg-jars", force: bool = False,
) -> dict:
    """Compile the helper against one release's jars. Returns build evidence.

    A compile failure is returned as evidence rather than raised: "this release's API
    does not accept the helper" is a legitimate measurement about that release.
    """
    import hashlib

    target = f"{CONTAINER_DIR}/{release}"
    marker = f"{target}/classes/FixtureHelper.class"
    # The cache is keyed on the source too: classes compiled from an older helper
    # (fewer commands) must never be reused for a newer one.
    source_sha = hashlib.sha256(Path(source).read_bytes()).hexdigest()
    if not force:
        probe = subprocess.run(
            ["docker", "exec", container, "sh", "-c",
             f"test -f {marker} && cat {target}/source.sha256"],
            capture_output=True, text=True, timeout=60,
        )
        if probe.stdout.strip() == source_sha:
            return {"release": release, "status": "CACHED", "compiled": True,
                    "source_sha256": source_sha}

    subprocess.run(
        ["docker", "exec", container, "sh", "-c",
         f"rm -rf {target} && mkdir -p {target}/classes"],
        capture_output=True, text=True, timeout=120,
    )
    copy = subprocess.run(
        ["docker", "cp", str(source), f"{container}:{target}/FixtureHelper.java"],
        capture_output=True, text=True, timeout=120,
    )
    if copy.returncode != 0:
        raise HelperError(f"could not copy helper source: {copy.stderr.strip()}")

    cp = classpath(jars_dir_in_container, release, with_classes=False)
    compiled = subprocess.run(
        ["docker", "exec", container, "sh", "-c",
         f"cd {target} && javac -nowarn -cp '{cp}' -d {target}/classes "
         f"FixtureHelper.java"],
        capture_output=True, text=True, timeout=600,
    )
    if compiled.returncode == 0:
        subprocess.run(
            ["docker", "exec", container, "sh", "-c",
             f"echo {source_sha} > {target}/source.sha256"],
            capture_output=True, text=True, timeout=60,
        )
    return {
        "release": release,
        "source_sha256": source_sha,
        "status": "COMPILED" if compiled.returncode == 0 else "COMPILE_FAILED",
        "compiled": compiled.returncode == 0,
        "compiler_output": (compiled.stderr or compiled.stdout or "").strip()[-1500:],
        "classpath": cp,
        "note": (
            "compiled against the checksum-attested client jars for this release; a "
            "compile failure is a finding about the release's API, not a crash"
        ),
    }


def run(
    container: str, release: str, command: str,
    *, jars_dir_in_container: str = "/opt/iceberg-jars", timeout: int = 600, **options,
) -> HelperResult:
    """Invoke one helper command and parse its single JSON object."""
    args = [command]
    for key, value in options.items():
        if value is None:
            continue
        args += [f"--{key.replace('_', '-')}", str(value)]

    cp = classpath(jars_dir_in_container, release, with_classes=True)
    completed = subprocess.run(
        ["docker", "exec", container, "sh", "-c",
         f"java -cp '{cp}' FixtureHelper " + " ".join(f"'{a}'" for a in args)],
        capture_output=True, text=True, timeout=timeout,
    )

    payload: dict = {}
    for line in completed.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
    status = str(payload.get("status") or ("NO_OUTPUT" if not payload else "UNKNOWN"))
    return HelperResult(
        command=command,
        ok=completed.returncode == 0 and status == "OK",
        status=status,
        payload=payload,
        returncode=completed.returncode,
        stderr_tail=(completed.stderr or "").strip()[-1200:],
    )
