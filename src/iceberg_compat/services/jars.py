"""Fetch and verify Iceberg client jars from the lockfile.

Jars are downloaded once into ``infra/jars/<release>/`` and verified against the
checksum Maven Central publishes. The Compose stack mounts that directory, so the
client version axis is attestable and the stack runs without Maven access at test
time -- a run cannot silently pick up a different jar than the one in the lockfile.
"""

from __future__ import annotations

import json
from pathlib import Path

from ..model.pins import Artifact, Status
from . import maven


def _artifacts_for(lockfile: dict, release: str) -> list[Artifact]:
    for pin in lockfile["axes"]["iceberg_client_release"]:
        if pin["iceberg_version"] != release:
            continue
        if pin["status"] != Status.RESOLVED.value:
            raise maven.ArtifactUnavailable(
                release, f"client pin is {pin['status']}, not RESOLVED"
            )
        return [
            Artifact(
                coordinate=a["coordinate"],
                url=a["url"],
                sha512=a.get("sha512"),
                sha256=a.get("sha256"),
                sha1=a.get("sha1"),
                bytes=a.get("bytes"),
                verified_with=a.get("verified_with"),
            )
            for a in pin["artifacts"]
        ]
    raise maven.ArtifactUnavailable(release, "release not present in lockfile")


def fetch(lockfile: dict, release: str, jars_dir: Path) -> dict[str, object]:
    """Download every jar for one client release, verifying each checksum."""
    target = jars_dir / release
    target.mkdir(parents=True, exist_ok=True)
    fetched = []
    for artifact in _artifacts_for(lockfile, release):
        filename = artifact.url.rsplit("/", 1)[-1]
        path = maven.download_verified(artifact, target / filename)
        algorithm, expected = artifact.strongest()  # type: ignore[misc]
        fetched.append(
            {
                "coordinate": artifact.coordinate,
                "file": filename,
                "bytes": path.stat().st_size,
                "verified_with": algorithm,
                "checksum": expected,
            }
        )

    manifest = {
        "iceberg_client_release": release,
        "jars": sorted(fetched, key=lambda j: j["file"]),
        "note": (
            "Checksums verified against Maven Central at fetch time. "
            "Re-verified by `iceberg-compat doctor` before use."
        ),
    }
    (target / "MANIFEST.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def verify(jars_dir: Path, release: str) -> list[str]:
    """Re-verify on-disk jars against their fetch manifest. Returns failures."""
    manifest_path = jars_dir / release / "MANIFEST.json"
    if not manifest_path.exists():
        return [f"{release}: MANIFEST.json missing; run fetch-jars"]
    manifest = json.loads(manifest_path.read_text())
    failures = []
    for entry in manifest["jars"]:
        path = jars_dir / release / entry["file"]
        if not path.exists():
            failures.append(f"{release}: {entry['file']} missing")
            continue
        actual = maven.file_digest(path, entry["verified_with"])
        if actual != entry["checksum"]:
            failures.append(
                f"{release}: {entry['file']} {entry['verified_with']} mismatch "
                f"(expected {entry['checksum']}, got {actual})"
            )
    # C01: the support jars are on every client's classpath, so a client release is
    # attested only together with them.
    return failures + verify_support(jars_dir)


def classpath(jars_dir: Path, release: str, container_dir: str = "/opt/iceberg-jars") -> str:
    """Comma-separated --jars argument for the given release, in container paths."""
    manifest = json.loads((jars_dir / release / "MANIFEST.json").read_text())
    return ",".join(
        f"{container_dir}/{release}/{entry['file']}" for entry in manifest["jars"]
    )


def expected_runtime(jars_dir: Path, release: str) -> dict:
    """What a client at ``release`` must report: its version, or for a build from a
    pinned commit (the frozen main), that commit (Step 7: the version string of a main
    build is a snapshot label, never the pin)."""
    manifest = json.loads((jars_dir / release / "MANIFEST.json").read_text())
    commit = manifest.get("source_commit")
    return {"commit": commit} if commit else {"version": release}


def runtime_matches(expected: dict, reported_version: str | None,
                    reported_commit: str | None) -> bool:
    if "commit" in expected:
        # A build may report its full or abbreviated commit; at least 7 hex digits.
        import re

        # Only the leading hex digits: a local build may append e.g. ".dirty".
        match = re.match(r"[0-9a-f]+", (reported_commit or "").strip().lower())
        got, want = (match.group(0) if match else ""), expected["commit"]
        return len(got) >= 7 and (want.startswith(got) or got.startswith(want))
    return reported_version == expected["version"]


# --------------------------------------------------------------------------- support jars
#: Phase 4.5 C01 (D23): jars every client invocation loads in addition to its Iceberg
#: release, pinned in ``infra/infrastructure-pins.json`` (``"client_classpath": true``)
#: and placed in ``infra/jars/_support/`` (mounted at /opt/iceberg-jars/_support).
SUPPORT_DIR = "_support"
PINS_FILE = Path(__file__).resolve().parents[3] / "infra" / "infrastructure-pins.json"


def client_support_jars(pins_file: Path = PINS_FILE) -> list[dict]:
    """The pinned client-classpath support jars, in a stable order."""
    pins = json.loads(Path(pins_file).read_text())
    return [dict(v, name=k) for k, v in sorted((pins.get("jars") or {}).items())
            if v.get("client_classpath")]


def support_classpath(container_dir: str = "/opt/iceberg-jars",
                      pins_file: Path = PINS_FILE) -> str:
    """``spark.driver.extraClassPath`` value (container paths, ``:``-separated)."""
    return ":".join(f"{container_dir}/{SUPPORT_DIR}/{j['file']}"
                    for j in client_support_jars(pins_file))


def fetch_support(jars_dir: Path, pins_file: Path = PINS_FILE) -> list[dict]:
    """Download every pinned support jar, verified against its pinned sha256."""
    target = jars_dir / SUPPORT_DIR
    target.mkdir(parents=True, exist_ok=True)
    out = []
    for j in client_support_jars(pins_file):
        artifact = Artifact(coordinate=j["coordinate"], url=j["url"], sha256=j["sha256"],
                            sha1=j.get("sha1"), bytes=j.get("bytes"))
        path = target / j["file"]
        if not (path.exists() and maven.file_digest(path, "sha256") == j["sha256"]):
            maven.download_verified(artifact, path)
        out.append({"coordinate": j["coordinate"], "file": j["file"],
                    "bytes": path.stat().st_size, "sha256": j["sha256"]})
    return out


def verify_support(jars_dir: Path, pins_file: Path = PINS_FILE) -> list[str]:
    """Re-verify the support jars on disk against their pins. Returns failures."""
    failures = []
    for j in client_support_jars(pins_file):
        path = jars_dir / SUPPORT_DIR / j["file"]
        if not path.exists():
            failures.append(f"{SUPPORT_DIR}: {j['file']} missing; run fetch-jars")
        elif maven.file_digest(path, "sha256") != j["sha256"]:
            failures.append(f"{SUPPORT_DIR}: {j['file']} sha256 mismatch")
    return failures
