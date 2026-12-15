"""Maven Central artifact resolution.

Resolves ``group:artifact:version`` to a URL plus the checksum the repository
itself publishes. We record which checksum algorithm was actually verified: Maven
Central publishes sha512/sha256/sha1 for Iceberg artifacts, but only sha1/md5 for
some others, so the strongest available algorithm is discovered, not assumed.
"""

from __future__ import annotations

import hashlib
import urllib.error
import urllib.request
from pathlib import Path

from ..model.pins import Artifact

MAVEN_CENTRAL = "https://repo1.maven.org/maven2"
#: Strongest first.
CHECKSUM_PREFERENCE = ("sha512", "sha256", "sha1")
_TIMEOUT = 60


class ArtifactUnavailable(Exception):
    """Raised when an artifact cannot be resolved. Maps to BLOCKED_ARTIFACT.

    Never interpreted as "unsupported": handover section 4A is explicit that an
    artifact build/resolution failure is blocked, not an incompatibility finding.
    """

    def __init__(self, coordinate: str, detail: str) -> None:
        super().__init__(f"{coordinate}: {detail}")
        self.coordinate = coordinate
        self.detail = detail


def coordinate_to_url(coordinate: str) -> str:
    try:
        group, artifact, version = coordinate.split(":")
    except ValueError as exc:
        raise ArtifactUnavailable(coordinate, f"malformed coordinate: {exc}") from exc
    group_path = group.replace(".", "/")
    return f"{MAVEN_CENTRAL}/{group_path}/{artifact}/{version}/{artifact}-{version}.jar"


def _get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "iceberg-compat/0.1"})
    with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
        return response.read()


def _head(url: str) -> dict[str, str]:
    request = urllib.request.Request(
        url, method="HEAD", headers={"User-Agent": "iceberg-compat/0.1"}
    )
    with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
        return {k.lower(): v for k, v in response.headers.items()}


def resolve(coordinate: str) -> Artifact:
    """Resolve a coordinate to an Artifact carrying the published checksum.

    Raises ArtifactUnavailable if the jar is absent or no checksum is published --
    an artifact we cannot verify is not a pin.
    """
    url = coordinate_to_url(coordinate)
    try:
        headers = _head(url)
    except urllib.error.HTTPError as exc:
        raise ArtifactUnavailable(coordinate, f"HTTP {exc.code} for {url}") from exc
    except urllib.error.URLError as exc:
        raise ArtifactUnavailable(coordinate, f"unreachable: {exc.reason}") from exc

    size = headers.get("content-length")
    checksums: dict[str, str] = {}
    for algorithm in CHECKSUM_PREFERENCE:
        try:
            raw = _get(f"{url}.{algorithm}").decode("ascii", "replace").strip().split()
        except urllib.error.HTTPError:
            continue
        except urllib.error.URLError as exc:
            raise ArtifactUnavailable(coordinate, f"unreachable: {exc.reason}") from exc
        if raw and all(c in "0123456789abcdefABCDEF" for c in raw[0]):
            checksums[algorithm] = raw[0].lower()

    if not checksums:
        raise ArtifactUnavailable(
            coordinate, f"no publisher checksum available at {url}.{{sha512,sha256,sha1}}"
        )

    verified_with = next(a for a in CHECKSUM_PREFERENCE if a in checksums)
    return Artifact(
        coordinate=coordinate,
        url=url,
        sha512=checksums.get("sha512"),
        sha256=checksums.get("sha256"),
        sha1=checksums.get("sha1"),
        bytes=int(size) if size and size.isdigit() else None,
        verified_with=verified_with,
    )


def file_digest(path: Path, algorithm: str) -> str:
    digest = hashlib.new(algorithm)
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_verified(artifact: Artifact, destination: Path) -> Path:
    """Download and verify against the publisher checksum.

    A hash mismatch raises -- it is never downgraded to a warning, because a
    silently wrong jar would invalidate every downstream compatibility verdict.
    """
    expected = artifact.strongest()
    if expected is None:
        raise ArtifactUnavailable(artifact.coordinate, "no checksum to verify against")
    algorithm, value = expected

    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and file_digest(destination, algorithm) == value:
        return destination

    temporary = destination.with_suffix(destination.suffix + ".part")
    try:
        with urllib.request.urlopen(
            urllib.request.Request(
                artifact.url, headers={"User-Agent": "iceberg-compat/0.1"}
            ),
            timeout=_TIMEOUT * 10,
        ) as response, temporary.open("wb") as handle:
            while chunk := response.read(1024 * 1024):
                handle.write(chunk)
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        temporary.unlink(missing_ok=True)
        raise ArtifactUnavailable(artifact.coordinate, f"download failed: {exc}") from exc

    actual = file_digest(temporary, algorithm)
    if actual != value:
        temporary.unlink(missing_ok=True)
        raise ArtifactUnavailable(
            artifact.coordinate,
            f"{algorithm} mismatch: expected {value}, got {actual}",
        )
    temporary.replace(destination)
    return destination
