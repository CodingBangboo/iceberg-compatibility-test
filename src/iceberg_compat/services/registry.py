"""OCI registry digest resolution.

Talks to the Docker Registry v2 HTTP API directly rather than shelling out to
``docker``, so resolution is testable and does not require a running daemon.

Only immutable digests are returned. handover section 4A forbids floating tags, and
the Quickstart inspection for this run showed why: ``apache/iceberg-rest-fixture:latest``
was rebuilt the same day it was pulled.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request

AUTH_URL = "https://auth.docker.io/token"
REGISTRY = "https://registry-1.docker.io"
_TIMEOUT = 60

_MANIFEST_TYPES = ",".join(
    (
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    )
)


class ImageUnavailable(Exception):
    """Raised when an image/tag/platform cannot be resolved. Maps to BLOCKED_ARTIFACT."""

    def __init__(self, reference: str, detail: str) -> None:
        super().__init__(f"{reference}: {detail}")
        self.reference = reference
        self.detail = detail


def _normalise(repository: str) -> str:
    """Docker Hub official images live under the ``library/`` namespace."""
    return repository if "/" in repository else f"library/{repository}"


def _token(repository: str) -> str:
    url = (
        f"{AUTH_URL}?service=registry.docker.io"
        f"&scope=repository:{_normalise(repository)}:pull"
    )
    with urllib.request.urlopen(url, timeout=_TIMEOUT) as response:
        return json.load(response)["token"]


def resolve_digest(repository: str, tag: str, platform: str = "linux/amd64") -> dict[str, object]:
    """Resolve ``repository:tag`` to an immutable digest for ``platform``.

    Returns the platform-specific digest when the tag points at a multi-arch index,
    otherwise the manifest digest itself (recording that it is single-arch).
    """
    reference = f"{repository}:{tag}"
    try:
        token = _token(repository)
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        raise ImageUnavailable(reference, f"auth failed: {exc}") from exc

    request = urllib.request.Request(
        f"{REGISTRY}/v2/{_normalise(repository)}/manifests/{tag}",
        headers={"Authorization": f"Bearer {token}", "Accept": _MANIFEST_TYPES},
    )
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
            body = json.load(response)
            top_digest = response.headers.get("Docker-Content-Digest")
    except urllib.error.HTTPError as exc:
        detail = "tag not found" if exc.code == 404 else f"HTTP {exc.code}"
        raise ImageUnavailable(reference, detail) from exc
    except urllib.error.URLError as exc:
        raise ImageUnavailable(reference, f"unreachable: {exc.reason}") from exc

    manifests = body.get("manifests")
    if not manifests:
        return {
            "repository": repository,
            "tag": tag,
            "digest": top_digest,
            "platform": "single-arch (index not published)",
            "image_ref": f"{repository}@{top_digest}",
            "multi_arch": False,
        }

    want_os, _, want_arch = platform.partition("/")
    available = []
    for manifest in manifests:
        spec = manifest.get("platform") or {}
        if spec.get("architecture") == "unknown":
            continue  # attestation manifests, not runnable images
        available.append(f"{spec.get('os')}/{spec.get('architecture')}")
        if spec.get("os") == want_os and spec.get("architecture") == want_arch:
            return {
                "repository": repository,
                "tag": tag,
                "digest": manifest["digest"],
                "platform": platform,
                "image_ref": f"{repository}@{manifest['digest']}",
                "multi_arch": True,
                "available_platforms": sorted(set(available)),
            }

    raise ImageUnavailable(
        reference,
        f"platform {platform} not published; available: {sorted(set(available))}",
    )


def list_tags(repository: str) -> list[str]:
    try:
        token = _token(repository)
        request = urllib.request.Request(
            f"{REGISTRY}/v2/{_normalise(repository)}/tags/list",
            headers={"Authorization": f"Bearer {token}"},
        )
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
            return list(json.load(response).get("tags") or [])
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        raise ImageUnavailable(repository, f"tag listing failed: {exc}") from exc
