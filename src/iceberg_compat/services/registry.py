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

#: Registries we can resolve digests from. Docker Hub is the default so every
#: existing pin keeps working unqualified; a repository may also carry an explicit
#: host (``quay.io/lakekeeper/catalog``), which is how the control catalog is pinned.
#: Only the ``library/`` shorthand is Docker Hub specific, so it is a per-host flag
#: rather than an unconditional rewrite.
_HOSTS: dict[str, dict[str, object]] = {
    "docker.io": {
        "api": REGISTRY,
        "auth": AUTH_URL + "?service=registry.docker.io&scope=repository:{repo}:pull",
        "library_namespace": True,
    },
    "quay.io": {
        "api": "https://quay.io",
        "auth": "https://quay.io/v2/auth?service=quay.io&scope=repository:{repo}:pull",
        "library_namespace": False,
    },
}


def split_host(repository: str) -> tuple[str, str]:
    """Split ``quay.io/lakekeeper/catalog`` into its host and path.

    A first segment is a registry host only if it looks like one -- it contains a dot
    or a port. ``apache/spark`` must stay a Docker Hub path, not become host
    ``apache``.
    """
    head, _, rest = repository.partition("/")
    if rest and ("." in head or ":" in head):
        return head, rest
    return "docker.io", repository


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


def _normalise(repository: str, host: str = "docker.io") -> str:
    """Docker Hub official images live under the ``library/`` namespace."""
    if not _HOSTS.get(host, {}).get("library_namespace"):
        return repository
    return repository if "/" in repository else f"library/{repository}"


def _token(repository: str, host: str = "docker.io") -> str:
    spec = _HOSTS[host]
    url = str(spec["auth"]).format(repo=_normalise(repository, host))
    with urllib.request.urlopen(url, timeout=_TIMEOUT) as response:
        # Quay returns the field as "token"; some registries also mirror it as
        # "access_token". Prefer the standard name and fall back rather than KeyError.
        body = json.load(response)
        return body.get("token") or body["access_token"]


def resolve_digest(repository: str, tag: str, platform: str = "linux/amd64") -> dict[str, object]:
    """Resolve ``repository:tag`` to an immutable digest for ``platform``.

    Returns the platform-specific digest when the tag points at a multi-arch index,
    otherwise the manifest digest itself (recording that it is single-arch).
    """
    reference = f"{repository}:{tag}"
    host, path = split_host(repository)
    if host not in _HOSTS:
        raise ImageUnavailable(reference, f"unsupported registry host {host!r}")
    try:
        token = _token(path, host)
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        raise ImageUnavailable(reference, f"auth failed: {exc}") from exc

    request = urllib.request.Request(
        f"{_HOSTS[host]['api']}/v2/{_normalise(path, host)}/manifests/{tag}",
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
    # Build the FULL platform list before searching. Collecting it inside the search
    # loop truncated it at the first match, so a successful resolve reported only the
    # platforms seen up to the hit -- `eclipse-temurin:17-jdk` came back as
    # "linux/amd64" alone when it also publishes arm64. Misleading rather than
    # dangerous, but this field is read as evidence about emulation.
    runnable = [
        m for m in manifests
        if (m.get("platform") or {}).get("architecture") != "unknown"  # attestations
    ]
    available = [
        f"{(m.get('platform') or {}).get('os')}/{(m.get('platform') or {}).get('architecture')}"
        for m in runnable
    ]
    for manifest in runnable:
        spec = manifest.get("platform") or {}
        if spec.get("os") == want_os and spec.get("architecture") == want_arch:
            return {
                "repository": repository,
                "tag": tag,
                "digest": manifest["digest"],
                "platform": platform,
                "image_ref": f"{repository}@{manifest['digest']}",
                "multi_arch": True,
                "available_platforms": sorted(set(available)),
                # The INDEX digest, which is what a Dockerfile `FROM` must pin. A
                # platform-specific digest would nail the base image to one
                # architecture and break any build whose BUILDPLATFORM differs --
                # our builder stages deliberately run native while the runtime stage
                # is linux/amd64.
                "index_digest": top_digest,
                "index_ref": f"{repository}@{top_digest}" if top_digest else None,
            }

    raise ImageUnavailable(
        reference,
        f"platform {platform} not published; available: {sorted(set(available))}",
    )


def list_tags(repository: str) -> list[str]:
    host, path = split_host(repository)
    if host not in _HOSTS:
        # ImageUnavailable, not KeyError: an unsupported registry maps to
        # BLOCKED_ARTIFACT like any other unresolvable pin, never to a crash.
        raise ImageUnavailable(repository, f"unsupported registry host {host!r}")
    try:
        token = _token(path, host)
        request = urllib.request.Request(
            f"{_HOSTS[host]['api']}/v2/{_normalise(path, host)}/tags/list",
            headers={"Authorization": f"Bearer {token}"},
        )
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
            return list(json.load(response).get("tags") or [])
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        raise ImageUnavailable(repository, f"tag listing failed: {exc}") from exc
