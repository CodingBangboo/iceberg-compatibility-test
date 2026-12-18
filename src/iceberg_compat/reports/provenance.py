"""Can this run be reconstructed from committed state alone?

This is the half of gate 10 / WG-14 that does not need a second machine, and it was
previously bundled with the half that does. "Clean-machine replay" was recorded as one
blocked item, which overstated what was actually unavailable. Two separable questions
hide inside it:

1. **Does the run depend on any artifact that exists only on this host and cannot be
   rebuilt from committed sources?** Answerable here, and this module answers it.
2. **Does the run behave the same on different hardware, OS and Docker version?** Not
   answerable here. This host is arm64 running everything under amd64 emulation.

Keeping them apart matters because (1) is the part that actually catches reproducibility
defects — and it did: the Dockerfiles that build our catalog server images were using
floating base-image tags, so a rebuild elsewhere could have produced a different JDK.
The no-floating-tags rule was being enforced on the lockfile only.

Every dependency is classified into exactly one reconstruction route. A dependency that
matches no route is ``UNRECONSTRUCTIBLE``, which fails the audit; nothing is allowed to
fall through to a default of "probably fine".
"""

from __future__ import annotations

import json
import re
from pathlib import Path

#: Reconstruction routes, most to least self-contained.
PULLABLE = "PULLABLE_BY_DIGEST"
REBUILDABLE = "REBUILDABLE_FROM_COMMITTED_SOURCE"
REDOWNLOADABLE = "REDOWNLOADABLE_WITH_CHECKSUM"
UNRECONSTRUCTIBLE = "UNRECONSTRUCTIBLE"

_FROM = re.compile(r"\s*FROM\s+(?:--\S+\s+)*(\S+)")


def _dockerfile_bases(path: Path) -> list[str]:
    refs = []
    for line in path.read_text().splitlines():
        match = _FROM.match(line)
        if not match:
            continue
        ref = match.group(1)
        if ref == "scratch" or ("/" not in ref and ":" not in ref):
            continue  # `scratch`, or a reference to an earlier named stage
        refs.append(ref)
    return refs


def audit(repo: Path) -> dict:
    """Classify every artifact the stack depends on."""
    items: list[dict] = []

    lockfile = json.loads((repo / "resolved-lock.json").read_text())

    # 1. Supporting images: digest-pinned in the lockfile, pullable anywhere.
    for name, entry in lockfile["supporting_infrastructure"]["images"].items():
        ref = entry.get("image_ref") or ""
        items.append({
            "artifact": f"image/{name}",
            "reference": ref,
            "route": PULLABLE if "@sha256:" in ref else UNRECONSTRUCTIBLE,
            "evidence": "digest pinned in resolved-lock.json",
        })

    # 2. Catalog server images: built HERE, published nowhere. These are the ones a
    #    clean machine genuinely does not have, so their reconstruction route is the
    #    crux of this audit.
    built = {}
    built_path = repo / "infra" / "server" / "built-images.json"
    if built_path.exists():
        built = json.loads(built_path.read_text()).get("images") or {}
    for release, entry in sorted(built.items()):
        if entry.get("status") != "RESOLVED":
            continue
        is_main = entry.get("lane") == "experimental-v4-main"
        dockerfile = repo / ("infra/mainbuild/Dockerfile" if is_main
                             else "infra/server/Dockerfile")
        source = entry.get("source_commit") or entry.get("source_tag")
        bases = _dockerfile_bases(dockerfile) if dockerfile.exists() else []
        floating = [b for b in bases if "@sha256:" not in b]
        route = REBUILDABLE
        why = (
            f"built from {dockerfile.relative_to(repo)} at upstream "
            f"{entry.get('source_tag') or 'main'} commit {source}"
        )
        if not dockerfile.exists():
            route, why = UNRECONSTRUCTIBLE, "build recipe is not in the repository"
        elif not source:
            route, why = UNRECONSTRUCTIBLE, "no upstream commit or tag recorded"
        elif floating:
            # A floating base means the rebuild is not pinned end to end, so the
            # route is not genuinely reproducible even though a build would succeed.
            route = UNRECONSTRUCTIBLE
            why = f"base images are not digest-pinned: {floating}"
        items.append({
            "artifact": f"server-image/{release}",
            "reference": entry.get("image"),
            "route": route,
            "evidence": why,
            "local_only": True,
            "base_images": bases,
        })

    # 3. Client jars: checksum-verified against the published Maven artifacts.
    for manifest_path in sorted((repo / "infra" / "jars").glob("*/MANIFEST.json")):
        manifest = json.loads(manifest_path.read_text())
        release = manifest_path.parent.name
        for jar in manifest.get("jars") or []:
            has_checksum = bool(jar.get("checksum")) and bool(jar.get("verified_with"))
            published = bool(jar.get("coordinate"))
            items.append({
                "artifact": f"jar/{release}/{jar.get('file')}",
                "reference": jar.get("coordinate") or jar.get("file"),
                "route": (
                    REDOWNLOADABLE if (has_checksum and published)
                    else REBUILDABLE if has_checksum
                    else UNRECONSTRUCTIBLE
                ),
                "evidence": (
                    f"{jar.get('verified_with')} recorded in {manifest_path.relative_to(repo)}"
                    + ("" if published else
                       "; built from the pinned main commit, published nowhere, so it "
                       "is rebuilt rather than re-downloaded")
                ),
            })

    support = repo / "infra" / "jars" / "_support" / "postgresql.jar"
    if support.exists():
        pins = json.loads((repo / "infra" / "infrastructure-pins.json").read_text())
        coordinate = (pins.get("jars") or {}).get("postgres_jdbc", {}).get("coordinate")
        items.append({
            "artifact": "jar/_support/postgresql.jar",
            "reference": coordinate,
            "route": REDOWNLOADABLE if coordinate else UNRECONSTRUCTIBLE,
            "evidence": "coordinate pinned in infra/infrastructure-pins.json",
        })

    # Phase 4.5 C01: client support jars, pinned by coordinate and sha256.
    from ..services import jars as _jars

    for j in _jars.client_support_jars(repo / "infra" / "infrastructure-pins.json"):
        present = (repo / "infra" / "jars" / _jars.SUPPORT_DIR / j["file"]).exists()
        items.append({
            "artifact": f"jar/{_jars.SUPPORT_DIR}/{j['file']}",
            "reference": f"{j['coordinate']} sha256:{j['sha256']}",
            "route": REDOWNLOADABLE,
            "evidence": "coordinate and sha256 pinned in infra/infrastructure-pins.json; "
                        "`iceberg-compat fetch-jars` re-downloads and verifies"
                        + ("" if present else " (not present on this host)"),
        })

    by_route: dict[str, int] = {}
    for item in items:
        by_route[item["route"]] = by_route.get(item["route"], 0) + 1
    unreconstructible = [i for i in items if i["route"] == UNRECONSTRUCTIBLE]

    return {
        "question": (
            "Does this run depend on any artifact that exists only on this host and "
            "cannot be rebuilt from committed sources?"
        ),
        "answer": "no" if not unreconstructible else "yes",
        "reconstructible": not unreconstructible,
        "counts": dict(sorted(by_route.items())),
        "unreconstructible": unreconstructible,
        "items": items,
        "scope_limit": (
            "This audit establishes that every dependency has a pinned reconstruction "
            "route. It does NOT establish host independence: the same OS, Docker "
            "version and CPU architecture are still assumed. This host is arm64 "
            "running linux/amd64 under emulation, so behavioural equivalence on "
            "different hardware remains unproven and needs a second machine."
        ),
        "does_not_claim": [
            "that a rebuild produces a bit-identical image (Docker builds are not "
            "bit-reproducible here, and we do not assert it)",
            "that the upstream sources remain available in future",
            "clean-machine replay in the full sense of gate 10",
        ],
    }
