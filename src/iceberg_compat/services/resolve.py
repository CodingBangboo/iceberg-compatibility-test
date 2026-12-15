"""Release and artifact resolution -> resolved-lock.json.

Reads the candidate census from ``spec/phase1/version_manifest.json`` (never a
hard-coded release list: ``scope.json`` requires the registry to drive this) and
resolves every candidate to an exact artifact or an explicit blocker.

Registration is separate from gating. Every candidate in the census gets a pin
record; unavailable ones are retained as ``BLOCKED_ARTIFACT`` with evidence rather
than dropped, per ``workload_transition_contract.json#/generation_rule`` --
"Do not prune raw grid" -- and research gap G03.
"""

from __future__ import annotations

import json
from pathlib import Path

from ..model.pins import Artifact, ReleasePin, Role, Status
from . import maven, registry

#: Published per-release catalog server image. See ADR-0002 for why we must build
#: most of these ourselves.
SERVER_IMAGE_REPO = "apache/iceberg-rest-fixture"
#: Images we build from a release tag land here (local, not pushed).
LOCAL_SERVER_IMAGE_REPO = "iceberg-compat/iceberg-rest-fixture"


def _load(path: Path) -> dict:
    return json.loads(path.read_text())


def resolve_clients(manifest: dict, platform: str) -> list[ReleasePin]:
    """Resolve the Iceberg client release axis from Maven Central."""
    engine = manifest.get("client_engine") or {}
    pins: list[ReleasePin] = []

    for candidate in manifest.get("client_candidates", []):
        version = candidate["iceberg_release"]
        coordinates = [
            candidate[key]
            for key in ("runtime_coordinate", "aws_bundle_coordinate")
            if candidate.get(key)
        ]
        artifacts: list[Artifact] = []
        failure: str | None = None
        for coordinate in coordinates:
            try:
                artifacts.append(maven.resolve(coordinate))
            except maven.ArtifactUnavailable as exc:
                failure = exc.detail
                break

        if failure is not None:
            pins.append(
                ReleasePin(
                    role=Role.CLIENT,
                    iceberg_version=version,
                    status=Status.BLOCKED_ARTIFACT,
                    blocker_reason=f"Maven Central resolution failed: {failure}",
                    blocker_evidence={"coordinates": coordinates},
                    gap_ids=("G01",),
                )
            )
            continue

        pins.append(
            ReleasePin(
                role=Role.CLIENT,
                iceberg_version=version,
                status=Status.RESOLVED,
                artifacts=tuple(artifacts),
                engine_version=f"spark-{engine.get('minor', '?')}",
                scala_abi=engine.get("scala_binary"),
                # 1.11.0 removed Java 11 support (feature_evolution.csv CAP-JAVA), so
                # Java 17 is held constant across all four client releases.
                java_version="17",
                platform=platform,
            )
        )
    return pins


def load_built_images(built_images: Path | None) -> dict[str, dict]:
    """Locally built server images, keyed by release. Empty when none exist."""
    if built_images is None or not built_images.exists():
        return {}
    return json.loads(built_images.read_text()).get("images") or {}


def resolve_servers(
    manifest: dict, platform: str, built_images: Path | None = None
) -> list[ReleasePin]:
    """Resolve the catalog server release axis.

    A locally built image from the matching release tag takes precedence over the
    published one: the published fixture bundles only sqlite-jdbc, so only our own
    build can reach a durable Postgres backend (ADR-0002).

    A release with neither is BLOCKED_ARTIFACT carrying the verified build recipe.
    handover section 4A: "Do not silently substitute current REST fixture for
    historical release."
    """
    try:
        published = set(registry.list_tags(SERVER_IMAGE_REPO))
        listing_error = None
    except registry.ImageUnavailable as exc:
        published, listing_error = set(), exc.detail

    built = load_built_images(built_images)
    pins: list[ReleasePin] = []
    for candidate in manifest.get("catalog_candidates", []):
        version = candidate["iceberg_release"]
        source_tag = f"apache-iceberg-{version}"

        local = built.get(version)
        if local and local.get("status") == Status.RESOLVED.value:
            pins.append(
                ReleasePin(
                    role=Role.SERVER,
                    iceberg_version=version,
                    status=Status.RESOLVED,
                    image_ref=local["image"],
                    image_digest=local.get("image_id"),
                    source_tag=local.get("source_tag", source_tag),
                    source_commit=local.get("source_commit"),
                    java_version="17",
                    platform=platform,
                    dependency_lock={
                        "image_source": "built from release tag by infra/server/Dockerfile",
                        "postgres_jdbc": "baked in; see infra/infrastructure-pins.json",
                        "published_upstream_image": (
                            "available" if version in published else "none"
                        ),
                    },
                )
            )
            continue

        if version in published:
            try:
                resolved = registry.resolve_digest(SERVER_IMAGE_REPO, version, platform)
            except registry.ImageUnavailable as exc:
                pins.append(
                    ReleasePin(
                        role=Role.SERVER,
                        iceberg_version=version,
                        status=Status.BLOCKED_ARTIFACT,
                        blocker_reason=f"published tag did not resolve: {exc.detail}",
                        blocker_evidence={"repository": SERVER_IMAGE_REPO, "tag": version},
                        gap_ids=("G03",),
                    )
                )
                continue
            pins.append(
                ReleasePin(
                    role=Role.SERVER,
                    iceberg_version=version,
                    status=Status.RESOLVED,
                    image_ref=str(resolved["image_ref"]),
                    image_digest=str(resolved["digest"]),
                    source_tag=source_tag,
                    java_version="17",
                    platform=platform,
                    dependency_lock={"image_source": "published upstream image"},
                )
            )
            continue

        pins.append(
            ReleasePin(
                role=Role.SERVER,
                iceberg_version=version,
                status=Status.BLOCKED_ARTIFACT,
                blocker_reason=(
                    f"No catalog server image published for {version}. "
                    f"{SERVER_IMAGE_REPO} publishes no such tag"
                    + (f" (tag listing error: {listing_error})" if listing_error else "")
                    + ". Build from the release tag before this pin is executable."
                ),
                blocker_evidence={
                    "repository": SERVER_IMAGE_REPO,
                    "published_tags": sorted(published),
                    "source_tag": source_tag,
                    "build_recipe": "scripts/build_server_images.sh",
                    "dockerfile": "infra/server/Dockerfile",
                    "upstream_reference": (
                        "apache/iceberg docker/iceberg-rest-fixture/Dockerfile"
                    ),
                    "sanctioned_by": (
                        "handover section 4A: 'For unsupported fixture releases, attempt a "
                        "tagged-source build from the actual release if feasible; record "
                        "build commit, dependency tree, entrypoint and reproducible recipe.'"
                    ),
                },
                gap_ids=("G03",),
            )
        )
    return pins


def resolve_infrastructure(pins_config: dict, platform: str) -> dict[str, object]:
    """Resolve supporting infrastructure to digests. Not a version axis."""
    images: dict[str, object] = {}
    for name, spec in (pins_config.get("images") or {}).items():
        try:
            resolved = registry.resolve_digest(spec["repository"], spec["tag"], platform)
            images[name] = {
                "repository": spec["repository"],
                "tag": spec["tag"],
                "image_ref": resolved["image_ref"],
                "digest": resolved["digest"],
                "platform": resolved["platform"],
                "role": spec.get("role"),
                "status": Status.RESOLVED.value,
            }
        except registry.ImageUnavailable as exc:
            images[name] = {
                "repository": spec["repository"],
                "tag": spec["tag"],
                "role": spec.get("role"),
                "status": Status.BLOCKED_ARTIFACT.value,
                "blocker_reason": exc.detail,
            }

    jars: dict[str, object] = {}
    for name, spec in (pins_config.get("jars") or {}).items():
        try:
            artifact = maven.resolve(spec["coordinate"])
            jars[name] = {
                "coordinate": artifact.coordinate,
                "url": artifact.url,
                "sha512": artifact.sha512,
                "sha256": artifact.sha256,
                "sha1": artifact.sha1,
                "verified_with": artifact.verified_with,
                "bytes": artifact.bytes,
                "role": spec.get("role"),
                "status": Status.RESOLVED.value,
            }
        except maven.ArtifactUnavailable as exc:
            jars[name] = {
                "coordinate": spec["coordinate"],
                "role": spec.get("role"),
                "status": Status.BLOCKED_ARTIFACT.value,
                "blocker_reason": exc.detail,
            }
    return {"images": images, "jars": jars, "platform": platform}


def resolve_v4(manifest: dict, commit: str | None, spec_commit: str | None) -> dict[str, object]:
    """Record the V4 experimental lane.

    MEASURED 2026-12-15, correcting an earlier assumption: every in-scope stable
    release already declares ``SUPPORTED_TABLE_FORMAT_VERSION = 4`` in
    ``core/.../TableMetadata.java``, and both the oldest (1.10.1) and newest (1.12.0)
    stable releases were observed creating a real ``format-version=4`` table and
    reading it back. The metadata JSON was parsed directly from object storage,
    independently of Spark, and showed ``"format-version": 4``.

    So V4 is NOT blocked for want of artifacts. What remains blocked is narrower: the
    draft features that only exist on ``main``, and the feature-by-feature audit
    (V4-R01) plus pinned-main build (V4-R02) those require. The distinction matters --
    reporting the whole lane as BLOCKED would understate what is already executable,
    and under-claiming is as inaccurate as over-claiming.
    """
    v4 = manifest.get("v4_development_artifacts") or {}
    return {
        "format_id": 4,
        "lane": "experimental",
        "status": Status.BLOCKED_ARTIFACT.value,
        "gate": "PARTIALLY_EXECUTABLE_ON_STABLE_MAIN_FEATURES_BLOCKED",
        "is_pass": False,
        "stable_release_support": {
            "supported_table_format_version": 4,
            "evidence": (
                "core/src/main/java/org/apache/iceberg/TableMetadata.java at tags "
                "apache-iceberg-1.10.1/1.10.2/1.11.0/1.12.0"
            ),
            "observed": (
                "clients 1.10.1 and 1.12.0 both created and read a format-version=4 "
                "table; metadata JSON parsed from object storage confirmed "
                "format-version 4 and active row lineage (next-row-id present)"
            ),
            "consequence": (
                "the 16 stable pair x V4 configuration obligations are executable now, "
                "not blocked; they remain unexecuted until the planner binds them"
            ),
        },
        "main_only_draft_features": {
            "status": Status.BLOCKED_ARTIFACT.value,
            "leads_from_code": [
                "MIN_FORMAT_VERSION_PARQUET_MANIFESTS = 4",
                "MIN_FORMAT_VERSION_OPTIONAL_LOCATION = 4",
                "MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS = 4",
            ],
            "note": (
                "Code-level leads found on main; these are more specific than the "
                "generic candidate areas in phase1/format_registry.json. Whether each "
                "is implemented, partial or absent in a given stable release is exactly "
                "the V4-R01 audit and is UNKNOWN here."
            ),
        },
        "blocker_reason": (
            "Pinned-main artifacts are not built in this slice, so main-only V4 draft "
            "features are untested and the V4-R01 feature audit is not done. No V4 "
            "obligation has been executed or verified against an independent oracle; "
            "the two observations above are feasibility probes, not results."
        ),
        "client_source_commit": commit,
        "server_source_commit": commit,
        "specification_commit": spec_commit,
        "requirements": v4.get("requirements", "phase2/v4_experimental_requirements.json"),
        "pin_policy": v4.get("pin_policy"),
        "build_recipe": {
            "repository": "https://github.com/apache/iceberg",
            "checkout": commit,
            "server": (
                "./gradlew :iceberg-open-api:shadowJar  ->  "
                "open-api/build/libs/iceberg-open-api-test-fixtures-runtime-*.jar, then "
                "docker build -f docker/iceberg-rest-fixture/Dockerfile ."
            ),
            "client": "./gradlew :iceberg-spark:iceberg-spark-runtime-3.5_2.12:shadowJar",
            "constraint": (
                "never execute floating main or latest artifacts "
                "(v4_experimental_requirements.json V4-R02)"
            ),
        },
        "gap_ids": ["G08", "G17"],
        "note": (
            "Registered for every stable release pair so the obligation is retained even "
            "while blocked (mandatory_matrix_and_workloads.all_release_pairs_initial_format_4)."
        ),
    }


def build_lockfile(
    spec_dir: Path,
    infra_pins: Path,
    platform: str = "linux/amd64",
    v4_commit: str | None = None,
    v4_spec_commit: str | None = None,
    built_images: Path | None = None,
) -> dict[str, object]:
    manifest = _load(spec_dir / "phase1" / "version_manifest.json")
    pins_config = _load(infra_pins)

    clients = resolve_clients(manifest, platform)
    servers = resolve_servers(manifest, platform, built_images)

    return {
        "schema_version": 1,
        "spec_revision": manifest.get("scope_status"),
        "release_floor": manifest.get("release_floor"),
        "platform": platform,
        "axes": {
            "iceberg_client_release": [
                {k: v for k, v in _pin_dict(pin).items()} for pin in clients
            ],
            "iceberg_catalog_server_release": [
                {k: v for k, v in _pin_dict(pin).items()} for pin in servers
            ],
        },
        "supporting_infrastructure": resolve_infrastructure(pins_config, platform),
        "experimental_v4": resolve_v4(manifest, v4_commit, v4_spec_commit),
        "table_format_versions": manifest.get("table_format_versions"),
        "counts": {
            "client_candidates": len(clients),
            "client_resolved": sum(1 for p in clients if p.is_executable),
            "server_candidates": len(servers),
            "server_resolved": sum(1 for p in servers if p.is_executable),
            "configuration_obligations": (
                len(clients) * len(servers) * len(manifest.get("table_format_versions") or [])
            ),
        },
        "notes": [
            "Counts are registered obligations, not executable cases and not results.",
            "A blocked pin is retained, never pruned from the census.",
        ],
    }


def _pin_dict(pin: ReleasePin) -> dict[str, object]:
    from ..model.pins import pin_to_dict

    return pin_to_dict(pin)
