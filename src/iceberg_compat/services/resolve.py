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
                # The multi-arch INDEX digest, when the tag has one. `image_ref` above
                # is platform specific and is what the attested stack runs; this is
                # what an architecture CONTROL lane needs, because it lets Docker
                # select a different architecture while staying digest-pinned. Both
                # are immutable; neither is a floating tag.
                "index_digest": resolved.get("index_digest"),
                "index_ref": resolved.get("index_ref") or resolved["image_ref"],
                "available_platforms": resolved.get("available_platforms"),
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


def _main_artifact_pins(
    commit: str | None, built_images: Path | None, repo_root: Path | None
) -> dict[str, object]:
    """Register the pinned-main client and server artifacts, if they were built.

    These are deliberately registered OUTSIDE ``axes``. Adding a fifth release to
    either axis would silently inflate the 64-cell configuration census and the
    96-edge transition census that ``scope.json`` fixes, and would mix an
    unadopted draft-format lane into the adopted denominators. The pinned-main
    artifacts are therefore a named, attested addition to the experimental lane and
    nothing else.
    """
    if not commit:
        return {"status": Status.NOT_RUN.value, "reason": "no commit pinned"}

    release = f"main-{commit[:12]}"
    record: dict[str, object] = {"release_id": release, "source_commit": commit}

    images = load_built_images(built_images)
    local = images.get(release)
    if local and local.get("status") == Status.RESOLVED.value:
        record["server"] = {
            "status": Status.RESOLVED.value,
            "image_ref": local.get("image"),
            "image_id": local.get("image_id"),
            "image_id_is_registry_digest": False,
            "source_commit": local.get("source_commit"),
            "built_by": "infra/mainbuild/Dockerfile",
            "java_runtime": "21",
            "packaging": (
                "directory of jars on the classpath as libs/*, following main's own "
                "Dockerfile; the release tags ship a single shaded jar instead"
            ),
            "port_variable": "CATALOG_REST_PORT",
        }
    else:
        record["server"] = {
            "status": Status.BLOCKED_ARTIFACT.value,
            "blocker_reason": "no locally built pinned-main server image found",
        }

    manifest_path = (
        (repo_root / "infra" / "jars" / release / "MANIFEST.json") if repo_root else None
    )
    if manifest_path is not None and manifest_path.exists():
        jars_manifest = json.loads(manifest_path.read_text())
        record["client"] = {
            "status": Status.RESOLVED.value,
            "jars": jars_manifest.get("jars"),
            "jars_dir": f"infra/jars/{release}",
            "source_commit": jars_manifest.get("source_commit"),
            "checksums": (
                "computed locally; these artifacts are published nowhere, so there is "
                "no upstream checksum to verify against"
            ),
        }
    else:
        record["client"] = {
            "status": Status.BLOCKED_ARTIFACT.value,
            "blocker_reason": "no locally built pinned-main client jars found",
        }

    record["version_string_caveat"] = (
        "Jar filenames carry a `.dirty` suffix (iceberg-spark-runtime-3.5_2.12-"
        f"{commit[:7]}.dirty.jar). This is NOT an uncommitted-change marker: the build "
        "checks out the exact commit and asserts `git rev-parse HEAD` equals the "
        "requested ref before compiling. Iceberg derives its version from `git "
        "describe`, and the single-commit shallow fetch carries no tags, so the plugin "
        "cannot describe the commit and marks the tree dirty. The short SHA is embedded "
        "in every filename and the full SHA in /usr/lib/iceberg-rest/BUILD_COMMIT and in "
        "the jar MANIFEST, so provenance is exact despite the misleading suffix."
    )
    record["is_floating_ref"] = False
    record["floating_ref_policy"] = (
        "V4-R02 forbids executing floating `main`. The ref is a commit SHA and the "
        "build fails closed if the resolved HEAD does not match it."
    )
    return record


def resolve_v4(
    manifest: dict,
    commit: str | None,
    spec_commit: str | None,
    built_images: Path | None = None,
    repo_root: Path | None = None,
) -> dict[str, object]:
    """Record the V4 experimental lane.

    MEASURED 2026-12-15, correcting an earlier assumption: every in-scope stable
    release already declares ``SUPPORTED_TABLE_FORMAT_VERSION = 4`` in
    ``core/.../TableMetadata.java``, and both the oldest (1.10.1) and newest (1.12.0)
    stable releases were observed creating a real ``format-version=4`` table and
    reading it back. The metadata JSON was parsed directly from object storage,
    independently of Spark, and showed ``"format-version": 4``.

    CORRECTED 2026-12-15 by the V4-R01 audit (``v4/V4-R01-feature-audit.json``). An
    earlier revision of this function named three constants as "main-only leads".
    Two of those three were wrong: ``MIN_FORMAT_VERSION_PARQUET_MANIFESTS`` and
    ``MIN_FORMAT_VERSION_OPTIONAL_LOCATION`` are both present at 1.12.0. Only
    ``MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS`` is genuinely main-only. What is
    main-only is the *writers* -- ``RootManifestProducer`` and ``RootManifestFile``
    are absent from all four stable tags -- not the constants. The constants at
    1.12.0 are forward declarations read by reader-side adapters with nothing that
    writes them.

    The lane status is no longer a blanket BLOCKED_ARTIFACT. V4-R01 is done and
    V4-R02 built, so the honest statement is narrower: specific draft features are
    unimplemented upstream (a fact about Iceberg), one is unresolved, and several
    need a Java fixture helper this Spark-SQL harness does not have (a fact about
    the harness). Those are different things and are recorded separately.
    """
    v4 = manifest.get("v4_development_artifacts") or {}
    audit = {}
    if repo_root is not None:
        audit_path = repo_root / "v4" / "V4-R01-feature-audit.json"
        if audit_path.exists():
            audit = json.loads(audit_path.read_text())

    artifacts = _main_artifact_pins(commit, built_images, repo_root)
    artifacts_resolved = (
        isinstance(artifacts.get("server"), dict)
        and artifacts["server"].get("status") == Status.RESOLVED.value  # type: ignore[index]
        and isinstance(artifacts.get("client"), dict)
        and artifacts["client"].get("status") == Status.RESOLVED.value  # type: ignore[index]
    )

    return {
        "format_id": 4,
        "lane": "experimental",
        "status": (
            Status.RESOLVED.value if artifacts_resolved else Status.BLOCKED_ARTIFACT.value
        ),
        "gate": "EXECUTABLE_ON_STABLE_AND_PINNED_MAIN",
        # Artifacts being resolved is framework readiness. It is NOT a V4 compatibility
        # result, and no reporter may read it as one.
        "is_pass": False,
        "is_pass_note": (
            "Artifact resolution is framework readiness, never a compatibility verdict. "
            "V4 verdicts live only in the separate experimental ledger."
        ),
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
                "not blocked"
            ),
            "caveat": (
                "V4-F01: this flips the version number only. No stable release has a "
                "v4-aware manifest writer, so a 'v4' table written by a stable release "
                "still carries v1-v3-shaped manifests."
            ),
        },
        "pinned_main_artifacts": artifacts,
        "feature_audit": {
            "requirement": "V4-R01",
            "status": "DONE" if audit else "NOT_DONE",
            "record": "v4/V4-R01-feature-audit.json",
            "method": audit.get("method_class"),
            "is_execution_evidence": False,
            "frozen_commit": audit.get("frozen_commit"),
            "summary_counts": audit.get("summary_counts"),
            "executable_targets": audit.get("executable_targets_for_this_harness"),
        },
        "main_only_draft_features": {
            "corrected": (
                "the main-only property belongs to the WRITERS, not to the format "
                "constants; see the audit record"
            ),
            "genuinely_absent_from_all_stable_tags": [
                "RootManifestProducer / RootManifestFile (V4-F05)",
                "MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS (V4-F02)",
                "ColumnFile / ColumnFileStruct (V4-F07)",
                "GeoBoundStruct (V4-F09)",
                "ContentStatsAggregator (V4-F08 write side)",
            ],
            "present_in_stable_contrary_to_the_earlier_note": [
                "MIN_FORMAT_VERSION_PARQUET_MANIFESTS (1.12.0; V4-F14)",
                "MIN_FORMAT_VERSION_OPTIONAL_LOCATION (1.12.0; V4-F03)",
            ],
        },
        "remaining_blockers": {
            "unimplemented_upstream": {
                "status": "NOT_A_HARNESS_BLOCKER",
                "features": ["V4-F10 vector type", "V4-F11 constraints"],
                "note": (
                    "specified in format/spec.md with no implementing code at any "
                    "audited ref. A fact about Iceberg's development state, not a "
                    "harness limitation, and not BLOCKED_CAPABILITY_UNKNOWN."
                ),
            },
            "unresolved_pending_evidence": {
                "status": Status.BLOCKED_CAPABILITY_UNKNOWN.value,
                "features": ["V4-F13 equality-delete prohibition"],
                "note": (
                    "deliberately unclassified: no stable tag enforces the rule and the "
                    "v4 writer on main does not mention equality deletes, but a "
                    "precondition class outside the audit scope could. Not guessed."
                ),
            },
            "needs_a_java_fixture_helper": {
                "status": Status.BLOCKED_CAPABILITY_UNKNOWN.value,
                "features": [
                    "V4-F02 rejection case", "V4-F03", "V4-F07", "V4-F09",
                ],
                "note": (
                    "not reachable through Spark SQL. A genuine harness limitation, "
                    "recorded rather than papered over with a weak proxy test."
                ),
            },
        },
        "client_source_commit": commit,
        "server_source_commit": commit,
        "specification_commit": spec_commit,
        "specification_status": (
            "format/spec.md line 29: 'Version 4 is under active development and has "
            "not been formally adopted.'"
        ),
        "requirements": v4.get("requirements", "phase2/v4_experimental_requirements.json"),
        "pin_policy": v4.get("pin_policy"),
        "build_recipe": {
            "repository": "https://github.com/apache/iceberg",
            "checkout": commit,
            "dockerfile": "infra/mainbuild/Dockerfile",
            "driver": "scripts/build_main_artifacts.sh",
            "gradle": (
                ":iceberg-open-api:stageRESTFixtureRuntime "
                ":iceberg-spark:iceberg-spark-runtime-3.5_2.12:shadowJar "
                ":iceberg-aws-bundle:shadowJar "
                "-DsparkVersions=3.5 -DscalaVersion=2.12 -DflinkVersions= "
                "-DkafkaVersions= -x test -x javadoc"
            ),
            "measured": (
                "main does NOT package the REST fixture the way the release tags do. "
                "`:iceberg-open-api:shadowJar` does not exist on main -- the shadow "
                "plugin was dropped from open-api and a `stageRESTFixtureRuntime` Sync "
                "task stages a directory of jars instead. The first build attempt "
                "failed on exactly this. The runtime base also moved to Java 21 and "
                "REST_PORT was renamed CATALOG_REST_PORT."
            ),
            "constraint": (
                "never execute floating main or latest artifacts "
                "(v4_experimental_requirements.json V4-R02)"
            ),
        },
        "gap_ids": ["G08", "G17"],
        "census_note": (
            "Pinned-main artifacts are registered here and NOT added to `axes`. They "
            "must not inflate the 64-cell configuration census or the 96-edge "
            "transition census, and must not enter the adopted denominators."
        ),
        "note": (
            "Registered for every stable release pair so the obligation is retained "
            "(mandatory_matrix_and_workloads.all_release_pairs_initial_format_4)."
        ),
    }


def build_lockfile(
    spec_dir: Path,
    infra_pins: Path,
    platform: str = "linux/amd64",
    v4_commit: str | None = None,
    v4_spec_commit: str | None = None,
    built_images: Path | None = None,
    repo_root: Path | None = None,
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
        "experimental_v4": resolve_v4(
            manifest, v4_commit, v4_spec_commit, built_images, repo_root
        ),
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
