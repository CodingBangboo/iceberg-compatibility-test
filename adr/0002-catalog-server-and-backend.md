# ADR-0002 — Catalog server axis and durable backend

- **Status:** accepted
- **Date:** 2026-12-15
- **Supersedes nothing.** Resolves `scope.json#/proposed_not_approved`: "catalog
  implementation and durable backend".

## Context

The catalog server is one of only two independent version axes
(`scope.json#/independent_version_axes`). To vary it we need four real, distinct,
attestable server builds at releases 1.10.1, 1.10.2, 1.11.0 and 1.12.0.

Three facts were established by direct measurement during the Phase 3 Quickstart
gate (`artifacts/run-20261215T040552Z/quickstart/INSPECTION.md`):

1. **`apache/iceberg-rest-fixture` publishes tags only up to 1.10.1.** The full
   published set is `{1.8.1, 1.9.0, 1.9.1, 1.9.2, 1.10.0, 1.10.1, latest}`. There is
   no image for 1.10.2, 1.11.0 or 1.12.0 on Docker Hub or ghcr.io. Three quarters of
   the server axis simply does not exist as a published artifact.
2. **The fixture bundles only the SQLite JDBC driver.** Root `build.gradle` at
   `apache-iceberg-1.12.0` declares `testFixturesImplementation libs.sqlite.jdbc` and
   no other JDBC driver. Its entrypoint hardcodes
   `CLASSPATH="iceberg-rest-adapter.jar"`, with only an optional `LOG_CONFIG_DIR`
   prefix — a directory, so it cannot carry a jar. There is no extension point.
3. **The default backend cannot support an upgrade claim.** `CATALOG_URI` defaults to
   `jdbc:sqlite:/tmp/iceberg_catalog.db` with no volume mounted. Measured: recreating
   the container at the *same image* produced a fresh empty database and
   `TABLE_OR_VIEW_NOT_FOUND`, while the data files remained in the warehouse,
   orphaned. That is Phase 3 acceptance gate 3's own control, failing.

## Decision

**Build the catalog server image from each Apache Iceberg release tag, with a pinned
Postgres JDBC driver baked in, and run it against Postgres on a named volume.**

- `infra/server/Dockerfile` builds `:iceberg-open-api:shadowJar` from
  `refs/tags/apache-iceberg-<version>` and records the built commit in the image at
  `/usr/lib/iceberg-rest/BUILD_COMMIT`.
- The builder stage runs on `$BUILDPLATFORM` (native) because the shadowJar is pure
  bytecode; only the runtime stage is pinned to `linux/amd64`. This keeps a full
  Gradle build out of emulation.
- The Postgres driver is pinned to `org.postgresql:postgresql:42.7.7` and verified by
  SHA-1 at build time (Maven Central publishes only sha1/md5 for it).
- `infra/server/entrypoint.sh` is upstream's, with one change: the driver directory is
  prepended to the classpath.
- All four releases are built, including 1.10.1, even though it has a published image —
  a uniform layout across the axis is worth more than reusing one image, and the
  published one lacks the driver.
- Locally built images take precedence over published ones in `resolve`.

## Consequences

- The server axis becomes real: four distinct releases, each attested to a release-tag
  commit rather than a registry tag. Measured build cost: **182 s** per release.
- We deviate from the published image in exactly two documented ways (driver + classpath).
  The Iceberg runtime jar itself is unpatched, built from the release tag.
- Built images are local and not pushed, so `image_id` is a local content identity, not
  a registry digest. Anyone reproducing the stack rebuilds from the same tag; the
  recorded commit is what makes that reproducible.
- Until a build completes for a release, that pin stays `BLOCKED_ARTIFACT` with the
  recipe attached. A build failure is blocked, never an incompatibility finding
  (handover section 4A).
- Postgres schema migration across server releases now becomes a real, observable
  surface — which is the point (gap G13).

## Alternatives rejected

- **Mounted SQLite on a named volume.** Explicitly sanctioned by `RESEARCH.md` section 2
  and needs no driver work. Rejected because it does not remove the need to build the
  three missing releases anyway, and it gives a weaker migration and concurrency surface.
  It remains the fallback if a Postgres-backed build proves unworkable.
- **Command override with a mounted driver jar on the published image.** Avoids building,
  but only 1.10.1 exists, and the classpath layout already differs between the published
  `1.10.1` image and `latest` — a per-version override would be fragile.
- **A different catalog (Lakekeeper, Polaris).** Publishes per-release images, but its
  release is not an Iceberg Java release; `scope.json` and `RESEARCH.md` both reject that
  as the server version axis.
- **Substituting a newer fixture for an older release.** Forbidden outright by handover
  section 4A.
