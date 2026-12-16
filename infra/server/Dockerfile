# syntax=docker/dockerfile:1.7
#
# BASE IMAGES ARE PINNED BY INDEX DIGEST. The no-floating-tags rule (handover 4A,
# ADR-0003) was being enforced only on the lockfile, so these `FROM` lines were the
# one place a floating reference survived -- and they are the worst place for one,
# because they decide the JDK a catalog server is built with and runs on. A rebuild
# on another machine could silently pick up a different base and produce a different
# runtime, which is exactly what gate 10 reproducibility is supposed to exclude.
#
# These are INDEX digests, not platform digests: the builder stages run native via
# $BUILDPLATFORM while the runtime stage is linux/amd64, so the reference has to stay
# multi-arch. To refresh one, take the `index_ref` from
# iceberg_compat.services.registry.resolve_digest(repo, tag) -- never the
# `image_ref`, which is platform specific, and never a hand-copied digest.
#
# Catalog server image built from an Apache Iceberg release tag.
#
# Why we build instead of pulling: apache/iceberg-rest-fixture publishes tags only
# up to 1.10.1, so 1.10.2 / 1.11.0 / 1.12.0 have no image anywhere. handover
# section 4A sanctions exactly this: "For unsupported fixture releases, attempt a
# tagged-source build from the actual release if feasible; record build commit,
# dependency tree, entrypoint and reproducible recipe."
#
# Two deliberate differences from upstream docker/iceberg-rest-fixture/Dockerfile:
#   1. a pinned, checksum-verified Postgres JDBC driver is added (upstream bundles
#      only sqlite-jdbc, which cannot give a durable backend);
#   2. our entrypoint puts that driver on the classpath.
# Nothing else is changed. The runtime jar is built from the release tag, unpatched.
#
# The builder stage runs on the NATIVE architecture ($BUILDPLATFORM) because the
# shadowJar output is pure bytecode; only the runtime stage is pinned to the target
# platform. This avoids running a full Gradle build under emulation.

ARG ICEBERG_TAG
ARG PG_JDBC_VERSION=42.7.7
ARG PG_JDBC_SHA1=67f8093e8d8104c74bbf588392ac3229803f5d17

FROM --platform=$BUILDPLATFORM eclipse-temurin:17-jdk@sha256:1d0ac6d98a063ae0e3971141faa815077dbf7a76aff7759fd1123d7256307ca9 AS builder
ARG ICEBERG_TAG
ARG GRADLE_CACHE_ID=iceberg-compat-gradle
RUN set -eu; \
    apt-get update; \
    apt-get install -y --no-install-recommends git ca-certificates; \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Shallow fetch of exactly one tag, then record the commit actually built.
RUN set -eu; \
    git init -q .; \
    git remote add origin https://github.com/apache/iceberg.git; \
    git fetch -q --depth 1 origin "refs/tags/${ICEBERG_TAG}"; \
    git checkout -q FETCH_HEAD; \
    git rev-parse HEAD > /src/BUILD_COMMIT; \
    echo "built from tag ${ICEBERG_TAG} commit $(cat /src/BUILD_COMMIT)"
# GRADLE_CACHE_ID names the dependency cache mount. Passing a fresh value gives the
# build an EMPTY Maven/Gradle cache, which is how a cold-start rebuild is tested
# without destroying the shared one -- `docker buildx prune` and `docker system
# prune` are forbidden here because they would wreck other projects' state.
RUN --mount=type=cache,target=/root/.gradle,sharing=locked,id=${GRADLE_CACHE_ID} \
    set -eu; \
    ./gradlew --no-daemon --console=plain :iceberg-open-api:shadowJar
RUN set -eu; \
    cp open-api/build/libs/iceberg-open-api-test-fixtures-runtime-*.jar \
       /src/iceberg-rest-adapter.jar; \
    ls -l /src/iceberg-rest-adapter.jar

# Driver fetched and verified on the native platform too.
FROM --platform=$BUILDPLATFORM eclipse-temurin:17-jdk@sha256:1d0ac6d98a063ae0e3971141faa815077dbf7a76aff7759fd1123d7256307ca9 AS driver
ARG PG_JDBC_VERSION
ARG PG_JDBC_SHA1
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar /tmp/postgresql.jar
RUN set -eu; \
    echo "${PG_JDBC_SHA1}  /tmp/postgresql.jar" | sha1sum -c -

FROM azul/zulu-openjdk:17-jre-headless@sha256:e23d7b8d084598822d0c85834aaaaedf422e7acdf61be63e5b787fbc3166aed1
ARG ICEBERG_TAG
ARG PG_JDBC_VERSION

RUN set -xeu && \
    groupadd iceberg --gid 1000 && \
    useradd iceberg --uid 1000 --gid 1000 --create-home && \
    apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /usr/lib/iceberg-rest

COPY --from=builder --chown=iceberg:iceberg /src/iceberg-rest-adapter.jar /usr/lib/iceberg-rest/iceberg-rest-adapter.jar
COPY --from=builder --chown=iceberg:iceberg /src/BUILD_COMMIT /usr/lib/iceberg-rest/BUILD_COMMIT
COPY --from=driver --chown=iceberg:iceberg /tmp/postgresql.jar /usr/lib/iceberg-rest/drivers/postgresql.jar
COPY --chown=iceberg:iceberg entrypoint.sh /usr/lib/iceberg-rest/entrypoint.sh

# Upstream defaults are kept so the image behaves like the published one unless the
# stack overrides them. Our Compose overrides CATALOG_URI to point at Postgres.
ENV CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
ENV CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL
ENV CATALOG_JDBC_USER=user
ENV CATALOG_JDBC_PASSWORD=password
ENV CATALOG_JDBC_STRICT__MODE=true
ENV REST_PORT=8181

# Attestation labels: the image carries its own provenance.
LABEL org.apache.iceberg.release="${ICEBERG_TAG}"
LABEL io.icebergcompat.postgres-jdbc="${PG_JDBC_VERSION}"
LABEL io.icebergcompat.built-by="iceberg-compat infra/server/Dockerfile"

HEALTHCHECK --retries=10 --interval=1s \
  CMD curl --fail http://localhost:$REST_PORT/v1/config || exit 1

EXPOSE $REST_PORT
USER iceberg:iceberg
ENV LANG=en_US.UTF-8
CMD ["sh", "/usr/lib/iceberg-rest/entrypoint.sh"]
