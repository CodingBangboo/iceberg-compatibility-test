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
# Build BOTH the catalog server and the Spark client runtime from one pinned
# apache/iceberg commit, in a single Gradle invocation.
#
# ADR-0005 supersedes ADR-0004's deferral: the pinned-main build is attempted rather
# than postponed. A build failure is recorded as BLOCKED_ARTIFACT with evidence; it is
# never silently downgraded to "V4 untested because we chose not to try".
#
# The ref is a COMMIT SHA, not a branch. handover and v4_experimental_requirements
# V4-R02 both forbid executing floating `main`.
#
# The builder runs on $BUILDPLATFORM (native) because every artifact produced here is
# pure JVM bytecode; only the server runtime stage is pinned to the target platform.
#
# MEASURED: main packages the REST fixture DIFFERENTLY from the release tags, and the
# first build attempt failed because of it. At 1.12.0 the fixture is one shaded jar
# from `:iceberg-open-api:shadowJar`; on main that task does not exist -- the shadow
# plugin was dropped from open-api and a `stageRESTFixtureRuntime` Sync task stages a
# DIRECTORY of jars into open-api/build/rest-fixture-runtime, consumed as `libs/*`.
# The runtime base also moved to Java 21 and the port variable was renamed from
# REST_PORT to CATALOG_REST_PORT. This stage follows main's own Dockerfile.

ARG ICEBERG_REF
ARG PG_JDBC_VERSION=42.7.7
ARG PG_JDBC_SHA1=67f8093e8d8104c74bbf588392ac3229803f5d17
ARG SPARK_VERSION=3.5
ARG SCALA_VERSION=2.12

FROM --platform=$BUILDPLATFORM eclipse-temurin:17-jdk@sha256:1d0ac6d98a063ae0e3971141faa815077dbf7a76aff7759fd1123d7256307ca9 AS builder
ARG ICEBERG_REF
ARG SPARK_VERSION
ARG SCALA_VERSION
RUN set -eu; \
    apt-get update; \
    apt-get install -y --no-install-recommends git ca-certificates; \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Fetch exactly one commit. GitHub permits fetching a bare SHA.
RUN set -eu; \
    git init -q .; \
    git remote add origin https://github.com/apache/iceberg.git; \
    git fetch -q --depth 1 origin "${ICEBERG_REF}"; \
    git checkout -q FETCH_HEAD; \
    git rev-parse HEAD > /src/BUILD_COMMIT; \
    test "$(cat /src/BUILD_COMMIT)" = "${ICEBERG_REF}" || \
      { echo "resolved commit does not match the requested ref"; exit 1; }

# One Gradle run for all three artifacts. -x test keeps it to artifact production;
# this build is for provenance, not for running Iceberg's own suite.
RUN --mount=type=cache,target=/root/.gradle,sharing=locked \
    set -eu; \
    ./gradlew --no-daemon --console=plain \
      -DsparkVersions=${SPARK_VERSION} \
      -DscalaVersion=${SCALA_VERSION} \
      -DflinkVersions= -DkafkaVersions= \
      :iceberg-open-api:stageRESTFixtureRuntime \
      :iceberg-spark:iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}:shadowJar \
      :iceberg-aws-bundle:shadowJar \
      -x test -x javadoc

# Collect everything in one place, and record a dependency lock for attestation.
ARG SPARK_VERSION
ARG SCALA_VERSION
RUN --mount=type=cache,target=/root/.gradle,sharing=locked \
    set -eu; \
    mkdir -p /artifacts/server-libs /artifacts/client; \
    cp -a open-api/build/rest-fixture-runtime/. /artifacts/server-libs/; \
    find . -name "iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}-*.jar" \
       -path '*/build/libs/*' ! -name '*sources*' ! -name '*javadoc*' \
       -exec cp {} /artifacts/client/ \; ; \
    find . -name 'iceberg-aws-bundle-*.jar' -path '*/build/libs/*' \
       ! -name '*sources*' ! -name '*javadoc*' -exec cp {} /artifacts/client/ \; ; \
    cp /src/BUILD_COMMIT /artifacts/BUILD_COMMIT; \
    ( cd /artifacts && find . -name '*.jar' -print0 | sort -z \
        | xargs -0 sha256sum > SHA256SUMS ); \
    echo "server libs: $(ls /artifacts/server-libs | wc -l) jars"; \
    ls -l /artifacts/client

# Extractable image: `docker create` + `docker cp` pulls the jars out for the client.
FROM scratch AS artifacts
COPY --from=builder /artifacts /artifacts

# Driver for the Postgres-backed catalog, verified by checksum.
FROM --platform=$BUILDPLATFORM eclipse-temurin:17-jdk@sha256:1d0ac6d98a063ae0e3971141faa815077dbf7a76aff7759fd1123d7256307ca9 AS driver
ARG PG_JDBC_VERSION
ARG PG_JDBC_SHA1
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar /tmp/postgresql.jar
RUN set -eu; echo "${PG_JDBC_SHA1}  /tmp/postgresql.jar" | sha1sum -c -

# Catalog server runtime, identical in shape to the release-tag build.
FROM eclipse-temurin:21-jre-noble@sha256:d8c4be3c3bfbb003cf84ce7ad32dd73533cee8f21bd8a0a1f9a38eaddcdfd443 AS server
ARG ICEBERG_REF
ARG PG_JDBC_VERSION
RUN set -xeu && \
    (userdel -r ubuntu 2>/dev/null || true) && \
    groupadd iceberg --gid 1000 && \
    useradd iceberg --uid 1000 --gid 1000 --create-home && \
    apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /usr/lib/iceberg-rest
# main consumes a directory of jars as `libs/*`, not a single shaded jar.
COPY --from=builder --chown=iceberg:iceberg /artifacts/server-libs/ /usr/lib/iceberg-rest/libs/
COPY --from=builder --chown=iceberg:iceberg /artifacts/BUILD_COMMIT /usr/lib/iceberg-rest/BUILD_COMMIT
COPY --from=builder --chown=iceberg:iceberg /artifacts/SHA256SUMS /usr/lib/iceberg-rest/SHA256SUMS
# Our one deviation, same as the release-tag build: a Postgres driver on the classpath.
COPY --from=driver --chown=iceberg:iceberg /tmp/postgresql.jar /usr/lib/iceberg-rest/libs/postgresql.jar
COPY --chown=iceberg:iceberg entrypoint-main.sh /usr/lib/iceberg-rest/entrypoint.sh

ENV CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
ENV CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL
ENV CATALOG_JDBC_USER=user
ENV CATALOG_JDBC_PASSWORD=password
ENV CATALOG_JDBC_STRICT__MODE=true
# main renamed REST_PORT to CATALOG_REST_PORT.
ENV CATALOG_REST_PORT=8181

LABEL org.apache.iceberg.source-commit="${ICEBERG_REF}"
LABEL io.icebergcompat.postgres-jdbc="${PG_JDBC_VERSION}"
LABEL io.icebergcompat.built-by="iceberg-compat infra/mainbuild/Dockerfile"
LABEL io.icebergcompat.lane="experimental-v4-main"

HEALTHCHECK --retries=10 --interval=1s \
  CMD curl -fsS -o /dev/null "http://localhost:${CATALOG_REST_PORT}/v1/config" || exit 1

EXPOSE 8181
USER iceberg:iceberg
ENV LANG=en_US.UTF-8
CMD ["sh", "/usr/lib/iceberg-rest/entrypoint.sh"]
