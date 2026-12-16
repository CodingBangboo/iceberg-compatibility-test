#!/usr/bin/env bash
# Prove a locally built catalog server image can be REBUILT from committed sources.
#
# This is the empirical half of `iceberg-compat provenance`. That audit checks
# statically that every dependency has a pinned reconstruction route; this script
# exercises one of them for real, which is the only way to know the recipe still
# works rather than merely looking complete.
#
# It builds to a SEPARATE tag and never touches the working image. Overwriting the
# image under test to prove it can be rebuilt would destroy the thing being verified
# if the build failed, and would make a running stack silently change underneath.
#
# --no-cache IS REQUIRED, and the first version of this script omitted it. The
# "rebuild" then finished in 18 seconds with the git fetch and the Gradle shadowJar
# both marked CACHED: it re-tagged existing layers and demonstrated nothing, while
# reporting PASS and an identical jar digest. A clean machine has no layer cache, so
# reusing ours tests the opposite of what is claimed. The guard below re-reads the
# build log and FAILS if the build steps were served from cache, so this cannot
# silently regress.
#
# What this establishes:
#   * the Dockerfile still builds, from committed sources, at pinned base images,
#     with the upstream fetch and the Gradle build genuinely executed;
#   * the rebuilt image reports the SAME upstream commit as the original;
#   * the rebuilt image starts and serves /v1/config.
#
# What it does NOT establish, and does not claim:
#   * bit-identical images. Docker builds here are not bit-reproducible -- jar
#     entries carry timestamps and the Gradle build is not hermetic. The jar digests
#     are REPORTED for information, never asserted equal.
#   * a cold DEPENDENCY cache, unless COLD_DEPS=1. --no-cache clears Docker layers
#     but not the --mount=type=cache Gradle directory, so by default Maven
#     dependencies may be reused from this host. COLD_DEPS=1 gives the build a fresh,
#     empty cache id instead of deleting the shared one: `docker buildx prune` and
#     `docker system prune` are forbidden here because they destroy other projects'
#     state. Costs a full dependency re-download, so it is opt-in.
#   * host independence. Same machine, same Docker, same architecture.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"
PLATFORM="${PLATFORM:-linux/amd64}"
IMAGE_REPO="${IMAGE_REPO:-iceberg-compat/iceberg-rest-fixture}"
VERSION="${1:-}"
LOG_DIR="$REPO/artifacts/build-logs"
mkdir -p "$LOG_DIR"

if [ -z "$VERSION" ]; then
  echo "usage: $0 <iceberg-version>" >&2
  exit 2
fi

original="${IMAGE_REPO}:${VERSION}"
verify="${IMAGE_REPO}:${VERSION}-rebuild-verify"
tag="apache-iceberg-${VERSION}"
log="$LOG_DIR/rebuild-verify-${VERSION}.log"

cleanup() { docker image rm -f "$verify" >/dev/null 2>&1 || true; }
trap cleanup EXIT

echo "==> rebuilding ${original} as ${verify} from ${tag}"
echo "    log: ${log}"

if ! docker image inspect "$original" >/dev/null 2>&1; then
  echo "FAIL: ${original} is not present, so there is nothing to compare against" >&2
  exit 1
fi
original_commit="$(docker run --rm --platform "$PLATFORM" --entrypoint cat "$original" \
  /usr/lib/iceberg-rest/BUILD_COMMIT | tr -d '[:space:]')"

cache_args=()
if [ "${COLD_DEPS:-0}" = "1" ]; then
  cold_id="cold-$(date +%s)-$$"
  cache_args+=(--build-arg "GRADLE_CACHE_ID=${cold_id}")
  echo "    COLD_DEPS=1: fresh dependency cache id ${cold_id} (nothing shared is deleted)"
fi

start=$(date +%s)
if ! docker buildx build --no-cache \
      --platform "$PLATFORM" \
      --build-arg "ICEBERG_TAG=${tag}" \
      "${cache_args[@]}" \
      --progress plain \
      -t "$verify" --load "$REPO/infra/server" > "$log" 2>&1; then
  echo "FAIL: rebuild from committed sources failed after $(( $(date +%s) - start ))s" >&2
  tail -25 "$log" >&2 || true
  exit 1
fi
elapsed=$(( $(date +%s) - start ))
echo "    rebuilt in ${elapsed}s"

# The guard. If the expensive steps came from cache, this run proved nothing.
for step in "gradlew" "git fetch"; do
  if grep -B2 "CACHED" "$log" | grep -q -- "$step"; then
    echo "FAIL: the '${step}' step was served from the Docker layer cache, so this" >&2
    echo "      run did not rebuild anything. A clean machine has no such cache." >&2
    exit 1
  fi
done
if ! grep -q "shadowJar" "$log"; then
  echo "FAIL: the Gradle build does not appear in the log; the build was not run" >&2
  exit 1
fi
if [ "${COLD_DEPS:-0}" = "1" ]; then
  # Asking for a cold cache and not checking it landed would be the same defect as
  # the missing --no-cache: an empty /root/.gradle has to fetch the Gradle
  # distribution itself, so its absence means the mount was NOT cold.
  if ! grep -q "Downloading https://services.gradle.org/distributions" "$log"; then
    echo "FAIL: COLD_DEPS=1 but the Gradle distribution was not downloaded, so the" >&2
    echo "      dependency cache was warm and the cold-start claim is unsupported." >&2
    exit 1
  fi
  echo "    verified: dependency cache was genuinely cold"
fi
echo "    verified: upstream fetch and Gradle build actually executed"

rebuilt_commit="$(docker run --rm --platform "$PLATFORM" --entrypoint cat "$verify" \
  /usr/lib/iceberg-rest/BUILD_COMMIT | tr -d '[:space:]')"

jar_digest() {
  docker run --rm --platform "$PLATFORM" --entrypoint sha256sum "$1" \
    /usr/lib/iceberg-rest/iceberg-rest-adapter.jar 2>/dev/null | awk '{print $1}'
}
original_jar="$(jar_digest "$original")"
rebuilt_jar="$(jar_digest "$verify")"

echo
echo "    upstream commit, original : ${original_commit}"
echo "    upstream commit, rebuilt  : ${rebuilt_commit}"
echo "    runtime jar sha256, original: ${original_jar}"
echo "    runtime jar sha256, rebuilt : ${rebuilt_jar}"

if [ "$original_commit" != "$rebuilt_commit" ]; then
  echo "FAIL: the rebuild resolved a DIFFERENT upstream commit" >&2
  exit 1
fi

# Does it actually run? A built image that cannot serve is not a reconstruction.
name="rebuild-verify-$$"
docker run -d --rm --name "$name" --platform "$PLATFORM" -p 18181:8181 "$verify" >/dev/null
ready=0
for _ in $(seq 1 40); do
  if curl -sf "http://localhost:18181/v1/config" >/dev/null 2>&1; then ready=1; break; fi
  sleep 2
done
docker rm -f "$name" >/dev/null 2>&1 || true

if [ "$ready" != 1 ]; then
  echo "FAIL: the rebuilt image never served /v1/config" >&2
  exit 1
fi

echo
echo "PASS: rebuilt from committed sources, same upstream commit, serves /v1/config."
if [ "$original_jar" = "$rebuilt_jar" ]; then
  echo "      Runtime jar digests also match. Reported, not required: Docker builds"
  echo "      here are not bit-reproducible and equality is not asserted."
else
  echo "      Runtime jar digests DIFFER. Expected and not a failure: the Gradle build"
  echo "      is not hermetic and jar entries carry timestamps. The upstream commit,"
  echo "      which is what determines behaviour, is identical."
fi
