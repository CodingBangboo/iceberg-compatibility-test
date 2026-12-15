#!/usr/bin/env bash
# Build catalog server images from Apache Iceberg release tags.
#
# Usage: scripts/build_server_images.sh 1.10.1 1.10.2 1.11.0 1.12.0
#
# Records the built commit and image digest into infra/server/built-images.json so
# `iceberg-compat resolve` can promote these pins from BLOCKED_ARTIFACT to RESOLVED.
# A build failure is BLOCKED_ARTIFACT, never an incompatibility finding
# (handover section 4A: "Artifact build failure is blocked, not incompatible").
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLATFORM="${PLATFORM:-linux/amd64}"
IMAGE_REPO="${IMAGE_REPO:-iceberg-compat/iceberg-rest-fixture}"
REGISTRY_OUT="$REPO/infra/server/built-images.json"
LOG_DIR="$REPO/artifacts/build-logs"
mkdir -p "$LOG_DIR"

if [ "$#" -eq 0 ]; then
  echo "usage: $0 <iceberg-version>..." >&2
  exit 2
fi

command -v docker >/dev/null || { echo "docker not found" >&2; exit 2; }

results_tmp="$(mktemp)"
trap 'rm -f "$results_tmp"' EXIT
echo "{}" > "$results_tmp"

for version in "$@"; do
  tag="apache-iceberg-${version}"
  image="${IMAGE_REPO}:${version}"
  log="$LOG_DIR/server-${version}.log"
  echo "==> building ${image} from ${tag} (platform ${PLATFORM})"
  echo "    log: ${log}"

  start=$(date +%s)
  if docker buildx build \
       --platform "$PLATFORM" \
       --build-arg "ICEBERG_TAG=${tag}" \
       -t "$image" \
       --load \
       "$REPO/infra/server" > "$log" 2>&1; then
    elapsed=$(( $(date +%s) - start ))
    commit="$(docker run --rm --platform "$PLATFORM" --entrypoint cat "$image" \
                /usr/lib/iceberg-rest/BUILD_COMMIT 2>/dev/null | tr -d '[:space:]')"
    image_id="$(docker image inspect "$image" --format '{{.Id}}')"
    echo "    OK in ${elapsed}s  commit=${commit}"
    python3 - "$results_tmp" "$version" "$image" "$commit" "$image_id" "$tag" "$elapsed" <<'PY'
import json, sys
path, version, image, commit, image_id, tag, elapsed = sys.argv[1:8]
data = json.load(open(path))
data[version] = {
    "status": "RESOLVED",
    "image": image,
    "image_id": image_id,
    "source_tag": tag,
    "source_commit": commit,
    "build_seconds": int(elapsed),
}
json.dump(data, open(path, "w"), indent=2, sort_keys=True)
PY
  else
    elapsed=$(( $(date +%s) - start ))
    echo "    BUILD FAILED after ${elapsed}s -- see ${log}" >&2
    tail -20 "$log" >&2 || true
    python3 - "$results_tmp" "$version" "$tag" "$log" <<'PY'
import json, sys
path, version, tag, log = sys.argv[1:5]
data = json.load(open(path))
data[version] = {
    "status": "BLOCKED_ARTIFACT",
    "source_tag": tag,
    "blocker_reason": "tagged-source build failed; see log",
    "log": log,
}
json.dump(data, open(path, "w"), indent=2, sort_keys=True)
PY
  fi
done

python3 - "$results_tmp" "$REGISTRY_OUT" "$PLATFORM" <<'PY'
import json, sys
tmp, out, platform = sys.argv[1:4]
built = json.load(open(tmp))
try:
    existing = json.load(open(out))
except FileNotFoundError:
    existing = {"platform": platform, "images": {}}
existing["platform"] = platform
existing.setdefault("images", {}).update(built)
existing["note"] = (
    "Locally built catalog server images. Not pushed to any registry. "
    "image_id is the local content identity; it is not a registry digest."
)
json.dump(existing, open(out, "w"), indent=2, sort_keys=True)
print(f"wrote {out}")
PY
