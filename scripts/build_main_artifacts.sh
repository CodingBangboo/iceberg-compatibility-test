#!/usr/bin/env bash
# Build pinned-main client and server artifacts from one exact commit (V4-R02).
#
# Usage: scripts/build_main_artifacts.sh <commit-sha>
#
# Records provenance into infra/server/built-images.json and writes the client jars
# plus a MANIFEST.json into infra/jars/main-<sha12>/. A failure is BLOCKED_ARTIFACT
# with the log retained -- never a silent deferral.
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMMIT="${1:?usage: build_main_artifacts.sh <commit-sha>}"
SHORT="${COMMIT:0:12}"
RELEASE="main-${SHORT}"
PLATFORM="${PLATFORM:-linux/amd64}"
IMAGE="iceberg-compat/iceberg-rest-fixture:${RELEASE}"
LOG_DIR="$REPO/artifacts/build-logs"; mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/mainbuild-${SHORT}.log"
JARS_DIR="$REPO/infra/jars/${RELEASE}"

echo "==> building pinned-main artifacts from ${COMMIT}"
echo "    platform=${PLATFORM}  log=${LOG}"
START=$(date +%s)

record_blocked() {
  python3 - "$REPO" "$RELEASE" "$COMMIT" "$LOG" "$1" <<'PY'
import json, sys, pathlib
repo, release, commit, log, reason = sys.argv[1:6]
path = pathlib.Path(repo) / "infra/server/built-images.json"
data = json.loads(path.read_text()) if path.exists() else {"platform": "linux/amd64", "images": {}}
data.setdefault("images", {})[release] = {
    "status": "BLOCKED_ARTIFACT",
    "source_commit": commit,
    "lane": "experimental-v4-main",
    "blocker_reason": reason,
    "log": log,
}
path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
print(f"recorded BLOCKED_ARTIFACT for {release}: {reason}")
PY
}

# 1. Server image (also produces every artifact in the builder stage).
if ! docker buildx build --platform "$PLATFORM" --target server \
      --build-arg "ICEBERG_REF=${COMMIT}" -t "$IMAGE" --load \
      "$REPO/infra/mainbuild" > "$LOG" 2>&1; then
  echo "    SERVER BUILD FAILED after $(( $(date +%s) - START ))s" >&2
  tail -25 "$LOG" >&2
  record_blocked "pinned-main server build failed; see log"
  exit 1
fi
echo "    server image built in $(( $(date +%s) - START ))s"

# 2. Extract the client jars from the artifacts stage.
mkdir -p "$JARS_DIR"
if ! docker buildx build --platform "$PLATFORM" --target artifacts \
      --build-arg "ICEBERG_REF=${COMMIT}" \
      --output "type=local,dest=${JARS_DIR}.raw" \
      "$REPO/infra/mainbuild" >> "$LOG" 2>&1; then
  echo "    CLIENT ARTIFACT EXTRACTION FAILED" >&2
  record_blocked "pinned-main client artifact extraction failed; see log"
  exit 1
fi
# Take ONLY the client jars. An earlier version globbed the whole artifacts tree and
# swept all ~48 server-libs jars into the client classpath, which would have put the
# REST fixture's own server dependencies on the Spark client.
find "${JARS_DIR}.raw/artifacts/client" -name '*.jar' -exec mv {} "$JARS_DIR/" \;
cp "${JARS_DIR}.raw/artifacts/BUILD_COMMIT" "$JARS_DIR/" 2>/dev/null || true
cp "${JARS_DIR}.raw/artifacts/SHA256SUMS" "$JARS_DIR/" 2>/dev/null || true
rm -rf "${JARS_DIR}.raw"

python3 - "$REPO" "$RELEASE" "$COMMIT" "$IMAGE" "$JARS_DIR" "$(( $(date +%s) - START ))" <<'PY'
import hashlib, json, pathlib, subprocess, sys
repo, release, commit, image, jars_dir, elapsed = sys.argv[1:7]
jars = sorted(pathlib.Path(jars_dir).glob("*.jar"))
entries = []
for jar in jars:
    digest = hashlib.sha256(jar.read_bytes()).hexdigest()
    entries.append({"file": jar.name, "bytes": jar.stat().st_size,
                    "verified_with": "sha256", "checksum": digest})
pathlib.Path(jars_dir, "MANIFEST.json").write_text(json.dumps({
    "iceberg_client_release": release,
    "source_commit": commit,
    "lane": "experimental-v4-main",
    "jars": entries,
    "note": "Built from a pinned apache/iceberg commit; checksums computed locally "
            "because these artifacts are not published anywhere.",
}, indent=2, sort_keys=True) + "\n")

image_id = subprocess.run(["docker", "image", "inspect", image, "--format", "{{.Id}}"],
                          capture_output=True, text=True).stdout.strip()
path = pathlib.Path(repo) / "infra/server/built-images.json"
data = json.loads(path.read_text()) if path.exists() else {"platform": "linux/amd64", "images": {}}
data.setdefault("images", {})[release] = {
    "status": "RESOLVED",
    "image": image,
    "image_id": image_id,
    "source_commit": commit,
    "source_tag": None,
    "lane": "experimental-v4-main",
    "build_seconds": int(elapsed),
    "client_jars": [e["file"] for e in entries],
}
path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
print(f"    client jars: {[e['file'] for e in entries]}")
print(f"    recorded RESOLVED for {release}")
PY
echo "==> pinned-main artifacts complete in $(( $(date +%s) - START ))s"
