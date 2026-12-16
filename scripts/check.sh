#!/usr/bin/env bash
# Uniform pre-commit verification. Every commit gets checked the same way.
#   scripts/check.sh            full check
#   scripts/check.sh --fast     skip the research-package validator
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"
PY=".venv/bin/python"
FAST="${1:-}"

echo "== tests =="
# Parallel when pytest-xdist is installed (dev dependency since Phase 4): the planner
# tests dominate and run independently. Falls back to a serial run without it.
if $PY -c "import xdist" 2>/dev/null; then
  $PY -m pytest tests -q -n auto
else
  $PY -m pytest tests -q
fi

if [ "$FAST" != "--fast" ]; then
  echo "== spec validation =="
  .venv/bin/iceberg-compat validate-spec >/dev/null && echo "PASS: spec + provenance"
fi

echo "== status page =="
# Refuses (non-zero, nothing written) if artifacts/ lacks attestations or a coverage
# ledger (O4). In a git worktree, export ICEBERG_COMPAT_ARTIFACTS=<primary>/artifacts.
.venv/bin/iceberg-compat status >/dev/null && echo "PASS: STATUS.md regenerated"

echo "== reconstruction audit =="
# Gate 10's host-independent half: every dependency must have a pinned route back from
# committed state. This is where the floating base images in our own Dockerfiles were
# found, so it runs on every commit rather than on request.
.venv/bin/iceberg-compat provenance >/dev/null && echo "PASS: all dependencies reconstructible"

echo "== no credentials in tracked evidence =="
if git ls-files -z artifacts | xargs -0 grep -lniE "password|secret_access_key|aws_secret" 2>/dev/null | grep . ; then
  echo "FAIL: credential-looking strings in tracked evidence" >&2; exit 1
fi
echo "PASS: tracked evidence clean"
echo
echo "ALL CHECKS PASSED"
# NOTE: always run this as `scripts/check.sh && git commit ...`. Piping it into
# `tail` discards the exit code -- that is how a commit with two failing tests got
# pushed once. The pipeline's status is tail's, not this script's.
