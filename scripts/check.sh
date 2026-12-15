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
$PY -m pytest tests -q

if [ "$FAST" != "--fast" ]; then
  echo "== spec validation =="
  .venv/bin/iceberg-compat validate-spec >/dev/null && echo "PASS: spec + provenance"
fi

echo "== status page =="
.venv/bin/iceberg-compat status >/dev/null && echo "PASS: STATUS.md regenerated"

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
