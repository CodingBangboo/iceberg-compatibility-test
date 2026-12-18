#!/bin/bash
# run_atomic.sh TSV PROJECT PORT SERVER RUN_ID  -- one runner per stack, strictly sequential
set -u
TSV=$1; PROJECT=$2; PORT=$3; SERVER=$4; RUN=$5
cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts
PY=/Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python
M=artifacts/run-20261217T235149Z/atomic/atomic-manifest.jsonl
ARGS=$(grep -v '^#' "$TSV" | cut -f1 | sed 's/^/--case-id /' | tr '\n' ' ')
exec $PY -m iceberg_compat.cli atomic-suite run --manifest $M $ARGS --server $SERVER \
  --project $PROJECT --rest-url http://localhost:$PORT --run-id $RUN
