#!/bin/bash
# Trimmed round 3 (user budget: runtime stops at 20:50).
set -u
C=/private/tmp/claude-501/s/600947019917/scratchpad/campaign
cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts PYTHONUNBUFFERED=1
PY=/Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python
if [ "$1" = fa1 ]; then
  P="--project icebergcompat-fa1 --rest-url http://localhost:8701"
  $C/run_atomic.sh $C/r3t-fa1-atomic.tsv icebergcompat-fa1 8701 1.12.0 s9-r3-atomic-v4
  $C/run_atomic.sh $C/r3t-fa1-cross.tsv icebergcompat-fa1 8701 1.12.0 s9-r3-atomic-cross
  ICEBERG_COMPAT_MUTATE_AT=transition $PY -m iceberg_compat.cli dynamic-suite run --candidate-id DY.ca6edc16c9ae305569f6 $P --mutate --run-id s9-r2-dynamic-mutation
  ARGS=$(cut -f1 $C/r3t-st-1120.tsv | sed 's/^/--candidate-id /' | tr '\n' ' ')
  $PY -m iceberg_compat.cli stateful-suite run $ARGS --client 1.12.0 --server 1.12.0 $P --run-id s9-r2-stateful-1120
else
  P="--project icebergcompat-fa2 --rest-url http://localhost:8711"
  $C/run_atomic.sh $C/r3-fa2-rerun.tsv icebergcompat-fa2 8711 1.10.1 s9-r3-atomic-rerun-1101
  ARGS=$(cut -f1 $C/r3t-st-1101.tsv | sed 's/^/--candidate-id /' | tr '\n' ' ')
  $PY -m iceberg_compat.cli stateful-suite run $ARGS --client 1.10.1 --server 1.10.1 $P --run-id s9-r3-stateful-1101
fi
echo "== round3t $1 done"
