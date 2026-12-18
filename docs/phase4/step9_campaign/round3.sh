#!/bin/bash
# Round 3 (after round 1c): fa1 cross-version + V4/main atomic; fa2 RL-0099 rerun.
set -u
C=/private/tmp/claude-501/s/600947019917/scratchpad/campaign
which=$1
if [ "$which" = fa1 ]; then
  $C/run_atomic.sh $C/r3-cross2.tsv icebergcompat-fa1 8701 1.12.0 s9-r3-atomic-cross
  $C/run_atomic.sh $C/r3-v4.tsv icebergcompat-fa1 8701 1.12.0 s9-r3-atomic-v4
else
  $C/run_atomic.sh $C/r3-fa2-rerun.tsv icebergcompat-fa2 8711 1.10.1 s9-r3-atomic-rerun-1101
  cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
  export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts PYTHONUNBUFFERED=1
  ARGS=$(grep -v '^#' $C/st2-fa2.tsv | cut -f1 | sed 's/^/--candidate-id /' | tr '\n' ' ')
  /Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python -m iceberg_compat.cli stateful-suite run $ARGS --client 1.10.1 --server 1.10.1 --project icebergcompat-fa2 --rest-url http://localhost:8711 --run-id s9-r3-stateful-1101
fi
echo "== round3 $which done"
