#!/bin/bash
# Round 2 on icebergcompat-fa3 (strictly sequential): dynamic representative selection,
# a transition-durability mutation control, then stateful 1.12.0 x 1.12.0.
set -u
C=/private/tmp/claude-501/s/600947019917/scratchpad/campaign
cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts PYTHONUNBUFFERED=1
PY=/Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python
P="--project icebergcompat-fa3 --rest-url http://localhost:8721"
for id in $(cat $C/dyn2.txt); do
  echo "== dynamic $id"
  $PY -m iceberg_compat.cli dynamic-suite run --candidate-id $id $P --run-id s9-r2-dynamic 2>&1 | grep -E "^\[|REFUSED|Traceback|Error" | head -3
done
echo "== dynamic mutation (transition durability)"
ICEBERG_COMPAT_MUTATE_AT=transition $PY -m iceberg_compat.cli dynamic-suite run --candidate-id DY.ca6edc16c9ae305569f6 $P --mutate --run-id s9-r2-dynamic-mutation 2>&1 | grep -E "^\[|Traceback|Error" | head -3
echo "== stateful 1.12.0"
ARGS=$(grep -v '^#' $C/st2-fa3.tsv | cut -f1 | sed 's/^/--candidate-id /' | tr '\n' ' ')
$PY -m iceberg_compat.cli stateful-suite run $ARGS --client 1.12.0 --server 1.12.0 $P --run-id s9-r2-stateful-1120 2>&1 | grep -E "^\[|Traceback|Error" | head -20
echo "== round2 fa3 done"
