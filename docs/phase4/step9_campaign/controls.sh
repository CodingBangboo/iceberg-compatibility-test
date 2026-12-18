#!/bin/bash
# Step 9 attribution controls (instruction 7) on icebergcompat-fa3, strictly sequential.
set -u
C=/private/tmp/claude-501/s/600947019917/scratchpad/campaign
cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts PYTHONUNBUFFERED=1
PY=/Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python
M=artifacts/run-20261217T235149Z/atomic/atomic-manifest.jsonl
INS=CASE.AT.be86a38a94fa27dcab3a.fa15b7438243   # WRITE.insert_values V2, measured cell
PRT=CASE.AT.b60173999ff244d0d969.fa15b7438243   # PART.replace V1 (metadata oracle)
NEG=CASE.AT.8c7d934ce58109ae532b.fa15b7438243   # UPDATE.mor V1, expected negative
run() { # run-id case [fault] [--mutate]
  local id=$1 case=$2 fault=${3:-} extra=${4:-}
  echo "== $id fault=${fault:-none} $extra"
  ICEBERG_COMPAT_INJECT_FAULT=$fault $PY -m iceberg_compat.cli atomic-suite run --manifest $M \
    --case-id $case --server 1.12.0 --project icebergcompat-fa3 --rest-url http://localhost:8721 \
    --run-id s9-ctl-$id $extra 2>&1 | grep -E "^\[|REFUSED|Traceback|Error" | head -5
}
heal() { docker start icebergcompat-fa3-rest icebergcompat-fa3-catalog-db >/dev/null 2>&1
  for i in $(seq 1 60); do curl -sf http://localhost:8721/v1/config >/dev/null && break; sleep 2; done; }
run baseline-insert   $INS
run baseline-negative $NEG
run mutate-rows       $INS "" --mutate
run mutate-metadata   $PRT "" --mutate
run infra-rest-down   $INS stop-rest-before-operation; heal
run invalid-fixture   $INS drop-fixture
run malformed-sql     $INS corrupt-sql
run unresolved-commit $NEG stop-db-after-operation; heal
echo "== controls done"
