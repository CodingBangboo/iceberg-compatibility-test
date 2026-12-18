#!/bin/bash
# Step 9 final regeneration on the audited code (after the runtime campaign stops).
set -u
cd /private/tmp/claude-501/s/600947019917/scratchpad/audit
export PYTHONPATH=src ICEBERG_COMPAT_ARTIFACTS=$PWD/artifacts
PY=/Users/nuoyajiang/Workspace/iceberg-compatibility-test/.venv/bin/python
step() { echo "== $* ($(date +%T))"; "$@" > /private/tmp/claude-501/s/600947019917/scratchpad/campaign/regen_step.log 2>&1; rc=$?; tail -4 /private/tmp/claude-501/s/600947019917/scratchpad/campaign/regen_step.log; echo "   rc=$rc"; }
step $PY -m iceberg_compat.cli atomic-suite generate --write-summary
step $PY scripts/stateful_suite.py generate
step $PY -m iceberg_compat.cli dynamic-suite generate --workers 6 --write-summary
step $PY scripts/atomic_completeness.py
step $PY scripts/stateful_completeness.py
step $PY scripts/dynamic_completeness.py --workers 6
step $PY scripts/step4_accounting.py
step $PY scripts/v4_audit.py
step $PY scripts/v4_coverage.py
step $PY scripts/v4_ledger.py
step $PY scripts/phase4_exit.py
echo "== regen done ($(date +%T))"
