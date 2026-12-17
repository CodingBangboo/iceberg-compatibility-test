#!/usr/bin/env python3
"""Execute chosen atomic operations through the real executor (Phase 4 Batch E).

Why this exists: ``iceberg-compat execute`` runs `planner.representative_plans`, which
picks the FIRST admissible atomic workload of the pool; it has no operation selector,
so a batch cannot aim it at its own operations without editing the shared ``cli.py``
and ``planner/plan.py``. This script does exactly what ``cmd_execute`` does for an
atomic case, for operations named on the command line:

* the same inputs (`planner.load_inputs`, so ``spec/capability/`` and its provenance),
* the same admission (`admission.validate_stepwise` at the policy's atomic tier),
* the same candidate/case identity (`ledger.candidate_identity` / `plan._obligation`),
* the same root preparation (`execute.prepare_root`) and executor
  (`execute.execute_plan`), with the expected-rejection registry bound to HEAD
  (`expected_rejections.load_for_run`) and capability provenance bound to HEAD,
* the same result payload keys (``kind``, ``mutation_test``, ``root_preparation``,
  ``workload``, ``provenance``), written to ``<artifacts>/<run>/execution/
  atomic_<candidate>.json``, so ``iceberg-compat capability-record`` consumes it
  unchanged.

Two additions, both recorded in the payload: ``driver`` names this script, and a
fixture that fails validation (`_special.FixtureInvalid`) is recorded as
``BLOCKED_FIXTURE`` with its evidence instead of crashing the run.

Usage:
    scripts/execute_operation.py --client 1.12.0 --server 1.12.0 --format 2 \\
        --project icebergcompat-p4e --rest-url http://localhost:8541 \\
        --run-id run-p4e-... VIEW.create VIEW.drop ...
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner import plan as planner  # noqa: E402
from iceberg_compat.adapters import capability as capability_files  # noqa: E402
from iceberg_compat.adapters.families._special import FixtureInvalid  # noqa: E402
from iceberg_compat.planner import plan as plan_mod  # noqa: E402
from iceberg_compat.planner.admission import validate_stepwise  # noqa: E402
from iceberg_compat.planner.ledger import ATOMIC, candidate_identity  # noqa: E402
from iceberg_compat.planner.operations import Registry, bind  # noqa: E402
from iceberg_compat.planner.releases import compile_schedule  # noqa: E402
from iceberg_compat.planner.workloads import Policy, Workload, initial_state  # noqa: E402
from iceberg_compat.runner import execute as executor  # noqa: E402
from iceberg_compat.runner import expected_rejections  # noqa: E402
from iceberg_compat.services.state import StackContext  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("operations", nargs="+")
    parser.add_argument("--client", required=True)
    parser.add_argument("--server", required=True)
    parser.add_argument("--format", type=int, default=2)
    parser.add_argument("--project", default="icebergcompat")
    parser.add_argument("--rest-url", default="http://localhost:8181")
    parser.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--artifacts", type=Path,
                        default=Path(os.environ.get("ICEBERG_COMPAT_ARTIFACTS",
                                                    REPO / "artifacts")))
    parser.add_argument("--mutate", action="store_true",
                        help="inject deliberately wrong expectations; oracles must detect")
    parser.add_argument("--capability-policy", choices=sorted(capability_files.POLICIES),
                        default=capability_files.DEFAULT_POLICY)
    args = parser.parse_args(argv)

    inputs = planner.load_inputs(REPO)
    registry = Registry(inputs.inventory_ids)
    evidence, record = plan_mod.resolve_evidence(inputs, None, None, args.capability_policy)
    tier = capability_files.tier_for(args.capability_policy, ATOMIC)
    expectations, expectation_provenance = expected_rejections.load_for_run(REPO)
    if not expectation_provenance["registry_committed_at_head"]:
        print("WARNING: spec/expected_rejections/ differs from HEAD; no rejection will be "
              "graded as expected in this run", file=sys.stderr)
    capability_provenance = capability_files.run_provenance(REPO, record)
    out_dir = args.artifacts / args.run_id / "execution"
    out_dir.mkdir(parents=True, exist_ok=True)
    policy = Policy()
    summary = []

    for operation in args.operations:
        if registry.get(operation) is None:
            print(f"{operation}: NO_ADAPTER; nothing to execute", file=sys.stderr)
            summary.append((operation, "NO_ADAPTER"))
            continue
        workload = Workload(actions=(bind(operation),), initial_format=args.format,
                            root_fixture="base", provenance=("atomic",))
        root = initial_state(args.format, seeded=True)
        schedule = compile_schedule(workload.actions, (), ())
        decision = validate_stepwise(schedule, root, registry, evidence,
                                     client=args.client, server=args.server, tier=tier)
        candidate = candidate_identity(
            mode=ATOMIC, client=args.client, server=args.server,
            initial_format=args.format, workload_identity=workload.semantic_identity,
            path=(), placements=(), session_mode="fresh",
            policy_version=policy.policy_version)
        obligation = plan_mod._obligation(candidate, ATOMIC, args.client, args.server,
                                          args.format, workload, (), (), decision, inputs)
        ctx = StackContext(project=args.project, rest_url=args.rest_url,
                           client_release=args.client, server_release=args.server)
        started = time.time()
        payload: dict
        if not decision.admitted:
            payload = {"verdict": "NOT_RUN", "reason": "not admitted: "
                       + "; ".join(decision.reasons), "steps": []}
        else:
            prepared = executor.prepare_root(ctx, root, args.jars_dir,
                                             table_format=args.format)
            try:
                result = executor.execute_plan(
                    ctx, candidate_id=obligation.candidate_id, case_id=obligation.case_id,
                    mode=ATOMIC, schedule=schedule, root=root, registry=registry,
                    evidence=evidence, jars_dir=args.jars_dir, repo=REPO,
                    initial_format=args.format, inject_wrong_expectation=args.mutate,
                    expectations=expectations,
                    expectation_provenance=expectation_provenance,
                    capability_tier=tier, capability_provenance=capability_provenance)
                payload = result.as_dict()
            except FixtureInvalid as exc:
                payload = {
                    "expectation_registry": expectation_provenance,
                    "capability_evidence": dict(capability_provenance, tier=tier),
                    "case_id": obligation.case_id, "candidate_id": obligation.candidate_id,
                    "mode": ATOMIC, "client": args.client, "server": args.server,
                    "initial_format": args.format, "verdict": "BLOCKED_FIXTURE",
                    "reason": "fixture failed validation; the operation was not attempted",
                    "steps": [{"index": 1, "kind": "operation", "label": operation,
                               "verdict": "BLOCKED_FIXTURE", "reason": str(exc)[:600],
                               "fixture_validation": exc.detail}],
                }
            payload["root_preparation"] = prepared
        payload["kind"] = "atomic"
        payload["mutation_test"] = bool(args.mutate)
        payload["workload"] = workload.describe()
        payload["provenance"] = list(workload.provenance)
        payload["driver"] = {"script": "scripts/execute_operation.py",
                             "why": "iceberg-compat execute has no operation selector",
                             "seconds": round(time.time() - started, 1)}
        path = out_dir / f"atomic_{obligation.candidate_id}.json"
        path.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
        verdict = payload.get("verdict")
        summary.append((operation, verdict))
        print(f"[{verdict:26}] {operation}  ({payload['driver']['seconds']}s)  -> {path.name}",
              flush=True)

    print(f"\nevidence: {out_dir}")
    if args.mutate:
        detected = [op for op, v in summary if v == "FAIL_CORRECTNESS"]
        print(f"mutation test: {len(detected)}/{len(summary)} detected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
