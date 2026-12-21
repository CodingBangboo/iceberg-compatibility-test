"""Run Stateful-suite tests selected from a manifest (Phase 4 Step 6).

Each test is rebuilt from its manifest line (`stateful_suite.specify`: the bound actions
replayed through the same admission, then checked against the line's identity), its
physical root is materialised (`execute.prepare_root`: ``empty`` or ``base``; a root
recipe's fixture-production steps are ordinary steps of the schedule), and the whole
schedule runs through `execute.execute_plan`: one verdict classifier, the expected-
rejection registry bound to HEAD, the capability tier the plan was admitted under, and
the independent oracles of every step.

A root that could not be prepared makes the test BLOCKED_FIXTURE; it is never graded.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from ..adapters import capability as capability_files
from ..planner import stateful_suite
from ..services.state import StackContext
from . import execute as executor
from . import expected_rejections, timing, transitions


class _NotRun(Exception):
    """The case's preconditions on the stack do not hold; its result is already set."""


def run_records(repo: Path, ctx: stateful_suite.Context, records: list[dict], *,
                project: str, rest_url: str, jars_dir: Path, out_dir: Path,
                mutate: bool = False, admitted_only: bool = True, echo=print) -> list[dict]:
    expectations, expectation_provenance = expected_rejections.load_for_run(repo)
    if not expectation_provenance["registry_committed_at_head"]:
        echo("WARNING: spec/expected_rejections/ differs from HEAD; no rejection will be "
             "graded as expected in this run")
    out_dir.mkdir(parents=True, exist_ok=True)
    payloads = []
    for record in records:
        spec = stateful_suite.specify(ctx, record)
        if admitted_only and not spec["executable"]:
            raise ValueError(f"{record['candidate_id']} is {record['status']}: not admitted "
                             "for execution (D11); pass a measured-evidence run or an "
                             "observe-tier validation explicitly")
        workload = spec["workload"]
        stack = StackContext(project=project, rest_url=rest_url,
                             client_release=record["client"], server_release=record["server"])
        server_attestation = transitions.attest_server(stack, record["server"], repo)
        try:
            prepared = {"prepared": None}
            if not server_attestation["matches_pin"]:
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode=record["mode"], client=record["client"], server=record["server"],
                    initial_format=record["initial_format"],
                    verdict=executor.INCONCLUSIVE_INFRA,
                    reason=f"the stack does not run server {record['server']} "
                           f"({server_attestation}); case not run (RL-0094)")
                raise _NotRun
            prepared = executor.prepare_root(stack, spec["root"], jars_dir,
                                             table_format=record["initial_format"])
            infra = (executor.preparation_infra_failure(prepared)
                     if not prepared.get("prepared") else None)
            if infra:
                # RL-0155: an unreachable service is not a fixture verdict.
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode=record["mode"], client=record["client"], server=record["server"],
                    initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                    reason=f"the root could not be prepared: environment failure, {infra}; not graded")
            elif not prepared.get("prepared"):
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode=record["mode"], client=record["client"], server=record["server"],
                    initial_format=record["initial_format"], verdict=executor.BLOCKED_FIXTURE,
                    reason="the root could not be prepared; no step was run")
            else:
                result = executor.execute_plan(
                    stack, candidate_id=record["candidate_id"],
                    case_id=record["case_id"] or f"VALIDATION.{record['candidate_id']}",
                    mode=record["mode"], schedule=spec["schedule"], root=spec["root"],
                    registry=ctx.registry, evidence=ctx.evidence, jars_dir=jars_dir,
                    repo=repo, initial_format=record["initial_format"],
                    inject_wrong_expectation=mutate, expectations=expectations,
                    expectation_provenance=expectation_provenance,
                    capability_tier=spec["admission_tier"],
                    capability_provenance=capability_files.run_provenance(
                        repo, ctx.evidence_record))
        except _NotRun:
            pass
        except subprocess.TimeoutExpired as exc:
            prepared = {"prepared": None, "timeout_s": exc.timeout}
            result = executor.ExecutionResult(
                case_id=record["case_id"], candidate_id=record["candidate_id"],
                mode=record["mode"], client=record["client"], server=record["server"],
                initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"a client call did not finish within {exc.timeout}s; not graded")
        payload = result.as_dict()
        payload["injected_fault"] = executor._injected_fault()  # Step 9 controls
        payload.update(executor.case_provenance(
            suite="stateful", record=record, repo=repo, jars_dir=jars_dir,
            project=project, rest_url=rest_url, manifest=None, ctx=stack))  # RL-0106
        payload.update(kind="stateful", suite="stateful", mutation_test=bool(mutate),
                       root_preparation=prepared, workload=workload.describe(),
                       server_attestation=server_attestation,
                       fixture_steps=record["fixture_steps"],
                       provenance=record["provenance"], manifest_record=record)
        with timing.phase("evidence"):
            (out_dir / f"stateful_{record['candidate_id']}.json").write_text(
                json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
        payloads.append(payload)
        steps = [s.get("verdict") for s in payload.get("steps") or []]
        echo(f"[{result.verdict:26}] {record['client']} x {record['server']} "
             f"V{record['initial_format']} {record['root_fixture']:16} "
             f"{workload.describe()[:150]}  steps={steps}")
    return payloads
