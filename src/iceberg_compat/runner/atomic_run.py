"""Run atomic-suite cases selected from a manifest (Phase 4 Step 5).

Each case is rebuilt by `atomic_suite.materialize` (from the spec and the adapters,
then checked against the manifest line's identity), its fixture is produced, and the
one operation under test runs through the same `execute_plan` as every other suite:
the one verdict classifier, the expected-rejection registry bound to HEAD, the
capability tier it was admitted under, and the independent oracles.

Fixture production generalises what ``scripts/batch_b_execute.py`` did for Batch B:
`execute.prepare_root` materialises the root (``base`` or ``namespace``), then the
recipe's setup operations are compiled by the same adapters from the same modelled
states and run in one client invocation. Setup is fixture production, recorded in
``root_preparation``, never coverage. The executor's metadata oracle then checks the
prepared fixture against the model (``before`` facts) before the operation runs; a
fixture that could not be produced makes the case BLOCKED_FIXTURE, never a verdict on
the operation.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from ..adapters import capability as capability_files
from ..adapters import spark
from ..planner import atomic_suite
from ..planner.operations import Registry
from ..services import jars as jars_service
from ..services.state import StackContext
from . import execute as executor
from . import expected_rejections, timing, transitions


@timing.timed("fixture")
def prepare_fixture(ctx: StackContext, template, jars_dir) -> dict:
    """Materialise a template's root, then its recipe setup (fixture production)."""
    base = executor.prepare_root(ctx, template.base_state, jars_dir,
                                 table_format=template.fixture_format)
    out = {"root_fixture": template.fixture_name, "base_preparation": base,
           "setup_actions": [a.describe() for a in template.setup]}
    if not template.setup:
        return dict(out, prepared=bool(base.get("prepared")))
    out["note"] = ("fixture production, not coverage; validated against the model by "
                   "the metadata oracle's 'before' facts of the step under test")
    if not base.get("prepared"):
        return dict(out, prepared=False)
    registry = Registry([a.operation_id for a in template.setup])
    state, statements = template.base_state, []
    for action in template.setup:
        adapter = registry.get(action.operation_id)
        statements.extend(adapter.compile(state, action.arg_dict, "A"))
        state = adapter.expected_effect(state, action.arg_dict, "success").state
    if not statements:
        return dict(out, prepared=True)
    jars = jars_service.classpath(jars_dir, ctx.client_release or "")
    run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
    return dict(out, setup_sql=statements, prepared=run.ok,
                stderr_tail=run.stderr.splitlines()[-8:] if not run.ok else [])


class _NotRun(Exception):
    """The case's preconditions on the stack do not hold; its result is already set."""


def run_records(repo: Path, records: list[dict], *, project: str, rest_url: str,
                jars_dir: Path, out_dir: Path, capability_policy: str,
                mutate: bool = False, echo=print, ctx_plan=None) -> list[dict]:
    """Execute manifest lines against one running stack; write one JSON per case.

    Every record must name the stack's server release; the client release is chosen
    per case (a classpath, not a container). Returns the written payloads.
    ``ctx_plan``: an already built planning context for ``capability_policy`` (the
    Phase 4.5 benchmark runs one case per call and builds it once).
    """
    from ..planner import plan as plan_mod

    if ctx_plan is None:
        inputs = plan_mod.load_inputs(repo)
        ctx_plan = atomic_suite.build_context(
            repo, inputs, atomic_suite.Settings(capability_policy=capability_policy))
    elif ctx_plan.settings.capability_policy != capability_policy:
        raise ValueError("ctx_plan was built for another capability policy")
    expectations, expectation_provenance = expected_rejections.load_for_run(repo)
    if not expectation_provenance["registry_committed_at_head"]:
        echo("WARNING: spec/expected_rejections/ differs from HEAD; no rejection will be "
             "graded as expected in this run")
    out_dir.mkdir(parents=True, exist_ok=True)
    payloads = []
    for record in records:
        plan = atomic_suite.materialize(ctx_plan, record)
        t = plan["template"]
        stack = StackContext(project=project, rest_url=rest_url,
                             client_release=record["client"],
                             server_release=record["server"])
        server_attestation = transitions.attest_server(stack, record["server"], repo)
        try:
            prepared = {"prepared": None}
            if not server_attestation["matches_pin"]:
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode="atomic", client=record["client"], server=record["server"],
                    initial_format=t.fixture_format, verdict=executor.INCONCLUSIVE_INFRA,
                    reason=f"the stack does not run server {record['server']} "
                           f"({server_attestation}); case not run (RL-0094)")
                raise _NotRun
            prepared = prepare_fixture(stack, t, jars_dir)
            infra = (executor.preparation_infra_failure(prepared)
                     if not prepared.get("prepared") else None)
            if infra:
                # RL-0155: an unreachable service is not a fixture verdict.
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode="atomic", client=record["client"], server=record["server"],
                    initial_format=t.fixture_format, verdict=executor.INCONCLUSIVE_INFRA,
                    reason=f"the fixture could not be produced: environment failure, {infra}; not graded")
            elif not prepared.get("prepared"):
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode="atomic", client=record["client"], server=record["server"],
                    initial_format=t.fixture_format, verdict=executor.BLOCKED_FIXTURE,
                    reason="the fixture could not be produced; the operation was not run")
            else:
                result = executor.execute_plan(
                    stack, candidate_id=record["candidate_id"], case_id=record["case_id"],
                    mode="atomic", schedule=plan["schedule"], root=t.fixture_state,
                    registry=ctx_plan.registry, evidence=ctx_plan.evidence,
                    jars_dir=jars_dir, repo=repo, initial_format=t.fixture_format,
                    inject_wrong_expectation=mutate, expectations=expectations,
                    expectation_provenance=expectation_provenance,
                    capability_tier=ctx_plan.tier,
                    capability_provenance=capability_files.run_provenance(
                        repo, ctx_plan.evidence_record),
                )
        except _NotRun:
            pass
        except subprocess.TimeoutExpired as exc:
            # RL-0029: a client timeout is this case's INCONCLUSIVE_INFRA, not the run's.
            prepared = {"prepared": None, "timeout_s": exc.timeout}
            result = executor.ExecutionResult(
                case_id=record["case_id"], candidate_id=record["candidate_id"],
                mode="atomic", client=record["client"], server=record["server"],
                initial_format=t.fixture_format, verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"a client call did not finish within {exc.timeout}s; case not graded")
        payload = result.as_dict()
        payload["injected_fault"] = executor._injected_fault()  # Step 9 controls
        payload.update(executor.case_provenance(
            suite="atomic", record=record, repo=repo, jars_dir=jars_dir,
            project=project, rest_url=rest_url, manifest=None, ctx=stack))  # RL-0106
        payload.update(
            kind="atomic", suite="atomic", mutation_test=bool(mutate),
            root_preparation=prepared, workload=plan["workload"].describe(),
            server_attestation=server_attestation,
            provenance=["atomic"], manifest_record=record,
        )
        name = f"atomic_{record['candidate_id']}.json"
        with timing.phase("evidence"):
            (out_dir / name).write_text(
                json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
        payloads.append(payload)
        echo(f"[{result.verdict:26}] {record['client']} x {record['server']} "
             f"{'N/A' if record['initial_format'] is None else 'V%d' % record['initial_format']} "
             f"{plan['workload'].describe()}  ({record['status']})")
    return payloads
