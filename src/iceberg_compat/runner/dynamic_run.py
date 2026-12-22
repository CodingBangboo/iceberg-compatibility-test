"""Run Dynamic-suite tests selected from the manifest (Phase 4 Step 7).

Each test is rebuilt from its manifest line and the workload table
(`dynamic_suite.specify`: the same admission replayed, then checked against the line's
identity). Before the test the stack's catalog server is put on the test's START
release; that reset happens before the root is built and is recorded as setup, never
as a transition of the test. The root is materialised by the starting binaries
(`execute.prepare_root`), then the whole schedule, transitions included, runs through
`execute.execute_plan`: one verdict classifier, the expected-rejection registry bound
to HEAD, the capability tier the plan was admitted under, the independent oracles of
every step, and the state verified at every transition before the next mutation.

``retained`` and ``multi_actor`` plans run their operations in live client
applications (`runner.sessions`); ``fresh`` plans start a new process per step.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from ..adapters import capability as capability_files
from ..planner import dynamic_suite
from ..services import compose
from ..services.state import StackContext
from . import execute as executor
from . import expected_rejections, sessions, timing, transitions


@timing.timed("server_setup")
def _reset_server(stack: StackContext, release: str, repo: Path) -> dict:
    wanted = transitions.server_image_for(release, repo)
    # RL-0090: ask Docker what runs, not the env file (a failed recreate, or another
    # stack's transition, left the file naming an image that was not running).
    current = compose.running_image(stack.rest_container)
    if current == wanted and compose.wait_healthy(stack.rest_container, attempts=3):
        return {"server_reset": False, "image": current}
    evidence = transitions.replace_server(stack, release, repo)
    if not evidence.succeeded:
        raise compose.ComposeError(
            f"setup could not start server {release}: {evidence.as_dict()}")
    return {"server_reset": True, "image": wanted, "evidence": evidence.as_dict(),
            "note": "setup before the root; not a transition of the test"}


def run_records(repo: Path, ctx: dynamic_suite.Context, records: list[dict],
                workloads: dict[str, dict], *, project: str, rest_url: str, jars_dir: Path,
                out_dir: Path, mutate: bool = False, admitted_only: bool = True,
                echo=None) -> list[dict]:
    # Progress lines flush, so a run redirected to a file can be followed live.
    echo = echo or (lambda *a: print(*a, flush=True))
    expectations, expectation_provenance = expected_rejections.load_for_run(repo)
    if not expectation_provenance["registry_committed_at_head"]:
        echo("WARNING: spec/expected_rejections/ differs from HEAD; no rejection will be "
             "graded as expected in this run")
    out_dir.mkdir(parents=True, exist_ok=True)
    payloads = []
    for record in records:
        spec = dynamic_suite.specify(ctx, record, workloads)
        if admitted_only and not spec["executable"]:
            raise ValueError(f"{record['candidate_id']} is {record['status']}: not admitted "
                             "for execution (D11)")
        stack = StackContext(project=project, rest_url=rest_url,
                             client_release=record["client"], server_release=record["server"])
        driver = None
        setup: dict = {}
        try:
            setup = _reset_server(stack, record["server"], repo)
            prepared = executor.prepare_root(stack, spec["root"], jars_dir,
                                             table_format=record["initial_format"])
            infra = (executor.preparation_infra_failure(prepared)
                     if not prepared.get("prepared") else None)
            if infra:
                # RL-0155: an unreachable service is not a fixture verdict.
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode="dynamic", client=record["client"], server=record["server"],
                    initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                    reason=f"the root could not be prepared: environment failure, {infra}; not graded")
            elif not prepared.get("prepared"):
                result = executor.ExecutionResult(
                    case_id=record["case_id"], candidate_id=record["candidate_id"],
                    mode="dynamic", client=record["client"], server=record["server"],
                    initial_format=record["initial_format"], verdict=executor.BLOCKED_FIXTURE,
                    reason="the root could not be prepared; no step was run")
            else:
                if record["session_mode"] in (dynamic_suite.SESSION_RETAINED,
                                              dynamic_suite.SESSION_MULTI):
                    driver = sessions.SessionDriver(
                        stack, jars_dir, record["session_mode"],
                        tag=record["candidate_id"].split(".")[1][:10])
                    driver.start(record["client"])
                result = executor.execute_plan(
                    stack, candidate_id=record["candidate_id"],
                    case_id=record["case_id"] or f"VALIDATION.{record['candidate_id']}",
                    mode="dynamic", schedule=spec["schedule"], root=spec["root"],
                    registry=ctx.registry, evidence=ctx.evidence, jars_dir=jars_dir,
                    repo=repo, initial_format=record["initial_format"],
                    inject_wrong_expectation=mutate, expectations=expectations,
                    expectation_provenance=expectation_provenance,
                    capability_tier=spec["admission_tier"],
                    capability_provenance=capability_files.run_provenance(
                        repo, ctx.stateful.evidence_record),
                    sessions=driver)
        except sessions.SessionError as exc:
            prepared = {"prepared": None}
            result = executor.ExecutionResult(
                case_id=record["case_id"], candidate_id=record["candidate_id"],
                mode="dynamic", client=record["client"], server=record["server"],
                initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"the client session could not be started: {exc}; not graded")
        except compose.ComposeError as exc:
            # RL-0090: the stack could not be put in the record's starting
            # configuration; nothing about Iceberg was observed.
            prepared = {"prepared": None}
            result = executor.ExecutionResult(
                case_id=record["case_id"], candidate_id=record["candidate_id"],
                mode="dynamic", client=record["client"], server=record["server"],
                initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"stack setup failed: {exc}; not graded")
        except subprocess.TimeoutExpired as exc:
            prepared = {"prepared": None, "timeout_s": exc.timeout}
            result = executor.ExecutionResult(
                case_id=record["case_id"], candidate_id=record["candidate_id"],
                mode="dynamic", client=record["client"], server=record["server"],
                initial_format=record["initial_format"], verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"a client call did not finish within {exc.timeout}s; not graded")
        finally:
            session_events = driver.close() if driver is not None else None
        payload = result.as_dict()
        from ..adapters import spark as _spark

        pool = _spark.current_pool()
        payload["injected_fault"] = executor._injected_fault()  # Step 9 controls
        payload.update(executor.case_provenance(
            suite="dynamic", record=record, repo=repo, jars_dir=jars_dir,
            project=project, rest_url=rest_url, manifest=None, ctx=stack))  # RL-0106
        payload.update(kind="dynamic", suite="dynamic", mutation_test=bool(mutate),
                       execution_mode=("pooled applications (D22)" if pool is not None
                                       else "a new spark-sql process per call"),
                       stack_setup=setup, root_preparation=prepared,
                       session_events=session_events,
                       workload=spec["workload"].describe(), manifest_record=record)
        with timing.phase("evidence"):
            (out_dir / f"dynamic_{record['candidate_id']}.json").write_text(
                json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
        payloads.append(payload)
        steps = [s.get("verdict") for s in payload.get("steps") or []]
        echo(f"[{result.verdict:26}] {record['kind']:15} {record['session_mode']:11} "
             f"{record['client']} x {record['server']} V{record['initial_format']} "
             f"{' '.join(record['path'])} @{record['placements']}  steps={steps}")
    return payloads
