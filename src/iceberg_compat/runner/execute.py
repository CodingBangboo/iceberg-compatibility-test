"""Execute a generated plan against the real stack.

The same executor serves atomic, stateful and dynamic plans; the only difference is
whether the schedule contains transitions. Operation SQL comes from the adapters, so
there is no second, hand-written code path for "real" tests.

Two properties this module is responsible for:

* **State is retained, never recreated.** A transition replaces one component and
  nothing else. Verification happens before the next mutation.
* **Attribution is explicit.** A client-local rejection is recorded as such and never
  counted as server evidence (`correctness_verdicts.json#/request_observation_policy`).
"""

from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass, field, replace

from ..adapters import spark
from ..adapters.capability import OBSERVE, probe_admissible
from ..adapters.capability import resolve as resolve_capability
from ..oracles import catalog as catalog_oracle
from ..oracles import metadata_facts
from ..planner.operations import Capability, CapabilityEvidence, Registry
from ..planner.state import PlanningState
from ..services import compose, jars as jars_service, redact, state as state_service
from ..services.attest import compare_rows
from ..services.state import StackContext
from . import reconciliation, timing, transitions
from . import sessions as _sessions
from . import v4_verdicts as verdicts

# Canonical verdicts from phase2/correctness_verdicts.json. Not extended here.
PASS_SUPPORTED = "PASS_SUPPORTED"
PASS_EXPECTED_REJECTION = "PASS_EXPECTED_REJECTION"
FAIL_COMPATIBILITY = "FAIL_COMPATIBILITY"
FAIL_CORRECTNESS = "FAIL_CORRECTNESS"
FAIL_UNSAFE_REJECTION = "FAIL_UNSAFE_REJECTION"
INCONCLUSIVE_INFRA = "INCONCLUSIVE_INFRA"
INCONCLUSIVE_COMMIT = "INCONCLUSIVE_COMMIT"
BLOCKED_CAPABILITY_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
BLOCKED_FIXTURE = "BLOCKED_FIXTURE"
NOT_RUN = "NOT_RUN"
NOT_APPLICABLE = "NOT_APPLICABLE"


@dataclass
class StepResult:
    index: int
    kind: str
    label: str
    verdict: str
    sql: list[str] = field(default_factory=list)
    reason: str = ""
    expected_rows: list[dict] | None = None
    actual_rows: list[dict] | None = None
    comparison: dict | None = None
    request_evidence: dict | None = None
    transition_evidence: dict | None = None
    durability: dict | None = None
    #: The classifier's full output for an operation step (expectation id, claim,
    #: rejection class, mutation and reconciliation evidence, drift).
    grading: dict | None = None
    #: Evidence from an adapter's `observe_success` oracle (Batch A). Omitted from
    #: the record when absent, so records without the hook are unchanged.
    oracle: dict | None = None
    #: RL-0106 (auditor F-10): the client's own output (redacted, capped) for every
    #: step that is not a pass, so a failure can be investigated without a rerun.
    client_output: dict | None = None

    def as_dict(self) -> dict:
        out = dict(self.__dict__)
        if out.get("client_output") is None:
            out.pop("client_output", None)
        if out.get("oracle") is None:
            out.pop("oracle", None)
        return redact.redact_value(out)  # type: ignore[return-value]


#: The executor's opt-in adapter hooks: ONE vocabulary for every family (Phase 4
#: merges of Batches A-E). An adapter without a hook runs exactly as before; every
#: hook can only add a precondition or evidence, never turn a failure into a pass.
#:
#: * ``prepare_runtime(ctx, state, args, classpath)`` (C): build and validate the
#:   fixture before the commit-state capture; ``{"ok": False}`` is BLOCKED_FIXTURE.
#:   Returns the state to continue from and runtime values reaching ``compile`` as
#:   ``args["_runtime"]``.
#: * ``run_statements(ctx, statements, jars)`` (C/A): run a non-SQL program (DataFrame
#:   API) on the same pinned client.
#: * ``observe_success(ctx, before, after, args, run, jars, runtime)`` (A): an oracle
#:   that REPLACES the default full-table read-back (projections, renames, drops).
#:   Returns ``expected``, ``actual``, ``evidence`` and ``established``; an
#:   unestablished oracle is INCONCLUSIVE_INFRA, never a pass.
#: * ``verify_runtime(...)`` (C): an extra success oracle that can only tighten.
#: * ``metadata_expectation(...)`` (B): metadata.json facts, checked after success.
#: * ``verify_rejection(ctx, state, args, run, runtime)`` (E): extra no-mutation
#:   evidence after a rejection; can only add a mutation or make it unestablished.
ADAPTER_HOOKS = ("prepare_runtime", "run_statements", "observe_success",
                 "verify_runtime", "metadata_expectation", "verify_rejection")


def _mutated_expectation(expected: list[dict]) -> list[dict]:
    """WG-13 for a hook oracle: a deliberately wrong expectation, never empty."""
    if not expected:
        return [{"__mutation__": "phantom expected row"}]
    return [dict(expected[0], v=(expected[0].get("v") or 0) + 1)] + expected[1:]


@dataclass
class ExecutionResult:
    case_id: str | None
    candidate_id: str
    mode: str
    client: str
    server: str
    initial_format: int
    steps: list[StepResult] = field(default_factory=list)
    verdict: str = NOT_RUN
    reason: str = ""
    expectation_registry: dict | None = None
    #: Which ``spec/capability/`` evidence and tier resolved every step (D11).
    capability_evidence: dict | None = None

    def as_dict(self) -> dict:
        return {
            "expectation_registry": self.expectation_registry,
            "capability_evidence": self.capability_evidence,
            "case_id": self.case_id,
            "candidate_id": self.candidate_id,
            "mode": self.mode,
            "client": self.client,
            "server": self.server,
            "initial_format": self.initial_format,
            "verdict": self.verdict,
            "reason": self.reason,
            "steps": [s.as_dict() for s in self.steps],
        }


#: Count the WHOLE server log for the request-boundary check (RL-0025). The former
#: ``tail=400`` window saturated once the REST log passed 400 lines: the counts
#: before and after were both 400, so every step read "no request observed at the
#: server", every rejection was labelled client-local, and the capability recorder
#: refused every probe. Found independently by Phase 4 Batches A, B and C.
REQUEST_LOG_TAIL = "all"


#: RL-0149: the REST fixture logs table loads and commits but nothing for namespace
#: and listing endpoints, so those requests were never observed. The fixture is a
#: JdbcCatalog on the stack's Postgres: every request it serves runs SQL there. With
#: the statement log on (infra/compose: log_statement=all, application name in the
#: prefix) the catalog server's own statements carry the JDBC driver's application
#: name; the harness's psql calls carry "psql" and are not counted.
CATALOG_DB_APP_MARKER = "app=PostgreSQL JDBC Driver"


def catalog_db_statement_count(ctx: StackContext) -> int | None:
    """Statement-log lines of the catalog server's own DB session, or None when the
    stack's statement log is not on (the channel is then unavailable, never 0)."""
    log = compose.logs(ctx.db_container, tail=REQUEST_LOG_TAIL)
    if "app=" not in log:
        return None
    return sum(1 for line in log.splitlines() if CATALOG_DB_APP_MARKER in line)


def request_marks(ctx: StackContext) -> dict:
    """Both request channels before an operation."""
    return {"rest_log_lines": len(compose.logs(ctx.rest_container,
                                               tail=REQUEST_LOG_TAIL).splitlines()),
            "catalog_db_statements": catalog_db_statement_count(ctx)}


def _observe_request_boundary(ctx: StackContext, log_before) -> dict:
    """Did the catalog see a request, or did the client reject locally?

    Log-derived, and labelled as such: the REST server's application log, and the
    statements the catalog server ran on its database (RL-0149). It is enough to
    distinguish the two cases the policy cares about, and it is never presented as a
    proxy capture.
    """
    marks = log_before if isinstance(log_before, dict) else {"rest_log_lines": log_before,
                                                             "catalog_db_statements": None}
    lines = compose.logs(ctx.rest_container, tail=REQUEST_LOG_TAIL).splitlines()
    delta = max(0, len(lines) - marks["rest_log_lines"])
    db_before = marks.get("catalog_db_statements")
    db_after = catalog_db_statement_count(ctx) if db_before is not None else None
    db_delta = (max(0, db_after - db_before)
                if db_before is not None and db_after is not None else None)
    return {
        "server_log_lines_added": delta,
        "catalog_db_statements_added": db_delta,
        "request_observed_at_server": delta > 0 or bool(db_delta),
        "observed_by": [name for name, n in (("rest application log", delta),
                                             ("catalog database statements", db_delta))
                        if n],
        "kind": "log-derived correlation (supporting evidence only)",
        "tail": redact.redact_lines(lines[-8:]),
    }


#: A client error that carries the server's HTTP answer. The REST log can miss a
#: request entirely, e.g. Jetty rejects a path ("Suspicious Path Character") before
#: the REST application logs anything; the client still reports the server's 400.
#: These are the Iceberg REST client's own renderings of an HTTP error response
#: (ErrorHandlers), so they cannot come from a client-local rejection (RL-0036).
_SERVER_ANSWERED = re.compile(
    r"Malformed request:"            # BadRequestException (400)
    r"|Service failed: \d{3}"        # ServiceFailureException / CommitStateUnknown (5xx)
    r"|Service unavailable: "        # ServiceUnavailableException (503)
    r"|Not authorized: |Forbidden: " # 401 / 403
)


def _server_answered(messages: list[str]) -> str | None:
    """The first client message line that reports an HTTP response from the server."""
    for line in messages or []:
        if _SERVER_ANSWERED.search(line):
            return line[:300]
    return None


def execute_plan(
    ctx: StackContext,
    *,
    candidate_id: str,
    case_id: str | None,
    mode: str,
    schedule: tuple[tuple[str, object], ...],
    root: PlanningState,
    registry: Registry,
    evidence: CapabilityEvidence,
    jars_dir,
    repo,
    initial_format: int,
    inject_wrong_expectation: bool = False,
    expectations: verdicts.Registry | None = None,
    expectation_provenance: dict | None = None,
    capability_tier: str = OBSERVE,
    capability_provenance: dict | None = None,
    sessions=None,
) -> ExecutionResult:
    """Run one compiled schedule end to end.

    ``sessions`` (Step 7, `runner.sessions.SessionDriver`, started by the caller): the
    retained or multi-actor lane. Operation statements then run in the driver's live
    client application(s); without it every step is a fresh process (the fresh lane).

    Every operation is graded by the one D9 classifier (`v4_verdicts.classify_step`)
    and the case by its `fold` (open item O1). ``expectations`` is the expected-
    rejection registry from ``spec/expected_rejections/`` as loaded for this run
    (`expected_rejections.load_for_run`); without it nothing is expected, so no step
    can be PASS_EXPECTED_REJECTION. ``expectation_provenance`` is recorded verbatim.

    ``capability_tier`` must be the tier the plan was admitted under, so each step's
    capability is resolved exactly as admission resolved it
    (`adapters.capability.resolve`). ``capability_provenance`` (which evidence files,
    their sha256 and entry counts, the policy) is recorded with the tier.
    """
    if expectations is None:
        expectations = verdicts.Registry(expectations=[], sha256=None)
    if expectation_provenance is None:
        expectation_provenance = {
            "registry_committed_at_head": None,
            "note": "no registry supplied by the caller; nothing was expected",
            "registry_sha256": None,
        }
    result = ExecutionResult(
        case_id=case_id,
        candidate_id=candidate_id,
        mode=mode,
        client=ctx.client_release or "",
        server=ctx.server_release or "",
        initial_format=initial_format,
    )
    state = replace(root, client_pin=ctx.client_release, server_pin=ctx.server_release)
    current_client = ctx.client_release or ""
    suffix_blocked = False
    captured_before: state_service.StateObservation | None = None

    for index, (kind, item) in enumerate(schedule, start=1):
        if suffix_blocked:
            label = item.describe() if hasattr(item, "describe") else str(item)
            result.steps.append(
                StepResult(index, kind, label, NOT_RUN,
                           reason="dependent suffix of a blocked or failed step")
            )
            continue

        # ---------------- transitions ----------------
        if kind == "transition":
            transition = item
            captured_before = state_service.capture(ctx, state.namespace, state.table_name)
            direction = transition.direction
            lane_ok = True
            try:
                if direction.endswith("restart_control"):
                    transition_evidence, lane_ok = _restart_control(
                        ctx, transition, repo, jars_dir, current_client, sessions)
                elif direction.endswith("actor_join"):
                    transition_evidence = _actor_join(sessions, transition, jars_dir)
                    current_client = transition.to_pin
                    ctx = replace(ctx, client_release=transition.to_pin)
                elif direction.endswith("actor_return"):
                    transition_evidence = _actor_return(sessions, transition, state)
                    current_client = transition.to_pin
                    ctx = replace(ctx, client_release=transition.to_pin)
                elif transition.component == "server":
                    with timing.phase("transition"):
                        evidence_obj = transitions.replace_server(
                            ctx, transition.to_pin, repo, from_release=transition.from_pin
                        )
                    ctx = replace(ctx, server_release=transition.to_pin)
                    transition_evidence = evidence_obj.as_dict()
                    if not evidence_obj.succeeded:
                        # RL-0090: the replacement itself failed (compose error, not
                        # ready, container not replaced or not the pinned image). That
                        # is the stack, not Iceberg: no durability verdict, no suffix.
                        result.steps.append(StepResult(
                            index, "transition", transition.describe(), INCONCLUSIVE_INFRA,
                            reason="server replacement not attested (replaced="
                                   f"{evidence_obj.replaced}, ready={evidence_obj.readiness}, "
                                   f"running={evidence_obj.image_running}, expected="
                                   f"{evidence_obj.image_expected}, errors="
                                   f"{evidence_obj.errors}); dependent suffix not run",
                            transition_evidence=transition_evidence))
                        suffix_blocked = True
                        continue
                    if sessions is not None:
                        # Retained lane: the SAME client application must survive.
                        transition_evidence.update(sessions.after_server_transition())
                        lane_ok = transition_evidence["client_application_retained"]
                else:
                    # A client replacement is a new process with a different pinned
                    # runtime; nothing about the server or the state changes.
                    current_client = transition.to_pin
                    ctx = replace(ctx, client_release=transition.to_pin)
                    if sessions is not None:
                        # A live application cannot change its classpath: the lane's
                        # client is replaced by a new application at the new pin.
                        sessions.close()
                        sessions.start(transition.to_pin)
                    transition_evidence = _client_runtime_evidence(
                        ctx, transition, jars_dir, current_client)
            except _sessions.SessionError as exc:
                result.steps.append(StepResult(
                    index, "transition", transition.describe(), INCONCLUSIVE_INFRA,
                    reason=f"client session failure: {exc}; dependent suffix not run"))
                suffix_blocked = True
                continue

            after = state_service.capture(ctx, state.namespace, state.table_name)
            if (inject_wrong_expectation and _mutation_target() == "transition"
                    and not any(s.kind == "transition" for s in result.steps)):
                # RL-0108: perturb what the durability oracle expects (one snapshot
                # id) so the control proves the transition oracle detects it.
                captured_before = _mutated_observation(captured_before)
            durability = state_service.compare(
                captured_before, after, expect_new_snapshots=False
            )
            runtime_ok = transition_evidence.get("effective_runtime_matches_pin", True) and lane_ok
            capture_errors = list(getattr(captured_before, "errors", None) or []) + list(
                getattr(after, "errors", None) or [])
            if any(c.get("check") == "table.absent_before_and_after" and c.get("passed")
                   for c in durability.get("checks") or []):
                # RL-0139: the table is absent on both sides (dropped or purged before
                # the transition); its 404 is that consistent absence, not a failure to
                # observe. Any other capture error still makes the observation unmade.
                capture_errors = [e for e in capture_errors if not (
                    str(e).startswith("table load:") and "HTTP 404" in str(e))]
            # RL-0090: a pin that did not take effect (or a lane that lost its retained
            # application) is a harness/stack failure; only lost or altered table state
            # across a verified replacement is a correctness failure.
            if capture_errors and runtime_ok:
                # RL-0117 (auditor E-04): an observation that could not be made is an
                # unestablished durability oracle, not lost state.
                verdict = INCONCLUSIVE_INFRA
                reason = ("the durability observation could not be made: "
                          + "; ".join(map(str, capture_errors))[:300])
            elif not durability["passed"] and runtime_ok:
                verdict, reason = FAIL_CORRECTNESS, "state changed across the transition"
            elif not runtime_ok:
                verdict = INCONCLUSIVE_INFRA
                reason = ("transition not attested: the pinned runtime or the retained "
                          "application was not observed after the replacement")
            else:
                verdict, reason = (PASS_SUPPORTED,
                                   "state verified before any post-transition mutation")
            if verdict != PASS_SUPPORTED:
                suffix_blocked = True
            result.steps.append(
                StepResult(
                    index, "transition", transition.describe(), verdict,
                    reason=reason,
                    transition_evidence=transition_evidence,
                    durability=durability,
                )
            )
            state = replace(
                state,
                client_pin=ctx.client_release,
                server_pin=ctx.server_release,
                session_mode="fresh",
            )
            continue

        # ---------------- operations ----------------
        action = item
        adapter = registry.get(action.operation_id)
        if adapter is None:
            # Not executed: no adapter exists. NOT_RUN, not NOT_APPLICABLE, so the
            # case can never fold to a pass (RL-0004).
            result.steps.append(
                StepResult(index, "operation", action.describe(), NOT_RUN,
                           reason="NO_ADAPTER: no adapter for this operation "
                                  "(Phase 4 implementation gap, not an Iceberg result)")
            )
            suffix_blocked = True
            continue

        args = action.arg_dict
        # RL-0108: which step a mutation control perturbs (first operation by default).
        mutate_here = inject_wrong_expectation and _mutation_target() in (
            "first" if not any(s.kind == "operation" for s in result.steps) else "",
            "last" if not any(k == "operation" for k, _ in schedule[index:]) else "")
        structural = adapter.structural_precondition(state, args)
        from ..planner.admission import tier_for_step  # A-P4-11, same rule as admission

        capability = resolve_capability(adapter, state, args, evidence,
                                        tier_for_step(capability_tier, structural))
        last_operation = not any(k == "operation" for k, _ in schedule[index:])
        probe = (
            probe_admissible(capability, capability_tier, last_operation=last_operation,
                             adapter=adapter, state=state, evidence=evidence)
            and not structural.is_expected_negative
        )
        if capability.is_blocking and not probe:
            result.steps.append(
                StepResult(index, "operation", action.describe(),
                           BLOCKED_CAPABILITY_UNKNOWN, reason=capability.reason)
            )
            suffix_blocked = True
            continue

        # Optional adapter hook (Phase 4 Batch C, RL-C-001): produce and validate the
        # operation's fixture, and bind runtime identities (snapshot ids) from
        # metadata.json, BEFORE the commit-state capture below. A fixture that does
        # not validate is never used: the step is BLOCKED_FIXTURE. Adapters without
        # the hook are untouched.
        prepared = None
        prepare = getattr(adapter, "prepare_runtime", None)
        if prepare is not None:
            with timing.phase("fixture"):
                prepared = prepare(ctx, state, args,
                                   jars_service.classpath(jars_dir, current_client))
            if not prepared.get("ok"):
                result.steps.append(
                    StepResult(index, "operation", action.describe(), BLOCKED_FIXTURE,
                               reason=prepared.get("reason", "fixture not prepared"),
                               grading={"runtime_preparation": prepared.get("evidence")})
                )
                suffix_blocked = True
                continue
            state = prepared["state"]
            args = dict(args, _runtime=prepared["runtime"])

        expect_rejection = (
            structural.is_expected_negative
            or capability.capability is Capability.KNOWN_UNSUPPORTED
        )
        outcome = "expected_rejection" if expect_rejection else "success"
        effect = adapter.expected_effect(state, args, outcome)
        if effect.state is None:
            result.steps.append(
                StepResult(index, "operation", action.describe(),
                           BLOCKED_CAPABILITY_UNKNOWN, reason="effect model unknown")
            )
            suffix_blocked = True
            continue
        # The model to verify against if the operation SUCCEEDS. For a step the
        # planner expected to be rejected this is the success model, which may be
        # unknown; a success is then graded as capability drift, never as a pass.
        success_state = (
            adapter.expected_effect(state, args, "success").state
            if expect_rejection else effect.state
        )
        # A probe carries no prior claim (D13): success with correct data is
        # PASS_SUPPORTED; an unregistered rejection stays BLOCKED, as in the V4 lane.
        claimed = (
            None if probe
            else verdicts.CLAIM_REJECTION if expect_rejection else verdicts.CLAIM_SUPPORTED
        )

        statements = adapter.compile(state, args, action.actor)
        jars = jars_service.classpath(jars_dir, current_client)
        fault = _injected_fault()
        if fault == "corrupt-sql":
            statements = list(statements[:-1]) + [statements[-1] + " )STEP9_INJECTED("]
        elif fault == "drop-fixture":
            clear_leftover_table(ctx, state.namespace, state.table_name)
        # Commit-state evidence BEFORE the attempt, from sources the client cannot
        # touch (catalog DB row, metadata.json, object listing). Needed to grade any
        # rejection: a rejection is never graded without a no-mutation check.
        before = reconciliation.capture_commit_state(ctx, state.table_name, state.namespace)
        if (not before.get("errors") and state.table.exists
                and before.get("table_exists") is False):
            # RL-0105: the model says the table this step acts on exists; the catalog
            # database says it does not. The fixture is invalid, so whatever the
            # operation does next says nothing about Iceberg (it would otherwise be
            # graded as a rejection of a SUPPORTED step).
            result.steps.append(StepResult(
                index, "operation", action.describe(), BLOCKED_FIXTURE, sql=statements,
                reason="fixture does not match the model: the table the step acts on "
                       "is absent from the catalog database; the operation was not run",
                grading={"fixture_check": {"model_table_exists": True,
                                           "catalog_db_pointer": None}}))
            suffix_blocked = True
            continue
        observed_format = before.get("format_version")
        if (not before.get("errors") and state.table.exists and observed_format
                and state.table.format_version
                and observed_format != state.table.format_version):
            # RL-0109 (auditor A-03): the step would be graded, and recorded as
            # capability evidence, at the model's format while the table is at
            # another one.
            result.steps.append(StepResult(
                index, "operation", action.describe(), BLOCKED_FIXTURE, sql=statements,
                reason=f"fixture is at format V{observed_format}, the cell is "
                       f"V{state.table.format_version}; the operation was not run",
                grading={"fixture_check": {"model_format": state.table.format_version,
                                           "observed_format": observed_format}}))
            suffix_blocked = True
            continue
        if fault == "stop-rest-before-operation":
            subprocess.run(["docker", "stop", ctx.rest_container],
                           capture_output=True, timeout=120)
        # Opt-in metadata oracle (Phase 4 Batch B): adapters that predict metadata
        # facts (field ids, spec ids, sort orders, format) declare
        # `metadata_expectation`; the pre-state is captured here so the fixture is
        # validated before use and deltas can be computed. Others: unchanged.
        metadata_hook = getattr(adapter, "metadata_expectation", None)
        metadata_before = (
            metadata_facts.capture(ctx, state.namespace, state.table_name)
            if metadata_hook is not None else None
        )
        log_before = request_marks(ctx)
        # Optional adapter hook (RL-C-001): an operation whose surface is not spark-sql
        # (the DataFrame API) supplies its own runner; everything else is unchanged.
        runner = getattr(adapter, "run_statements", None)
        session_evidence = None
        try:
            with timing.phase("operation"):
                if runner is not None:
                    run = runner(ctx, statements, jars)
                    if sessions is not None:
                        session_evidence = {"lane": sessions.mode, "note": (
                            "adapter-specific runner: its own client process, not the "
                            "lane's live application")}
                elif sessions is not None:
                    run, session_evidence = sessions.run_sql(list(statements))
                else:
                    run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";",
                                        jars)
        except _sessions.SessionError as exc:
            result.steps.append(StepResult(
                index, "operation", action.describe(), INCONCLUSIVE_INFRA, sql=statements,
                reason=f"client session failure: {exc}; dependent suffix not run"))
            suffix_blocked = True
            continue
        except subprocess.TimeoutExpired as exc:
            # RL-0029: a client that outlives its timeout is an infrastructure outcome
            # for THIS step, never a crash of the whole run. Only the `docker exec`
            # client was killed: the spark-sql process inside the container may still
            # be running and could commit later, so the state captured now is recorded
            # but not used to grade the step.
            after = reconciliation.capture_commit_state(ctx, state.table_name, state.namespace)
            result.steps.append(StepResult(
                index, "operation", action.describe(), INCONCLUSIVE_INFRA,
                sql=statements,
                reason=(f"the client did not finish within {exc.timeout}s; the in-container "
                        "process may still be running, so the commit outcome is not "
                        "graded; dependent suffix not run"),
                request_evidence=_observe_request_boundary(ctx, log_before),
                grading={"timeout_s": exc.timeout,
                         # RL-0107: confirmed gone, or the stack is suspect.
                         "in_container_process_killed": getattr(
                             exc, "in_container_process_killed", None),
                         "state_at_timeout": reconciliation.reconcile(before, after)},
            ))
            suffix_blocked = True
            continue
        request_evidence = _observe_request_boundary(ctx, log_before)
        if session_evidence is not None:
            request_evidence["session"] = session_evidence
        table_format = state.table.format_version

        if run.ok:
            expected = actual = comparison = None
            data_correct: bool | None = None
            observed = None
            observe = getattr(adapter, "observe_success", None)
            if success_state is not None and observe is not None:
                # Batch A: the adapter's own oracle replaces the default read-back.
                with timing.phase("oracle"):
                    observed = observe(ctx, state, success_state, args, run, jars,
                                       (prepared or {}).get("runtime"))
                expected = observed["expected"]
                if mutate_here:
                    expected = _mutated_expectation(expected)
                actual = observed["actual"]
                comparison = compare_rows(expected, actual)
                data_correct = bool(comparison["match"])
                if observed.get("established") is False:
                    # A source the oracle needs was unreadable: never a pass, and
                    # (RL-0093) never a correctness failure either -- the comparison
                    # it would rest on was not made.
                    result.steps.append(StepResult(
                        index, "operation", action.describe(), INCONCLUSIVE_INFRA,
                        sql=statements,
                        reason="an independent oracle source was unreadable",
                        expected_rows=expected, actual_rows=actual,
                        comparison=comparison, request_evidence=request_evidence,
                        oracle=observed.get("evidence"),
                    ))
                    suffix_blocked = True
                    continue
            elif success_state is not None:
                expected = success_state.table.rows.as_dicts()
                if mutate_here and expected:
                    # Mutation test (WG-13): a deliberately wrong expectation must be
                    # caught.
                    expected = [dict(expected[0], v=(expected[0].get("v") or 0) + 1)] + expected[1:]
                # Verify against the independently predicted model, not a Spark
                # read-back of itself. A step whose own statement is a JSON-row
                # query is graded on ITS answer, even an empty one (RL-0093: an empty
                # answer from the live client used to be replaced by the harness's
                # own fresh re-read, a false pass in the retained lanes). Others are
                # verified by a follow-up read whose failure is never compared as [].
                if _returns_json_rows(statements) or run.rows:
                    actual = run.rows
                else:
                    with timing.phase("oracle"):
                        reread = spark.run_sql(
                            ctx.spark_container,
                            f"SELECT {spark.json_row(*success_state.table.schema.names())} "
                            f"FROM {state.namespace}.{state.table_name};",
                            jars,
                        )
                    if not reread.ok and not verdicts.read_failure_is_iceberg(
                            reread.stderr, reread.returncode):
                        result.steps.append(StepResult(
                            index, "operation", action.describe(), INCONCLUSIVE_INFRA,
                            sql=statements, expected_rows=expected,
                            reason="the follow-up read that verifies this step failed "
                                   "without an Iceberg answer; not graded",
                            request_evidence=request_evidence,
                            oracle={"follow_up_read_failed": True,
                                    "returncode": reread.returncode,
                                    "causes": verdicts.exception_summary(
                                        reread.stderr or "")[:8]}))
                        suffix_blocked = True
                        continue
                    actual = reread.rows
                    if not reread.ok:
                        # An Iceberg exception reading the table this operation just
                        # produced: an observation, kept with its cause.
                        actual = [{"__read_failed__": True,
                                   "causes": verdicts.exception_summary(
                                       reread.stderr or "")[:4]}]
                comparison = compare_rows(expected, actual)
                data_correct = bool(comparison["match"])
            metadata_check = None
            if metadata_hook is not None and success_state is not None:
                metadata_expected = metadata_hook(state, success_state, args)
                if mutate_here:
                    # The mutation test perturbs this oracle too; it must be caught.
                    metadata_expected = dict(
                        metadata_expected,
                        after=metadata_facts.mutate(metadata_expected.get("after") or {}))
                metadata_check = metadata_facts.evaluate(
                    metadata_expected, metadata_before,
                    metadata_facts.capture(ctx, state.namespace, state.table_name))
                metadata_check["expected"] = metadata_expected
                if metadata_check.get("established") is False:
                    # RL-0112: the metadata source was unreadable: not graded.
                    result.steps.append(StepResult(
                        index, "operation", action.describe(), INCONCLUSIVE_INFRA,
                        sql=statements, reason="the metadata oracle's source was "
                        "unreadable: " + metadata_check.get("reason", ""),
                        request_evidence=request_evidence,
                        grading={"metadata_oracle": metadata_check},
                        client_output=_client_output(run)))
                    suffix_blocked = True
                    continue
                if not metadata_check["passed"]:
                    data_correct = False
            # Optional adapter hook (RL-C-001): an independent state oracle (for the
            # history families: snapshot log, refs, parents from metadata.json in
            # object storage). It can only make the step stricter: a failed check makes
            # the data oracle disagree, never the reverse.
            state_oracle = None
            verify = getattr(adapter, "verify_runtime", None)
            if verify is not None and success_state is not None:
                with timing.phase("oracle"):
                    state_oracle = verify(ctx, state, success_state, args, run, prepared)
                if state_oracle.get("passed") is not True:
                    data_correct = False
            graded = verdicts.classify_step(
                operation=action.operation_id, client=current_client,
                server=ctx.server_release or "", succeeded=True, messages=[],
                registry=expectations, data_correct=data_correct,
                table_format=table_format, claimed=claimed,
                args={k: v for k, v in args.items() if k != "_runtime"},
            )
            if state_oracle is not None:
                graded["state_oracle"] = state_oracle
            if prepared is not None:
                graded["runtime_preparation"] = prepared.get("evidence")
            verdict = graded["verdict"]
            if metadata_check is not None:
                graded["metadata_oracle"] = metadata_check
            if verdict != PASS_SUPPORTED:
                # RL-0106: commit-state evidence on the success path too (pointer,
                # snapshots, objects before and after), from the client-independent
                # sources.
                after_state = reconciliation.capture_commit_state(
                    ctx, state.table_name, state.namespace)
                graded["commit_state"] = {
                    "before": before, "after": after_state,
                    "reconciliation": reconciliation.reconcile(before, after_state)}
            result.steps.append(
                StepResult(
                    index, "operation", action.describe(), verdict, sql=statements,
                    reason=graded.get("reason", ""), expected_rows=expected,
                    actual_rows=actual, comparison=comparison,
                    request_evidence=request_evidence, grading=graded,
                    oracle=(observed or {}).get("evidence"),
                    client_output=(None if verdict == PASS_SUPPORTED
                                   else _client_output(run)),
                )
            )
            if verdict == PASS_SUPPORTED:
                state = success_state  # type: ignore[assignment]
            else:
                suffix_blocked = True
            continue

        # ---- rejected: grade from independent evidence, never from the exit code
        messages = verdicts.exception_summary((run.stderr or "") + "\n" + (run.stdout or ""))
        answered = _server_answered(messages)
        if answered and not request_evidence["request_observed_at_server"]:
            # RL-0036: the server answered although its application log shows nothing
            # (e.g. a Jetty-level 400). The request reached the server.
            request_evidence = dict(
                request_evidence, request_observed_at_server=True,
                server_response_in_client_error=answered,
                kind=request_evidence["kind"] + "; server HTTP response in the client error",
            )
        if fault == "stop-db-after-operation":
            subprocess.run(["docker", "stop", ctx.db_container],
                           capture_output=True, timeout=120)
        after = reconciliation.capture_commit_state(ctx, state.table_name, state.namespace)
        reconciled = reconciliation.reconcile(
            before, after, statements=list(statements),
            failing_index=reconciliation.failing_statement_index(
                list(statements), (run.stderr or "") + "\n" + (run.stdout or "")))
        after_rows = None
        rows_comparison = None
        rows_changed: bool | None = None
        # The unchanged state a safe rejection must leave (Batch A): the adapter's
        # rejection effect, which for an adapter that built a validated fixture
        # includes that fixture. For every other adapter it IS ``state``.
        baseline = adapter.expected_effect(state, args, "expected_rejection").state or state
        # Phase 4.5 (RL-0133): in a multi-statement step whose EARLIER statements
        # committed (each statement is its own transaction), "unchanged" means the state
        # those statements left, not the state before the step. Only the adapter knows
        # it (`rejection_baseline`); without the hook the pre-step rows cannot be the
        # baseline, so no row comparison is made and the per-statement reconciliation
        # (the failing statement added no snapshot) is the no-mutation evidence.
        level = reconciled.get("statement_level") or {}
        rows_not_compared = None
        if level.get("earlier_statements_moved_pointer") or \
                level.get("earlier_snapshots_expected"):
            hook = getattr(adapter, "rejection_baseline", None)
            hooked = hook(state, args, level["failing_index"]) if hook else None
            if hooked is not None:
                baseline = hooked
            else:
                rows_not_compared = (
                    "earlier statements of this step committed; the adapter states no "
                    "baseline for them, so the pre-step rows are not the unchanged state")
        if baseline.table.exists and rows_not_compared is None:
            with timing.phase("oracle"):
                read = spark.run_sql(
                    ctx.spark_container,
                    f"SELECT {spark.json_row(*baseline.table.schema.names())} "
                    f"FROM {baseline.namespace}.{baseline.table_name};",
                    jars,
                )
            if read.ok:
                after_rows = read.rows
                rows_comparison = compare_rows(baseline.table.rows.as_dicts(), read.rows)
                rows_changed = not rows_comparison["match"]
        mutation = reconciliation.mutation_from(reconciled, rows_changed=rows_changed)
        if rows_not_compared is not None:
            mutation = dict(mutation, rows_not_compared=rows_not_compared)
            if reconciled.get("outcome") != reconciliation.ABORTED and \
                    mutation.get("mutated") is False:
                mutation["mutated"] = None
        elif baseline.table.exists and rows_changed is None:
            # RL-0101 (F-06) as corrected by RL-0119: the read-back failed. When the
            # authoritative evidence says ABORTED (pointer, snapshot set and objects
            # unchanged) the rows cannot have changed -- they are a function of that
            # state -- so "no mutation" stands; this is what lets a READ the client
            # cannot perform (S8-F11) be graded at all. Otherwise it is unestablished.
            mutation = dict(mutation, rows_unreadable="the no-mutation row read-back failed")
            if reconciled.get("outcome") != reconciliation.ABORTED and \
                    mutation.get("mutated") is False:
                mutation["mutated"] = None
        # Optional adapter hook (Phase 4 Batch E, RL-E-001), the rejection-side twin of
        # verify_runtime: the check above covers the base table, but an operation whose
        # target is something else (a view, an import target, a stream source) adds its
        # own independent no-mutation evidence. It can only add a mutation, or make
        # "no mutation" unestablished; it never clears a mutation found above. An
        # adapter without the hook, or one returning None, changes nothing.
        verify_rejection = getattr(adapter, "verify_rejection", None)
        with timing.phase("oracle"):
            extra = (verify_rejection(ctx, state, args, run, prepared)
                     if verify_rejection is not None else None)
        if extra is not None:
            mutation = dict(mutation, family_oracle=extra)
            if extra.get("mutated") is True:
                mutation["mutated"] = True
            elif extra.get("mutated") is None and mutation.get("mutated") is False:
                mutation["mutated"] = None
        graded = verdicts.classify_step(
            operation=action.operation_id, client=current_client,
            server=ctx.server_release or "", succeeded=False, messages=messages,
            registry=expectations, mutation=mutation, reconciliation=reconciled,
            table_format=table_format, claimed=claimed,
            args={k: v for k, v in args.items() if k != "_runtime"},
            infra=_infra_check(ctx, run, messages),
            claim_basis=capability.basis if claimed == verdicts.CLAIM_SUPPORTED else None,
        )
        verdict = graded["verdict"]
        reason = graded.get("reason", "")
        if not request_evidence["request_observed_at_server"]:
            # A client-local rejection tells us nothing about the server.
            reason += (
                " [client-local rejection: no catalog request was observed, so this "
                "is NOT evidence about server behaviour]"
            )
        graded["exception_summary"] = messages
        if prepared is not None:
            graded["runtime_preparation"] = prepared.get("evidence")
        result.steps.append(
            StepResult(
                index, "operation", action.describe(), verdict, sql=statements,
                reason=reason, expected_rows=baseline.table.rows.as_dicts()
                if baseline.table.exists else None,
                actual_rows=after_rows, comparison=rows_comparison,
                request_evidence=request_evidence, grading=graded,
                client_output=_client_output(run),
            )
        )
        if verdict != PASS_EXPECTED_REJECTION:
            suffix_blocked = True
        else:
            # A safe rejection leaves the state where it was, including any fixture
            # the step built (which is real).
            state = baseline

    # One fold for every suite (O1): failures first, then unreconciled commits,
    # blocked, not-run, expected rejection, supported. A case containing an expected
    # rejection is never reported as supported, and a case with an unexecuted step
    # never folds to a pass.
    verdicts_seen = [s.verdict for s in result.steps]
    result.verdict = verdicts.fold(verdicts_seen) if verdicts_seen else NOT_RUN
    result.reason = _FOLD_REASON.get(result.verdict, "")
    result.expectation_registry = expectation_provenance
    result.capability_evidence = dict(
        capability_provenance
        or {"source": None, "note": "no capability provenance supplied by the caller"},
        tier=capability_tier,
    )
    return result


_FOLD_REASON = {
    FAIL_COMPATIBILITY: "at least one step failed",
    FAIL_CORRECTNESS: "at least one step failed",
    FAIL_UNSAFE_REJECTION: "at least one step failed",
    INCONCLUSIVE_COMMIT: "a commit outcome could not be reconciled; artifacts preserved",
    BLOCKED_CAPABILITY_UNKNOWN: "blocked on unknown capability; suffix not executed",
    BLOCKED_FIXTURE: "a fixture did not validate before use; suffix not executed",
    NOT_RUN: "plan did not complete",
    PASS_EXPECTED_REJECTION: (
        "every executed step passed and at least one was a registered expected "
        "rejection; this does NOT establish feature support"),
    PASS_SUPPORTED: "every step passed",
}


#: The empty root's only step (RL-0095), recorded in exported plans for replay.
HARNESS_EMPTY_ROOT = ("-- HARNESS (catalog database, not the client under test): delete "
                      "every catalog row of namespace {namespace} and its children, then "
                      "verify the namespace is absent")


def root_statements(root: PlanningState, *, table_format: int) -> list[str]:
    """The SQL that materialises a root fixture (pure; also used by the plan export).

    Uses the SAME adapters and arguments that `initial_state(seeded=True)` models, so
    the abstract root and the real root cannot drift apart. A drop precedes creation
    so a case starts from a known state rather than inheriting a previous run's table.
    """
    from ..planner.operations import CreateTable, _literal
    from ..planner.state import PlanningState as _PS
    from ..planner.workloads import BASE_COMMIT_BATCHES

    if not root.table.exists:
        if not root.table.namespace_exists:
            # Empty-catalog root (RL-0095): the namespace must NOT exist, as the model
            # says. It is cleared harness-side (`clear_namespace`), not by the client;
            # before Step 9 this root created it, so the NS.create that opens every
            # empty-root history did nothing and passed vacuously. The exported plan
            # names the harness action; no client statement is run.
            return [HARNESS_EMPTY_ROOT.format(namespace=root.namespace)]
        # Namespace root: the namespace exists, the table does not.
        return [f"CREATE NAMESPACE IF NOT EXISTS {root.namespace}",
                f"DROP TABLE IF EXISTS {root.namespace}.{root.table_name}"]
    statements = [
        f"CREATE NAMESPACE IF NOT EXISTS {root.namespace}",
        f"DROP TABLE IF EXISTS {root.namespace}.{root.table_name}",
    ]
    state = _PS(namespace=root.namespace, table_name=root.table_name)
    create = CreateTable()
    args = {"format_version": table_format}
    statements.extend(create.compile(state, args, "A"))
    effect = create.expected_effect(state, args, "success")
    assert effect.state is not None
    state = effect.state

    columns = state.table.schema.names()
    fq = f"{root.namespace}.{root.table_name}"
    for batch in BASE_COMMIT_BATCHES:
        values = ", ".join(
            "(" + ", ".join(_literal(dict(row).get(c)) for c in columns) + ")"
            for row in batch
        )
        statements.append(f"INSERT INTO {fq} VALUES {values}")
    return statements


def _root_causes(stderr: str) -> list[str]:
    from ..adapters.families._dataplane import root_causes
    return root_causes(stderr)


def preparation_infra_failure(prepared: dict) -> str | None:
    """RL-0155: the environment failure a failed root/fixture preparation shows, or None.

    A preparation that failed because a service of the stack was unreachable (its
    container gone, as after an OOM kill) says nothing about the fixture: it is
    INCONCLUSIVE_INFRA, never BLOCKED_FIXTURE.
    """
    lines: list[str] = []
    for key in ("root_causes", "stderr_tail"):
        lines += [str(x) for x in prepared.get(key) or ()]
    for key in ("leftover_cleared", "namespace_cleared"):
        err = (prepared.get(key) or {}).get("error")
        if err:
            lines.append(str(err))
    return verdicts.infrastructure_failure(lines)


def clear_leftover_sql(namespace: str, table: str) -> str:
    def lit(v: str) -> str:
        return "'" + str(v).replace("'", "''") + "'"
    return (f"DELETE FROM iceberg_tables WHERE table_namespace = {lit(namespace)} "
            f"AND table_name = {lit(table)} RETURNING metadata_location")


@timing.timed("cleanup")
def clear_leftover_table(ctx: StackContext, namespace: str, table: str) -> dict:
    """Remove the previous case's table from the catalog, client-independently (RL-0087).

    The root's own ``DROP TABLE IF EXISTS`` runs in the client UNDER TEST, which must
    load the table first. A table another release wrote may be unloadable by it
    (MEASURED: client 1.12.0 cannot parse a snapshot frozen main wrote at V4, so its
    DROP fails), which made a case's outcome depend on the previous case's writer. The
    harness owns the catalog database, so it deletes the row there; the files stay in
    object storage as orphans, exactly as a non-purging DROP leaves them.
    """
    completed = subprocess.run(
        ["docker", "exec", ctx.db_container, "psql", "-U", "iceberg", "-d",
         "iceberg_catalog", "-At", "-c", clear_leftover_sql(namespace, table)],
        capture_output=True, text=True, timeout=60)
    return {"method": "catalog database row delete (harness-owned; not the system "
                      "under test)",
            "ok": completed.returncode == 0,
            "removed_pointers": [l for l in completed.stdout.splitlines()
                                 if l.startswith("s3://")],
            "error": None if completed.returncode == 0 else completed.stderr.strip()[:300]}


def _psql(ctx: StackContext, sql: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "exec", ctx.db_container, "psql", "-U", "iceberg", "-d",
         "iceberg_catalog", "-At", "-c", sql],
        capture_output=True, text=True, timeout=60)


def clear_namespace_sql(namespace: str) -> str:
    """Every catalog row of ``namespace`` and its children (JDBC catalog schema)."""
    lit = "'" + namespace.replace("'", "''") + "'"
    child = "'" + namespace.replace("'", "''").replace("%", r"\%").replace("_", r"\_") \
        + ".%'"
    return (f"DELETE FROM iceberg_tables WHERE table_namespace = {lit} OR "
            f"table_namespace LIKE {child}; "
            f"DELETE FROM iceberg_namespace_properties WHERE namespace = {lit} OR "
            f"namespace LIKE {child};")


@timing.timed("cleanup")
def clear_namespace(ctx: StackContext, namespace: str) -> dict:
    """Harness-side removal of a namespace and everything in it (RL-0095). Files stay
    in object storage as orphans, as with the table cleanup of RL-0087."""
    done = _psql(ctx, clear_namespace_sql(namespace))
    return {"method": "catalog database row delete (harness-owned)",
            "ok": done.returncode == 0,
            "error": None if done.returncode == 0 else done.stderr.strip()[:300]}


def namespace_absent(ctx: StackContext, namespace: str) -> bool:
    lit = "'" + namespace.replace("'", "''") + "'"
    done = _psql(ctx, f"SELECT (SELECT count(*) FROM iceberg_tables WHERE "
                      f"table_namespace = {lit}) + (SELECT count(*) FROM "
                      f"iceberg_namespace_properties WHERE namespace = {lit})")
    return done.returncode == 0 and done.stdout.strip() == "0"


@timing.timed("fixture")
def prepare_root(
    ctx: StackContext, root: PlanningState, jars_dir, *, table_format: int
) -> dict:
    """Materialise the root fixture in the real system (`root_statements`)."""
    jars = jars_service.classpath(jars_dir, ctx.client_release or "")
    statements = root_statements(root, table_format=table_format)
    cleared = clear_leftover_table(ctx, root.namespace, root.table_name)
    if not root.table.exists and not root.table.namespace_exists:
        # RL-0095: the empty root is the absence of the namespace, made and then
        # verified from the catalog database (not through the client under test).
        removed = clear_namespace(ctx, root.namespace)
        absent = namespace_absent(ctx, root.namespace)
        return {"root_fixture": "empty", "prepared": bool(cleared["ok"] and removed["ok"]
                                                          and absent),
                "leftover_cleared": cleared, "namespace_cleared": removed,
                "namespace_absent_verified": absent, "sql": statements}
    if not root.table.exists:
        run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
        # RL-0095: a namespace root whose SQL failed is not prepared.
        return {"root_fixture": "namespace", "prepared": bool(run.ok and cleared["ok"]),
                "leftover_cleared": cleared, "sql": statements,
                "root_causes": _root_causes(run.stderr) if not run.ok else []}

    run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
    return {
        "root_fixture": "base",
        "leftover_cleared": cleared,
        "prepared": bool(run.ok and cleared["ok"]),
        "sql": statements,
        "stderr_tail": run.stderr.splitlines()[-8:] if not run.ok else [],
        # RL-0085: the tail is stack frames; the root causes are what attribute it.
        "root_causes": _root_causes(run.stderr) if not run.ok else [],
    }


#: Step 9 attribution controls (instruction 7): faults injected on purpose so the
#: framework can be shown to attribute them correctly. Set ONLY by the audit's control
#: runs, never by a suite; every result records it (``injected_fault``).
FAULT_ENV = "ICEBERG_COMPAT_INJECT_FAULT"
FAULTS = ("corrupt-sql", "drop-fixture", "stop-rest-before-operation",
          "stop-db-after-operation")


def _injected_fault() -> str | None:
    import os

    fault = os.environ.get(FAULT_ENV) or None
    if fault is not None and fault not in FAULTS:
        raise ValueError(f"unknown injected fault {fault!r}; known {FAULTS}")
    return fault


#: RL-0106: how much of a failing step's client output a result keeps.
OUTPUT_CAP = 64 * 1024


def _client_output(run) -> dict:
    """The failing client's own stdout/stderr (full stack trace included), redacted
    and capped from the END (the cause and the trace are at the end of a long log)."""
    def tail(text: str | None, cap: int) -> str:
        text = text or ""
        return text if len(text) <= cap else "[...truncated...]\n" + text[-cap:]
    return {"returncode": getattr(run, "returncode", None),
            "stderr": redact.redact_text(tail(getattr(run, "stderr", ""), OUTPUT_CAP)),
            "stdout": redact.redact_text(tail(getattr(run, "stdout", ""), OUTPUT_CAP // 4))}


_JAR_DIGESTS: dict = {}


def _jar_digests(jars_dir, release: str) -> dict:
    """sha256 of every jar the client classpath for ``release`` loads (cached)."""
    import hashlib
    from pathlib import Path as _P

    key = (str(jars_dir), release)
    if key not in _JAR_DIGESTS:
        folder = _P(jars_dir) / release
        _JAR_DIGESTS[key] = {
            jar.name: hashlib.sha256(jar.read_bytes()).hexdigest()
            for jar in sorted(folder.glob("*.jar"))} if folder.is_dir() else {}
        # C01: the pinned support jars are on every client's classpath too (their
        # sha256 is pinned and verified by jars.verify; recorded, not re-hashed).
        for j in jars_service.client_support_jars():
            _JAR_DIGESTS[key][f"{jars_service.SUPPORT_DIR}/{j['file']}"] = j["sha256"]
    return _JAR_DIGESTS[key]


def case_provenance(*, suite: str, record: dict, repo, jars_dir, project: str,
                    rest_url: str, manifest: str | None, ctx: StackContext) -> dict:
    """RL-0106: what a later reader needs to replay one result: pins as they were,
    the code revision, and the exact command."""
    import subprocess as _sp

    head = _sp.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True,
                   text=True).stdout.strip() or None
    dirty = bool(_sp.run(["git", "-C", str(repo), "status", "--porcelain", "--",
                          "src", "spec"], capture_output=True, text=True).stdout.strip())
    import re as _re

    clients = {record.get("client")}
    for label in record.get("path") or []:  # dynamic: every client the path runs
        if str(label).startswith(("client", "actor")):
            clients.update(_re.findall(r"main-[0-9a-f]+|\d+\.\d+\.\d+", str(label)))
    clients = sorted(clients - {None})
    pins = {
        "client_jars": {c: _jar_digests(jars_dir, c) for c in clients},
        "server_release": record.get("server"),
        "server_image_running": compose.running_image(ctx.rest_container),
    }
    selector = ("--case-id " + record["case_id"]) if record.get("case_id") \
        else ("--candidate-id " + record["candidate_id"])
    sub = {"atomic": "atomic-suite", "stateful": "stateful-suite",
           "dynamic": "dynamic-suite"}[suite]
    command = (f"PYTHONPATH=src iceberg-compat {sub} run "
               + (f"--manifest {manifest} " if manifest else "")
               + f"{selector} --server {record.get('server')} --project <isolated project> "
               "--rest-url <its REST url>")
    return {"pins": pins, "replay": {
        "git_head": head, "worktree_dirty_src_or_spec": dirty, "command": command,
        "note": "render-env --project <P> --output infra/compose/.env.<P>, start the "
                "stack with the record's server, then run the command; the exported "
                "plan (export --candidate-id) carries the same steps"}}


MUTATION_TARGET_ENV = "ICEBERG_COMPAT_MUTATE_AT"


def _mutation_target() -> str:
    """RL-0108 (auditors C-04, E-07): where --mutate perturbs an expectation:
    ``first`` operation (the original behaviour), ``last`` operation, or the first
    ``transition``'s durability oracle."""
    import os

    target = os.environ.get(MUTATION_TARGET_ENV, "first")
    if target not in ("first", "last", "transition"):
        raise ValueError(f"unknown mutation target {target!r}")
    return target


def _mutated_observation(observation):
    """A copy of a durability observation whose first snapshot id is wrong: the
    pre-transition fact `state_service.compare` checks (snapshot_ids)."""
    from dataclasses import replace as _rep

    table = dict(observation.table)
    ids = list(table.get("snapshot_ids") or [])
    table["snapshot_ids"] = ([-1] + ids[1:]) if ids else [-1]
    return _rep(observation, table=table)


def _returns_json_rows(statements) -> bool:
    """The step's own last statement is a query emitting json_row() rows."""
    last = (list(statements) or [""])[-1].strip()
    return last.upper().startswith("SELECT TO_JSON(STRUCT(")


def _infra_check(ctx: StackContext, run, messages: list[str]) -> dict:
    """RL-0092: was the environment intact when this step was rejected?

    The signature comes from the raw output (Docker, JVM, transport); liveness asks
    Docker whether the client and server containers still run and the catalog whether
    it still answers /v1/config. Recorded for every rejection, so a reviewer can see
    the stack was up when a rejection was graded as an Iceberg outcome.
    """
    raw = [line for line in ((run.stderr or "") + "\n" + (run.stdout or "")).splitlines()
           if line.strip()]
    signature = verdicts.infrastructure_failure(messages + raw[-200:], run.returncode)
    containers = {name: compose.is_running(name)
                  for name in (ctx.spark_container, ctx.rest_container)}
    catalog = _catalog_answers(ctx.rest_url)
    alive = all(containers.values()) and catalog
    return {"signature": signature, "alive": alive, "returncode": run.returncode,
            "containers_running": containers, "catalog_config_answered": catalog}


def _catalog_answers(rest_url: str) -> bool:
    import urllib.request

    try:
        with urllib.request.urlopen(f"{rest_url.rstrip('/')}/v1/config", timeout=10) as r:
            return r.status == 200
    except Exception:  # noqa: BLE001 - any failure to answer is "not answering"
        return False


# ----------------------------------------------------------------- Step 7 lanes

@timing.timed("transition")
def _client_runtime_evidence(ctx: StackContext, transition, jars_dir, release: str) -> dict:
    """Attest that a client pin change took effect, from a new process.

    Without this a client "upgrade" that silently reused the old jars would still pass.
    A stable release is attested by its version, a build from a pinned commit (the
    frozen main) by that commit (Step 7: its version string is a snapshot label).
    """
    build = spark.effective_iceberg_build(
        ctx.spark_container, jars_service.classpath(jars_dir, release))
    expected = jars_service.expected_runtime(jars_dir, release)
    # RL-0114 (auditor E-10): the jars the new process loads match their pins.
    jar_problems = jars_service.verify(jars_dir, release)
    return {
        "component": "iceberg_client_release",
        "from_pin": transition.from_pin,
        "to_pin": transition.to_pin,
        "mechanism": "new client process with a different pinned runtime jar",
        "server_untouched": True,
        "effective_runtime_reported": build.get("version"),
        "effective_runtime_commit": build.get("commit"),
        "effective_runtime_expected": expected,
        "effective_runtime_matches_pin": (not jar_problems) and jars_service.runtime_matches(
            expected, build.get("version"), build.get("commit")),
        "jar_checksum_problems": jar_problems,
        "attestation_note": (
            "jar checksum is the authority; the version string or commit corroborates it "
            "(CAP-VERSION-REPORT: 1.9.0 could report 'unknown')"
        ),
    }


@timing.timed("transition")
def _restart_control(ctx: StackContext, transition, repo, jars_dir, current_client,
                     sessions) -> tuple[dict, bool]:
    """TPL.SERVER-RESTART / TPL.CLIENT-RESTART at the same pin: 0 binary transitions."""
    if transition.component == "server":
        evidence_obj = transitions.replace_server(
            ctx, transition.to_pin, repo, from_release=transition.from_pin)
        evidence = evidence_obj.as_dict()
        evidence["control"] = "same-pin server restart (not a binary transition)"
        ok = evidence_obj.succeeded  # RL-0090: replaced, ready AND the pinned image
        if sessions is not None:
            evidence.update(sessions.after_server_transition())
            ok = ok and evidence["client_application_retained"]
        return evidence, ok
    pool = spark.current_pool()
    pooled_before = None
    if pool is not None:
        # D22: a restart control must get a genuinely new application.
        jars = jars_service.classpath(jars_dir, current_client)
        pooled_before = pool.application_for(ctx.spark_container, jars)
        pool.restart(ctx.spark_container, jars)
    evidence = _client_runtime_evidence(ctx, transition, jars_dir, current_client)
    if pool is not None:
        evidence["pooled_application_before"] = pooled_before
        evidence["pooled_application_after"] = pool.application_for(ctx.spark_container, jars)
    evidence.update(
        control="same-pin client restart (not a binary transition)",
        mechanism="a new client process at the same pinned runtime; every later step "
                  "of the fresh lane also runs in a new process")
    if sessions is not None:
        before = sessions.session.application_id
        sessions.close()
        sessions.start(current_client)
        after = sessions.session.application_id
        evidence.update(application_before=before, application_after=after)
        return evidence, bool(before and after and before != after)
    return evidence, True


@timing.timed("transition")
def _actor_join(sessions, transition, jars_dir) -> dict:
    if sessions is None or sessions.mode != "multi_actor":
        raise _sessions.SessionError("a multi-actor plan needs a multi_actor session driver")
    joined = sessions.join(transition.to_pin)
    matches = sessions.session.matches(jars_dir)
    return {
        "component": "iceberg_client_release", "lane": "multi_actor",
        "from_pin": transition.from_pin, "to_pin": transition.to_pin,
        "mechanism": "a second live client application at to_pin joins; the first "
                     "stays live (two simultaneously active Spark clients, no replacement)",
        **joined,
        "effective_runtime_matches_pin": bool(
            matches and joined["both_live"] and joined["distinct_applications"]),
    }


@timing.timed("transition")
def _actor_return(sessions, transition, state) -> dict:
    """The first actor acts again, in its own still-live application, and reads."""
    if sessions is None or sessions.mode != "multi_actor":
        raise _sessions.SessionError("a multi-actor plan needs a multi_actor session driver")
    back = sessions.back()
    check = None
    if state.table.exists:
        read, _ = sessions.run_sql([
            f"SELECT {spark.json_row(*state.table.schema.names())} "
            f"FROM {state.namespace}.{state.table_name}"])
        check = (compare_rows(state.table.rows.as_dicts(), read.rows) if read.ok
                 else {"match": False, "error": (read.stderr or "")[:600]})
    return {
        "component": "iceberg_client_release", "lane": "multi_actor",
        "from_pin": transition.from_pin, "to_pin": transition.to_pin,
        "mechanism": "the first client application, live throughout, reads the table "
                     "the second one changed",
        **back,
        "closing_read_by_first_actor": check,
        "effective_runtime_matches_pin": bool(
            back["a_still_live"] and (check is None or check.get("match"))),
    }
