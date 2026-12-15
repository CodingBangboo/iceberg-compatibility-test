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

from dataclasses import dataclass, field, replace

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..planner.operations import Capability, CapabilityEvidence, Registry
from ..planner.state import PlanningState
from ..services import compose, jars as jars_service, redact, state as state_service
from ..services.attest import compare_rows
from ..services.state import StackContext
from . import transitions

# Canonical verdicts from phase2/correctness_verdicts.json. Not extended here.
PASS_SUPPORTED = "PASS_SUPPORTED"
PASS_EXPECTED_REJECTION = "PASS_EXPECTED_REJECTION"
FAIL_COMPATIBILITY = "FAIL_COMPATIBILITY"
FAIL_CORRECTNESS = "FAIL_CORRECTNESS"
FAIL_UNSAFE_REJECTION = "FAIL_UNSAFE_REJECTION"
INCONCLUSIVE_INFRA = "INCONCLUSIVE_INFRA"
INCONCLUSIVE_COMMIT = "INCONCLUSIVE_COMMIT"
BLOCKED_CAPABILITY_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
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

    def as_dict(self) -> dict:
        return redact.redact_value(dict(self.__dict__))  # type: ignore[return-value]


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

    def as_dict(self) -> dict:
        return {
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


def _observe_request_boundary(ctx: StackContext, log_before: int) -> dict:
    """Did the catalog see a request, or did the client reject locally?

    Log-derived, and labelled as such. It is enough to distinguish the two cases the
    policy cares about, and it is never presented as a proxy capture.
    """
    lines = compose.logs(ctx.rest_container, tail=400).splitlines()
    delta = max(0, len(lines) - log_before)
    return {
        "server_log_lines_added": delta,
        "request_observed_at_server": delta > 0,
        "kind": "log-derived correlation (supporting evidence only)",
        "tail": redact.redact_lines(lines[-8:]),
    }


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
) -> ExecutionResult:
    """Run one compiled schedule end to end."""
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
            if transition.component == "server":
                evidence_obj = transitions.replace_server(
                    ctx, transition.to_pin, repo, from_release=transition.from_pin
                )
                ctx = replace(ctx, server_release=transition.to_pin)
                transition_evidence = evidence_obj.as_dict()
            else:
                # A client replacement is a new process with a different pinned
                # runtime; nothing about the server or the state changes.
                current_client = transition.to_pin
                ctx = replace(ctx, client_release=transition.to_pin)
                # Attest that the pin change actually took effect. Without this a
                # client "upgrade" that silently reused the old jars would still pass.
                reported = spark.effective_iceberg_version(
                    ctx.spark_container, jars_service.classpath(jars_dir, current_client)
                )
                transition_evidence = {
                    "component": "iceberg_client_release",
                    "from_pin": transition.from_pin,
                    "to_pin": transition.to_pin,
                    "mechanism": "new client process with a different pinned runtime jar",
                    "server_untouched": True,
                    "effective_runtime_reported": reported,
                    "effective_runtime_matches_pin": reported == transition.to_pin,
                    "attestation_note": (
                        "jar checksum is the authority; the version string corroborates "
                        "it (CAP-VERSION-REPORT: 1.9.0 could report 'unknown')"
                    ),
                }

            after = state_service.capture(ctx, state.namespace, state.table_name)
            durability = state_service.compare(
                captured_before, after, expect_new_snapshots=False
            )
            runtime_ok = transition_evidence.get("effective_runtime_matches_pin", True)
            verdict = (
                PASS_SUPPORTED if (durability["passed"] and runtime_ok) else FAIL_CORRECTNESS
            )
            if verdict != PASS_SUPPORTED:
                suffix_blocked = True
            result.steps.append(
                StepResult(
                    index, "transition", transition.describe(), verdict,
                    reason="state verified before any post-transition mutation",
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
            result.steps.append(
                StepResult(index, "operation", action.describe(), NOT_APPLICABLE,
                           reason="no adapter (Phase 4 gap)")
            )
            suffix_blocked = True
            continue

        args = action.arg_dict
        structural = adapter.structural_precondition(state, args)
        capability = adapter.capability(state, args, evidence)
        if capability.is_blocking:
            result.steps.append(
                StepResult(index, "operation", action.describe(),
                           BLOCKED_CAPABILITY_UNKNOWN, reason=capability.reason)
            )
            suffix_blocked = True
            continue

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

        statements = adapter.compile(state, args, action.actor)
        jars = jars_service.classpath(jars_dir, current_client)
        log_before = len(compose.logs(ctx.rest_container, tail=400).splitlines())
        run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
        request_evidence = _observe_request_boundary(ctx, log_before)

        predicted = effect.state
        expected = predicted.table.rows.as_dicts()
        if inject_wrong_expectation and expected:
            # Mutation test (WG-13): a deliberately wrong expectation must be caught.
            expected = [dict(expected[0], v=(expected[0].get("v") or 0) + 1)] + expected[1:]

        if expect_rejection:
            # A rejection must actually happen, and must leave state untouched.
            if run.ok:
                verdict = FAIL_COMPATIBILITY
                reason = "expected a safe rejection but the operation succeeded"
                suffix_blocked = True
            else:
                after_rows = spark.run_sql(
                    ctx.spark_container,
                    f"SELECT {spark.json_row(*state.table.schema.names())} "
                    f"FROM {state.namespace}.{state.table_name};",
                    jars,
                )
                comparison = compare_rows(state.table.rows.as_dicts(), after_rows.rows)
                if comparison["match"]:
                    verdict = PASS_EXPECTED_REJECTION
                    reason = (
                        "rejected with no committed change; this does NOT establish "
                        "feature support"
                    )
                else:
                    verdict = FAIL_UNSAFE_REJECTION
                    reason = "rejection left the table mutated"
                    suffix_blocked = True
                result.steps.append(
                    StepResult(
                        index, "operation", action.describe(), verdict, sql=statements,
                        reason=reason, expected_rows=state.table.rows.as_dicts(),
                        actual_rows=after_rows.rows, comparison=comparison,
                        request_evidence=request_evidence,
                    )
                )
                state = predicted
                continue
            result.steps.append(
                StepResult(index, "operation", action.describe(), verdict,
                           sql=statements, reason=reason,
                           request_evidence=request_evidence)
            )
            continue

        if not run.ok:
            # Distinguish a client-local rejection from a server-side one: the former
            # tells us nothing about the server.
            local = not request_evidence["request_observed_at_server"]
            verdict = FAIL_COMPATIBILITY
            reason = (
                "client-local rejection: no catalog request was observed, so this is "
                "NOT evidence about server behaviour"
                if local
                else "operation failed after a catalog request was observed"
            )
            result.steps.append(
                StepResult(index, "operation", action.describe(), verdict,
                           sql=statements, reason=reason,
                           request_evidence=request_evidence,
                           actual_rows=None)
            )
            suffix_blocked = True
            continue

        # Verify against the independently predicted model, not a Spark read-back of
        # itself. Only read steps return rows; others are verified by a follow-up read.
        if run.rows:
            actual = run.rows
        else:
            read_back = spark.run_sql(
                ctx.spark_container,
                f"SELECT {spark.json_row(*predicted.table.schema.names())} "
                f"FROM {state.namespace}.{state.table_name};",
                jars,
            )
            actual = read_back.rows
        comparison = compare_rows(expected, actual)
        verdict = PASS_SUPPORTED if comparison["match"] else FAIL_CORRECTNESS
        if not comparison["match"]:
            suffix_blocked = True
        result.steps.append(
            StepResult(
                index, "operation", action.describe(), verdict, sql=statements,
                expected_rows=expected, actual_rows=actual, comparison=comparison,
                request_evidence=request_evidence,
            )
        )
        state = predicted

    verdicts = [s.verdict for s in result.steps]
    if any(v.startswith("FAIL") for v in verdicts):
        result.verdict = next(v for v in verdicts if v.startswith("FAIL"))
        result.reason = "at least one step failed"
    elif any(v == BLOCKED_CAPABILITY_UNKNOWN for v in verdicts):
        result.verdict = BLOCKED_CAPABILITY_UNKNOWN
        result.reason = "blocked on unknown capability; suffix not executed"
    elif any(v == NOT_RUN for v in verdicts):
        result.verdict = NOT_RUN
        result.reason = "plan did not complete"
    elif verdicts:
        result.verdict = (
            PASS_EXPECTED_REJECTION
            if all(v == PASS_EXPECTED_REJECTION for v in verdicts)
            else PASS_SUPPORTED
        )
    return result


def prepare_root(
    ctx: StackContext, root: PlanningState, jars_dir, *, table_format: int
) -> dict:
    """Materialise the root fixture in the real system.

    Uses the SAME adapters and arguments that `initial_state(seeded=True)` models, so
    the abstract root and the real root cannot drift apart. A drop precedes creation
    so a case starts from a known state rather than inheriting a previous run's table.
    """
    from ..planner.operations import CreateTable, _literal
    from ..planner.state import PlanningState as _PS
    from ..planner.workloads import BASE_COMMIT_BATCHES

    if not root.table.exists:
        # Empty-catalog root: only ensure nothing is left over from a prior case.
        jars = jars_service.classpath(jars_dir, ctx.client_release or "")
        spark.run_sql(
            ctx.spark_container,
            f"CREATE NAMESPACE IF NOT EXISTS {root.namespace};\n"
            f"DROP TABLE IF EXISTS {root.namespace}.{root.table_name};",
            jars,
        )
        return {"root_fixture": "empty", "prepared": True}

    jars = jars_service.classpath(jars_dir, ctx.client_release or "")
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

    run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
    return {
        "root_fixture": "base",
        "prepared": run.ok,
        "sql": statements,
        "stderr_tail": run.stderr.splitlines()[-8:] if not run.ok else [],
    }
