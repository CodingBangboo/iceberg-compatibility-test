"""Operation adapter vocabulary and base classes.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3, so that adapter
families can live in their own modules (``adapters/families/<family>.py``) and be
developed in parallel. ``planner/operations.py`` re-exports every name here, so all
existing imports keep working. The original module documentation follows.

Operation adapters: the semantic interface the planner consumes.

Three concepts are kept strictly separate, per the addendum section 4. Conflating
them is the main way a framework like this starts lying:

1. **Structural applicability** -- does this make semantic sense in this state?
   INSERT needs a table. A deliberately invalid operation is an explicit negative
   variant, never an admitted success.
2. **Version capability** -- can this client, server and table format actually do it?
   Evidence-backed supported / known-unsupported / unknown.
3. **Expected outcome and effect** -- success, safe rejection, or unresolved.

``UNKNOWN`` is never promoted to "expected rejection" and never advances a predicted
success path. That rule is enforced in `expected_effect` and tested in WG-07/WG-10.

Operation IDs are the real ones from `spec/phase1/operations.json`. An operation with
no adapter is a Phase 4 implementation gap, recorded as `NO_ADAPTER` -- explicitly not
an unsupported Iceberg feature.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
from typing import Callable, Iterable, Protocol

from ..planner.state import (
    ArtifactExpectation,
    PlanningState,
    SchemaModel,
    TableState,
    TypedMultiset,
)


class Applicability(str, Enum):
    APPLICABLE = "APPLICABLE"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    UNKNOWN = "UNKNOWN"
    #: Structurally invalid on purpose: a safe-negative test with its own oracle.
    EXPECTED_NEGATIVE = "EXPECTED_NEGATIVE"

#: The draft table format (P4-07). Documentation claims never apply at it; see
#: `BaseAdapter.capability` and `adapters.v4_standing`.
DRAFT_FORMAT = 4


class Capability(str, Enum):
    SUPPORTED = "SUPPORTED"
    KNOWN_UNSUPPORTED = "KNOWN_UNSUPPORTED"
    UNKNOWN = "UNKNOWN"
    BLOCKED_ARTIFACT = "BLOCKED_ARTIFACT"
    BLOCKED_FIXTURE = "BLOCKED_FIXTURE"
    #: Adapter not implemented yet. A Phase 4 gap, not a compatibility statement.
    NO_ADAPTER = "NO_ADAPTER"

@dataclass(frozen=True)
class Decision:
    applicability: Applicability
    reason: str = ""

    @property
    def is_applicable(self) -> bool:
        return self.applicability is Applicability.APPLICABLE

    @property
    def is_unknown(self) -> bool:
        return self.applicability is Applicability.UNKNOWN

    @property
    def is_expected_negative(self) -> bool:
        return self.applicability is Applicability.EXPECTED_NEGATIVE

@dataclass(frozen=True)
class CapabilityDecision:
    capability: Capability
    reason: str = ""
    evidence: str = ""
    #: Where the decision comes from, when it is recorded evidence: ``measured``,
    #: ``spec_text`` or ``explicit_guard_in_source`` (``spec/capability/`` entries).
    #: Empty for an adapter's own documentation claim. The "measured" admission tier
    #: (D11, A-P4-1) admits only ``basis == "measured"`` support.
    basis: str = ""
    #: D20: True only when the measured tier turned an otherwise admissible SUPPORTED
    #: claim into UNKNOWN because no measured record exists for this exact cell. Such a
    #: step is blocked *pending atomic evidence*; every other UNKNOWN is a genuine
    #: unknown (applicability, effect or capability).
    pending_measurement: bool = False

    @property
    def is_supported(self) -> bool:
        return self.capability is Capability.SUPPORTED

    @property
    def is_blocking(self) -> bool:
        return self.capability in {
            Capability.UNKNOWN,
            Capability.BLOCKED_ARTIFACT,
            Capability.BLOCKED_FIXTURE,
            Capability.NO_ADAPTER,
        }

@dataclass(frozen=True)
class Effect:
    """Predicted state after the operation, or an explicit unresolved marker."""

    state: PlanningState | None
    outcome: str = "success"  # success | expected_rejection
    unknown: bool = False
    reason: str = ""

    @property
    def is_unknown(self) -> bool:
        return self.unknown or self.state is None

@dataclass(frozen=True)
class BoundAction:
    """One operation with concrete, canonically ordered arguments."""

    operation_id: str
    args: tuple[tuple[str, object], ...] = ()
    actor: str = "A"

    @property
    def arg_dict(self) -> dict:
        return dict(self.args)

    def describe(self) -> str:
        if not self.args:
            return self.operation_id
        rendered = ",".join(f"{k}={v}" for k, v in self.args)
        return f"{self.operation_id}({rendered})"

def bind(operation_id: str, args: dict | None = None, actor: str = "A") -> BoundAction:
    return BoundAction(operation_id, tuple(sorted((args or {}).items())), actor)

class OperationAdapter(Protocol):
    operation_id: str

    def parameter_domain(self, state: PlanningState, policy) -> Iterable[dict]: ...
    def structural_precondition(self, state: PlanningState, args: dict) -> Decision: ...
    def capability(self, state: PlanningState, args: dict, evidence) -> CapabilityDecision: ...
    def expected_effect(self, state: PlanningState, args: dict, outcome: str) -> Effect: ...
    def compile(self, state: PlanningState, args: dict, actor: str) -> list[str]: ...
    def independent_oracle(self, before: PlanningState, after: PlanningState, outcome: str) -> dict: ...

def _fq(state: PlanningState) -> str:
    return f"{state.namespace}.{state.table_name}"

def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"

class BaseAdapter:
    """Default behaviour. Subclasses override only what differs.

    The default capability is UNKNOWN, not SUPPORTED: an adapter must *claim*
    support with a reason, so a new adapter cannot accidentally assert capability
    it has no evidence for.
    """

    operation_id = "BASE"
    #: Minimum table format this operation needs, from the inventory where known.
    minimum_format: int | None = None
    #: Formats this adapter actually has evidence for. Outside this set its
    #: `declare_capability` claim does NOT apply and the decision falls back to the
    #: evidence ledger, which defaults to UNKNOWN.
    #:
    #: This exists because the synthetic-format test caught adapters claiming
    #: "supported on all in-scope formats" for a format nobody had ever tested. An
    #: adapter must not be able to vouch for a format it has never seen.
    #:
    #: Format 4 is in range, but as a draft format no documentation claim applies there
    #: (`DRAFT_FORMAT`): its standing as a probe comes from the V4-R01 operation audit.
    evidenced_formats: tuple[int, ...] | None = (1, 2, 3, 4)
    #: Pattern tags this operation contributes to (addendum section 5.1).
    tags: tuple[str, ...] = ()
    #: True only for a genuinely non-table operation: the requested table format does
    #: not reach it (namespaces, catalog configuration and listing, views, whose
    #: metadata has its own format). The atomic suite (Phase 4 Step 5) registers such
    #: an operation once per release pair with format N/A, instead of once per table
    #: format, and never counts N/A as format coverage (guide 5.1).
    format_independent: bool = False
    # D17's blanket `search_excluded` flag was removed by D19 (user, 2026-12-16):
    # every adapter is eligible for the generated-history search. What replaces it is
    # per-state and justified: `model_contract` (where this adapter's model and
    # bindings are valid) and `successor_limitation` (where the state after it is not
    # modelled). Both are recorded in the generation ledger, never silently skipped.

    def parameter_domain(self, state: PlanningState, policy) -> Iterable[dict]:
        return [{}]

    def model_contract(self, state: PlanningState, args: dict) -> str | None:
        """Why this adapter's model does NOT hold in ``state``, or None when it does.

        Distinct from `structural_precondition`, which is about Iceberg semantics
        ("INSERT needs a table"). A contract violation is a limitation of this
        harness: the adapter's statements, fixture or oracle were written for states
        of a certain shape (base column names, an unpartitioned table, a free branch
        name), and outside it the predicted effect would be wrong or the fixture
        would fail. The search prunes such a step and records the reason as
        unexplored coverage; it is never reported as an Iceberg result. The
        default is "valid everywhere the structural precondition admits".
        """
        return None

    def successor_limitation(self, state: PlanningState, args: dict) -> str | None:
        """Why the state AFTER this step is not modelled faithfully, or None.

        The step itself is predicted correctly, so a history may END with it, but
        nothing may be built on its predicted successor (for example REPLACE TABLE
        resets the schema's required flags and the partition spec, which the model
        does not track). The search records each such leaf.
        """
        return None

    def evidence_state(self, state: PlanningState, args: dict) -> PlanningState:
        """The state capability evidence is keyed against (Step 6, RL-0069).

        Evidence is keyed by the table format the step acts at. Before a create there
        is no table (format None), so a create is keyed by the format it creates (its
        ``format_version`` argument, else the history's initial format), as the
        atomic recorder keys its passing create probe. A format-independent operation
        is recorded for any format (key format None), which matches every state.
        """
        if state.table.format_version is not None:
            return state
        fmt = args.get("format_version") or state.initial_format
        if fmt is None:
            return state
        from dataclasses import replace as _replace
        return state.with_table(_replace(state.table, format_version=int(fmt)))

    def structural_precondition(self, state: PlanningState, args: dict) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        return Decision(Applicability.APPLICABLE)

    def capability(self, state: PlanningState, args: dict, evidence) -> CapabilityDecision:
        """Template method. Subclasses override `declare_capability`, not this.

        The format floor is enforced here so it cannot be bypassed. An earlier
        version let a subclass override `capability` wholesale and silently claim
        support for a V2-only operation on a V1 table; a WG-07 test caught it.
        """
        current = state.table.format_version
        if self.minimum_format is not None and current is not None:
            if current < self.minimum_format:
                return CapabilityDecision(
                    Capability.KNOWN_UNSUPPORTED,
                    f"requires table format >= {self.minimum_format}, table is V{current}",
                    evidence="spec/phase1/operations.json format_constraint",
                )
        if (
            self.evidenced_formats is not None
            and current is not None
            and current not in self.evidenced_formats
        ):
            # Outside the evidenced range the adapter has no standing to claim
            # anything; defer to the ledger, which is UNKNOWN unless told otherwise.
            return evidence.lookup(self.operation_id, state)
        claim = self.declare_capability(state, args, evidence)
        if (current == DRAFT_FORMAT and claim.capability is Capability.SUPPORTED
                and claim.basis != "measured"
                and not getattr(self, "format_independent", False)
                and not self.structural_precondition(state, args).is_expected_negative):
            # P4-07 / RL-0080: a documentation claim is written for the adopted formats;
            # at the draft format only recorded evidence speaks. (A structural
            # expected-negative step claims no support: its contract is a safe
            # rejection graded through the D9 registry, so it is left alone.)
            found = evidence.lookup(self.operation_id, state)
            if found.capability is Capability.UNKNOWN:
                return replace(found, reason=(
                    f"{found.reason}; V4 is a draft format: the adopted-format claim "
                    f"({claim.reason or 'unstated'}) is not evidence at V4 (P4-07)"))
            return found
        return claim

    def declare_capability(
        self, state: PlanningState, args: dict, evidence
    ) -> CapabilityDecision:
        """Default: UNKNOWN. An adapter must claim support explicitly, with a reason."""
        return evidence.lookup(self.operation_id, state)

    def expected_effect(self, state: PlanningState, args: dict, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            # Safe rejection: state is unchanged. Asserting "no forbidden committed
            # change" is the whole point of the negative lane.
            return Effect(state, outcome="expected_rejection")
        return Effect(None, unknown=True, reason=f"{self.operation_id} has no effect model")

    def compile(self, state: PlanningState, args: dict, actor: str) -> list[str]:
        raise NotImplementedError(self.operation_id)

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows": after.table.rows.as_dicts() if after and after.table else None,
            "format_version": after.table.format_version if after else None,
            "schema_field_ids": [f.field_id for f in after.table.schema.fields] if after else None,
            "snapshot_count": len(after.table.snapshot_history) if after else None,
        }

@dataclass(frozen=True)
class CapabilityKey:
    """Evidence is keyed by more than the operation.

    handover section 3 specifies
    ``CapabilityKey = {operation_id, actor_pin, server_pin, format, feature_mode,
    backend}``. ``None`` means "any", so a single entry can cover a whole release or
    a whole format while a more specific entry still wins.
    """

    operation_id: str
    client: str | None = None
    server: str | None = None
    table_format: int | None = None

    def specificity(self) -> int:
        return sum(
            1 for value in (self.client, self.server, self.table_format)
            if value is not None
        )

    def matches(self, operation_id: str, state: PlanningState) -> bool:
        if self.operation_id != operation_id:
            return False
        if self.client is not None and self.client != state.client_pin:
            return False
        if self.server is not None and self.server != state.server_pin:
            return False
        if self.table_format is not None and self.table_format != state.table.format_version:
            return False
        return True

class CapabilityEvidence:
    """Capability lookup with an explicit default of UNKNOWN.

    The default matters: "we have no evidence" must never read as "supported", and
    must never be converted into "expected rejection"
    (`correctness_verdicts.json#/support_rule`).

    Entries may be keyed by a bare operation id (meaning "any binding") or by a
    `CapabilityKey` that pins client, server and/or table format. The most specific
    matching entry wins, which is what lets a new table format supply mock capability
    without touching the planner.
    """

    def __init__(
        self, overrides: dict[str | CapabilityKey, CapabilityDecision] | None = None,
        v4_standing=None,
    ) -> None:
        self._overrides: dict[CapabilityKey, CapabilityDecision] = {}
        for key, decision in (overrides or {}).items():
            self.set(key, decision)
        #: P4-07: per-operation standing at the draft format 4 (`adapters.v4_standing`).
        #: None means no audit was loaded: no V4 cell is a probe (the safe default).
        self.v4_standing = v4_standing

    def set(
        self, key: str | CapabilityKey, decision: CapabilityDecision
    ) -> None:
        if isinstance(key, str):
            key = CapabilityKey(key)
        self._overrides[key] = decision

    def copy(self) -> "CapabilityEvidence":
        """An independent copy (so a caller can add scoped entries without leaking)."""
        return CapabilityEvidence(dict(self._overrides), v4_standing=self.v4_standing)

    def size(self) -> int:
        """Number of recorded entries. (Deliberately not ``__len__``: an empty
        evidence object must stay truthy, or ``evidence or default`` would swap it.)"""
        return len(self._overrides)

    def find(self, operation_id: str, state: PlanningState) -> CapabilityDecision | None:
        """The most specific recorded entry, or ``None`` when nothing is recorded.

        Unlike `lookup`, absence is returned as ``None`` rather than as the default
        UNKNOWN decision, so the precedence rule (`adapters.capability.resolve`) can
        tell "evidence says UNKNOWN" from "no evidence".
        """
        matches = [
            (key, decision) for key, decision in self._overrides.items()
            if key.matches(operation_id, state)
        ]
        if matches:
            key, decision = max(matches, key=lambda pair: pair[0].specificity())
            return decision
        return None

    def lookup(self, operation_id: str, state: PlanningState) -> CapabilityDecision:
        found = self.find(operation_id, state)
        if found is not None:
            return found
        return CapabilityDecision(
            Capability.UNKNOWN,
            f"no capability evidence recorded for {operation_id} "
            f"at client={state.client_pin} server={state.server_pin} "
            f"format=V{state.table.format_version}",
            evidence="research gap G02: per-release capability audit is open",
        )
