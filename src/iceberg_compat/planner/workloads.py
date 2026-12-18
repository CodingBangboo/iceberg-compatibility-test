"""Workload generation: curated seeds plus a bounded deterministic search.

Two lanes feed one pool (addendum section 5):

* **curated** -- declared high-value interactions, loaded into the same
  representation the search produces, and validated by the same state model;
* **search** -- a bounded depth-first unfolding of action histories.

A node is an abstract state *and its path history*. Histories are never collapsed
because they reach the same rows: identical endpoints reached by different routes are
different test obligations (WG-06). Read-only operations create loops in the state
graph, so depth is bounded rather than deduplicated by state.

Search is semantic construction, not a support claim. A nominal success edge is a
hypothesis for later release-specific gating; everything is revalidated after binding.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field, replace
from typing import Callable, Iterable

from ..model.pins import canonical_json
from .operations import (
    Applicability,
    BoundAction,
    CapabilityEvidence,
    Registry,
    bind,
)
from .state import PlanningState, TableState


@dataclass(frozen=True)
class Policy:
    """Finite generation domain. Configurable, and reviewed before a full run.

    Defaults follow `workload_transition_contract.json#/bounds`: six semantic
    operations and four binary transitions. Unit tests use smaller explicit limits.
    """

    max_semantic_operations: int = 6
    max_binary_transitions: int = 4
    minimum_dynamic_operations: int = 2
    #: Initial table formats a workload family binds to. All four register before
    #: capability gating.
    initial_formats: tuple[int, ...] = (1, 2, 3, 4)
    registered_formats: tuple[int, ...] = (1, 2, 3, 4)
    #: RL-0096: set for a search from the EMPTY root at one initial format: a step
    #: that creates the table must create it at exactly this format, or the history
    #: would be labelled with a format it never ran at (Step 9, auditor D-01).
    create_format: int | None = None
    #: Same-boundary placements are only for explicitly modelled no-write controls.
    allow_same_boundary: bool = False
    #: Emit a candidate at every prefix at or beyond this depth, since a prefix is
    #: itself a complete workload -- a test need not reach a terminal leaf.
    min_emit_depth: int = 2
    #: Bound repeated read-only operations rather than declaring them equivalent:
    #: cache and session effects can matter.
    max_consecutive_reads: int = 1
    #: Optional search-only cap: at most N steps of an inventory category per
    #: GENERATED history, never an applicability rule. D17 set MAINT 1 / CDC 1 as a
    #: stopgap for exhaustive DFS; D19 removed it from the default (expire-then-rewrite
    #: is valid, RL-0034), since the coverage-guided budget bounds growth instead.
    max_steps_per_family: tuple[tuple[str, int], ...] = ()
    #: D19: "coverage" (default) = coverage-guided search under the budgets below
    #: (planner/coverage_search.py); "exhaustive" = the bounded DFS of `explore`, kept
    #: for small explicit bounds (unit tests, investigations).
    search_mode: str = "coverage"
    #: D19 budget, per root x initial format. Histories kept by the search for each
    #: workload the plan will select (`generate(max_workloads=...)`), so the search
    #: is proportionate to what is selected. `max_histories` applies when no
    #: selection size is given.
    histories_per_selected: int = 130
    max_histories: int = 400
    #: D19 budget: candidate evaluations (precondition + contract + effect of one
    #: binding in one state) per root x format. Deterministic, unlike wall time;
    #: calibrated from measured throughput (docs/phase4/STEP6_SEARCH.md: about 25k
    #: evaluations/s from the base root) to stay under about 60 s per root x format
    #: on the reference machine; at 50 selected workloads the history budget
    #: (130 x 50) binds first, at about 45-55 s.
    max_evaluations: int = 1_400_000
    #: D19: kept histories per pattern predicate (per root x format) the search tries
    #: to reach before the pattern stops steering it.
    pattern_target: int = 3
    #: D19: stop after this many consecutive histories that cover no new goal.
    saturation_patience: int = 60
    #: D19 safety net for one whole plan (every root and format), in seconds. A run
    #: that hits it says so in the ledger; None disables it.
    hard_timeout_s: float | None = 900.0
    #: "phase4-d17-1" -> "phase4-d19-1": the generation policy changed (D19), which
    #: must be visible in candidate identities.
    policy_version: str = "phase4-d19-1"


@dataclass(frozen=True)
class Workload:
    """An ordered sequence of semantic operations with its provenance."""

    actions: tuple[BoundAction, ...]
    initial_format: int
    #: Which root this sequence was generated from. A workload generated from a
    #: seeded fixture is only valid when replayed from that same fixture, so the
    #: root is part of the workload, not an incidental detail of generation.
    root_fixture: str = "empty"
    provenance: tuple[str, ...] = ("search",)
    origin_ids: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    #: Predicted state after each action, for stepwise checks and oracles.
    predicted_rows: tuple[int, ...] = ()
    # -- D19 coverage annotations: derived from the model, NOT part of the identity --
    #: Step classes per action (planner/patterns.py), from predicted before/after.
    step_classes: tuple[frozenset, ...] = ()
    #: Pattern predicates this history satisfies (planner/patterns.py).
    patterns: tuple[str, ...] = ()
    #: Meaningful interactions: (family, family) where the first step changed state.
    family_pairs: tuple[tuple[str, str], ...] = ()
    op_pairs: tuple[tuple[str, str], ...] = ()
    #: Generation order (lower = generated earlier); a selection tie-breaker only.
    rank: int = 0
    #: Step 6: the first ``fixture_steps`` actions produce the root recipe's fixture
    #: (planner/roots.py). They run and are verified like any step but are never
    #: counted as coverage of their operations. Not part of the identity (the recipe
    #: name, ``root_fixture``, is).
    fixture_steps: int = 0

    @property
    def semantic_identity(self) -> str:
        """Canonical identity of the SEQUENCE only.

        Deliberately excludes release pins, session mode and transition placement:
        binding the same workload to different releases or placements must yield
        distinct obligations, not a deduplicated one (addendum section 5.3).
        """
        payload = {
            "initial_format": self.initial_format,
            "root_fixture": self.root_fixture,
            "actions": [
                {"operation_id": a.operation_id, "args": list(a.args), "actor": a.actor}
                for a in self.actions
            ],
        }
        digest = hashlib.sha256(canonical_json(payload).encode()).hexdigest()[:16]
        return f"WL.{digest}"

    def describe(self) -> str:
        return " -> ".join(a.describe() for a in self.actions)

    def __len__(self) -> int:
        return len(self.actions)


@dataclass
class GenerationLedger:
    """Every evaluated expansion, including the rejected ones.

    The addendum requires that invalid and unresolved expansions be recorded with a
    reason rather than silently skipped, so the denominators stay honest.
    """

    expansions: list[dict] = field(default_factory=list)
    unresolved: list[dict] = field(default_factory=list)
    frontier: list[dict] = field(default_factory=list)
    rejected: list[dict] = field(default_factory=list)
    #: D19 coverage-guided search: counted, not listed (a large run stays bounded).
    totals: dict = field(default_factory=dict)
    #: D19: one record per root searched (coverage_search.stats_record).
    searches: list[dict] = field(default_factory=list)

    def add_totals(self, counts: dict) -> None:
        for key, value in counts.items():
            self.totals[key] = self.totals.get(key, 0) + value

    def record_expansion(self, history, action, decision) -> None:
        self.expansions.append(
            {
                "history": [a.describe() for a in history],
                "action": action.describe(),
                "applicability": decision.applicability.value,
                "reason": decision.reason,
            }
        )
        if decision.applicability is Applicability.NOT_APPLICABLE:
            self.rejected.append(
                {"action": action.describe(), "reason": decision.reason,
                 "depth": len(history)}
            )

    def record_unresolved(self, history, action, reason: str) -> None:
        self.unresolved.append(
            {
                "history": [a.describe() for a in history],
                "action": action.describe(),
                "reason": reason,
            }
        )

    def record_frontier(self, history, reason: str) -> None:
        self.frontier.append(
            {"history": [a.describe() for a in history], "reason": reason,
             "depth": len(history)}
        )

    def counts(self) -> dict[str, int]:
        out = {
            "expansions_evaluated": len(self.expansions),
            "structurally_rejected": len(self.rejected),
            "unresolved": len(self.unresolved),
            "frontier_nodes": len(self.frontier),
        }
        for key, value in self.totals.items():
            out[key] = out.get(key, 0) + value
        return out


#: The `base` fixture from spec/phase1/fixtures.json, whose oracle rows are fixed by
#: SCENARIO_SPECIFICATION.md section 3. Written as two commits, and deliberately
#: spanning two partition values so that deleting one leaves rows behind -- a fixture
#: that a single delete empties makes every downstream row assertion vacuous.
BASE_COMMIT_BATCHES: tuple[tuple[dict, ...], ...] = (
    ({"id": 1, "p": "a", "v": 10, "note": "x"}, {"id": 2, "p": "a", "v": 20, "note": None}),
    ({"id": 3, "p": "b", "v": 30, "note": "z"}, {"id": 4, "p": "b", "v": 40, "note": "w"}),
)


def base_fixture_rows() -> list[dict]:
    return [dict(row) for batch in BASE_COMMIT_BATCHES for row in batch]


def initial_state(
    table_format: int, *, seeded: bool = False, namespace: str = "wg", table: str = "t"
) -> PlanningState:
    """Root of the search.

    Two roots are supported, as the addendum requires: a genuinely empty catalog, and
    an explicitly seeded fixture. Starting only from one root would hide whichever
    class of bug lives in the other.
    """
    state = PlanningState(
        table=TableState(),
        initial_format=None,
        namespace=namespace,
        table_name=table,
    )
    if not seeded:
        return state
    from dataclasses import replace as _replace

    from .operations import CreateNamespace, CreateTable

    for adapter, args in (
        (CreateNamespace(), {}),
        (CreateTable(), {"format_version": table_format}),
    ):
        effect = adapter.expected_effect(state, args, "success")
        assert effect.state is not None, "seeding must be fully modelled"
        state = effect.state

    # Two separate commits, as the fixture recipe requires.
    table = state.table
    for index, batch in enumerate(BASE_COMMIT_BATCHES, start=1):
        table = _replace(table, rows=table.rows.append([dict(r) for r in batch]))
        table = table.with_snapshot("append", index)
    return state.with_table(table)


def _coverage_tags(registry: Registry, history: tuple[BoundAction, ...]) -> tuple[str, ...]:
    """Pattern tags are many-to-many: one sequence can satisfy several goals."""
    tags: set[str] = set()
    for action in history:
        adapter = registry.get(action.operation_id)
        if adapter:
            tags.update(adapter.tags)
    return tuple(sorted(tags))


def explore(
    root: PlanningState,
    registry: Registry,
    policy: Policy,
    evidence: CapabilityEvidence,
    *,
    emit: Callable[[Workload], None] | None = None,
    ledger: GenerationLedger | None = None,
    table_format: int = 2,
    root_fixture: str = "empty",
) -> tuple[list[Workload], GenerationLedger]:
    """Deterministic bounded DFS over bound operations."""
    ledger = ledger or GenerationLedger()
    emitted: list[Workload] = []
    seen_identities: set[str] = set()

    def record(history: tuple[BoundAction, ...], state: PlanningState) -> None:
        workload = Workload(
            actions=history,
            initial_format=state.initial_format or table_format,
            root_fixture=root_fixture,
            provenance=("search",),
            tags=_coverage_tags(registry, history),
            predicted_rows=tuple(),
        )
        if workload.semantic_identity in seen_identities:
            return
        seen_identities.add(workload.semantic_identity)
        emitted.append(workload)
        if emit:
            emit(workload)

    def consecutive_reads(history: tuple[BoundAction, ...]) -> int:
        count = 0
        for action in reversed(history):
            adapter = registry.get(action.operation_id)
            # READ.* by id, or any adapter that declares itself read-only (Phase 4
            # Batch C, RL-C-003: metadata-table reads and ancestry listing are
            # effect-free too, and unbounded they multiply the search).
            effect_free = adapter is not None and (
                action.operation_id.startswith("READ.")
                or getattr(adapter, "read_only", False) is True
            )
            if effect_free:
                count += 1
            else:
                break
        return count

    def visit(state: PlanningState, history: tuple[BoundAction, ...], depth: int) -> None:
        if depth >= policy.max_semantic_operations:
            ledger.record_frontier(history, reason="depth_bound")
            return

        for adapter in registry.ready_adapters():
            family = adapter.operation_id.split(".", 1)[0]
            limit = dict(policy.max_steps_per_family).get(family)
            if limit is not None and sum(
                    1 for a in history if a.operation_id.split(".", 1)[0] == family
            ) >= limit:
                continue  # search budget, not applicability (D17; reported)
            for args in adapter.parameter_domain(state, policy):
                action = bind(adapter.operation_id, args)
                decision = adapter.structural_precondition(state, args)
                # Recorded even when invalid: the ledger must show what was considered.
                ledger.record_expansion(history, action, decision)

                if decision.is_unknown:
                    ledger.record_unresolved(history, action, decision.reason)
                    continue

                if decision.is_expected_negative:
                    # A safe-negative edge terminates its branch: the state is
                    # unchanged, so continuing would just re-explore the parent.
                    negative_history = history + (action,)
                    if len(negative_history) >= policy.min_emit_depth:
                        record(negative_history, state)
                    ledger.record_frontier(negative_history, reason="expected_negative_leaf")
                    continue

                if not decision.is_applicable:
                    continue

                # D19: the adapter's model must hold in this state (justified,
                # recorded pruning; the same contract the coverage search applies).
                violation = adapter.model_contract(state, args)
                if violation:
                    ledger.record_frontier(history + (action,),
                                           reason=f"model_contract: {violation}")
                    continue

                predicted = adapter.expected_effect(state, args, "success")
                if predicted.is_unknown:
                    # Never invent a successor state.
                    ledger.record_unresolved(
                        history, action, predicted.reason or "effect model unknown"
                    )
                    continue

                child_history = history + (action,)
                child_state = predicted.state
                assert child_state is not None

                if len(child_history) >= policy.min_emit_depth:
                    record(child_history, child_state)

                limitation = adapter.successor_limitation(state, args)
                if limitation:
                    ledger.record_frontier(child_history,
                                           reason=f"successor_limitation: {limitation}")
                    continue

                if consecutive_reads(child_history) > policy.max_consecutive_reads:
                    ledger.record_frontier(child_history, reason="consecutive_read_bound")
                    continue

                visit(child_state, child_history, depth + 1)

    visit(root, (), 0)
    return emitted, ledger


# ---------------------------------------------------------------------------
# Curated lane
# ---------------------------------------------------------------------------

#: Fixture roots the state model can actually build. Every other declared fixture
#: (partitioned, position_deleted, tagged, imported, ...) has no recipe yet, and a
#: history compiled from the base root instead would not exercise the interaction's
#: intent (Phase 4 reconciliation RL-0009).
MODELLED_FIXTURES = frozenset({"empty", "base"})

#: Transition families whose intent needs a lane other than one sequential workload.
#: Compiling them as a single-actor sequence would silently drop the concurrency,
#: fault or live-session property they exist to test (RL-0009).
LANE_REQUIRED = {
    "concurrent": "CONCURRENCY_LANE: two actors committing concurrently",
    "fault": "FAULT_LANE: needs injected response loss or credential expiry",
    "server_forward_live": "RETAINED_SESSION_LANE: one client session spans the "
                           "server replacement",
}


def _declared_parameters(record: dict) -> dict[str, dict]:
    """operation_id -> declared parameters, for history steps that declare any."""
    out: dict[str, dict] = {}
    for step in record.get("history_steps") or []:
        if step.get("parameters"):
            out[step["operation_id"]] = dict(step["parameters"])
    return out


#: Canonical inventory fixture ids of an adapter's own runtime fixture components.
_OWN_FIXTURE_ALIASES = (
    ("nested_full", "nested"), ("nested", "nested"), ("branched", "branched"),
    ("tagged", "tagged"), ("history", "history"), ("unregistered", "unregistered"),
    ("evolved_partition", "evolved_partition"), ("partitioned", "partitioned"),
    ("typed", "typed"), ("sorted", "sorted"), ("expired", "expired"),
)


def own_fixture_ids(adapter) -> set[str]:
    """Inventory fixture ids the adapter produces itself, at run time, before its step.

    From a data-plane adapter's declared ``Fixture`` components, a ``fixture`` argument
    of its binding (Batch C/D history and maintenance adapters), or a ``fixture``
    attribute. Delete fixtures are recognised by their components: a merge-on-read
    position delete and/or an equality delete.
    """
    names: list[str] = []
    spec = getattr(adapter, "spec", None)
    fixture = getattr(spec, "fixture", None)
    if fixture is not None:
        names.extend(str(getattr(fixture, "name", fixture)).split("+"))
    names.extend(getattr(adapter, "produces_fixtures", ()) or ())  # explicit declaration
    for name in ("fixture", "recipe"):  # Batch C/E attribute; Batch D maintenance recipe
        attr = getattr(adapter, name, None)
        if isinstance(attr, str):
            names.append(attr)
    try:
        for args in adapter.atomic_bindings(initial_state(2, seeded=True)) \
                if hasattr(adapter, "atomic_bindings") else []:
            if isinstance(args.get("fixture"), str):
                names.append(args["fixture"])
    except Exception:
        pass
    getter = getattr(adapter, "args", None)
    if callable(getter):
        try:
            value = getter().get("fixture")
            if isinstance(value, str):
                names.append(value)
        except Exception:
            pass
    out: set[str] = set()
    mor = any(n.startswith("mor_delete(") for n in names)
    eq = any(n.startswith("equality_delete(") for n in names)
    if mor and eq:
        out.add("mixed_deleted")
    elif eq:
        out.add("equality_deleted")
    elif mor:
        out.add("position_deleted")
    for n in names:
        if "position_deleted" in n:  # e.g. Batch D's partitioned_position_deleted
            out.add("position_deleted")
        for prefix, canonical in _OWN_FIXTURE_ALIASES:
            if n == prefix or n.startswith(prefix + "(") or n == canonical:
                out.add(canonical)
        out.add(n)
    return out


def load_curated(
    interactions: list[dict],
    registry: Registry,
    policy: Policy,
    *,
    table_format: int = 2,
    limit: int | None = None,
) -> tuple[list[Workload], list[dict]]:
    """Convert declared interaction records into the same Workload representation.

    Every step is validated against the same state model. An interaction that cannot
    be expressed faithfully as a sequential same-table workload is retained with
    explicit reasons -- never silently dropped. The addendum warns specifically not to
    assume each of the 44 records is a valid sequential workload: several declare two
    actors or concurrency requirements.

    "Faithfully" (Phase 4, RL-0009): an interaction compiles only if every operation
    has an adapter, its declared fixture is one the state model builds, its transition
    family does not need another lane, and any parameters it declares are the ones
    bound. Before Phase 4 the loader compiled three interactions from the base root or
    as a single actor although their intent needed a position-deleted fixture, an
    imported fixture, or two concurrent writers. Each rejection lists every blocker
    found, not only the first.
    """
    workloads: list[Workload] = []
    rejections: list[dict] = []

    for record in interactions[: limit or len(interactions)]:
        interaction_id = record.get("interaction_id", "<unknown>")
        declared = list(record.get("history") or [])
        target = record.get("target_operation_id")
        if target:
            declared = declared + [target]

        if not declared:
            rejections.append(
                {"interaction_id": interaction_id, "reason": "no declared operation sequence",
                 "blockers": [{"class": "NO_SEQUENCE", "detail": "no operations declared"}]}
            )
            continue

        fixture_id = record.get("fixture_id") or "empty"
        blockers: list[dict] = []
        missing = [op for op in declared if registry.get(op) is None]
        if missing:
            blockers.append({
                "class": "NO_ADAPTER",
                "detail": "adapter not implemented in Phase 3",
                "operations": missing,
            })
        from . import roots as _roots

        self_produced = (not record.get("history") and target is not None
                         and registry.get(target) is not None
                         and fixture_id in own_fixture_ids(registry.get(target)))
        if fixture_id in _roots.UNPRODUCIBLE and not self_produced:
            blockers.append({
                "class": "FIXTURE_UNPRODUCIBLE",
                "detail": f"fixture {fixture_id!r}: {_roots.UNPRODUCIBLE[fixture_id]}",
                "fixture_id": fixture_id,
            })
        elif (fixture_id not in MODELLED_FIXTURES and fixture_id not in _roots.RECIPES
              and not self_produced):
            blockers.append({
                "class": "FIXTURE_NOT_MODELLED",
                "detail": f"fixture {fixture_id!r} has no recipe (planner/roots.py) and the "
                          "target does not produce it itself; compiling from the base "
                          "root would not exercise the declared intent",
                "fixture_id": fixture_id,
            })
        family = record.get("transition_family")
        if family in LANE_REQUIRED:
            blockers.append({"class": "LANE_REQUIRED", "detail": LANE_REQUIRED[family],
                             "transition_family": family})
        declared_params = _declared_parameters(record)
        for operation_id, params in declared_params.items():
            adapter = registry.get(operation_id)
            mapping = getattr(adapter, "declared_parameter_map", None) if adapter else None
            if adapter is not None and not mapping:
                blockers.append({
                    "class": "PARAMETERS_NOT_BINDABLE",
                    "detail": f"{operation_id} declares {params} but its adapter has no "
                              "declared_parameter_map, so the bound arguments could "
                              "silently differ from the declared ones",
                    "operation": operation_id,
                })

        if blockers:
            first = blockers[0]
            rejection = {
                "interaction_id": interaction_id,
                "reason": first["detail"],
                "fixture_id": fixture_id,
                "blockers": blockers,
            }
            if missing:
                rejection["operations"] = missing
                rejection["classification"] = "NO_ADAPTER (Phase 4 gap, not unsupported)"
            rejections.append(rejection)
            continue

        seeded = fixture_id != "empty"
        recipe_name = "base" if seeded else "empty"
        prefix: tuple[BoundAction, ...] = ()
        if fixture_id in _roots.RECIPES and not self_produced:
            try:
                state, prefix = _roots.build(fixture_id, table_format, registry)
            except _roots.RecipeError as exc:
                rejections.append({
                    "interaction_id": interaction_id, "reason": str(exc),
                    "fixture_id": fixture_id,
                    "blockers": [{"class": "FIXTURE_FORMAT", "detail": str(exc)}]})
                continue
            recipe_name = fixture_id
        else:
            state = initial_state(table_format, seeded=seeded)
        actions: list[BoundAction] = list(prefix)
        failure: dict | None = None
        for operation_id in declared:
            adapter = registry.get(operation_id)
            assert adapter is not None
            if operation_id in declared_params:
                mapping = adapter.declared_parameter_map  # checked above
                args = {mapping[k]: v for k, v in declared_params[operation_id].items()
                        if k in mapping}
            else:
                domain = list(adapter.parameter_domain(state, policy)) or [{}]
                args = domain[0]
            decision = adapter.structural_precondition(state, args)
            if not decision.is_applicable and not decision.is_expected_negative:
                failure = {
                    "interaction_id": interaction_id,
                    "reason": f"step {operation_id} not applicable: {decision.reason}",
                    "validated_prefix": [a.describe() for a in actions],
                    "blockers": [{"class": "NOT_APPLICABLE", "detail": decision.reason}],
                }
                break
            # D19: the same per-state model contract the search applies. A curated
            # step outside it would be predicted wrongly, so the interaction is
            # retained with the limitation rather than compiled.
            violation = adapter.model_contract(state, args)
            inherit = getattr(adapter, "inherited_binding", None)
            if violation and inherit is not None and actions:
                # Step 6: the history produced the fixture; use it if the adapter
                # declares that its statements, model and oracles hold on it.
                alternative = inherit(state, args)
                if alternative is not None:
                    args, violation = alternative, adapter.model_contract(state, alternative)
            if violation:
                failure = {
                    "interaction_id": interaction_id,
                    "reason": f"step {operation_id}: model contract: {violation}",
                    "validated_prefix": [a.describe() for a in actions],
                    # A fixture that cannot exist at this format makes the interaction
                    # inapplicable here (RL-0078), not a modelling gap.
                    "blockers": [{"class": "FIXTURE_FORMAT"
                                  if violation.startswith("FIXTURE_FORMAT")
                                  else "MODEL_CONTRACT", "detail": violation}],
                }
                break
            limitation = adapter.successor_limitation(state, args)
            if limitation and operation_id != declared[-1]:
                failure = {
                    "interaction_id": interaction_id,
                    "reason": f"step {operation_id}: successor not modelled: {limitation}",
                    "validated_prefix": [a.describe() for a in actions],
                    "blockers": [{"class": "SUCCESSOR_NOT_MODELLED", "detail": limitation}],
                }
                break
            actions.append(bind(operation_id, args))
            if decision.is_expected_negative:
                break
            effect = adapter.expected_effect(state, args, "success")
            if effect.is_unknown or effect.state is None:
                failure = {
                    "interaction_id": interaction_id,
                    "reason": f"step {operation_id} effect unknown: {effect.reason}",
                    "blockers": [{"class": "EFFECT_UNKNOWN", "detail": effect.reason}],
                }
                break
            state = effect.state

        if failure:
            rejections.append(failure)
            continue

        workloads.append(
            Workload(
                actions=tuple(actions),
                initial_format=state.initial_format or table_format,
                root_fixture=recipe_name,
                provenance=("curated",) + (("fixture_in_target_step",) if self_produced
                                           else ()),
                origin_ids=(interaction_id,),
                tags=_coverage_tags(registry, tuple(actions[len(prefix):])),
                fixture_steps=len(prefix),
            )
        )
    return workloads, rejections


def union(*pools: Iterable[Workload]) -> list[Workload]:
    """Merge lanes on exact canonical semantic identity, retaining all provenance.

    When a curated sequence and a generated one coincide exactly, the result keeps
    both origins rather than discarding either. Nothing is merged on endpoint state.
    """
    merged: dict[str, Workload] = {}
    for pool in pools:
        for workload in pool:
            key = workload.semantic_identity
            if key not in merged:
                merged[key] = workload
                continue
            existing = merged[key]
            merged[key] = replace(
                existing,
                provenance=tuple(sorted(set(existing.provenance) | set(workload.provenance))),
                origin_ids=tuple(sorted(set(existing.origin_ids) | set(workload.origin_ids))),
                tags=tuple(sorted(set(existing.tags) | set(workload.tags))),
                # D19 annotations come from the generated lane; keep them either way.
                step_classes=existing.step_classes or workload.step_classes,
                patterns=existing.patterns or workload.patterns,
                family_pairs=existing.family_pairs or workload.family_pairs,
                op_pairs=existing.op_pairs or workload.op_pairs,
                rank=min(existing.rank, workload.rank),
            )
    return [merged[k] for k in sorted(merged)]
