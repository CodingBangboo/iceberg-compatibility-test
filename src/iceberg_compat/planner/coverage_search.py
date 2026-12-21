"""Coverage-guided history search under a declared, deterministic budget (D19).

Replaces exhaustive bounded DFS as the generated-history lane. Exhaustive DFS
enumerates every ordered history up to the depth bound, so its size is the product
of branching factors (with all 318 adapters: far beyond any run). D17 kept it
tractable by excluding 171 adapters; D19 (user, 2026-12-16) rejected blanket
exclusion: every adapter with valid state semantics is eligible, and growth is
controlled by budgets, prioritisation and justified pruning.

How a history is built (deterministic: no randomness, no wall-clock in decisions):

1. At each state every adapter's bindings are evaluated: structural precondition,
   then the adapter's `model_contract` (justified pruning, recorded by class), then
   the predicted effect. Evaluations are cached per abstract state.
2. Among the viable steps the search picks, lexicographically:
   (a) a step that advances one of the six pattern predicates still under its target,
   (b) an operation not yet in any history (operation diversity),
   (c) a new *meaningful interaction*: an ordered (family -> family) pair whose first
       step changed the table state the second one acts on,
   (d) a new operation-level interaction (the same, per operation pair). This tier
       only spends the budget left after (a)-(c): it is never a completion
       criterion, and exhaustive pair coverage is not a goal (user, D19),
   then the least-used operation and binding, then canonical order. A history is
   kept if it adds any of these, or a new mixed pattern (two patterns satisfied by
   one history).
3. A deliberately invalid step (safe negative) or a step whose successor is not
   modelled (`successor_limitation`) ends the history. Consecutive reads are bounded
   as before (`max_consecutive_reads`).
4. A history is kept only if it covers at least one new goal; histories are never
   merged by final state.

The search stops at the first of: the history budget (``max_histories``, derived
from the number of workloads the plan will select), the evaluation budget
(``max_evaluations``, calibrated from measured throughput), saturation
(``saturation_patience`` consecutive histories with no new goal), or the hard
wall-clock timeout. The ledger records which one, so a bound is never reported as
full coverage. Only the timeout depends on the machine; it is a safety net, and a
run that hits it says so.
"""

from __future__ import annotations

import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from ..adapters.contracts import contract_class
from . import patterns as pat
from .operations import BoundAction, Registry, bind
from .state import PlanningState


class Deadline:
    """A wall-clock safety net shared by every root and format of one plan."""

    def __init__(self, seconds: float | None) -> None:
        self.seconds = seconds
        self.start = time.monotonic()
        self.hit_at: str | None = None

    def expired(self) -> bool:
        return self.seconds is not None and time.monotonic() - self.start >= self.seconds

    def elapsed(self) -> float:
        return time.monotonic() - self.start


@dataclass
class Candidate:
    index: int
    adapter: object
    operation_id: str
    family: str
    args: dict
    action: BoundAction
    after: PlanningState | None
    classes: frozenset
    leaf_reason: str | None   # negative or successor limitation: ends the history
    read: bool

    @property
    def changes_state(self) -> bool:
        return bool(self.classes - {"read", "time_travel_read", "negative"})


@dataclass
class SearchStats:
    """What the search evaluated and why steps were pruned. Counts, not lists, so a
    large run stays bounded in memory."""

    evaluations: int = 0
    states_evaluated: int = 0
    cache_hits: int = 0
    viable: Counter = field(default_factory=Counter)             # op -> viable count
    not_applicable: Counter = field(default_factory=Counter)     # op -> count
    not_applicable_reason: dict = field(default_factory=dict)    # op -> first reason
    contract_pruned: Counter = field(default_factory=Counter)    # (op, class) -> count
    contract_example: dict = field(default_factory=dict)         # (op, class) -> reason
    unresolved: Counter = field(default_factory=Counter)         # op -> count
    unresolved_reason: dict = field(default_factory=dict)        # op -> first reason
    model_errors: list = field(default_factory=list)             # first few, verbatim
    successor_leaves: Counter = field(default_factory=Counter)   # op -> count chosen
    negative_leaves: Counter = field(default_factory=Counter)
    budget_skips: Counter = field(default_factory=Counter)       # reason -> count
    histories_built: int = 0
    histories_kept: int = 0
    feasible_family_pairs: set = field(default_factory=set)
    feasible_op_pairs: int = 0
    stop_reason: str = ""
    elapsed_s: float = 0.0


class _Evaluator:
    def __init__(self, registry: Registry, policy, stats: SearchStats,
                 cache_limit: int = 50_000) -> None:
        self.adapters = registry.ready_adapters()
        self.policy = policy
        self.stats = stats
        self.cache: dict[PlanningState, list[Candidate]] = {}
        self.cache_limit = cache_limit

    def _is_read(self, adapter) -> bool:
        return adapter.operation_id.startswith("READ.") or getattr(adapter, "read_only", False) is True

    def candidates(self, state: PlanningState) -> list[Candidate]:
        cached = self.cache.get(state)
        if cached is not None:
            self.stats.cache_hits += 1
            return cached
        stats = self.stats
        stats.states_evaluated += 1
        out: list[Candidate] = []
        for index, adapter in enumerate(self.adapters):
            op = adapter.operation_id
            try:
                domain = list(adapter.parameter_domain(state, self.policy))
            except Exception as exc:  # a harness defect: reported, not hidden
                self._model_error(op, "parameter_domain", exc)
                continue
            for args in domain:
                stats.evaluations += 1
                try:
                    decision = adapter.structural_precondition(state, args)
                    if decision.is_unknown:
                        stats.unresolved[op] += 1
                        stats.unresolved_reason.setdefault(op, decision.reason)
                        continue
                    if not (decision.is_applicable or decision.is_expected_negative):
                        stats.not_applicable[op] += 1
                        stats.not_applicable_reason.setdefault(op, decision.reason)
                        continue
                    violation = adapter.model_contract(state, args)
                    if violation:
                        key = (op, contract_class(violation))
                        stats.contract_pruned[key] += 1
                        stats.contract_example.setdefault(key, violation)
                        continue
                    if decision.is_expected_negative:
                        after, leaf = None, f"expected negative: {decision.reason}"
                        classes = frozenset({"negative"})
                    else:
                        effect = adapter.expected_effect(state, args, "success")
                        if effect.is_unknown or effect.state is None:
                            stats.unresolved[op] += 1
                            stats.unresolved_reason.setdefault(
                                op, effect.reason or "effect model unknown")
                            continue
                        after = effect.state
                        if (self.policy.create_format is not None
                                and not state.table.exists and after.table.exists
                                and after.table.format_version
                                != self.policy.create_format):
                            # RL-0096: this history is labelled create_format.
                            stats.not_applicable[op] += 1
                            stats.not_applicable_reason.setdefault(
                                op, f"creates a V{after.table.format_version} table in "
                                    f"a history labelled V{self.policy.create_format}")
                            continue
                        leaf = adapter.successor_limitation(state, args)
                        classes = pat.classify_step(adapter, state, after, negative=False,
                                                    args=args)
                except Exception as exc:
                    self._model_error(op, "model", exc)
                    continue
                stats.viable[op] += 1
                out.append(Candidate(index, adapter, op, op.split(".", 1)[0], dict(args),
                                     bind(op, args), after, classes, leaf,
                                     self._is_read(adapter)))
        if len(self.cache) < self.cache_limit:
            self.cache[state] = out
        return out

    def _model_error(self, op: str, where: str, exc: Exception) -> None:
        key = (op, "MODEL_ERROR")
        self.stats.contract_pruned[key] += 1
        text = f"MODEL_ERROR: {where} raised {type(exc).__name__}: {exc}"
        self.stats.contract_example.setdefault(key, text)
        if len(self.stats.model_errors) < 20:
            self.stats.model_errors.append({"operation_id": op, "where": where,
                                            "error": f"{type(exc).__name__}: {exc}"[:300]})


@dataclass
class Goals:
    """Coverage goals met so far (by the kept histories)."""

    operations: set = field(default_factory=set)
    bindings: set = field(default_factory=set)
    family_pairs: set = field(default_factory=set)
    op_pairs: set = field(default_factory=set)
    pattern_counts: Counter = field(default_factory=Counter)
    pattern_mixes: set = field(default_factory=set)
    op_usage: Counter = field(default_factory=Counter)
    binding_usage: Counter = field(default_factory=Counter)


@dataclass(frozen=True)
class SearchedHistory:
    actions: tuple[BoundAction, ...]
    step_classes: tuple[frozenset, ...]
    patterns: tuple[str, ...]
    family_pairs: tuple[tuple[str, str], ...]
    op_pairs: tuple[tuple[str, str], ...]
    leaf_reason: str | None


def history_goals(actions, step_classes, root_fixture: str):
    """Goals a history covers: (operations, family pairs, op pairs, patterns)."""
    family_pairs, op_pairs = [], []
    for i in range(1, len(actions)):
        a, b = actions[i - 1].operation_id, actions[i].operation_id
        # An interaction is meaningful when the first step changed the state the
        # second acts on; a read followed by anything interacts through nothing.
        if step_classes[i - 1] - {"read", "time_travel_read", "negative"}:
            family_pairs.append((a.split(".", 1)[0], b.split(".", 1)[0]))
            op_pairs.append((a, b))
    return (tuple(sorted({a.operation_id for a in actions})), tuple(family_pairs),
            tuple(op_pairs), pat.satisfied(tuple(step_classes), root_fixture))


def search(root: PlanningState, registry: Registry, policy, *, root_fixture: str,
           max_histories: int, max_evaluations: int, deadline: Deadline | None = None,
           on_kept=None) -> tuple[list[SearchedHistory], SearchStats, Goals]:
    """Build histories from ``root`` until a budget, saturation or the deadline."""
    stats = SearchStats()
    goals = Goals()
    evaluator = _Evaluator(registry, policy, stats)
    started = time.monotonic()
    family_limit = dict(policy.max_steps_per_family)
    patterns_by_id = {p.pattern_id: p for p in pat.PATTERNS}
    kept: list[SearchedHistory] = []
    seen: set[tuple] = set()
    stall = 0

    while True:
        if len(kept) >= max_histories:
            stats.stop_reason = "history_budget"
            break
        if stats.evaluations >= max_evaluations:
            stats.stop_reason = "evaluation_budget"
            break
        if deadline is not None and deadline.expired():
            stats.stop_reason = "hard_timeout"
            deadline.hit_at = deadline.hit_at or root_fixture
            break
        if stall >= policy.saturation_patience:
            stats.stop_reason = "saturated"
            break

        state = root
        actions: list[BoundAction] = []
        classes_seq: list[frozenset] = []
        progress = pat.initial_progress(root_fixture)
        leaf_reason = None
        reads_run = 0
        families: Counter = Counter()
        while len(actions) < policy.max_semantic_operations:
            if stats.evaluations >= max_evaluations:
                break
            cands = evaluator.candidates(state)
            prev = actions[-1].operation_id if actions else None
            prev_changed = bool(classes_seq and classes_seq[-1] - {"read", "time_travel_read", "negative"})
            best, best_key = None, None
            for c in cands:
                if c.family in family_limit and families[c.family] >= family_limit[c.family]:
                    stats.budget_skips["max_steps_per_family"] += 1
                    continue
                if c.leaf_reason and len(actions) + 1 < policy.min_emit_depth:
                    # A leaf here would make a one-step history: that is an atomic
                    # case, not a stateful one. Recorded, and taken deeper instead.
                    stats.budget_skips["leaf_below_min_emit_depth"] += 1
                    continue
                if c.read and reads_run >= policy.max_consecutive_reads + 1:
                    stats.budget_skips["max_consecutive_reads"] += 1
                    continue
                if prev_changed:
                    stats.feasible_family_pairs.add((prev.split(".", 1)[0], c.family))
                g_pat = any(
                    goals.pattern_counts[pid] < policy.pattern_target
                    and pat.advance(progress[pid], patterns_by_id[pid], c.classes) > progress[pid]
                    for pid in progress)
                g_op = c.operation_id not in goals.operations
                g_fam = prev_changed and (prev.split(".", 1)[0], c.family) not in goals.family_pairs
                g_pair = prev_changed and (prev, c.operation_id) not in goals.op_pairs
                key = (g_pat, g_op, g_fam, g_pair, -goals.op_usage[c.operation_id],
                       -goals.binding_usage[c.action], -c.index)
                if best_key is None or key > best_key:
                    best, best_key = c, key
            if best is None:
                break
            gains = best_key[:4]
            if not any(gains) and len(actions) >= policy.min_emit_depth:
                break  # nothing new reachable from here: do not pad the history
            actions.append(best.action)
            classes_seq.append(best.classes)
            families[best.family] += 1
            for pid in progress:
                progress[pid] = pat.advance(progress[pid], patterns_by_id[pid], best.classes)
            reads_run = reads_run + 1 if best.read else 0
            if best.leaf_reason:
                leaf_reason = best.leaf_reason
                if best.after is None:
                    stats.negative_leaves[best.operation_id] += 1
                else:
                    stats.successor_leaves[best.operation_id] += 1
                break
            if best.read and reads_run > policy.max_consecutive_reads:
                break
            state = best.after

        stats.histories_built += 1
        if len(actions) < policy.min_emit_depth:
            stall += 1
            if not actions:
                stats.stop_reason = "no_viable_step_at_root"
                break
            for a in actions:
                goals.op_usage[a.operation_id] += 1
                goals.binding_usage[a] += 1
            continue
        identity = tuple(actions)
        ops, fam_pairs, op_pairs, satisfied = history_goals(actions, classes_seq, root_fixture)
        mixes = {tuple(sorted((x, y))) for x in satisfied for y in satisfied if x < y}
        new = (set(ops) - goals.operations or set(fam_pairs) - goals.family_pairs
               or any(goals.pattern_counts[p] < policy.pattern_target for p in satisfied)
               or mixes - goals.pattern_mixes
               or set(op_pairs) - goals.op_pairs)
        if identity in seen or not new:
            stall += 1
            # Still count usage so the next attempt rotates to other operations.
            for a in actions:
                goals.op_usage[a.operation_id] += 1
                goals.binding_usage[a] += 1
            continue
        stall = 0
        seen.add(identity)
        goals.operations.update(ops)
        goals.family_pairs.update(fam_pairs)
        goals.op_pairs.update(op_pairs)
        for p in satisfied:
            goals.pattern_counts[p] += 1
        goals.pattern_mixes.update(mixes)
        for a in actions:
            goals.op_usage[a.operation_id] += 1
            goals.binding_usage[a] += 1
            goals.bindings.add(a)
        kept.append(SearchedHistory(identity, tuple(classes_seq), satisfied,
                                    fam_pairs, op_pairs, leaf_reason))
        if on_kept is not None:
            on_kept(len(kept), stats, goals)

    stats.histories_kept = len(kept)
    stats.elapsed_s = round(time.monotonic() - started, 3)
    return kept, stats, goals


# ---------------------------------------------------------------------------
# Selection and coverage reporting
# ---------------------------------------------------------------------------

def coverage_of(histories, operations_universe, root_fixtures=None) -> dict:
    """Coverage of a set of histories (explored or selected), by goal tier."""
    ops, fam, pairs, patterns_seen = set(), set(), set(), Counter()
    mixed = 0
    mixes = set()
    for h in histories:
        mixes.update(tuple(sorted((x, y))) for x in h.patterns for y in h.patterns if x < y)
        # Step 6: fixture-production steps of a root recipe are never coverage.
        ops.update(a.operation_id for a in h.actions[getattr(h, "fixture_steps", 0):])
        fam.update(h.family_pairs)
        pairs.update(h.op_pairs)
        for p in h.patterns:
            patterns_seen[p] += 1
        if len(h.patterns) >= 2:
            mixed += 1
    universe = sorted(operations_universe)
    return {
        "histories": len(histories),
        "operations_covered": len(ops & set(universe)),
        "operations_total": len(universe),
        "operations_uncovered": sorted(set(universe) - ops),
        "patterns": {pid: patterns_seen.get(pid, 0) for pid in pat.PATTERN_IDS},
        "patterns_unmet": [pid for pid in pat.PATTERN_IDS if not patterns_seen.get(pid)],
        "mixed_pattern_histories": mixed,
        "pattern_mixes_covered": sorted("+".join(m) for m in mixes),
        "family_interactions_covered": len(fam),
        "operation_interactions_covered": len(pairs),
    }


def select(histories: list, k: int, floor_ops=()) -> list:
    """Pick ``k`` histories that together cover the most goals, deterministically.

    Priority: patterns, then operations, then meaningful (family) interactions, then
    operation pairs; ties go to the earlier-generated history. Each item must expose
    ``actions``, ``patterns``, ``family_pairs``, ``op_pairs`` and ``rank``.

    ``floor_ops`` (A-45-36): operations that must appear in at least one selected
    history when any explored history holds them. The first ``k`` picks are exactly
    the unfloored selection; the floor only appends, so no selected history (and no
    case derived from one) changes or disappears.
    """
    chosen: list = []
    got_p, got_o, got_f, got_q = set(), set(), set(), set()
    remaining = list(histories)
    while remaining and len(chosen) < k:
        def gain(h):
            ops = {a.operation_id for a in h.actions}
            return (len(set(h.patterns) - got_p), len(ops - got_o),
                    len(set(h.family_pairs) - got_f), len(set(h.op_pairs) - got_q),
                    -h.rank)
        best = max(remaining, key=gain)
        remaining.remove(best)
        chosen.append(best)
        got_p.update(best.patterns)
        got_o.update(a.operation_id for a in best.actions)
        got_f.update(best.family_pairs)
        got_q.update(best.op_pairs)
    want = set(floor_ops)
    while True:
        missing = want - got_o
        if not missing:
            break

        def floor_gain(h):
            ops = {a.operation_id for a in h.actions}
            return (len(ops & missing), -len(h.actions), -h.rank)
        best = max(remaining, key=floor_gain, default=None)
        if best is None or not ({a.operation_id for a in best.actions} & missing):
            break  # the rest were never explored: reported as uncovered, not hidden
        remaining.remove(best)
        chosen.append(best)
        got_o.update(a.operation_id for a in best.actions)
    return chosen


def stats_record(stats: SearchStats, goals: Goals, registry: Registry) -> dict:
    """The generation-ledger record of one root x format search."""
    pruned_by_class: Counter = Counter()
    for (op, cls), n in stats.contract_pruned.items():
        pruned_by_class[cls] += n
    all_ops = {a.operation_id for a in registry.ready_adapters()}
    never_viable = sorted(all_ops - set(stats.viable))
    why: dict[str, dict] = {}
    for op in never_viable:
        classes = {cls: n for (o, cls), n in stats.contract_pruned.items() if o == op}
        why[op] = {"contract_pruned": classes,
                   "examples": {cls: stats.contract_example[(op, cls)][:240]
                                for cls in classes},
                   "not_applicable": stats.not_applicable.get(op, 0),
                   "not_applicable_reason": stats.not_applicable_reason.get(op, ""),
                   "unresolved": stats.unresolved.get(op, 0),
                   "unresolved_reason": stats.unresolved_reason.get(op, ""),
                   # Nothing evaluated at all: its parameter domain was empty in every
                   # state the search reached (e.g. it needs a column type no root has).
                   "no_binding_in_any_evaluated_state": not (
                       classes or stats.not_applicable.get(op) or stats.unresolved.get(op))}
    viable_not_chosen = sorted(set(stats.viable) - goals.operations)
    return {
        "stop_reason": stats.stop_reason,
        "elapsed_s": stats.elapsed_s,
        "evaluations": stats.evaluations,
        "states_evaluated": stats.states_evaluated,
        "cache_hits": stats.cache_hits,
        "histories_built": stats.histories_built,
        "histories_kept": stats.histories_kept,
        "contract_pruned_by_class": dict(sorted(pruned_by_class.items())),
        "successor_leaves": dict(sorted(stats.successor_leaves.items())),
        "negative_leaves": sum(stats.negative_leaves.values()),
        "budget_skips": dict(stats.budget_skips),
        "unresolved": sum(stats.unresolved.values()),
        "model_errors": stats.model_errors,
        "operations_never_viable": why,
        "operations_viable_not_chosen": viable_not_chosen,
        "family_interactions_feasible_observed": len(stats.feasible_family_pairs),
        "family_interactions_unmet": sorted(
            f"{a}->{b}" for a, b in stats.feasible_family_pairs - goals.family_pairs),
    }


def contract_summary(stats_list: list[SearchStats]) -> dict:
    """Per operation and contract class, how many evaluated steps were pruned."""
    merged: dict[str, Counter] = defaultdict(Counter)
    for stats in stats_list:
        for (op, cls), n in stats.contract_pruned.items():
            merged[op][cls] += n
    return {op: dict(sorted(c.items())) for op, c in sorted(merged.items())}
