"""Budget-constrained joint selection across the three suites (Phase 4.5 / initial Phase 5).

Approved by the user on 2026-12-17 (budget 1,000 first). It selects which tests of the
*complete* generated suites to execute under a strict combined budget; it never edits,
removes or relabels an obligation, never admits anything, and an unselected test is
simply not executed (never "passed").

Coverage taxonomy: ``docs/generated_test_breakdown.md``. Goals per lane (adopted,
V4, frozen main):

* T1 mandatory: every applicable category value on its own (no Cartesian product).
  Atomic: client/server relation x area, kind, release pair, format. Stateful: shape,
  workload pattern, relation, pair, format. Dynamic: scenario type, direction,
  position x direction (incl. mid-schema evolution), ordering (incl. closed
  4-transition walks), session lane, pattern, relation, start pair, format, rollback
  after a format change, every release-transition edge.
* T2 important crossings: scenario x session, ordering x format, position x format,
  direction x pattern, pattern x relation, pattern x format, shape x pattern/relation,
  atomic area x format.
* T3 breadth: operation x relation, operation x direction, atomic area x pair.

Candidates: admitted tests, and pending tests whose every prerequisite cell
(operation, client, server, format) has a ready atomic case. A test's marginal count
cost is 1 plus its not-yet-selected prerequisite probes (shared); estimated seconds are
a secondary cost. Algorithm: deterministic lazy greedy budgeted weighted set cover,
phase A mandatory goals first, phase B weighted (1000/10/1) breadth; periodic re-rank
because shared prerequisites make other candidates cheaper; ties by sha1(candidate id).

Execution is staged because admission stays measured-only (D11): stage 1 runs the
atomic cases (prerequisite probes and atomic picks); their results are recorded
(``capability-record``) and the suites regenerated (IDs unchanged); stage 2 is then
re-selected *from admitted tests only*, spending what stage 1 left plus the
replacement reserve. Coverage is reported as achieved, never as projected.
"""

from __future__ import annotations

import collections
import gzip
import hashlib
import heapq
import json
from dataclasses import dataclass, field
from pathlib import Path

from . import benchmark as B

VERSION = "phase45-budget-1"
RESERVE_INVESTIGATION = 0.10
RESERVE_REPLACEMENT = 0.05
WEIGHT = {1: 1000.0, 2: 10.0, 3: 1.0}
#: Unoptimized seconds per unit (fresh JVM per call, amd64 emulation). Calibrated on the
#: P01 pilot and Step 9 timings; P01's measured per-stratum costs replace them.
COST = {"atomic": 70.0, "fixture": 30.0, "step": 35.0, "server_transition": 25.0,
        "client_transition": 15.0, "session_app": 30.0}
MEAN_S = 120.0

AREA = {f: a for a, fs in {
    "data": "WRITE DELETE UPDATE MERGE", "partition": "PART SORT", "schema": "SCHEMA TYPE",
    "maintenance": "MAINT CDC", "reads": "READ", "snapshots_refs": "SNAP REF",
    "table": "TABLE", "format": "FORMAT", "metadata_tables": "META", "streaming": "STREAM",
    "migration": "MIG", "catalog": "CAT", "views": "VIEW", "namespaces": "NS"}.items()
    for f in fs.split()}
PAT_AREA = {"SCHEMA": "schema", "TYPE": "schema", "WRITE": "data", "DELETE": "data",
            "UPDATE": "data", "MERGE": "data", "FORMAT": "format", "PART": "partition",
            "MAINT": "maintenance"}
KIND = {"ADMITTED": "support", "ADMITTED_EXPECTED_NEGATIVE": "expected_rejection",
        "ADMITTED_AS_PROBE": "probe"}
LANE = {"adopted": "adopted", "experimental_v4": "v4", "experimental_main": "main"}


def _v(x: str) -> tuple:
    return tuple(int(p) for p in x.split(".")) if x[:1].isdigit() else (99,)


def relation(client: str, server: str) -> str:
    if "main" in client or "main" in server:
        return "with_main"
    if client == server:
        return "same"
    return "old_client_new_server" if _v(client) < _v(server) else "new_client_old_server"


def _patterns(pats) -> list[str]:
    pats = list(pats or ())
    return (["mixed"] if len(pats) > 1 else []) + (pats or ["none"])


def scenario(r: dict) -> str:
    f = r["features"]
    if r["kind"] in ("restart_control", "multi_actor"):
        return r["kind"]
    d = set(f["directions"])
    if len(set(f["components"])) > 1:
        return "mixed_client_server"
    comp = f["components"][0]
    if {f"{comp}_upgrade", f"{comp}_rollback"} <= d:
        return f"{comp}_round_trip"
    return f"{comp}_only_" + ("upgrade" if f"{comp}_upgrade" in d else "rollback")


def positions(r: dict, workload: dict) -> set[tuple[str, str]]:
    """(direction, position) of each transition, in the breakdown's position classes."""
    acts = [a["operation_id"].split(".")[0] for a in workload["actions"]]
    classes = r["features"]["placement_classes"]
    out = set()
    for i, (step, p) in enumerate(zip(r["path"], r["placements"])):
        d = step.split("[")[0]
        cls = classes[i] if i < len(classes) else classes[-1]
        if cls in ("after_root", "after_fixture"):
            out.add((d, "after_start"))
            continue
        before = PAT_AREA.get(acts[p - 1]) if 0 < p <= len(acts) else None
        after = PAT_AREA.get(acts[p]) if p < len(acts) else None
        out.add((d, f"mid_{before}" if before and before == after else "between_kinds"))
    return out


@dataclass
class Universe:
    goals: dict = field(default_factory=dict)        # key tuple -> id
    tier: list = field(default_factory=list)
    atomic_of_cell: dict = field(default_factory=dict)   # cell -> (case_id, goals, seconds)
    items: list = field(default_factory=list)        # (goals, cells, meta)
    counts: collections.Counter = field(default_factory=collections.Counter)

    def g(self, tier: int, *key) -> int:
        k = self.goals.get(key)
        if k is None:
            k = self.goals[key] = len(self.tier)
            self.tier.append(tier)
        return k

    def name(self, gid: int) -> tuple:
        if not hasattr(self, "_inv"):
            self._inv = {v: k for k, v in self.goals.items()}
        return self._inv[gid]


def _multi_goals(U: Universe, prefix: str, L: str, r: dict, ops, pats) -> set[int]:
    rl = relation(r["client"], r["server"])
    pair, fmt = f"{r['client']} x {r['server']}", r["initial_format"]
    out = {U.g(1, prefix, L, "relation", rl), U.g(1, prefix, L, "pair", pair),
           U.g(1, prefix, L, "format", fmt)}
    for p in _patterns(pats):
        out |= {U.g(1, prefix, L, "pattern", p), U.g(2, prefix, L, "pattern_relation", p, rl),
                U.g(2, prefix, L, "pattern_format", p, fmt)}
    out |= {U.g(3, prefix, L, "operation_relation", o, rl) for o in ops}
    return out


def build(frozen: B.FrozenSuite) -> Universe:
    """All candidates of the frozen suites, deduplicated by (goals, prerequisites)."""
    U = Universe()
    for r in B._jsonl(frozen.atomic):
        if not B.is_admitted(r):
            continue
        cell = (r["operation_id"], r["client"], r["server"], r["initial_format"])
        if cell in U.atomic_of_cell:
            continue  # one case per cell is a sufficient probe; the rest stay in the suite
        L, rl = LANE[r["lane"]], relation(r["client"], r["server"])
        pair, fmt, area, op = (f"{r['client']} x {r['server']}", r["initial_format"],
                               AREA[r["family"]], r["operation_id"])
        goals = frozenset({
            U.g(1, "AT", L, "relation_area", rl, area), U.g(1, "AT", L, "kind", KIND[r["status"]]),
            U.g(1, "AT", L, "pair", pair), U.g(1, "AT", L, "format", fmt),
            U.g(2, "AT", L, "operation", op), U.g(2, "AT", L, "area_format", area, fmt),
            U.g(3, "AT", L, "operation_relation", op, rl), U.g(3, "AT", L, "area_pair", area, pair)})
        U.atomic_of_cell[cell] = (r["case_id"], goals, COST["atomic"])
    ready = set(U.atomic_of_cell)
    best: dict = {}

    def add(suite, L, r, goals, cells, seconds, is_ready):
        U.counts[(suite, L, "admitted" if is_ready else "pending")] += 1
        key = (frozenset(goals), frozenset(cells))
        cur = best.get(key)
        meta = (seconds, r["candidate_id"], r.get("case_id"), suite, L)
        if cur is None or meta[:2] < cur[:2]:
            best[key] = meta

    for r in B._jsonl(frozen.stateful):
        if not r.get("actions"):
            continue
        is_ready = B.is_admitted(r)
        if not is_ready and r["status"] != "BLOCKED_PENDING_ATOMIC_EVIDENCE":
            continue
        cells = set() if is_ready else {
            (k["operation_id"], k["client"], k["server"], k["table_format"])
            for k in r["pending_atomic_evidence"]}
        if not cells <= ready:
            continue
        L = LANE[r["lane"]]
        ops = r.get("covered_operations") or [a["operation_id"] for a in r["actions"]]
        pats = r.get("patterns") or []
        shape = "multi_step" if len(r["actions"]) > 1 else "single"
        goals = _multi_goals(U, "ST", L, r, ops, pats) | {U.g(1, "ST", L, "shape", shape),
                                                         U.g(2, "ST", L, "shape_relation", shape,
                                                             relation(r["client"], r["server"]))}
        goals |= {U.g(2, "ST", L, "shape_pattern", shape, p) for p in _patterns(pats)}
        add("stateful", L, r, goals, cells,
            COST["fixture"] + COST["step"] * len(r["actions"]), is_ready)

    workloads = B.read_workloads(frozen.dynamic_dir)
    for r in B.iter_dynamic(frozen.dynamic_dir):
        is_ready = B.is_admitted(r)
        if not is_ready and r["status"] != "BLOCKED_PENDING_ATOMIC_EVIDENCE":
            continue
        cells = set() if is_ready else {tuple(k) for k in r["pending_evidence"]}
        if not cells <= ready:
            continue
        w, f, L = workloads[r["workload_identity"]], r["features"], LANE[r["lane"]]
        ops = w.get("covered_operations") or [a["operation_id"] for a in w["actions"]]
        pats = w.get("patterns") or []
        sc, ordering, sess, fmt = scenario(r), f["ordering"], r["session_mode"], r["initial_format"]
        rl = relation(r["client"], r["server"])
        pos = positions(r, w)
        goals = _multi_goals(U, "DY", L, r, ops, pats)
        goals |= {U.g(1, "DY", L, "scenario", sc), U.g(1, "DY", L, "ordering", ordering),
                  U.g(1, "DY", L, "session", sess),
                  U.g(2, "DY", L, "scenario_session", sc, sess),
                  U.g(2, "DY", L, "ordering_format", ordering, fmt),
                  U.g(2, "DY", L, "scenario_relation", sc, rl)}
        goals |= {U.g(1, "DY", L, "position", d, p) for d, p in pos}
        goals |= {U.g(2, "DY", L, "position_format", d, p, fmt) for d, p in pos}
        goals |= {U.g(1, "DY", L, "direction", d) for d in f["directions"]}
        goals |= {U.g(1, "DY", L, "edge", s.split("[")[0], s.split("[")[1].rstrip("]"))
                  for s in r["path"] if "[" in s}
        goals |= {U.g(2, "DY", L, "direction_pattern", d, p)
                  for d in f["directions"] for p in (pats or ["none"])}
        goals |= {U.g(3, "DY", L, "operation_direction", o, d)
                  for o in ops for d in f["directions"]}
        if f["rollback_after_format_change"]:
            goals.add(U.g(1, "DY", L, "rollback_after_format_change"))
        n_srv = sum(1 for s in r["path"] if s.startswith("server"))
        seconds = (COST["fixture"] + COST["step"] * len(w["actions"])
                   + COST["server_transition"] * n_srv
                   + COST["client_transition"] * (len(r["path"]) - n_srv)
                   + (COST["session_app"] if sess in ("retained", "multi_actor") else 0))
        add("dynamic", L, r, goals, cells, seconds, is_ready)

    for cell, (case_id, goals, _) in U.atomic_of_cell.items():
        add("atomic", "-", {"candidate_id": case_id, "case_id": case_id}, goals, {cell}, 0.0,
            False)
    U.items = [(k[0], k[1], v) for k, v in sorted(best.items(), key=lambda kv: kv[1][1])]
    return U


def select(U: Universe, budget: int, *, measured: frozenset = frozenset(),
           covered: frozenset = frozenset(), suites: set | None = None,
           cap: int | None = None, admitted_only: bool = False,
           exclude: frozenset = frozenset()) -> dict:
    """Greedy budgeted cover. ``measured``: prerequisite cells already run (cost 0);
    ``covered``: goals already achieved; ``suites``: restrict candidates; ``cap``:
    an explicit count cap (stage 2: what stage 1 left); ``admitted_only``: only tests
    with no outstanding prerequisite (stage 2 runs admitted tests only, D11)."""
    reserve = int(round(budget * (RESERVE_INVESTIGATION + RESERVE_REPLACEMENT)))
    cap = budget - reserve if cap is None else cap
    items = [it for it in U.items if (suites is None or it[2][3] in suites)
             and (not admitted_only or not it[1]) and it[2][1] not in exclude]
    measured, covered = set(measured), set(covered)
    chosen: list[dict] = []
    used = 0

    def cost(it):
        new = it[1] - measured
        return len(new) + (0 if it[2][3] == "atomic" else 1), it[2][0] + COST["atomic"] * len(new)

    def rank(it, tiers):
        gain = sum(WEIGHT[U.tier[x]] for x in it[0] - covered if U.tier[x] in tiers)
        if gain <= 0:
            return 0.0
        n, s = cost(it)
        return float("inf") if n == 0 else gain / (n + s / MEAN_S)

    coverable1 = {x for it in items for x in it[0] if U.tier[x] == 1}

    def run(tiers, until_t1=False):
        nonlocal used
        tie = {i: hashlib.sha1(it[2][1].encode()).hexdigest() for i, it in enumerate(items)}
        heap = [(-r, tie[i], i) for i, it in enumerate(items) if (r := rank(it, tiers)) > 0]
        heapq.heapify(heap)
        since = 0
        while heap and used < cap:
            if until_t1 and not (coverable1 - covered):
                return
            _, t, i = heapq.heappop(heap)
            r = rank(items[i], tiers)
            if r <= 0:
                continue
            if heap and r < -heap[0][0] - 1e-9:
                heapq.heappush(heap, (-r, t, i))
                continue
            n, _s = cost(items[i])
            if used + n > cap:
                continue
            goals, cells, (sec, cid, case_id, suite, L) = items[i]
            for c in sorted(cells - measured):
                measured.add(c)
                acid, agoals, asec = U.atomic_of_cell[c]
                chosen.append({"suite": "atomic", "role": "prerequisite" if suite != "atomic"
                               else "atomic_pick", "candidate_id": acid, "case_id": acid,
                               "cell": list(c), "seconds_est": asec})
                covered.update(agoals)
            if suite != "atomic":
                chosen.append({"suite": suite, "lane": L, "role": "pick", "candidate_id": cid,
                               "case_id": case_id, "prerequisites": sorted(map(list, cells)),
                               "seconds_est": sec})
            covered.update(goals)
            used += n
            since += 1
            if since >= 150:  # shared prerequisites made others cheaper: re-rank
                since = 0
                heap = [(-r2, t2, j) for _, t2, j in heap if (r2 := rank(items[j], tiers)) > 0]
                heapq.heapify(heap)

    run({1}, until_t1=True)
    mandatory_after = used
    run({1, 2, 3})
    coverable = {x for it in items for x in it[0]} | {x for v in U.atomic_of_cell.values()
                                                       for x in v[1]}
    by_tier = {t: [x for x in coverable if U.tier[x] == t] for t in (1, 2, 3)}
    return {
        "budget": budget, "cap": cap, "reserve": reserve,
        "reserve_split": {"failure_investigation": int(round(budget * RESERVE_INVESTIGATION)),
                          "replacement": reserve - int(round(budget * RESERVE_INVESTIGATION))},
        "used": used, "mandatory_reached_after": mandatory_after,
        "chosen": chosen,
        "coverage": {f"T{t}": {"covered": sum(1 for x in xs if x in covered),
                               "coverable": len(xs)} for t, xs in by_tier.items()},
        "uncovered": {f"T{t}": sorted(("|".join(map(str, U.name(x))) for x in xs
                                       if x not in covered)) for t, xs in by_tier.items()},
        "covered_goal_ids": sorted(covered),
        "measured_cells": sorted(map(list, measured)),
    }


def eta(chosen: list[dict], reserve: int) -> dict:
    secs = sum(c["seconds_est"] for c in chosen)
    per = secs / len(chosen) if chosen else 0.0
    total = secs + per * reserve
    return {"basis": "cost model (P01 pilot + Step 9), not yet measured per stratum",
            "unoptimized_serial_h": round(total / 3600, 1),
            "conservative_2_workers_h": round(total / 1.8 / 3600, 1),
            "optimized_2_3_workers_h": [round(total * 0.30 / 2.5 / 3600, 1),
                                        round(total * 0.55 / 2.0 / 3600, 1)]}


def bench_cases(frozen: B.FrozenSuite, chosen: list[dict]) -> list[dict]:
    """Stage-1 cases (atomic) in the bench driver's selection format."""
    want = {c["case_id"]: c for c in chosen if c["suite"] == "atomic"}
    out = []
    for r in B._jsonl(frozen.atomic):
        c = want.get(r.get("case_id"))
        if c is None:
            continue
        f = B.features("atomic", r)
        out.append({"suite": "atomic", "case_id": r["case_id"], "candidate_id": r["candidate_id"],
                    "stratum": f"budget:{c['role']}", "lane": r["lane"], "client": r["client"],
                    "server": r["server"], "initial_format": r["initial_format"],
                    "status": r["status"], "mode": "atomic", "kind": "atomic",
                    "session_mode": "fresh", "transitions": 0, "path": [],
                    "family": r["family"], "length": 1,
                    "fixture_complexity": f["fixture_complexity"], "root": f["root"],
                    "operation_id": r["operation_id"]})
    missing = set(want) - {c["case_id"] for c in out}
    if missing:
        raise KeyError(f"selected atomic cases missing from the manifest: {sorted(missing)}")
    return out


def stage2(frozen: B.FrozenSuite, stage1_cells: set, stage1_executed: int, budget: int,
           executed_candidates: set | frozenset = frozenset(), *,
           universe: Universe | None = None) -> dict:
    """Re-select Stateful/Dynamic from tests admitted after stage 1 was recorded. The cap
    is what the budget leaves after stage 1 and the failure-investigation reserve (the
    replacement reserve is spent here); goals stage 1's atomic cases covered count.

    ``executed_candidates``: Stateful/Dynamic candidates already executed in an earlier
    tier (Phase 4.5: 1,000 -> 3,000). Their goals count as covered and they are never
    picked again, so raising the budget never repeats work."""
    U = universe or build(frozen)
    covered = set()
    for cell in stage1_cells:
        if cell in U.atomic_of_cell:
            covered |= U.atomic_of_cell[cell][1]
    for goals, _cells, meta in U.items:
        if meta[1] in executed_candidates:
            covered |= goals
    investigation = int(round(budget * RESERVE_INVESTIGATION))
    cap = budget - stage1_executed - investigation
    sel = select(U, budget, measured=frozenset(stage1_cells), covered=frozenset(covered),
                 suites={"stateful", "dynamic"}, cap=cap, admitted_only=True,
                 exclude=frozenset(executed_candidates))
    sel["stage1_executed"] = stage1_executed
    sel["investigation_reserve"] = investigation
    return sel


def bench_cases_multi(frozen: B.FrozenSuite, chosen: list[dict]) -> list[dict]:
    """Stateful/Dynamic picks in the bench driver's selection format."""
    want = {(c["suite"], c["candidate_id"]) for c in chosen if c["suite"] != "atomic"}
    workloads = B.read_workloads(frozen.dynamic_dir)
    out = []
    sources = (("stateful", B._jsonl(frozen.stateful)),
               ("dynamic", B.iter_dynamic(frozen.dynamic_dir)))
    for suite, records in sources:
        if not any(s == suite for s, _ in want):
            continue
        for r in records:
            if (suite, r["candidate_id"]) not in want:
                continue
            if not B.is_admitted(r):
                raise ValueError(f"{r['candidate_id']} is {r['status']}: stage 2 runs "
                                 "admitted tests only (D11)")
            f = B.features(suite, r, workloads)
            out.append({"suite": suite, "case_id": r["case_id"],
                        "candidate_id": r["candidate_id"], "stratum": "budget:pick",
                        "lane": r["lane"], "client": r["client"], "server": r["server"],
                        "initial_format": r["initial_format"], "status": r["status"],
                        "mode": f["mode"], "kind": f["kind"],
                        "session_mode": f["session_mode"], "transitions": f["transitions"],
                        "path": list(r.get("path") or ()), "family": f["family"],
                        "length": f["length"], "fixture_complexity": f["fixture_complexity"],
                        "root": f["root"], "operation_id": None})
    missing = want - {(c["suite"], c["candidate_id"]) for c in out}
    if missing:
        raise KeyError(f"stage-2 picks missing from the manifests: {sorted(missing)}")
    return out


def continue_plan(frozen: B.FrozenSuite, budget: int, *, executed: int,
                  measured_cells: set, executed_candidates: set) -> dict:
    """Raise the budget (e.g. 1,000 -> 3,000) without repeating work: everything already
    executed counts against the new budget, its prerequisite cells are measured (cost 0)
    and every goal it covered is covered. The result is staged like a fresh selection:
    its new atomic probes first (``bench_cases``), Stateful/Dynamic picks after they are
    recorded and admitted (``stage2``)."""
    U = build(frozen)
    # RL-0148: the suites are regenerated after capability is recorded, so a measured
    # cell that still leaves a test pending did not admit it and never will in this tier
    # (D11). Only unmeasured prerequisites can still be satisfied by new probes.
    U.items = [it for it in U.items if not (it[1] & measured_cells)]
    covered: set = set()
    for cell in measured_cells:
        if cell in U.atomic_of_cell:
            covered |= U.atomic_of_cell[cell][1]
    for goals, _cells, meta in U.items:
        if meta[1] in executed_candidates:
            covered |= goals
    reserve = int(round(budget * (RESERVE_INVESTIGATION + RESERVE_REPLACEMENT)))
    sel = select(U, budget, measured=frozenset(measured_cells), covered=frozenset(covered),
                 cap=budget - reserve - executed)
    sel["already_executed"] = executed
    return sel
