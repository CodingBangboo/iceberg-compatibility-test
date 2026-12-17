"""The Dynamic suite (Phase 4 Step 7, P4-06) under D20 and D21.

Generation is separate from execution admission (D20). The workload pool is the Step 6
Stateful suite itself: every Stateful test (curated and selected search histories) at its
own start pair and initial format, read from the Stateful manifest and checked against
the committed checksum (`reports/stateful_suite.json`). Nothing is searched again.

Each Stateful test is interleaved with binary transitions under D21's tiers:

* **T1, complete**: every 1-edge walk (all four directions, adjacent and skip, over the
  stable releases and the frozen main build) at every meaningful boundary;
* **T2**, on the multi-transition pool (all curated tests plus, per start pair and
  format, the first selected search history satisfying each of the six patterns):
  every ordered 2-edge walk at every pair of distinct boundaries, plus the
  same-boundary placement for mixed-order and direct-loop walks (the contract's
  explicitly modelled no-write controls);
* **T4**, on the same pool: closed walks of four adjacent edges (back to the start
  node) at every 4-combination of distinct boundaries. Closed walks of three adjacent
  edges do not exist (parity), so there is no T3.

Lanes, all distinct in the candidate identity:

* ``session_mode``: a plan whose transitions are all server transitions exists twice,
  ``retained`` (one client application spans the replacements) and ``fresh``, its
  control; every other plan is ``fresh``;
* **restart controls**: per pool test and boundary, a same-pin client and server
  restart (0 binary transitions);
* **multi-actor**: per multi-transition-pool test, client edge and boundary, a second
  live Spark client at the target release joins and runs the suffix while the first
  stays live, then the first reads (``client_actor_join`` / ``client_actor_return``;
  never counted as a binary transition).

Admission is D11 (dynamic = measured tier), replayed step by step from the root with
the client, server and format in force at each step; a plan blocked only by missing
measured evidence is BLOCKED_PENDING_ATOMIC_EVIDENCE and lists the evidence keys it
waits for. The keys' atomic candidates are written once, to a side file, not repeated
on ~1M lines. Candidate IDs do not depend on evidence, so revalidation never moves them.

Output (``artifacts/dynamic/``, not committed; reproducible, checksummed):

* ``shards/<NN>.jsonl``: one shard per start pair, the candidate records;
* ``workloads.jsonl``: the bound actions of every workload, keyed by identity;
* ``pending-links.jsonl``: evidence key -> atomic candidate IDs;
* ``index.json``: per-shard SHA-256 and line counts, and the summary.

Every record carries the coverage features Phase 4.5 selects on (D21): directions,
ordering class, adjacency, placement classes, release lane, end node, session, tier,
format, and a join key to the workload's operations and patterns. Summaries keep
*generated*, *selected*, *admitted* and *executed* coverage apart.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import combinations
from pathlib import Path
from typing import Iterable, Iterator

from ..adapters import capability as capability_files
from ..model.pins import canonical_json
from . import atomic_suite, stateful_suite
from .admission import validate_stepwise
from .ledger import DYNAMIC, candidate_identity, case_identity
from .patterns import PATTERN_IDS
from .releases import (
    ALL_DIRECTIONS,
    Node,
    Transition,
    bounded_walks,
    compile_schedule,
    directed_edges,
    restart_control,
)
from .workloads import Workload

GENERATOR_VERSION = "dynamic-suite/1"
#: The D21 tiers. Bounds are the contract's (`bounds.max_binary_transitions` = 4).
MAX_TRANSITIONS = 4
TIER_T1, TIER_T2, TIER_T4 = "T1", "T2", "T4"
KIND_TRANSITION = "transition"
KIND_RESTART = "restart_control"
KIND_MULTI_ACTOR = "multi_actor"
KINDS = (KIND_TRANSITION, KIND_RESTART, KIND_MULTI_ACTOR)
SESSION_FRESH, SESSION_RETAINED, SESSION_MULTI = "fresh", "retained", "multi_actor"
#: Representative search histories per start pair, format and pattern (D21).
REPRESENTATIVES_PER_PATTERN = 1

DEFAULT_DIR = Path("artifacts") / "dynamic"
STATEFUL_REPORT = Path("reports") / "stateful_suite.json"
STATEFUL_MANIFEST = Path("artifacts") / "stateful" / "stateful-manifest.jsonl"


# --------------------------------------------------------------------------- context

@dataclass
class Context:
    stateful: stateful_suite.Context
    edges: list[Transition]
    main_release: str | None
    stable_clients: tuple[str, ...]
    stable_servers: tuple[str, ...]
    tier: str = field(default_factory=lambda: capability_files.tier_for("measured", DYNAMIC))
    _walks: dict = field(default_factory=dict)

    @property
    def registry(self):
        return self.stateful.registry

    @property
    def evidence(self):
        return self.stateful.evidence

    @property
    def policy_version(self) -> str:
        return self.stateful.policy.policy_version

    def walks(self, node: Node, k: int) -> list[tuple[Transition, ...]]:
        key = (node, k)
        if key not in self._walks:
            self._walks[key] = [p for p in bounded_walks(node, self.edges, k, min_transitions=k)
                                if len(p) == k]
        return self._walks[key]


def build_context(repo: Path, inputs) -> Context:
    st = stateful_suite.build_context(repo, inputs, pools=False)
    main = st.atomic.main_release
    clients = tuple(inputs.clients)
    servers = tuple(inputs.servers)
    edges = directed_edges(clients + ((main,) if main else ()),
                           servers + ((main,) if main else ()))
    return Context(stateful=st, edges=edges, main_release=main,
                   stable_clients=clients, stable_servers=servers)


# ------------------------------------------------------------------------ the pool

def verify_stateful_manifest(repo: Path, manifest: Path) -> dict:
    """The pool is the committed Stateful suite: the manifest must match its checksum."""
    report = json.loads((repo / STATEFUL_REPORT).read_text())
    digest = hashlib.sha256()
    with manifest.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    if digest.hexdigest() != report["sha256"]:
        raise ValueError(
            f"{manifest} does not match reports/stateful_suite.json (sha256 "
            f"{digest.hexdigest()[:12]} != {report['sha256'][:12]}); regenerate it with "
            "scripts/stateful_suite.py generate")
    return {"manifest": manifest.name, "sha256": report["sha256"], "lines": report["lines"],
            "generator": report["generator"]["generator"]}


def boundaries(record: dict) -> list[int]:
    """Meaningful boundaries (D21): after a completed operation, before the next.

    Boundary ``i`` sits after action ``i``. A non-empty root counts as completed
    production, so boundary 0 is meaningful there; never inside fixture production,
    never after the last operation.
    """
    n = len(record["actions"])
    first = record.get("fixture_steps") or 0
    nonempty = record["root_fixture"] != "empty"
    return [i for i in range(first, n) if i >= 1 or nonempty]


def pool_by_pair(records: Iterable[dict]) -> dict[tuple[str, str], list[dict]]:
    """Stateful tests grouped by start pair, in manifest order (pair, format, curated,
    then selected search histories in selection order)."""
    out: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in records:
        if r.get("category") == "test" and r.get("actions"):
            out[(r["client"], r["server"])].append(r)
    return out


#: Curated transition families whose intent needs a lane Step 6 could not express, and
#: which the Dynamic suite now provides (D21): family -> the family they compile as.
#: ``concurrent`` and ``fault`` stay with the failure-semantics / interaction lanes
#: (gates 6 and 9): a boundary placement is not a concurrent commit or a lost response.
LANE_SEED_FAMILIES = {"server_forward_live": "server_forward"}


def lane_seed_records(ctx: Context, pair_kind: str, client: str, server: str) -> list[dict]:
    """Stateful-shaped records for curated interactions only the Dynamic suite can
    express (``INT.server_live_session``: one client session spans the server
    replacement). Their transition placement is the retained-session lane's."""
    from .workloads import load_curated

    seeds = [dict(r, transition_family=LANE_SEED_FAMILIES[r["transition_family"]])
             for r in ctx.stateful.inputs.interactions
             if r["transition_family"] in LANE_SEED_FAMILIES]
    out = []
    for fmt in ctx.stateful.inputs.formats:
        compiled, _rejected = load_curated(seeds, ctx.registry, ctx.stateful.policy,
                                           table_format=fmt)
        for workload in compiled:
            obligation, _root, _schedule = stateful_suite.admit(ctx.stateful, workload,
                                                                client, server)
            record = stateful_suite._record(ctx.stateful, workload, obligation, pair_kind)
            record.update(lane_seed="RETAINED_SESSION_LANE", in_stateful_manifest=False)
            out.append(record)
    return out


def multi_pool(records: list[dict]) -> set[str]:
    """Candidate IDs of one start pair's multi-transition pool (D21): every curated test,
    plus per format the first selected search history satisfying each pattern."""
    chosen = {r["candidate_id"] for r in records if r["source"] == "curated"}
    by_format: dict[int, list[dict]] = defaultdict(list)
    for r in records:
        if r["source"] == "search":
            by_format[r["initial_format"]].append(r)
    for fmt in sorted(by_format):
        for pattern in PATTERN_IDS:
            matching = [r for r in by_format[fmt] if pattern in (r.get("patterns") or ())]
            chosen.update(r["candidate_id"] for r in matching[:REPRESENTATIVES_PER_PATTERN])
    return chosen


# ------------------------------------------------------------------------ features

def ordering_class(path: tuple[Transition, ...]) -> str:
    if len(path) == 1:
        return "single"
    if len(path) == 2:
        a, b = path
        if a.component != b.component:
            return f"mixed_{a.component}_first"
        if b.target == a.source:
            return "loop"
        if a.direction == b.direction:
            return "repeated"
        return "partial_reverse"
    signature = "".join(t.component[0].upper() for t in path)
    closed = path[-1].target == path[0].source
    return f"{'closed' if closed else 'open'}_{len(path)}_{signature}"


def lane_of(ctx: Context, start: Node, path: tuple[Transition, ...], fmt: int) -> str:
    nodes = [start] + [t.target for t in path]
    if ctx.main_release and any(ctx.main_release in (n.client, n.server) for n in nodes):
        return atomic_suite.LANE_MAIN
    return atomic_suite.LANE_V4 if fmt == 4 else atomic_suite.LANE_ADOPTED


def _placement_classes(record: dict, placements: tuple[int, ...]) -> list[str]:
    n = len(record["actions"])
    first = record.get("fixture_steps") or 0
    out = []
    for b in placements:
        if b == first:
            out.append("after_root" if first == 0 else "after_fixture")
        elif b >= n:
            out.append("after_last")
        elif b == n - 1:
            out.append("before_last")
        else:
            out.append("interior")
    return out


def features(ctx: Context, record: dict, start: Node, path, placements, admission,
             kind: str) -> dict:
    binary = [t for t in path if t.is_binary]
    # Transitions in schedule order and the format in force at each (from admission).
    at_format = [(d.label, d.current_format, d.initial_format) for d in admission.steps
                 if d.kind == "transition"]
    rollback_after_format = any(
        lbl.startswith(("client_rollback", "server_rollback")) and cur is not None
        and init is not None and cur != init for lbl, cur, init in at_format)
    gaps = [b - a for a, b in zip(placements, placements[1:])]
    end = path[-1].target if path else start
    return {
        "directions": [t.direction for t in binary],
        "components": [t.component for t in binary],
        "adjacent": [bool(t.adjacent) for t in binary],
        "binary_transitions": len(binary),
        "ordering": ordering_class(tuple(binary)) if binary else kind,
        "placement_classes": _placement_classes(record, placements),
        "same_boundary": any(g == 0 for g in gaps),
        "operations_between": gaps,
        "end_node": [end.client, end.server],
        "releases": sorted({n for t in path for n in (t.from_pin, t.to_pin)}),
        "rollback_after_format_change": rollback_after_format,
        "format_changes_in_workload": any(
            a["operation_id"].startswith("FORMAT.upgrade") for a in record["actions"]),
    }


# ---------------------------------------------------------------------- generation

@dataclass(frozen=True)
class Plan:
    kind: str
    tier: str
    path: tuple[Transition, ...]
    placements: tuple[int, ...]
    session_mode: str


def plans_for(ctx: Context, record: dict, in_multi_pool: bool) -> Iterator[Plan]:
    """Every D21 plan of one Stateful test, in a fixed order."""
    start = Node(record["client"], record["server"])
    bounds = boundaries(record)
    if not bounds:
        return
    n = len(record["actions"])

    def sessions(path):
        if all(t.component == "server" for t in path):
            return (SESSION_FRESH, SESSION_RETAINED)
        return (SESSION_FRESH,)

    # T1: every 1-edge walk at every boundary.
    for (edge,) in ctx.walks(start, 1):
        for b in bounds:
            for session in sessions((edge,)):
                yield Plan(KIND_TRANSITION, TIER_T1, (edge,), (b,), session)
    if in_multi_pool:
        # T2: every ordered 2-edge walk at every pair of distinct boundaries; the same
        # boundary only for mixed-order and direct-loop walks (no-write controls).
        for path in ctx.walks(start, 2):
            cls = ordering_class(path)
            placements = list(combinations(bounds, 2))
            if cls.startswith("mixed_") or cls == "loop":
                placements += [(b, b) for b in bounds]
                placements.sort()
            for pl in placements:
                for session in sessions(path):
                    yield Plan(KIND_TRANSITION, TIER_T2, path, pl, session)
        # T4: closed walks of four adjacent edges.
        if len(bounds) >= 4:
            for path in ctx.walks(start, 4):
                if path[-1].target != start or not all(t.adjacent for t in path):
                    continue
                for pl in combinations(bounds, 4):
                    for session in sessions(path):
                        yield Plan(KIND_TRANSITION, TIER_T4, path, pl, session)
    # Restart controls: same pin, both components, every boundary.
    for component in ("client", "server"):
        for b in bounds:
            yield Plan(KIND_RESTART, "control", (restart_control(start, component),), (b,),
                       SESSION_FRESH)
    if in_multi_pool:
        # Multi-actor: a second live client at each other client release joins at the
        # boundary; the first stays live and reads after the last operation.
        for (edge,) in ctx.walks(start, 1):
            if edge.component != "client":
                continue
            join = Transition("client_actor_join", start, edge.target, edge.adjacent)
            back = Transition("client_actor_return", edge.target, start, edge.adjacent)
            for b in bounds:
                yield Plan(KIND_MULTI_ACTOR, "multi_actor", (join, back), (b, n),
                           SESSION_MULTI)


def _candidate(ctx: Context, record: dict, plan: Plan) -> str:
    return candidate_identity(
        mode=DYNAMIC, client=record["client"], server=record["server"],
        initial_format=record["initial_format"], workload_identity=record["workload_identity"],
        path=tuple(t.describe() for t in plan.path), placements=plan.placements,
        session_mode=plan.session_mode, policy_version=ctx.policy_version)


def restart_candidate(ctx: Context, record: dict, component: str, boundary: int) -> str:
    start = Node(record["client"], record["server"])
    return _candidate(ctx, record, Plan(KIND_RESTART, "control",
                                        (restart_control(start, component),), (boundary,),
                                        SESSION_FRESH))


def _pins(ctx: Context, path, start: Node) -> dict:
    clients = {start.client} | {t.to_pin for t in path if t.component == "client"}
    servers = {start.server} | {t.to_pin for t in path if t.component == "server"}
    out: dict = {"client": {}, "server": {}}
    for c in sorted(clients):
        out["client"].update(atomic_suite._pins(ctx.stateful.atomic, c, start.server)["client"])
    for s in sorted(servers):
        out["server"].update(atomic_suite._pins(ctx.stateful.atomic, start.client, s)["server"])
    return out


def admit(ctx: Context, workload: Workload, record: dict, plan: Plan):
    schedule = compile_schedule(workload.actions, plan.path, plan.placements)
    root = stateful_suite._root(workload)
    admission = validate_stepwise(
        schedule, root, ctx.registry, ctx.evidence, client=record["client"],
        server=record["server"], tier=ctx.tier,
        session_mode="fresh" if plan.session_mode == SESSION_MULTI else plan.session_mode)
    return schedule, root, admission


def status_of(admission) -> str:
    """The plan statuses of `plan._obligation`, without resolving links per plan."""
    if admission.admitted:
        if any(s.status == "EXPECTED_NEGATIVE" for s in admission.steps):
            return "ADMITTED_WITH_EXPECTED_NEGATIVE"
        return "ADMITTED"
    return "BLOCKED_PENDING_ATOMIC_EVIDENCE" if admission.pending_only else "BLOCKED"


#: One letter per step status (``step_codes`` on each line; legend in index.json).
STEP_CODES = {
    "ADMITTED": "A", "ADMITTED_AS_PROBE": "R", "EXPECTED_NEGATIVE": "E",
    "BLOCKED_PENDING_ATOMIC_EVIDENCE": "P", "BLOCKED_CAPABILITY_UNKNOWN": "U",
    "KNOWN_UNSUPPORTED": "K", "NOT_APPLICABLE": "X", "NO_ADAPTER": "M",
    "NOT_RUN_BLOCKED_PREFIX": "-", "TRANSITION_APPLIED": "T", "TRANSITION_GUARDED": "G",
}
CODE_STATUS = {v: k for k, v in STEP_CODES.items()}


def step_codes(admission) -> str:
    return "".join(STEP_CODES.get(d.status, "?") for d in admission.steps)


def evidence_key(key: dict) -> tuple:
    return (key["operation_id"], key["client"], key["server"], key["table_format"])


def record_of(ctx: Context, record: dict, plan: Plan, admission, *, in_multi_pool: bool) -> dict:
    start = Node(record["client"], record["server"])
    candidate = _candidate(ctx, record, plan)
    status = status_of(admission)
    case_id = None
    if status.startswith("ADMITTED"):
        pins = _pins(ctx, plan.path, start)
        if all(pins["client"].values()) and all(pins["server"].values()):
            case_id = case_identity(candidate, pins)
    feats = features(ctx, record, start, plan.path, plan.placements, admission, plan.kind)
    end = Node(*feats["end_node"])
    baseline = [record["candidate_id"]]
    if end != start and plan.kind == KIND_TRANSITION:
        baseline.append(stateful_suite._candidate(
            ctx.stateful, record["mode"], end.client, end.server, record["initial_format"],
            record["workload_identity"]))
    restart = sorted({restart_candidate(ctx, record, t.component, b)
                      for t, b in zip(plan.path, plan.placements) if t.is_binary})
    return {
        "candidate_id": candidate,
        "case_id": case_id,
        "mode": DYNAMIC,
        "kind": plan.kind,
        "tier": plan.tier,
        "lane": lane_of(ctx, start, plan.path, record["initial_format"]),
        "client": start.client,
        "server": start.server,
        "initial_format": record["initial_format"],
        "session_mode": plan.session_mode,
        "workload_identity": record["workload_identity"],
        "stateful_candidate_id": record["candidate_id"],
        "source": record["source"],
        "multi_transition_pool": in_multi_pool,
        "path": [t.describe() for t in plan.path],
        "placements": list(plan.placements),
        "features": feats,
        "status": status,
        # Pending reasons restate ``pending_evidence``; only other blocks keep text.
        "reasons": [r[:240] for r in admission.reasons
                    if "pending atomic evidence" not in r][:2],
        "step_codes": step_codes(admission),
        "pending_evidence": [list(evidence_key(k)) for k in admission.pending],
        "controls": {"baseline": baseline, "restart": restart,
                     "negative": {"mutation": "inject_wrong_expectation",
                                  "expected_negative_steps": [
                                      d.index for d in admission.steps
                                      if d.status == "EXPECTED_NEGATIVE"]}},
        "category": "test",
    }


def iter_pair(ctx: Context, records: list[dict]) -> Iterator[dict]:
    multi = multi_pool(records)
    for record in records:
        workload = stateful_suite.workload_of(record)
        in_multi = record["candidate_id"] in multi
        for plan in plans_for(ctx, record, in_multi):
            _schedule, _root, admission = admit(ctx, workload, record, plan)
            yield record_of(ctx, record, plan, admission, in_multi_pool=in_multi)


# ------------------------------------------------------------------- replay / spec

class ReplayMismatch(RuntimeError):
    """The manifest line no longer matches what this code generates."""


def path_of(ctx: Context, dyn: dict) -> tuple[Transition, ...]:
    """Rebuild the transitions of a record from its labels, walking from the start."""
    node = Node(dyn["client"], dyn["server"])
    out = []
    for label in dyn["path"]:
        direction, pins = label.split("[", 1)
        pins = pins.rstrip("]")
        for arrow in "^v=+-":
            # release ids contain '.', and main contains '-': split on the LAST arrow
            # that leaves two known releases.
            idx = pins.rfind(arrow)
            while idx > 0:
                a, b = pins[:idx], pins[idx + 1:]
                if _known(ctx, a) and _known(ctx, b):
                    break
                idx = pins.rfind(arrow, 0, idx)
            if idx > 0:
                break
        else:
            raise ReplayMismatch(f"cannot parse transition label {label!r}")
        component = "client" if direction.startswith("client") else "server"
        target = Node(b, node.server) if component == "client" else Node(node.client, b)
        if direction.endswith("restart_control"):
            t = restart_control(node, component)
        else:
            adjacent = _adjacent(ctx, component, a, b)
            t = Transition(direction, node, target, adjacent)
        out.append(t)
        node = t.target
    return tuple(out)


def _known(ctx: Context, release: str) -> bool:
    return release in ctx.stable_clients or release in ctx.stable_servers or (
        release == ctx.main_release)


def _adjacent(ctx: Context, component: str, a: str, b: str) -> bool:
    from .releases import release_sort_key

    axis = list(ctx.stable_clients if component == "client" else ctx.stable_servers)
    if ctx.main_release:
        axis.append(ctx.main_release)
    axis.sort(key=release_sort_key)
    return abs(axis.index(a) - axis.index(b)) == 1


def specify(ctx: Context, dyn: dict, workloads: dict[str, dict]) -> dict:
    """Rebuild the plan from its line and the workload table, and check its identity."""
    wl_record = dict(workloads[dyn["workload_identity"]], client=dyn["client"],
                     server=dyn["server"], candidate_id=dyn["stateful_candidate_id"])
    workload = stateful_suite.workload_of(wl_record)
    if workload.semantic_identity != dyn["workload_identity"]:
        raise ReplayMismatch(f"{dyn['candidate_id']}: workload identity differs")
    plan = Plan(dyn["kind"], dyn["tier"], path_of(ctx, dyn), tuple(dyn["placements"]),
                dyn["session_mode"])
    schedule, root, admission = admit(ctx, workload, wl_record, plan)
    rebuilt = record_of(ctx, wl_record, plan, admission,
                        in_multi_pool=dyn["multi_transition_pool"])
    for key in ("candidate_id", "case_id", "status"):
        if rebuilt[key] != dyn[key]:
            raise ReplayMismatch(f"{dyn['candidate_id']}: {key} rebuilt as {rebuilt[key]!r}, "
                                 f"manifest has {dyn[key]!r}")
    return {"record": dyn, "workload": workload, "workload_record": wl_record,
            "plan": plan, "schedule": schedule, "root": root, "admission": admission,
            "admission_tier": ctx.tier,
            "executable": dyn["status"].startswith("ADMITTED") and bool(dyn["case_id"])}


def revalidate_record(ctx: Context, dyn: dict, workloads: dict[str, dict]) -> dict:
    """D20: re-admit under the evidence ``ctx`` was built with; identity cannot move."""
    wl_record = dict(workloads[dyn["workload_identity"]], client=dyn["client"],
                     server=dyn["server"], candidate_id=dyn["stateful_candidate_id"])
    workload = stateful_suite.workload_of(wl_record)
    plan = Plan(dyn["kind"], dyn["tier"], path_of(ctx, dyn), tuple(dyn["placements"]),
                dyn["session_mode"])
    _s, _r, admission = admit(ctx, workload, wl_record, plan)
    rebuilt = record_of(ctx, wl_record, plan, admission,
                        in_multi_pool=dyn["multi_transition_pool"])
    assert rebuilt["candidate_id"] == dyn["candidate_id"], "candidate identity moved"
    return rebuilt


def workload_line(record: dict) -> dict:
    return {k: record.get(k) for k in (
        "workload_identity", "initial_format", "root_fixture", "fixture_steps", "source",
        "provenance", "origin_ids", "actions", "covered_operations", "patterns", "mode")}


# ------------------------------------------------------------------------- summary

def _bump(counter: dict, key, status: str) -> None:
    slot = counter.setdefault(key, {"generated": 0, "admitted": 0, "pending": 0,
                                    "blocked": 0})
    slot["generated"] += 1
    if status.startswith("ADMITTED"):
        slot["admitted"] += 1
    elif status == "BLOCKED_PENDING_ATOMIC_EVIDENCE":
        slot["pending"] += 1
    else:
        slot["blocked"] += 1


class Summary:
    """Generated coverage, split by every axis D21 and the Step 7 audit name.

    Only *generated* and *admitted* are known at generation; *selected* (Phase 4.5)
    and *executed* (representative runs, Phase 5) are separate records, never merged
    into these counts.
    """

    AXES = ("kind", "tier", "lane", "session_mode", "initial_format", "direction",
            "ordering", "placement_class", "binary_transitions", "release_pair",
            "end_lane_pair", "source", "pattern", "t1_edge_format")

    def __init__(self, workloads: dict[str, dict] | None = None) -> None:
        self.by: dict[str, dict] = {axis: {} for axis in self.AXES}
        self.status = Counter()
        self.total = 0
        self.pending_keys: set = set()
        self.workloads = workloads or {}
        self.flags = Counter()

    def add(self, r: dict) -> None:
        self.total += 1
        s = r["status"]
        self.status[s] += 1
        f = r["features"]
        for axis, value in (("kind", r["kind"]), ("tier", r["tier"]), ("lane", r["lane"]),
                            ("session_mode", r["session_mode"]),
                            ("initial_format", f"V{r['initial_format']}"),
                            ("ordering", f["ordering"]),
                            ("binary_transitions", str(f["binary_transitions"])),
                            ("release_pair", f"{r['client']} x {r['server']}"),
                            ("source", r["source"])):
            _bump(self.by[axis], value, s)
        for d in sorted(set(f["directions"])):
            _bump(self.by["direction"], d, s)
        for p in sorted(set(f["placement_classes"])):
            _bump(self.by["placement_class"], p, s)
        _bump(self.by["end_lane_pair"], " x ".join(f["end_node"]), s)
        if r["tier"] == TIER_T1:
            # Contract coverage rule: every one-edge path, per format.
            _bump(self.by["t1_edge_format"], f"C{r['client']}/S{r['server']} {r['path'][0]} V{r['initial_format']}", s)
        for pattern in (self.workloads.get(r["workload_identity"]) or {}).get("patterns") or ():
            _bump(self.by["pattern"], pattern, s)
        for k in r["pending_evidence"]:
            self.pending_keys.add(tuple(k))
        for flag in ("same_boundary", "rollback_after_format_change"):
            if f.get(flag):
                self.flags[flag] += 1
        if f["ordering"] == "loop" and any(g > 0 for g in f["operations_between"]):
            self.flags["round_trip_with_intervening_operations"] += 1

    def as_dict(self) -> dict:
        admitted = sum(v for k, v in self.status.items() if k.startswith("ADMITTED"))
        return {
            "generated": self.total,
            "admitted": admitted,
            "pending_atomic_evidence": self.status.get("BLOCKED_PENDING_ATOMIC_EVIDENCE", 0),
            "blocked_other": self.status.get("BLOCKED", 0),
            "by_status": dict(sorted(self.status.items())),
            "distinct_evidence_keys_pending": len(self.pending_keys),
            "flags": dict(sorted(self.flags.items())),
            "by": {axis: dict(sorted(v.items())) for axis, v in self.by.items()},
            "coverage_kinds": {
                "generated": "plans registered with a candidate id (this summary)",
                "admitted": "generated plans admitted under D11 with current measured "
                            "evidence (this summary)",
                "selected": "Phase 4.5 deterministic cost-aware selection; not made here",
                "executed": "plans actually run (representative validation only; "
                            "reports/dynamic_validation.json), never inferred from these "
                            "counts",
            },
        }


# ------------------------------------------------------------------- manifest I/O

def read_jsonl(path: Path) -> Iterator[dict]:
    import gzip

    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


def read_workloads(out_dir: Path) -> dict[str, dict]:
    return {w["workload_identity"]: w for w in read_jsonl(out_dir / "workloads.jsonl")}


def iter_manifest(out_dir: Path) -> Iterator[dict]:
    index = json.loads((out_dir / "index.json").read_text())
    for shard in index["shards"]:
        yield from read_jsonl(out_dir / "shards" / shard["file"])


def generator_settings(ctx: Context, stateful_source: dict) -> dict:
    return {
        "generator": GENERATOR_VERSION,
        "module": "src/iceberg_compat/planner/dynamic_suite.py",
        "decision": "D21",
        "stateful_source": stateful_source,
        "edges": len(ctx.edges),
        "edges_per_direction": {d: sum(1 for e in ctx.edges if e.direction == d)
                                for d in ALL_DIRECTIONS},
        "releases": {"clients": list(ctx.stable_clients), "servers": list(ctx.stable_servers),
                     "main": ctx.main_release},
        "tiers": {
            "T1": "every 1-edge walk x every meaningful boundary x every pool test",
            "T2": "multi-transition pool: every ordered 2-edge walk x every pair of "
                  "distinct boundaries; same boundary only for mixed-order and loop walks",
            "T3": "none: no closed walk of three adjacent edges exists",
            "T4": "multi-transition pool: closed walks of 4 adjacent edges x every "
                  "4-combination of distinct boundaries",
        },
        "max_binary_transitions": MAX_TRANSITIONS,
        "representatives_per_pattern": REPRESENTATIVES_PER_PATTERN,
        "session_lanes": "server-only paths: retained and fresh (control); others fresh",
        "admission_tier": ctx.tier,
        "step_codes": STEP_CODES,
        "shard_format": "gzip (mtime 0) JSON lines; sha256 over the uncompressed lines",
        "policy_version": ctx.policy_version,
        "capability_evidence": {k: v for k, v in ctx.stateful.evidence_record.items()
                                if k in ("source", "entries_total", "policy", "tiers")},
    }


def _peak_mb() -> float:
    import resource
    import sys

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    child = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    scale = 1 / (1024 * 1024) if sys.platform == "darwin" else 1 / 1024
    return round(max(peak, child) * scale, 1)


def _generate_shard(args) -> dict:
    """Worker: one start pair. Returns its shard's checksum, counts and summary."""
    repo, shard_path, records = args
    from .plan import load_inputs

    ctx = build_context(repo, load_inputs(repo))
    workloads = {r["workload_identity"]: workload_line(r) for r in records}
    summary = Summary(workloads)
    digest = hashlib.sha256()
    t0 = time.perf_counter()
    n = 0
    import gzip

    with gzip.GzipFile(shard_path, "wb", mtime=0, compresslevel=6) as out:
        for record in iter_pair(ctx, records):
            line = (canonical_json(record) + "\n").encode()
            digest.update(line)
            out.write(line)
            summary.add(record)
            n += 1
    return {"file": shard_path.name, "sha256": digest.hexdigest(), "lines": n,
            "seconds": round(time.perf_counter() - t0, 1), "summary": summary,
            "pending_keys": summary.pending_keys}


def generate(repo: Path, out_dir: Path, *, stateful_manifest: Path, workers: int | None = None,
             pairs: set[tuple[str, str]] | None = None) -> dict:
    """Write the suite. Deterministic: shard order is pair order, each shard is
    generated by one process from the manifest lines in manifest order."""
    from concurrent.futures import ProcessPoolExecutor

    from .plan import load_inputs

    started = time.perf_counter()
    source = verify_stateful_manifest(repo, stateful_manifest)
    inputs = load_inputs(repo)
    ctx = build_context(repo, inputs)
    groups = pool_by_pair(read_jsonl(stateful_manifest))
    for kind, c, s in ctx.stateful.pairs:
        groups[(c, s)].extend(lane_seed_records(ctx, kind, c, s))
    order = [(c, s) for _kind, c, s in ctx.stateful.pairs]
    if pairs is not None:
        order = [p for p in order if p in pairs]
    (out_dir / "shards").mkdir(parents=True, exist_ok=True)
    for stale in (out_dir / "shards").glob("*.jsonl*"):
        stale.unlink()

    workloads: dict[str, dict] = {}
    for pair in order:
        for r in groups[pair]:
            workloads.setdefault(r["workload_identity"], workload_line(r))
    wdigest, wlines = _write_lines(out_dir / "workloads.jsonl",
                                   (workloads[k] for k in sorted(workloads)))

    jobs = [(repo, out_dir / "shards" / f"{i:02d}.jsonl.gz", groups[pair])
            for i, pair in enumerate(order)]
    workers = workers or max(1, min(len(jobs), (os.cpu_count() or 2) - 1))
    if workers == 1:
        results = [_generate_shard(j) for j in jobs]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_generate_shard, jobs))

    total = Summary(workloads)
    pending: set = set()
    shards = []
    for pair, res in zip(order, results):
        part: Summary = res["summary"]
        total.total += part.total
        total.status.update(part.status)
        total.flags.update(part.flags)
        total.pending_keys |= part.pending_keys
        for axis in Summary.AXES:
            for key, slot in part.by[axis].items():
                dst = total.by[axis].setdefault(key, {"generated": 0, "admitted": 0,
                                                      "pending": 0, "blocked": 0})
                for k2 in dst:
                    dst[k2] += slot[k2]
        pending |= res["pending_keys"]
        shards.append({"pair": list(pair), "file": res["file"], "sha256": res["sha256"],
                       "lines": res["lines"], "seconds": res["seconds"]})

    link_ctx = atomic_suite.link_context(repo, inputs)
    ldigest, llines = _write_lines(out_dir / "pending-links.jsonl", (
        {"key": list(k), "atomic_candidates": atomic_suite.atomic_links(link_ctx, *k)}
        for k in sorted(pending, key=lambda k: tuple(str(x) for x in k))))
    combined = hashlib.sha256()
    for s in shards:
        combined.update(s["sha256"].encode())
    index = {
        "generator": generator_settings(ctx, source),
        "shards": shards,
        "lines": sum(s["lines"] for s in shards),
        "sha256": combined.hexdigest(),
        "workloads": {"file": "workloads.jsonl", "sha256": wdigest, "lines": wlines},
        "pending_links": {"file": "pending-links.jsonl", "sha256": ldigest, "lines": llines},
        "summary": total.as_dict(),
        "measurement": {"generation_s": round(time.perf_counter() - started, 1),
                        "workers": workers, "peak_rss_mb": _peak_mb(),
                        "note": "wall clock and memory of this machine; not compared by "
                                "verify"},
    }
    (out_dir / "index.json").write_text(json.dumps(index, indent=1, sort_keys=True) + "\n")
    return index


def _write_lines(path: Path, records: Iterable[dict]) -> tuple[str, int]:
    digest = hashlib.sha256()
    n = 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as out:
        for r in records:
            line = (canonical_json(r) + "\n").encode()
            digest.update(line)
            out.write(line)
            n += 1
    return digest.hexdigest(), n


# ------------------------------------------------------------------------- export

#: What every transition kind must prove at run time (`runner/execute.py`).
ATTESTATION = {
    "server": ["server container replaced (container id differs)",
               "server readiness after replacement",
               "catalog database and warehouse volumes preserved (same mountpoints)",
               "client process untouched (retained lane: same client application id)",
               "state verified before the next mutation"],
    "client": ["new client process on the target pinned classpath",
               "effective runtime reports the target pin (version; a build from a "
               "pinned commit by its commit)",
               "server container untouched",
               "state verified before the next mutation"],
    "client_actor_join": ["a second client application at to_pin is live",
                          "the first application is still live (distinct application ids)",
                          "effective runtime of the second reports the target pin",
                          "state verified before the next mutation"],
    "client_actor_return": ["the first application, live throughout, acts again",
                            "its read of the table matches the model (closing read)"],
    "restart_control": ["same pin before and after (0 binary transitions)",
                        "server: container replaced at the same image; client: a new "
                        "process at the same classpath",
                        "state verified before the next mutation"],
}


def _attestation_kind(t: Transition) -> str:
    if t.direction.endswith("restart_control"):
        return "restart_control"
    if t.direction.endswith(("actor_join", "actor_return")):
        return t.direction
    return t.component


def export_record(ctx: Context, dyn: dict, workloads: dict[str, dict], refs: dict) -> dict:
    """One fully specified, executor-consumable dynamic test (plan-export/1)."""
    from .ledger import Obligation
    from .plan import export_plan_record

    spec = specify(ctx, dyn, workloads)
    workload, admission, plan = spec["workload"], spec["admission"], spec["plan"]
    obligation = Obligation(
        candidate_id=dyn["candidate_id"], mode=DYNAMIC, client=dyn["client"],
        server=dyn["server"], initial_format=dyn["initial_format"],
        workload_identity=dyn["workload_identity"],
        operations=tuple(a.operation_id for a in workload.actions),
        path=tuple(dyn["path"]), placements=tuple(dyn["placements"]),
        provenance=workload.provenance, origin_ids=workload.origin_ids,
        session_mode=dyn["session_mode"], status=dyn["status"],
        reasons=tuple(admission.reasons), case_id=dyn["case_id"],
        step_decisions=tuple(s.as_dict() for s in admission.steps),
        verification_points=tuple(admission.verification_points))
    out = export_plan_record(ctx.stateful.inputs, obligation, spec["root"], spec["schedule"],
                             refs)
    start = Node(dyn["client"], dyn["server"])
    pins = _pins(ctx, plan.path, start)
    out["version_bindings"] = {
        "client": {"release": dyn["client"], "pin": pins["client"][dyn["client"]]},
        "server": {"release": dyn["server"], "pin": pins["server"][dyn["server"]]},
        "all_releases_in_path": pins,
    }
    wl = workloads[dyn["workload_identity"]]
    fixture_steps = wl.get("fixture_steps") or 0
    steps = out["test"]["steps"]
    actor, session = "A", dyn["session_mode"]
    previous_state = out["test"]["fixture"]["root_state"]
    op_seen = 0
    position = -1  # index of the transition in the path (edges may repeat in a walk)
    for step in steps:
        if step["kind"] == "operation":
            op_seen += 1
            if op_seen <= fixture_steps:
                step["role"] = "fixture_production"
            step["actor"] = actor
            step["session"] = ("new client process" if session == SESSION_FRESH
                               else f"live application of actor {actor}")
            previous_state = step.get("expected_state") or previous_state
            continue
        position += 1
        t = plan.path[position]
        kind = _attestation_kind(t)
        if kind == "client_actor_join":
            actor = "B"
        elif kind == "client_actor_return":
            actor = "A"
        step.update(
            transition_kind=kind,
            binary=t.is_binary,
            placement_after_operation=dyn["placements"][position],
            expected_state_before=previous_state,
            # A binary replacement never changes the logical state or the format.
            expected_state_after=previous_state,
            artifacts={"from": pins[t.component].get(t.from_pin),
                       "to": pins[t.component].get(t.to_pin)},
            attestation=ATTESTATION[kind],
            actor_after=actor,
            session_after=("new client process" if session == SESSION_FRESH
                           else "the same live application" if t.component == "server"
                           else f"live application of actor {actor}"),
        )
    out["test"]["transitions"] = [s for s in steps if s["kind"] == "transition"]
    out.update(
        suite="dynamic", kind=dyn["kind"], tier=dyn["tier"], lane=dyn["lane"],
        source=dyn["source"], root_fixture=wl["root_fixture"], fixture_steps=fixture_steps,
        patterns=wl.get("patterns") or [], features=dyn["features"],
        controls=dyn["controls"], stateful_candidate_id=dyn["stateful_candidate_id"],
        pending_atomic_evidence=[
            {"key": k, "atomic_candidates": refs.get("_links", {}).get(tuple(k), [])}
            for k in dyn["pending_evidence"]],
        actors={"A": {"client": dyn["client"], "live": "whole test"
                      if session in (SESSION_RETAINED, SESSION_MULTI) else "per step"}}
        | ({"B": {"client": plan.path[0].to_pin, "live": "from its join to the end"}}
           if dyn["kind"] == KIND_MULTI_ACTOR else {}),
        category="test")
    out["test"]["fixture"]["recipe"] = wl["root_fixture"]
    return out


def export_refs(repo: Path, out_dir: Path) -> dict:
    refs = atomic_suite.export_refs(repo)
    refs["_links"] = {tuple(r["key"]): r["atomic_candidates"]
                      for r in read_jsonl(out_dir / "pending-links.jsonl")}
    return refs


# ------------------------------------------------------- representative selection

def _ops(dyn: dict, workloads: dict) -> list[str]:
    return [a["operation_id"] for a in workloads[dyn["workload_identity"]]["actions"]]


def _writes_between(dyn: dict, workloads: dict) -> bool:
    ops = _ops(dyn, workloads)
    a, b = dyn["placements"][:2]
    return any(op.startswith(("WRITE.", "DELETE.", "UPDATE.", "MERGE."))
               for op in ops[a:b])


#: Instruction 4's strata, in selection order: (name, predicate). Fresh lane unless the
#: stratum is about sessions; adopted lane unless it is about V4/main.
STRATA = (
    ("direction:server_upgrade", lambda r, w: r["features"]["directions"] == ["server_upgrade"]
     and r["session_mode"] == SESSION_FRESH),
    ("direction:server_rollback", lambda r, w: r["features"]["directions"] == ["server_rollback"]
     and r["session_mode"] == SESSION_FRESH),
    ("direction:client_upgrade", lambda r, w: r["features"]["directions"] == ["client_upgrade"]),
    ("direction:client_rollback", lambda r, w: r["features"]["directions"] == ["client_rollback"]),
    ("order:mixed_client_first", lambda r, w: r["features"]["ordering"] == "mixed_client_first"
     and not r["features"]["same_boundary"]),
    ("order:mixed_server_first", lambda r, w: r["features"]["ordering"] == "mixed_server_first"
     and not r["features"]["same_boundary"]),
    ("placement:interior", lambda r, w: r["tier"] == "T1"
     and r["features"]["placement_classes"] == ["interior"]),
    ("placement:after_fixture", lambda r, w: r["tier"] == "T1"
     and r["features"]["placement_classes"] == ["after_fixture"]),
    ("round_trip_with_writes", lambda r, w: r["features"]["ordering"] == "loop"
     and not r["features"]["same_boundary"] and _writes_between(r, w)),
    ("rollback_after_format_evolution",
     lambda r, w: r["features"]["rollback_after_format_change"]),
    ("session:retained", lambda r, w: r["session_mode"] == SESSION_RETAINED),
    ("control:client_restart", lambda r, w: r["kind"] == KIND_RESTART
     and r["path"][0].startswith("client")),
    ("control:server_restart", lambda r, w: r["kind"] == KIND_RESTART
     and r["path"][0].startswith("server")),
    ("multi_actor", lambda r, w: r["kind"] == KIND_MULTI_ACTOR),
    ("negative_control", lambda r, w: r["status"] == "ADMITTED_WITH_EXPECTED_NEGATIVE"
     and r["tier"] == "T1"),
)
V4_STRATA = (
    ("v4:server_transition", lambda r, w: r["lane"] == atomic_suite.LANE_V4
     and r["features"]["components"] == ["server"] and r["session_mode"] == SESSION_FRESH),
    ("v4:client_transition", lambda r, w: r["lane"] == atomic_suite.LANE_V4
     and r["features"]["components"] == ["client"]),
    ("main:transition", lambda r, w: r["lane"] == atomic_suite.LANE_MAIN
     and r["features"]["binary_transitions"] == 1 and r["session_mode"] == SESSION_FRESH),
)


#: Start pairs of the representative selection: the measured cell, and the pairs one
#: adopted upgrade below it (server, client, both), so every direction and both mixed
#: orders exist in the adopted lane.
REPRESENTATIVE_PAIRS = (("1.12.0", "1.12.0"), ("1.12.0", "1.11.0"), ("1.11.0", "1.12.0"),
                        ("1.11.0", "1.11.0"))


def _negative_ops(r: dict, workloads: dict) -> list[str]:
    """Operations of the steps admission expects to be rejected (code ``E``)."""
    ops = _ops(r, workloads)
    out, k = [], 0
    for code in r["step_codes"]:
        if code in "TG":
            continue
        if code == "E":
            out.append(ops[k])
        k += 1
    return out


def _sides(r: dict, workloads: dict) -> tuple[int, int]:
    """Semantic operations before the first and after the last transition."""
    wl = workloads[r["workload_identity"]]
    first = wl.get("fixture_steps") or 0
    n = len(wl["actions"])
    return r["placements"][0] - first, n - r["placements"][-1]


def representative_selection(records: Iterable[dict], workloads: dict, *,
                             pairs=REPRESENTATIVE_PAIRS,
                             known: frozenset = frozenset(),
                             avoid: frozenset = frozenset(),
                             registered: frozenset | None = None,
                             executable_only: bool = False) -> list[dict]:
    """Deterministic and stratified (Step 7 instruction 4), designed to need little new
    evidence and to exercise real work on both sides of a transition.

    Candidates: admitted tests and tests pending atomic evidence (D20: their evidence is
    measured before the run), from ``pairs``. Per stratum, greedily the candidate adding
    the fewest evidence keys not yet in ``known`` or needed by tests already chosen;
    ties prefer operations on both sides of the transitions, then more operations, then
    the candidate id. ``avoid``: evidence keys observed not to pass, so a test needing
    one can never be admitted. ``registered``: operations with an expected-rejection
    registry entry; a test whose expected-negative step is on another operation can
    only end BLOCKED (D9: never retroactively expected), so it is not chosen (measured
    in run-s7-dynamic: FORMAT.v3_default_read). A chosen test that matches a later
    stratum covers it."""
    strata = STRATA + V4_STRATA
    wanted = {tuple(p) for p in pairs}
    pool: dict[str, list[dict]] = {name: [] for name, _ in strata}
    for r in records:
        if (r["client"], r["server"]) not in wanted:
            continue
        ok = r["status"].startswith("ADMITTED") and r["case_id"]
        if executable_only and not ok:
            continue
        if not ok and r["status"] != "BLOCKED_PENDING_ATOMIC_EVIDENCE":
            continue
        keys = {tuple(k) for k in r["pending_evidence"]}
        if keys & avoid:
            continue
        if registered is not None and any(
                op not in registered for op in _negative_ops(r, workloads)):
            continue
        for name, pred in strata:
            if name.startswith(("v4:", "main:")) or r["lane"] == atomic_suite.LANE_ADOPTED:
                if pred(r, workloads):
                    pool[name].append(r)
    chosen: list[dict] = []
    strata_of: dict[str, list[str]] = {}
    have = set(known)
    for name, pred in strata:
        covering = [c for c in chosen if pred(c, workloads)]
        if covering:
            strata_of[covering[0]["candidate_id"]].append(name)
            continue

        def cost(r):
            new = {tuple(k) for k in r["pending_evidence"]} - have
            before, after = _sides(r, workloads)
            return (len(new), -(before >= 1 and after >= 1), -min(before, 3),
                    -min(after, 3), len(r["step_codes"]), r["candidate_id"])

        if pool[name]:
            best = min(pool[name], key=cost)
            chosen.append(best)
            strata_of[best["candidate_id"]] = [name]
            have |= {tuple(k) for k in best["pending_evidence"]}
    return [dict(r, strata=strata_of[r["candidate_id"]]) for r in chosen]


def committed_summary(index: dict) -> dict:
    """What `reports/dynamic_suite.json` commits: everything in the index that is a
    function of the inputs (machine timings excluded), so regeneration is checked."""
    return {k: v for k, v in index.items() if k != "measurement"} | {
        "shards": [{k: v for k, v in s.items() if k != "seconds"} for s in index["shards"]],
        "measurement_reference": index.get("measurement"),
    }
