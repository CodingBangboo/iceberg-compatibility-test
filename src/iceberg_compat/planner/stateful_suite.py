"""The complete Stateful suite (Phase 4 Step 6, P4-04/P4-05) under D20.

Generation is separate from execution admission. For every release pair (the 16 stable
pairs and the 9 pairs with the frozen main build) and every initial table format
V1-V4, the suite holds:

* every curated interaction (spec/phase2/interactions.json), compiled faithfully
  (planner/workloads.load_curated, root recipes in planner/roots.py) or registered
  with its blockers and a category, never dropped;
* the coverage-guided histories (D19) selected per format from the empty, base and
  typed roots, under the approved budget (``SELECTED_PER_FORMAT`` = 50, the scale the
  budget was calibrated against, docs/phase4/STEP6_SEARCH.md).

Each obligation is admitted under D11 (stateful = measured tier): a plan whose only
obstacle is missing measured evidence is BLOCKED_PENDING_ATOMIC_EVIDENCE and lists the
atomic candidates that would unblock it (D20). Candidate IDs are independent of
evidence, so revalidation never changes them.

The manifest (JSON Lines) is deterministic; each line carries the bound actions, so a
test is rebuilt from the line and checked against its identity (`specify`). The
standalone export is planner/export.py's (`export_record`).
"""

from __future__ import annotations

import hashlib
import json
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator

from ..adapters import capability as capability_files
from ..model.pins import canonical_json
from . import atomic_suite, coverage_search
from .admission import validate_stepwise
from .ledger import ATOMIC, STATEFUL, candidate_identity
from .operations import Registry, bind
from .plan import SEARCH_ROOTS, PlanInputs, _obligation, build_workload_pool, export_plan_record
from .releases import compile_schedule
from .workloads import Policy, Workload, initial_state

GENERATOR_VERSION = "stateful-suite/1"
SELECTED_PER_FORMAT = 50

#: Curated blocker class -> obligation category (no test can be materialised).
BLOCKER_CATEGORY = {
    "LANE_REQUIRED": "other_lane",
    "FIXTURE_FORMAT": "inapplicable",
    "NOT_APPLICABLE": "inapplicable",
    "FIXTURE_UNPRODUCIBLE": "technically_blocked",
    "MODEL_CONTRACT": "implementation_gap",
    "FIXTURE_NOT_MODELLED": "implementation_gap",
    "NO_ADAPTER": "implementation_gap",
    "SUCCESSOR_NOT_MODELLED": "implementation_gap",
    "EFFECT_UNKNOWN": "implementation_gap",
    "PARAMETERS_NOT_BINDABLE": "implementation_gap",
}
#: Precedence when an interaction has several blockers (the most fundamental wins).
CATEGORY_ORDER = ("inapplicable", "other_lane", "technically_blocked", "implementation_gap")


@dataclass
class Context:
    inputs: PlanInputs
    registry: Registry
    evidence: object
    evidence_record: dict
    atomic: atomic_suite.Context
    policy: Policy
    selected: int
    pairs: list
    tier: str
    pools: dict = field(default_factory=dict)  # format -> (curated, selected, rejections, coverage)
    measurement: dict = field(default_factory=dict)


#: A-45-36 (user, 2026-12-21): namespace, catalog, table and view operations the
#: 50-history selection left without any multi-step history, plus the three
#: RL-0149 operations, are kept in at least one history per format. The floor only
#: appends to the selection (coverage_search.select).
FLOOR_OPS = (
    "NS.exists", "NS.create_if_exists", "CAT.pagination",
    "NS.set", "NS.list", "NS.list_nested",
    "TABLE.list", "TABLE.rename", "TABLE.rename_conflict", "TABLE.rename_cross_namespace",
    "TABLE.ctas", "TABLE.ctas_failure", "TABLE.rtas", "TABLE.rtas_failure",
    "TABLE.set_property", "TABLE.location", "TABLE.create_or_replace_existing",
    "TABLE.drop_missing_guard",
    "VIEW.create_location", "VIEW.drop", "VIEW.rename", "VIEW.replace",
    "VIEW.set_properties", "VIEW.show_create",
)


def build_context(repo: Path, inputs: PlanInputs, *, selected: int = SELECTED_PER_FORMAT,
                  policy: Policy | None = None, clients=None, servers=None,
                  formats: tuple[int, ...] | None = None, pools: bool = True) -> Context:
    """``pools=False``: no search, for replaying, exporting or auditing manifest lines."""
    atomic = atomic_suite.build_context(
        repo, inputs, atomic_suite.Settings(capability_policy="measured"),
        clients=clients, servers=servers)
    # Step 8: the Atomic registry also holds the V4 operation variants (V4-R03), which
    # have format-4 atomic cells only; the Stateful search pool must not see them, so
    # this suite's registry is the inventory's alone, as before Step 8.
    registry = Registry(inputs.inventory_ids)
    ctx = Context(
        inputs=inputs, registry=registry, evidence=atomic.evidence,
        evidence_record=atomic.evidence_record, atomic=atomic,
        policy=policy or Policy(), selected=selected, pairs=atomic.pairs,
        tier=capability_files.tier_for("measured", STATEFUL))
    if pools:
        _build_pools(ctx, formats or tuple(inputs.formats))
    return ctx


def _build_pools(ctx: Context, formats: tuple[int, ...]) -> None:
    memo: dict = {}
    deadline = coverage_search.Deadline(ctx.policy.hard_timeout_s)
    universe = {a.operation_id for a in ctx.registry.ready_adapters()}
    started = time.perf_counter()
    for fmt in formats:
        t0 = time.perf_counter()
        pool, gen_ledger, rejections = build_workload_pool(
            ctx.registry, ctx.policy, ctx.evidence, ctx.inputs, table_format=fmt,
            max_workloads=ctx.selected, deadline=deadline, memo=memo)
        curated = [w for w in pool if "curated" in w.provenance]
        search_pool = [w for w in pool if "curated" not in w.provenance and len(w) >= 2]
        chosen = coverage_search.select(search_pool, ctx.selected, floor_ops=FLOOR_OPS)
        ctx.pools[fmt] = {
            "curated": curated, "selected": chosen, "rejections": rejections,
            "coverage": {
                "explored": coverage_search.coverage_of(search_pool, universe),
                "selected": coverage_search.coverage_of(chosen, universe),
                "curated": coverage_search.coverage_of(curated, universe),
            },
            "searches": getattr(gen_ledger, "searches", None),
        }
        ctx.measurement[f"pool_V{fmt}_s"] = round(time.perf_counter() - t0, 1)
    ctx.measurement["generation_s"] = round(time.perf_counter() - started, 1)
    ctx.measurement["hard_timeout_hit"] = deadline.hit_at is not None
    if deadline.hit_at is not None:
        # RL-0107 (auditor D-08): a wall-clock stop truncates the search, so the
        # suite would depend on machine load. Refuse it rather than emit it.
        raise RuntimeError(
            f"stateful generation hit its hard timeout ({ctx.policy.hard_timeout_s}s): "
            "the suite would be truncated by machine load; rerun on an idle machine")


def lane_of(pair_kind: str, fmt: int) -> str:
    return atomic_suite.lane_of(pair_kind, fmt)


def _mode(workload: Workload) -> str:
    # A single-step curated record is atomic in shape (plan.py binds it so as well).
    return ATOMIC if len(workload) == 1 else STATEFUL


def _candidate(ctx: Context, mode: str, client: str, server: str, fmt: int,
               identity: str) -> str:
    return candidate_identity(mode=mode, client=client, server=server, initial_format=fmt,
                              workload_identity=identity, path=(), placements=(),
                              session_mode="fresh",
                              policy_version=ctx.policy.policy_version)


def _root(workload: Workload):
    return initial_state(workload.initial_format, seeded=workload.root_fixture != "empty")


def admit(ctx: Context, workload: Workload, client: str, server: str):
    schedule = compile_schedule(workload.actions, (), ())
    root = _root(workload)
    mode = _mode(workload)
    tier = capability_files.tier_for("measured", mode)
    admission = validate_stepwise(schedule, root, ctx.registry, ctx.evidence,
                                  client=client, server=server, tier=tier)
    candidate = _candidate(ctx, mode, client, server, workload.initial_format,
                           workload.semantic_identity)
    obligation = _obligation(candidate, mode, client, server, workload.initial_format,
                             workload, (), (), admission, ctx.inputs)
    if obligation.case_id is None and obligation.status.startswith("ADMITTED"):
        # RL-0088: plan._obligation knows only the stable axes' pins, so an admitted
        # plan with the frozen main build had no case id and could never execute.
        # The Atomic and Dynamic suites mint with atomic_suite._pins, which knows the
        # pinned-main artifacts; so does this now. A stable pair's id is unchanged
        # (_obligation already minted it).
        pins = atomic_suite._pins(ctx.atomic, client, server)
        if all(pins["client"].values()) and all(pins["server"].values()):
            from dataclasses import replace as _replace
            from .ledger import case_identity
            obligation = _replace(obligation, case_id=case_identity(candidate, pins))
    return obligation, root, schedule


def _record(ctx: Context, workload: Workload, obligation, pair_kind: str) -> dict:
    fixture_steps = workload.fixture_steps
    covered = [a.operation_id for a in workload.actions[fixture_steps:]]
    return {
        "candidate_id": obligation.candidate_id,
        "case_id": obligation.case_id,
        "mode": obligation.mode,
        "lane": lane_of(pair_kind, workload.initial_format),
        "client": obligation.client,
        "server": obligation.server,
        "initial_format": workload.initial_format,
        "root_fixture": workload.root_fixture,
        "fixture_steps": fixture_steps,
        "source": "curated" if "curated" in workload.provenance else "search",
        "provenance": list(workload.provenance),
        "origin_ids": list(workload.origin_ids),
        "workload_identity": workload.semantic_identity,
        "actions": [{"operation_id": a.operation_id, "args": dict(a.args)}
                    for a in workload.actions],
        "covered_operations": covered,
        "patterns": list(workload.patterns),
        "status": obligation.status,
        "reasons": list(obligation.reasons),
        "step_statuses": [d["status"] for d in obligation.step_decisions],
        "pending_atomic_evidence": list(obligation.pending_atomic_evidence),
        "category": "test",
    }


def _no_test_record(ctx: Context, rejection: dict, client: str, server: str, fmt: int,
                    pair_kind: str) -> dict:
    classes = [b["class"] for b in rejection.get("blockers") or []]
    cats = {BLOCKER_CATEGORY.get(c, "implementation_gap") for c in classes} or {
        "implementation_gap"}
    category = next(c for c in CATEGORY_ORDER if c in cats)
    identity = f"CURATED_DISPOSITION.{rejection['interaction_id']}"
    return {
        "candidate_id": _candidate(ctx, STATEFUL, client, server, fmt, identity),
        "case_id": None,
        "mode": STATEFUL,
        "lane": lane_of(pair_kind, fmt),
        "client": client, "server": server, "initial_format": fmt,
        "root_fixture": rejection.get("fixture_id"),
        "source": "curated", "origin_ids": [rejection["interaction_id"]],
        "workload_identity": None, "actions": None,
        "status": "NO_TEST",
        "category": category,
        "blockers": [{"class": b["class"], "detail": b.get("detail", "")[:400]}
                     for b in rejection.get("blockers") or []],
        "reasons": [rejection.get("reason", "")[:400]],
    }


def iter_obligations(ctx: Context) -> Iterator[dict]:
    """pair (stable, then main), format, curated (interaction order) then selected
    search histories (selection order), then curated dispositions."""
    for pair_kind, client, server in ctx.pairs:
        for fmt in sorted(ctx.pools):
            pool = ctx.pools[fmt]
            for workload in pool["curated"] + pool["selected"]:
                obligation, _root_state, _schedule = admit(ctx, workload, client, server)
                yield _record(ctx, workload, obligation, pair_kind)
            for rejection in sorted(pool["rejections"], key=lambda r: r["interaction_id"]):
                yield _no_test_record(ctx, rejection, client, server, fmt, pair_kind)


# ---------------------------------------------------------------------------- replay

class ReplayMismatch(RuntimeError):
    """The manifest line no longer matches what this code generates."""


def workload_of(record: dict) -> Workload:
    if not record.get("actions"):
        raise ValueError(f"{record['candidate_id']} has no test: {record.get('category')}")
    return Workload(
        actions=tuple(bind(a["operation_id"], a["args"]) for a in record["actions"]),
        initial_format=record["initial_format"], root_fixture=record["root_fixture"],
        provenance=tuple(record.get("provenance") or ()),
        origin_ids=tuple(record.get("origin_ids") or ()),
        fixture_steps=record.get("fixture_steps", 0))


def specify(ctx: Context, record: dict) -> dict:
    """Rebuild the test from the line (admitted or not) and check its identity."""
    workload = workload_of(record)
    if workload.semantic_identity != record["workload_identity"]:
        raise ReplayMismatch(f"{record['candidate_id']}: workload identity differs")
    obligation, root, schedule = admit(ctx, workload, record["client"], record["server"])
    for key, value in (("candidate_id", obligation.candidate_id),
                       ("case_id", obligation.case_id), ("status", obligation.status)):
        if value != record[key]:
            raise ReplayMismatch(f"{record['candidate_id']}: {key} rebuilt as {value!r}, "
                                 f"manifest has {record[key]!r}")
    return {"record": record, "workload": workload, "obligation": obligation,
            "root": root, "schedule": schedule,
            "admission_tier": capability_files.tier_for("measured", obligation.mode),
            "executable": obligation.status.startswith("ADMITTED") and bool(obligation.case_id)}


def export_record(ctx: Context, record: dict, refs: dict) -> dict:
    if not record.get("actions"):
        return {"export_version": "plan-export/1", "suite": "stateful",
                "candidate_id": record["candidate_id"], "case_id": None,
                "status": record["status"], "category": record["category"],
                "origin_ids": record["origin_ids"], "lane": record["lane"],
                "initial_format": record["initial_format"],
                "version_bindings": {"client": {"release": record["client"]},
                                     "server": {"release": record["server"]}},
                "executable": False, "test": None, "blockers": record["blockers"]}
    spec = specify(ctx, record)
    out = export_plan_record(ctx.inputs, spec["obligation"], spec["root"], spec["schedule"],
                             refs)
    pins = atomic_suite._pins(ctx.atomic, record["client"], record["server"])
    out["version_bindings"]["client"]["pin"] = pins["client"][record["client"]]
    out["version_bindings"]["server"]["pin"] = pins["server"][record["server"]]
    out.update(suite="stateful", lane=record["lane"], source=record["source"],
               root_fixture=record["root_fixture"], fixture_steps=record["fixture_steps"],
               patterns=record["patterns"], category="test")
    for step in out["test"]["steps"][:record["fixture_steps"]]:
        step["role"] = "fixture_production"
    out["test"]["fixture"]["recipe"] = record["root_fixture"]
    return out


# --------------------------------------------------------------------------- summary

def _empty() -> dict:
    return {"total": 0, "by_status": Counter(), "by_category": Counter()}


def summarise(ctx: Context, records) -> dict:
    by_lane: dict = defaultdict(_empty)
    by_format = Counter()
    by_source = Counter()
    pending_keys: set = set()
    admitted = pending = with_test = 0
    for r in records:
        lane = by_lane[r["lane"]]
        lane["total"] += 1
        lane["by_status"][r["status"]] += 1
        lane["by_category"][r["category"]] += 1
        by_format[f"V{r['initial_format']}"] += 1
        by_source[r["source"]] += 1
        if r["category"] == "test":
            with_test += 1
        if r["status"].startswith("ADMITTED"):
            admitted += 1
        if r["status"] == "BLOCKED_PENDING_ATOMIC_EVIDENCE":
            pending += 1
        for key in r.get("pending_atomic_evidence") or ():
            pending_keys.update(key.get("atomic_candidates") or ())
    return {
        "obligations": sum(v["total"] for v in by_lane.values()),
        "materializable_tests": with_test,
        "admitted": admitted,
        "pending_atomic_evidence": pending,
        "distinct_atomic_candidates_to_unblock": len(pending_keys),
        "by_lane": {k: {"total": v["total"], "by_status": dict(sorted(v["by_status"].items())),
                        "by_category": dict(sorted(v["by_category"].items()))}
                    for k, v in sorted(by_lane.items())},
        "by_initial_format": dict(sorted(by_format.items())),
        "by_source": dict(sorted(by_source.items())),
    }


def coverage(ctx: Context) -> dict:
    out = {}
    for fmt, pool in sorted(ctx.pools.items()):
        out[f"V{fmt}"] = {
            "curated_compiled": len(pool["curated"]),
            "curated_retained": len(pool["rejections"]),
            "selected_histories": len(pool["selected"]),
            "explored": pool["coverage"]["explored"],
            "selected": pool["coverage"]["selected"],
            "curated": pool["coverage"]["curated"],
        }
    return out


def generator_settings(ctx: Context) -> dict:
    p = ctx.policy
    return {
        "generator": GENERATOR_VERSION,
        "module": "src/iceberg_compat/planner/stateful_suite.py",
        "pairs": len(ctx.pairs),
        "formats": sorted(ctx.pools),
        "selected_per_format": ctx.selected,
        "search_roots": list(SEARCH_ROOTS),
        "policy": {"max_semantic_operations": p.max_semantic_operations,
                   "histories_per_selected": p.histories_per_selected,
                   "max_evaluations": p.max_evaluations,
                   "saturation_patience": p.saturation_patience,
                   "pattern_target": p.pattern_target,
                   "hard_timeout_s": p.hard_timeout_s,
                   "policy_version": p.policy_version},
        "eligible_adapters": len(ctx.registry.ready_adapters()),
        "admission_tier": ctx.tier,
        "capability_evidence": {k: v for k, v in ctx.evidence_record.items()
                                if k in ("source", "entries_total", "policy", "tiers")},
    }


def write_manifest(ctx: Context, path: Path) -> dict:
    digest = hashlib.sha256()
    path.parent.mkdir(parents=True, exist_ok=True)
    kept = []
    with path.open("wb") as out:
        for record in iter_obligations(ctx):
            line = (canonical_json(record) + "\n").encode()
            digest.update(line)
            out.write(line)
            kept.append({k: record.get(k) for k in (
                "lane", "status", "category", "initial_format", "source",
                "pending_atomic_evidence")})
    return {"manifest": path.name, "sha256": digest.hexdigest(), "lines": len(kept),
            "summary": summarise(ctx, kept), "coverage": coverage(ctx),
            "generator": generator_settings(ctx)}


def read_manifest(path: Path) -> Iterator[dict]:
    with path.open() as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


# ------------------------------------------------------------- representative runs

def revalidate_record(ctx: Context, record: dict) -> dict:
    """D20: the same test re-admitted under the evidence ``ctx`` was built with. The
    candidate ID cannot change (it does not depend on evidence); status, case ID and
    pending links may."""
    if not record.get("actions"):
        return dict(record)
    workload = workload_of(record)
    obligation, _root, _schedule = admit(ctx, workload, record["client"], record["server"])
    assert obligation.candidate_id == record["candidate_id"], "candidate identity moved"
    return dict(record, case_id=obligation.case_id, status=obligation.status,
                reasons=list(obligation.reasons),
                step_statuses=[d["status"] for d in obligation.step_decisions],
                pending_atomic_evidence=list(obligation.pending_atomic_evidence))


#: What each stratum asks for, in selection order. A record matches by predicate.
def _has(op_prefixes):
    return lambda r: any(a["operation_id"].startswith(op_prefixes)
                         for a in r["actions"][r["fixture_steps"]:])


def _only_last_negative(r) -> bool:
    statuses = r.get("step_statuses") or []
    return all(s != "EXPECTED_NEGATIVE" for s in statuses[:-1])


STRATA = (
    ("pattern:data", 1, lambda r: "data_evolution" in r["patterns"]),
    ("pattern:schema", 2, lambda r: "schema_evolution" in r["patterns"]),
    ("pattern:partition", 3, lambda r: "partition_evolution" in r["patterns"]),
    ("pattern:format", 2, lambda r: "format_evolution" in r["patterns"]),
    ("pattern:historical", 1, lambda r: "historical_state" in r["patterns"]),
    ("pattern:maintenance", 3, lambda r: "maintenance" in r["patterns"]),
    ("root:typed", 2, lambda r: r["root_fixture"] == "typed"),
    ("nested values", 3, _has(("READ.nested", "SCHEMA.add_nested", "SCHEMA.rename_nested",
                                "TYPE.nested_null", "UPDATE.nested"))),
    ("metadata history", 1, _has(("META.", "SNAP.", "REF."))),
    ("curated:position_deleted recipe", 2, lambda r: "INT.delete_append" in r["origin_ids"]),
    ("curated:inherited fixture", 2, lambda r: "INT.partition_merge" in r["origin_ids"]),
    ("curated:format_v3", 2, lambda r: "INT.format_v3" in r["origin_ids"]),
    ("curated:in-step fixture", 1, lambda r: "INT.tag_expiration" in r["origin_ids"]),
    ("negative control", 2, lambda r: r["status"] == "ADMITTED_WITH_EXPECTED_NEGATIVE"
     or (r.get("step_statuses") or [""])[-1] == "EXPECTED_NEGATIVE"),
)


def representative_selection(records, *, client="1.12.0", server="1.12.0",
                             avoid: frozenset = frozenset()) -> list[dict]:
    """Deterministic, stratified: per stratum the first matching test (patterns
    covered, then length, then candidate id), on the stratum's preferred format, never
    a test already chosen; only tests whose rejections all sit at the last step."""
    pool = [r for r in records if r["client"] == client and r["server"] == server
            and r["category"] == "test" and r["lane"] == atomic_suite.LANE_ADOPTED
            and _only_last_negative(r)
            # ``avoid``: (operation, format) keys whose atomic probe was observed not to
            # pass on this cell, so a test containing one can never be admitted.
            and not any((k["operation_id"], k["table_format"]) in avoid
                        for k in r.get("pending_atomic_evidence") or ())]
    chosen: list[dict] = []
    strata_of: dict[str, list[str]] = {}
    for name, fmt, pred in STRATA:
        covering = [r for r in chosen if pred(r)]
        if covering:  # an already chosen test covers this stratum too
            strata_of[covering[0]["candidate_id"]].append(name)
            continue
        matches = [r for r in pool if pred(r) and r["candidate_id"] not in strata_of]
        matches.sort(key=lambda r: (r["initial_format"] != fmt, -len(r["patterns"]),
                                    -len(r["actions"]), r["candidate_id"]))
        if matches:
            chosen.append(matches[0])
            strata_of[matches[0]["candidate_id"]] = [name]
    return [dict(r, stratum="+".join(strata_of[r["candidate_id"]]),
                 strata=strata_of[r["candidate_id"]]) for r in chosen]
