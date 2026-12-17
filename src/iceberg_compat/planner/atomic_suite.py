"""The Atomic suite (Phase 4 Step 5, gate P4-03): every obligation, streamed.

``plan.generate`` registers the census and materialises atomic obligations for the
small Phase 3 execution subset only (2 x 2 pairs, one binding per operation). This
module generates the **full** atomic obligation set, before admission:

    release pair (16 stable, plus the frozen-main experimental pairs)
      x initial table format (V1-V4; ``N/A`` once for a non-table operation)
      x inventory operation (all 342, adapter or disposition)
      x fixture (the operation's atomic root, or its recipe: root + setup)
      x meaningful binding (the adapter's ``atomic_bindings``, else its
        ``parameter_domain`` in the fixture state)

and then admits each one with the same `validate_stepwise` the other suites use,
under the atomic tier of the capability policy (``probe`` under both policies, D13).
Nothing is dropped: an operation with no adapter keeps its evidence-backed
disposition (``spec/reconciliation/step4_accounting.json``) as one obligation per
cell; a format at which the operation has no meaningful binding is registered
NOT_APPLICABLE with the adapter's reason.

Output is a deterministic stream (`iter_obligations`) in a fixed order: lane, client,
server, format (N/A last), operation, binding. `write_manifest` writes it as JSON
Lines and returns the summary: counts, the SHA-256 of the exact bytes, and the
generator settings. Regenerating from the same spec and code gives the same bytes;
`verify` re-generates and compares. `materialize` rebuilds an executable plan from
one manifest line and refuses if its identity no longer matches (replayability).

Lanes are kept apart (guide 5.1, 7): ``adopted`` (stable pairs x V1-V3, plus
format-independent operations on stable pairs), ``experimental_v4`` (stable pairs x
V4) and ``experimental_main`` (every pair with the frozen main build on at least one
side). Experimental obligations never enter the adopted denominator.

Planning is not execution: a registered or admitted obligation is not a result.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator

from ..adapters import capability as capability_files
from ..model.pins import canonical_json
from . import atomic_recipes, v4_variants
from .admission import (
    ADMITTED,
    ADMITTED_AS_PROBE,
    EXPECTED_NEGATIVE,
    validate_stepwise,
)
from .ledger import ATOMIC, candidate_identity, case_identity
from .operations import Registry, bind
from .plan import ATOMIC_ROOTS, PlanInputs, atomic_root_state
from .releases import census_from_lock, release_sort_key
from .workloads import Policy, Workload

GENERATOR_VERSION = "atomic-suite-1"

LANE_ADOPTED = "adopted"
LANE_V4 = "experimental_v4"
LANE_MAIN = "experimental_main"
LANES = (LANE_ADOPTED, LANE_V4, LANE_MAIN)

SCOPE_TABLE = "table"
SCOPE_FORMAT_INDEPENDENT = "format_independent"

#: The table format a format-independent operation's fixture is materialised at. The
#: base fixture needs *some* table format; it does not reach the operation, and the
#: obligation records ``initial_format: null`` so it is never counted as format
#: coverage.
FIXTURE_FORMAT_FOR_FORMAT_INDEPENDENT = 2

#: Inventory fixtures that cannot exist below a table format, from their definitions in
#: ``spec/phase1/fixtures.json`` (quoted in `FIXTURE_FLOOR_BASIS`). An atomic cell below
#: its operation's fixture floor is NOT_APPLICABLE: the precondition cannot be
#: produced, so the cell is neither a support test nor a rejection test (RL-0052). A
#: format-floor negative whose fixture CAN exist (a merge-on-read DELETE, UPDATE or
#: MERGE attempted on a V1 ``base`` table) stays an expected-negative obligation.
FIXTURE_FORMAT_FLOORS = {
    "position_deleted": 2, "equality_deleted": 2, "mixed_deleted": 2,
    "dangling_deleted": 2, "dv_deleted": 3, "v3": 3,
}
FIXTURE_FLOOR_BASIS = {
    "position_deleted": "base format 2+",
    "equality_deleted": "base format 2",
    "mixed_deleted": "position_deleted plus",
    "dangling_deleted": "position_deleted then",
    "dv_deleted": "v3;",
    "v3": "base format 3",
}

# Obligation statuses (planning only; runtime verdicts stay in correctness_verdicts).
S_ADMITTED = "ADMITTED"
S_PROBE = "ADMITTED_AS_PROBE"
S_NEGATIVE = "ADMITTED_EXPECTED_NEGATIVE"
S_NOT_APPLICABLE = "NOT_APPLICABLE"
S_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
ADMITTED_STATUSES = (S_ADMITTED, S_PROBE, S_NEGATIVE)
BLOCKED_CAPABILITIES = ("BLOCKED_FIXTURE", "BLOCKED_ARTIFACT", "NO_ADAPTER")


@dataclass(frozen=True)
class Template:
    """One pair-independent atomic case: fixture + target action, or a refusal."""

    operation_id: str
    scope: str
    initial_format: int | None
    fixture_format: int
    binding_index: int
    bindings_total: int
    action: object | None = None  # BoundAction
    fixture_name: str = ""
    fixture_root: str = ""
    setup: tuple = ()  # BoundAction, ...
    fixture_state: object | None = None  # PlanningState after setup
    base_state: object | None = None  # PlanningState before setup (the root)
    #: Set when no executable case exists in this cell: (status, reason, source).
    refusal: tuple[str, str, str] | None = None


@dataclass
class Settings:
    capability_policy: str = "measured"
    policy_version: str = Policy().policy_version
    include_main: bool = True


@dataclass
class Context:
    inputs: PlanInputs
    registry: Registry
    evidence: object
    evidence_record: dict
    dispositions: dict[str, dict]
    categories: dict[str, str]
    inventory_fixtures: dict[str, str]
    pairs: list[tuple[str, str, str]]  # (lane-of-pair, client, server)
    main_release: str | None
    main_pins: dict | None
    settings: Settings
    tier: str
    #: Step 8: operations registered in format-4 cells only (`planner.v4_variants`).
    v4_variant_ids: frozenset = frozenset()
    #: The format cell of each variant (default 4; an upgrade into V4 starts at 3).
    v4_variant_cells: dict = field(default_factory=dict)
    _templates: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------------
# inputs
# ---------------------------------------------------------------------------------

def load_dispositions(repo: Path) -> dict[str, dict]:
    """Operation -> disposition for every operation with no adapter (Step 4, P4-02)."""
    accounting = json.loads(
        (repo / "spec" / "reconciliation" / "step4_accounting.json").read_text())
    return {o["operation_id"]: {"status": o["status"], "evidence": o.get("evidence", ""),
                                "source": o.get("source", "")}
            for o in accounting["operations"] if o["status"] != "ADAPTER"}


def _main_binding(repo: Path) -> tuple[str | None, dict | None]:
    lock_path = repo / "resolved-lock.json"
    lock = json.loads(lock_path.read_text()) if lock_path.exists() else {}
    census = census_from_lock(lock)
    main = (census.get("experimental_main") or {}).get("release")
    if not main:
        return None, None
    artifacts = (lock.get("experimental_v4") or {}).get("pinned_main_artifacts") or {}
    client = artifacts.get("client") or {}
    server = artifacts.get("server") or {}
    pins = {
        "client": [j.get("checksum") for j in client.get("jars") or []] or None,
        "server": server.get("image_id") or server.get("source_commit"),
    }
    return main, pins


def build_context(repo: Path, inputs: PlanInputs, settings: Settings | None = None,
                  *, clients: tuple[str, ...] | None = None,
                  servers: tuple[str, ...] | None = None) -> Context:
    """Everything the generator reads. ``clients``/``servers`` restrict the stable
    pairs (tests and partial materialisation only; the manifest uses all of them)."""
    from .plan import resolve_evidence

    from ..adapters import v4_variants as v4_adapters
    from .operations import PHASE3_ADAPTERS

    settings = settings or Settings()
    evidence, record = resolve_evidence(inputs, None, None, settings.capability_policy)
    # Step 8 (V4-R03): the V4 operation variants join the Atomic registry only; they
    # have format-4 cells and nothing else (`iter_obligations`).
    variants = v4_variants.load(repo)
    variant_ids = tuple(e["operation_id"] for e in variants)
    registry = Registry(tuple(inputs.inventory_ids) + variant_ids,
                        tuple(PHASE3_ADAPTERS) + v4_adapters.ADAPTERS)
    inventory = json.loads((repo / "spec" / "phase1" / "operations.json").read_text())
    inventory = inventory + [{"operation_id": e["operation_id"], "category": e["category"],
                              "preconditions": e.get("preconditions") or {}}
                             for e in variants]
    stable_clients = sorted(clients or inputs.clients, key=release_sort_key)
    stable_servers = sorted(servers or inputs.servers, key=release_sort_key)
    pairs = [("stable", c, s) for c in stable_clients for s in stable_servers]
    main, main_pins = _main_binding(repo) if settings.include_main else (None, None)
    if main:
        # Every pair with the frozen main build on at least one side (census_from_lock).
        for c in stable_clients + [main]:
            for s in stable_servers + [main]:
                if main in (c, s):
                    pairs.append(("main", c, s))
    dispositions = load_dispositions(repo)
    dispositions.update(v4_variants.dispositions(repo))
    return Context(
        inputs=inputs, registry=registry, evidence=evidence, evidence_record=record,
        dispositions=dispositions, v4_variant_ids=frozenset(variant_ids),
        v4_variant_cells=v4_variants.cells(repo),
        categories={o["operation_id"]: o["category"] for o in inventory},
        inventory_fixtures={o["operation_id"]: o["preconditions"].get("fixture_id")
                            for o in inventory},
        pairs=pairs, main_release=main, main_pins=main_pins, settings=settings,
        tier=capability_files.tier_for(settings.capability_policy, ATOMIC),
    )


# ---------------------------------------------------------------------------------
# templates: pair-independent fixture + binding enumeration
# ---------------------------------------------------------------------------------

def _root_state(name: str, table_format: int):
    if name not in ATOMIC_ROOTS:
        raise ValueError(f"unknown atomic root {name!r}")
    return atomic_root_state(name, table_format)


def _bindings(adapter, state) -> list[dict]:
    """The adapter's meaningful atomic bindings: its first (Step 4) binding, then any
    further ones it declares in the D20 parameter map (`extra_atomic_bindings`), each
    kept only where its structural precondition does not refuse it."""
    if hasattr(adapter, "atomic_bindings"):
        base = list(adapter.atomic_bindings(state))
    else:
        base = list(adapter.parameter_domain(state, Policy()))
    extra = [b for b in getattr(adapter, "extra_atomic_bindings", lambda _s: [])(state)
             if adapter.structural_precondition(state, b).applicability.value
             != "NOT_APPLICABLE"]
    return base + [b for b in extra if b not in base]


def _recipe_args(registry, state, operation_id, spec, table_format) -> list[dict]:
    """The bindings a recipe step takes (all of them for ``None``)."""
    adapter = registry.get(operation_id)
    if spec == atomic_recipes.FORMAT:
        special = atomic_recipes.special_args(operation_id, table_format)
        if special is not None:
            return [special]
        domain = list(adapter.parameter_domain(state, Policy()))
        if not domain:
            return []
        # D20 parameter map: an adapter may declare further meaningful bindings.
        extra = list(getattr(adapter, "extra_atomic_bindings", lambda _s: [])(state))
        return [dict(d, format_version=table_format) for d in [domain[0]] + extra]
    if spec is None:
        return _bindings(adapter, state)
    return [dict(spec)]


def _advance(registry, state, action) -> tuple[object | None, str]:
    """Model one fixture-setup step; (None, reason) when it cannot be produced."""
    adapter = registry.get(action.operation_id)
    if adapter is None:
        return None, f"setup {action.operation_id} has no adapter"
    decision = adapter.structural_precondition(state, action.arg_dict)
    if not decision.is_applicable:
        return None, f"setup {action.describe()} is not applicable: {decision.reason}"
    effect = adapter.expected_effect(state, action.arg_dict, "success")
    if effect.state is None or effect.is_unknown:
        return None, f"setup {action.describe()} has no effect model"
    return effect.state, ""


def _fixture_name(root: str, setup) -> str:
    return root + "".join(f"+{a.describe()}" for a in setup)


def templates(ctx: Context, operation_id: str, table_format: int | None) -> list[Template]:
    """The atomic cases of one operation in one format cell (``None`` = N/A)."""
    key = (operation_id, table_format)
    if key in ctx._templates:
        return ctx._templates[key]
    result = _templates(ctx, operation_id, table_format)
    ctx._templates[key] = result
    return result


def scope_of(ctx: Context, operation_id: str) -> str:
    adapter = ctx.registry.get(operation_id)
    if adapter is not None:
        return SCOPE_FORMAT_INDEPENDENT if adapter.format_independent else SCOPE_TABLE
    # A disposition on a namespace operation is format-independent like its adapters.
    return SCOPE_FORMAT_INDEPENDENT if ctx.categories.get(operation_id) == "NS" else SCOPE_TABLE


def _templates(ctx: Context, operation_id: str, table_format: int | None) -> list[Template]:
    scope = scope_of(ctx, operation_id)
    fixture_format = (FIXTURE_FORMAT_FOR_FORMAT_INDEPENDENT if table_format is None
                      else table_format)
    common = dict(operation_id=operation_id, scope=scope, initial_format=table_format,
                  fixture_format=fixture_format)

    def refused(status: str, reason: str, source: str = "") -> list[Template]:
        return [Template(binding_index=0, bindings_total=0,
                         refusal=(status, reason, source), **common)]

    fixture_id = ctx.inventory_fixtures.get(operation_id)
    floor = FIXTURE_FORMAT_FLOORS.get(fixture_id)
    if floor is not None and table_format is not None and table_format < floor:
        return refused(
            S_NOT_APPLICABLE,
            f"the inventory fixture {fixture_id!r} cannot exist below V{floor} "
            f"(spec/phase1/fixtures.json: {FIXTURE_FLOOR_BASIS[fixture_id]!r}...); a V"
            f"{table_format} cell has no producible precondition, so it is neither a "
            "support nor a rejection test", "spec/phase1/fixtures.json")

    adapter = ctx.registry.get(operation_id)
    if adapter is None:
        d = ctx.dispositions.get(operation_id)
        if d is None:
            return refused("NO_ADAPTER", "no adapter and no recorded disposition "
                           "(unfinished Phase 4 work)")
        status = "BLOCKED_CAPABILITY_UNKNOWN" if d["status"] == "UNKNOWN" else d["status"]
        return refused(status, d["evidence"], d["source"])

    recipe = atomic_recipes.RECIPES.get(operation_id)
    if recipe and recipe.formats is not None and table_format not in recipe.formats:
        return refused(S_NOT_APPLICABLE, recipe.formats_reason,
                       "src/iceberg_compat/planner/atomic_recipes.py")
    root_name = recipe.root if recipe else getattr(adapter, "atomic_root", "base")
    base = _root_state(root_name, fixture_format)

    # Fixture setup: the first binding of each recipe step (fixture production).
    state, setup = base, []
    for op, spec in (recipe.setup if recipe else ()):
        args = _recipe_args(ctx.registry, state, op, spec, fixture_format)
        if not args:
            return refused(S_NOT_APPLICABLE,
                           f"fixture setup {op} has no binding at V{fixture_format}")
        action = bind(op, args[0])
        state, why = _advance(ctx.registry, state, action)
        if state is None:
            return refused(S_NOT_APPLICABLE, why)
        setup.append(action)

    if recipe:
        bindings = _recipe_args(ctx.registry, state, operation_id, recipe.args, fixture_format)
    else:
        bindings = _bindings(adapter, state)
    if not bindings:
        decision = adapter.structural_precondition(state, {})
        why = decision.reason if not decision.is_applicable and decision.reason else (
            "the adapter defines no binding in this fixture state")
        return refused(S_NOT_APPLICABLE, f"no meaningful binding at "
                       f"{'N/A' if table_format is None else f'V{table_format}'}: {why}")

    fixture = _fixture_name(root_name, setup)
    return [
        Template(binding_index=i, bindings_total=len(bindings),
                 action=bind(operation_id, args), fixture_name=fixture,
                 fixture_root=root_name, setup=tuple(setup), fixture_state=state,
                 base_state=base, **common)
        for i, args in enumerate(bindings)
    ]


# ---------------------------------------------------------------------------------
# obligations
# ---------------------------------------------------------------------------------

def lane_of(pair_kind: str, table_format: int | None) -> str:
    if pair_kind == "main":
        return LANE_MAIN
    return LANE_V4 if table_format == 4 else LANE_ADOPTED


def _pins(ctx: Context, client: str, server: str) -> dict:
    def pin(side: str, release: str):
        if release == ctx.main_release:
            return (ctx.main_pins or {}).get(side)
        return ctx.inputs.resolved_pins.get(side, {}).get(release)
    return {"client": {client: pin("client", client)},
            "server": {server: pin("server", server)}}


def _workload(t: Template) -> Workload:
    return Workload(actions=(t.action,), initial_format=t.initial_format,
                    root_fixture=t.fixture_name, provenance=("atomic",))


def _candidate(ctx: Context, t: Template, client: str, server: str) -> str:
    workload_identity = (_workload(t).semantic_identity if t.action is not None
                         else f"DISPOSITION.{t.operation_id}")
    return candidate_identity(
        mode=ATOMIC, client=client, server=server, initial_format=t.initial_format,
        workload_identity=workload_identity, path=(), placements=(),
        session_mode="fresh", policy_version=ctx.settings.policy_version)


def obligation(ctx: Context, t: Template, pair_kind: str, client: str, server: str) -> dict:
    """One manifest line. Deterministic: no timestamps, no paths, no host names."""
    candidate = _candidate(ctx, t, client, server)
    record = {
        "candidate_id": candidate,
        "case_id": None,
        # A V4 variant is experimental whatever cell it starts in (V4-R03).
        "lane": ((LANE_MAIN if pair_kind == "main" else LANE_V4)
                 if t.operation_id in ctx.v4_variant_ids
                 else lane_of(pair_kind, t.initial_format)),
        "client": client,
        "server": server,
        "scope": t.scope,
        "initial_format": t.initial_format,
        "fixture_format": t.fixture_format,
        "family": ctx.categories.get(t.operation_id, t.operation_id.split(".")[0]),
        "operation_id": t.operation_id,
        "binding": dict(t.action.args) if t.action is not None else None,
        "binding_index": t.binding_index,
        "bindings_total": t.bindings_total,
        "inventory_fixture": ctx.inventory_fixtures.get(t.operation_id),
        "fixture": None,
        "workload_identity": None,
        "capability_tier": ctx.tier,
        "status": None,
        "reason": "",
        "capability": None,
    }
    if t.operation_id in ctx.v4_variant_ids:
        record["v4_variant"] = True  # V4-R03: format-4 cells only, never adopted
    if t.refusal is not None:
        status, reason, source = t.refusal
        record.update(status=status, reason=reason, disposition_source=source or None)
        return record

    record["fixture"] = {
        "name": t.fixture_name, "root": t.fixture_root,
        "setup": [{"operation_id": a.operation_id, "args": dict(a.args)} for a in t.setup],
    }
    record["workload_identity"] = _workload(t).semantic_identity
    decision = validate_stepwise(
        (("operation", t.action),), t.fixture_state, ctx.registry, ctx.evidence,
        client=client, server=server, tier=ctx.tier)
    step = decision.steps[0]
    record["capability"] = step.capability
    record["reason"] = step.reason
    if decision.admitted:
        record["status"] = {ADMITTED: S_ADMITTED, ADMITTED_AS_PROBE: S_PROBE,
                            EXPECTED_NEGATIVE: S_NEGATIVE}[step.status]
        pins = _pins(ctx, client, server)
        if pins["client"][client] and pins["server"][server]:
            record["case_id"] = case_identity(candidate, pins)
    elif step.capability in BLOCKED_CAPABILITIES:
        # Admission files every blocking capability under one step status; the
        # manifest keeps the recorded reason apart (a fixture the harness cannot
        # produce is not an unknown Iceberg capability).
        record["status"] = step.capability
    else:
        record["status"] = step.status
    return record


def cell_formats(ctx: Context) -> list[int | None]:
    return list(ctx.inputs.formats) + [None]


def iter_obligations(ctx: Context) -> Iterator[dict]:
    """The full atomic obligation stream, in its canonical order.

    Order: pair (stable pairs by client then server release; then the frozen-main
    pairs), format (V1..V4, then N/A), operation id, binding index. A table operation
    appears in the V1..V4 cells only; a format-independent one in the N/A cell only.
    """
    operations = sorted(set(ctx.inputs.inventory_ids) | set(ctx.v4_variant_ids))
    for pair_kind, client, server in ctx.pairs:
        for table_format in cell_formats(ctx):
            for operation_id in operations:
                if (operation_id in ctx.v4_variant_ids and table_format
                        != ctx.v4_variant_cells.get(operation_id, v4_variants.FORMAT)):
                    continue  # a V4 variant has its one declared cell only (V4-R03)
                scope = scope_of(ctx, operation_id)
                if (table_format is None) != (scope == SCOPE_FORMAT_INDEPENDENT):
                    continue
                for t in templates(ctx, operation_id, table_format):
                    yield obligation(ctx, t, pair_kind, client, server)


# ---------------------------------------------------------------------------------
# manifest
# ---------------------------------------------------------------------------------

def _empty_counts() -> dict:
    return {"total": 0, "admitted": 0, "with_case_id": 0, "by_status": Counter()}


def summarise(records) -> dict:
    """Counts over a stream of manifest lines (consumes it once)."""
    by_lane: dict = defaultdict(_empty_counts)
    by_format: Counter = Counter()
    by_family: dict = defaultdict(Counter)
    by_pair: Counter = Counter()
    by_scope: Counter = Counter()
    ops_seen: set = set()
    variants_seen: set = set()
    ops_admitted_somewhere: set = set()
    adopted_ops_admitted: set = set()
    total = 0
    for r in records:
        total += 1
        lane = by_lane[r["lane"]]
        lane["total"] += 1
        lane["by_status"][r["status"]] += 1
        admitted = r["status"] in ADMITTED_STATUSES
        if admitted:
            lane["admitted"] += 1
            if not r.get("v4_variant"):
                ops_admitted_somewhere.add(r["operation_id"])
            if r["lane"] == LANE_ADOPTED:
                adopted_ops_admitted.add(r["operation_id"])
        if r["case_id"]:
            lane["with_case_id"] += 1
        by_format["N/A" if r["initial_format"] is None else f"V{r['initial_format']}"] += 1
        by_family[r["family"]][r["status"]] += 1
        by_pair[f"{r['client']} x {r['server']}"] += 1
        by_scope[r["scope"]] += 1
        (variants_seen if r.get("v4_variant") else ops_seen).add(r["operation_id"])
    return {
        "obligations": total,
        "by_lane": {k: {**v, "by_status": dict(sorted(v["by_status"].items()))}
                    for k, v in sorted(by_lane.items())},
        "by_initial_format": dict(sorted(by_format.items())),
        "by_scope": dict(sorted(by_scope.items())),
        "by_family": {k: dict(sorted(v.items())) for k, v in sorted(by_family.items())},
        "by_pair": dict(by_pair),
        "operations_registered": len(ops_seen),
        "operations_admitted_in_some_cell": len(ops_admitted_somewhere),
        "operations_admitted_in_adopted_lane": len(adopted_ops_admitted),
        "v4_variant_operations_registered": len(variants_seen),
        "executed": 0,
    }


def _binding_census(ctx: Context) -> dict:
    """Per operation: scope, fixture and number of meaningful bindings per format."""
    out = {}
    for op in sorted(ctx.inputs.inventory_ids):
        scope = scope_of(ctx, op)
        cells = [None] if scope == SCOPE_FORMAT_INDEPENDENT else list(ctx.inputs.formats)
        per = {}
        for f in cells:
            ts = templates(ctx, op, f)
            label = "N/A" if f is None else f"V{f}"
            per[label] = (ts[0].refusal[0] if ts[0].refusal else len(ts))
        fixtures = sorted({t.fixture_name for f in cells for t in templates(ctx, op, f)
                           if t.fixture_name})
        out[op] = {"scope": scope, "cells": per, "fixtures": fixtures}
    return out


def write_manifest(ctx: Context, path: Path, *, spec_freeze: dict | None = None,
                   code_revision: str | None = None) -> dict:
    """Stream the manifest to ``path`` (JSON Lines) and return its summary."""
    digest = hashlib.sha256()
    path.parent.mkdir(parents=True, exist_ok=True)

    def stream():
        with path.open("wb") as out:
            for record in iter_obligations(ctx):
                line = (canonical_json(record) + "\n").encode()
                digest.update(line)
                out.write(line)
                yield record

    summary = summarise(stream())
    return {
        "manifest": path.name,
        "sha256": digest.hexdigest(),
        "lines": summary["obligations"],
        "summary": summary,
        "census": _census(ctx),
        "bindings": _binding_census(ctx),
        "generator": generator_settings(ctx, spec_freeze, code_revision),
    }


def checksum(ctx: Context) -> tuple[str, int]:
    """SHA-256 and line count of the manifest, without writing it."""
    digest = hashlib.sha256()
    n = 0
    for record in iter_obligations(ctx):
        digest.update((canonical_json(record) + "\n").encode())
        n += 1
    return digest.hexdigest(), n


def _census(ctx: Context) -> dict:
    stable = [(c, s) for k, c, s in ctx.pairs if k == "stable"]
    main = [(c, s) for k, c, s in ctx.pairs if k == "main"]
    return {
        "stable_release_pairs": len(stable),
        "stable_pair_format_cells": len(stable) * len(ctx.inputs.formats),
        "adopted_pair_format_cells": len(stable) * len([f for f in ctx.inputs.formats
                                                        if f != 4]),
        "experimental_v4_pair_format_cells": len(stable) * (4 in ctx.inputs.formats),
        "experimental_main_release": ctx.main_release,
        "experimental_main_pairs": len(main),
        "diagonal_pairs": sum(1 for c, s in stable if c == s),
        "client_older_pairs": sum(1 for c, s in stable
                                  if release_sort_key(c) < release_sort_key(s)),
        "client_newer_pairs": sum(1 for c, s in stable
                                  if release_sort_key(c) > release_sort_key(s)),
        "formats": list(ctx.inputs.formats),
    }


def generator_settings(ctx: Context, spec_freeze: dict | None,
                       code_revision: str | None) -> dict:
    return {
        "generator": GENERATOR_VERSION,
        "module": "src/iceberg_compat/planner/atomic_suite.py",
        "capability_policy": ctx.settings.capability_policy,
        "atomic_tier": ctx.tier,
        "policy_version": ctx.settings.policy_version,
        "include_main": ctx.settings.include_main,
        "inventory_operations": len(ctx.inputs.inventory_ids),
        "adapters": len(ctx.registry.adapters),
        "recipes": sorted(atomic_recipes.RECIPES),
        "fixture_format_for_format_independent": FIXTURE_FORMAT_FOR_FORMAT_INDEPENDENT,
        "capability_evidence": {k: v for k, v in ctx.evidence_record.items()
                                if k in ("source", "entries_total", "files", "policy",
                                         "tiers")},
        "spec_revision": (spec_freeze or {}).get("revision"),
        "spec_sha256": (spec_freeze or {}).get("sha256"),
        "code_revision": code_revision,
        "order": "pair (stable by client, server; then main pairs), format V1..V4 then "
                 "N/A, operation id, binding index",
    }


# ---------------------------------------------------------------------------------
# D20: links from a pending stateful/dynamic step to the atomic obligations
# ---------------------------------------------------------------------------------

_LINK_CONTEXTS: dict = {}
#: (id(ctx), operation, client, server, format) -> links. A context never changes after
#: it is built, so the answer is a pure function of the key (Step 7: ~1M lookups).
_LINK_MEMO: dict = {}


def link_context(repo: Path, inputs: PlanInputs) -> Context:
    """The atomic generator context used to name unblocking atomic obligations.

    Built once per inputs object. The atomic tier is fixed by D13 (probes), so the
    capability policy only affects atomic *statuses*, never the candidate IDs linked.
    """
    key = id(inputs)
    ctx = _LINK_CONTEXTS.get(key)
    if ctx is None or ctx.inputs is not inputs:
        ctx = build_context(repo, inputs, Settings(capability_policy="measured"))
        _LINK_CONTEXTS.clear()
        _LINK_MEMO.clear()
        _LINK_CONTEXTS[key] = ctx
    return ctx


def atomic_links(ctx: Context, operation_id: str, client: str, server: str,
                 table_format: int | None) -> list[str]:
    """Atomic candidate IDs whose recorded pass supplies the measured evidence key
    (operation x client x server x format) a pending step waits for.

    Every binding of the cell is listed: `capability-record` keys evidence per cell,
    not per binding, so any of them unblocks the key. A format-independent operation
    links to its N/A cell. Empty means no atomic test can supply that key (the cell
    is refused); the caller reports that, never invents a link.
    """
    memo_key = (id(ctx), operation_id, client, server, table_format)
    if memo_key in _LINK_MEMO:
        return list(_LINK_MEMO[memo_key])
    _LINK_MEMO[memo_key] = links = _atomic_links(ctx, operation_id, client, server,
                                                 table_format)
    return list(links)


def _atomic_links(ctx: Context, operation_id: str, client: str, server: str,
                  table_format: int | None) -> list[str]:
    if scope_of(ctx, operation_id) == SCOPE_FORMAT_INDEPENDENT:
        cells = [None]
    else:
        # RL-0069: evidence is keyed by the format AT the operation, so a cell whose
        # fixture reaches that format (e.g. the V1 cell of FORMAT.v2_delete_after_
        # upgrade, whose fixture upgrades to V2) supplies the key as well.
        cells = [table_format] + [f for f in ctx.inputs.formats if f != table_format]
    out = []
    for cell in cells:
        for t in templates(ctx, operation_id, cell):
            if t.action is None:
                continue
            at = t.fixture_state.table.format_version if t.fixture_state else cell
            if cell is None or at == table_format or (at is None and cell == table_format):
                out.append(_candidate(ctx, t, client, server))
    return out


# ---------------------------------------------------------------------------------
# replay
# ---------------------------------------------------------------------------------

class ReplayMismatch(RuntimeError):
    """A manifest line no longer rebuilds to the same identity."""


class NoTest(ValueError):
    """The obligation has no test: a refusal (inapplicable, unsupported, blocked
    fixture or artifact) with its recorded reason. Never an implementation gap
    hidden as a test."""


class NotAdmitted(ValueError):
    """The test is fully specified but not admitted for execution (D20)."""


def specify(ctx: Context, record: dict) -> dict:
    """The fully specified test for one manifest line, admitted or not (D20).

    The test is rebuilt from the spec and the adapters, never from the line's own
    fields; the line only selects it. If the rebuilt identity differs, the manifest is
    stale for this code and the case is refused (`ReplayMismatch`). Specification is
    independent of admission: a blocked test is returned with its status; an
    obligation with no test raises `NoTest`.
    """
    pair_kind = "main" if ctx.main_release in (record["client"], record["server"]) else "stable"
    candidates = templates(ctx, record["operation_id"], record["initial_format"])
    if record["binding_index"] >= len(candidates):
        raise ReplayMismatch(f"{record['candidate_id']}: binding {record['binding_index']} "
                             f"no longer exists")
    t = candidates[record["binding_index"]]
    rebuilt = obligation(ctx, t, pair_kind, record["client"], record["server"])
    for key in ("candidate_id", "case_id", "status", "workload_identity"):
        if rebuilt[key] != record[key]:
            raise ReplayMismatch(f"{record['candidate_id']}: {key} rebuilt as "
                                 f"{rebuilt[key]!r}, manifest has {record[key]!r}")
    if t.action is None:
        raise NoTest(f"{record['candidate_id']} is {record['status']}: {record['reason']}")
    return {"record": rebuilt, "template": t,
            "schedule": (("operation", t.action),),
            "workload": _workload(t),
            "executable": rebuilt["status"] in ADMITTED_STATUSES and bool(rebuilt["case_id"])}


def materialize(ctx: Context, record: dict) -> dict:
    """An *executable* atomic plan: `specify`, then execution admission (D11/D13)."""
    spec = specify(ctx, record)
    if not spec["executable"]:
        raise NotAdmitted(f"{record['candidate_id']} is {record['status']}, not admitted "
                          "(fully specified: see `atomic-suite export`)")
    return spec


def export_record(ctx: Context, record: dict, refs: dict) -> dict:
    """One standalone, deterministic test record (planner/export.py, D20).

    ``refs`` holds the static indexes the export cites: ``inventory`` and
    ``rejections`` (see `export_refs`).
    """
    from . import export
    from ..runner.execute import root_statements

    base = {
        "export_version": export.EXPORT_VERSION,
        "suite": "atomic",
        "candidate_id": record["candidate_id"],
        "case_id": record["case_id"],
        "lane": record["lane"],
        "scope": record["scope"],
        "family": record["family"],
        "operation_id": record["operation_id"],
        "initial_format": record["initial_format"],
        "fixture_format": record["fixture_format"],
        "binding_index": record["binding_index"],
        "bindings_total": record["bindings_total"],
        "status": record["status"],
        "reason": record["reason"],
        "capability": record.get("capability"),
        "version_bindings": {
            "client": {"release": record["client"],
                       "pin": _pins(ctx, record["client"], record["server"])["client"][record["client"]]},
            "server": {"release": record["server"],
                       "pin": _pins(ctx, record["client"], record["server"])["server"][record["server"]]},
        },
    }
    try:
        spec = specify(ctx, record)
    except NoTest:
        return dict(base, executable=False, test=None,
                    no_test_reason=record["reason"],
                    disposition_source=record.get("disposition_source"))
    t = spec["template"]
    registry = ctx.registry
    # Fixture: root SQL, then recipe setup (fixture production, never coverage).
    state = t.base_state
    setup = []
    for i, action in enumerate(t.setup, start=1):
        step, state = export.operation_step(registry, state, action, index=i,
                                            role="fixture_setup", step_status="ADMITTED")
        step["assertions"] = [{"kind": "fixture_validation",
                               "name": "validated against the model by the step's "
                                       "metadata oracle 'before' facts"}]
        setup.append(step)
    decision_status = {
        S_ADMITTED: "ADMITTED", S_PROBE: "ADMITTED_AS_PROBE", S_NEGATIVE: "EXPECTED_NEGATIVE",
    }.get(record["status"])
    if decision_status is None:
        # Blocked but fully specified: export what the test asserts once admitted.
        adapter = registry.get(t.operation_id)
        structural = adapter.structural_precondition(t.fixture_state, dict(t.action.args))
        decision_status = ("EXPECTED_NEGATIVE" if structural.is_expected_negative
                           else "ADMITTED_AS_PROBE")
    target, _ = export.operation_step(
        registry, t.fixture_state, t.action, index=len(setup) + 1, role="target",
        step_status=decision_status, reason=record["reason"],
        inventory=refs["inventory"].get(t.operation_id),
        rejection_registry=refs["rejections"])
    return dict(
        base,
        executable=spec["executable"],
        admission={"status": record["status"], "reason": record["reason"],
                   "tier": ctx.tier,
                   "blocked_for_execution": not spec["executable"]},
        test={
            "fixture": {
                "name": t.fixture_name,
                "root": t.fixture_root,
                "root_format": t.fixture_format,
                "root_sql": root_statements(t.base_state, table_format=t.fixture_format),
                "root_state": export.model_summary(t.base_state),
                "setup": setup,
                "inventory_fixture": record.get("inventory_fixture"),
            },
            "steps": [target],
            "transitions": [],
            "isolation": "disposable per-case table under the run's namespace; the root "
                         "drops any leftover table before creation",
        },
    )


def export_refs(repo: Path) -> dict:
    from . import export
    return {"inventory": export.inventory_index(repo),
            "rejections": export.rejection_index(repo)}


def iter_export(ctx: Context, repo: Path) -> Iterator[dict]:
    refs = export_refs(repo)
    for record in iter_obligations(ctx):
        yield export_record(ctx, record, refs)


def read_manifest(path: Path) -> Iterator[dict]:
    with path.open() as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


# ---------------------------------------------------------------------------------
# representative selection
# ---------------------------------------------------------------------------------

def representative_selection(records, *, seed: str, server: str,
                             clients: tuple[str, ...], formats: tuple[int, ...],
                             measured_ops: set[str] | None = None) -> list[dict]:
    """One admitted case per family, deterministic and stratified.

    Restricted to cells one running stack can serve (one server release; the client
    release is a per-invocation classpath). Families are assigned to (client, format)
    strata round-robin in family order, so every stratum is exercised; inside a
    family the case is the one with the smallest ``sha256(seed + candidate_id)``,
    preferring operations with no measured evidence yet (their first live run).
    """
    measured_ops = measured_ops or set()
    strata = [(c, f) for f in formats for c in clients]
    pools: dict = defaultdict(list)
    for r in records:
        if (r["lane"] in (LANE_ADOPTED,) and r["server"] == server
                and r["client"] in clients and r["status"] in ADMITTED_STATUSES
                and r["case_id"]):
            pools[r["family"]].append(r)
    chosen = []
    for i, family in enumerate(sorted(pools)):
        client, table_format = strata[i % len(strata)]

        def rank(r):
            return (r["operation_id"] in measured_ops,
                    hashlib.sha256((seed + r["candidate_id"]).encode()).hexdigest())

        exact = [r for r in pools[family] if r["client"] == client
                 and r["initial_format"] in (table_format, None)]
        pool = exact or [r for r in pools[family] if r["client"] == client] or pools[family]
        chosen.append(min(pool, key=rank))
    return chosen


__all__ = [
    "Context", "Settings", "Template", "build_context", "iter_obligations",
    "write_manifest", "checksum", "materialize", "read_manifest", "summarise",
    "representative_selection", "templates", "scope_of", "ReplayMismatch",
    "LANES", "LANE_ADOPTED", "LANE_V4", "LANE_MAIN", "ADMITTED_STATUSES",
]
