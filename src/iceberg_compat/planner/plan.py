"""Top-level planning: registration, binding, interleaving and admission.

Registration order is the point of this module. The full census -- every
``C x S x format`` configuration cell and all four directed edge families -- is
registered **before** any capability gating, because
`workload_transition_contract.json#/generation_rule` forbids pruning the raw grid.
Only afterwards is a bounded execution subset expanded into detailed workload and
placement obligations.

The small Phase 3 execution subset never redefines the census: the two are reported
separately, and the ledger carries both.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path

from ..adapters import capability as capability_files
from .admission import validate_stepwise
from .ledger import (
    ATOMIC,
    DYNAMIC,
    STATEFUL,
    CoverageLedger,
    Obligation,
    candidate_identity,
    case_identity,
)
from .operations import CapabilityEvidence, Registry, bind
from .releases import (
    Node,
    bounded_walks,
    compile_schedule,
    configuration_grid,
    directed_edges,
    placement_vectors,
)
from .state import PlanningState
from . import coverage_search
from .workloads import (
    GenerationLedger,
    Policy,
    Workload,
    explore,
    initial_state,
    _coverage_tags,
    load_curated,
    union,
)


#: Repository root, for the D20 atomic links (planner/atomic_suite.link_context).
_REPO = Path(__file__).resolve().parents[3]


@dataclass
class PlanInputs:
    clients: tuple[str, ...]
    servers: tuple[str, ...]
    formats: tuple[int, ...]
    inventory_ids: tuple[str, ...]
    interactions: list[dict]
    resolved_pins: dict
    #: Release pairs actually expanded into detailed obligations in Phase 3.
    execution_clients: tuple[str, ...] = ()
    execution_servers: tuple[str, ...] = ()
    #: ``spec/capability/`` as loaded by `load_inputs` (D11 wiring), and its
    #: provenance (per-file sha256 and entry counts). ``None`` only for inputs built
    #: by hand; `generate` then refuses to plan unless evidence is passed explicitly.
    capability_evidence: CapabilityEvidence | None = None
    capability_provenance: dict | None = None


def load_inputs(repo: Path, *, execution_subset: int = 2) -> PlanInputs:
    """Read the census from the spec and the lockfile. Nothing hard-coded."""
    spec = repo / "spec"
    manifest = json.loads((spec / "phase1" / "version_manifest.json").read_text())
    registry_file = json.loads((spec / "phase1" / "format_registry.json").read_text())
    inventory = json.loads((spec / "phase1" / "operations.json").read_text())
    interactions = json.loads((spec / "phase2" / "interactions.json").read_text())

    clients = tuple(c["iceberg_release"] for c in manifest["client_candidates"])
    servers = tuple(s["iceberg_release"] for s in manifest["catalog_candidates"])
    formats = tuple(int(e["format_id"]) for e in registry_file["entries"])

    lock_path = repo / "resolved-lock.json"
    resolved = json.loads(lock_path.read_text()) if lock_path.exists() else {}
    # Capability evidence is a spec input like the inventory. A malformed file
    # raises CapabilityFileError here; it is never planned as empty.
    evidence, evidence_provenance = capability_files.load_with_provenance(repo)

    # Oldest and newest, which is what the handover's initial acceptance lane asks for.
    subset_clients = (clients[0], clients[-1])[:execution_subset] if clients else ()
    subset_servers = (servers[0], servers[-1])[:execution_subset] if servers else ()

    return PlanInputs(
        clients=clients,
        servers=servers,
        formats=formats,
        inventory_ids=tuple(o["operation_id"] for o in inventory),
        interactions=interactions,
        resolved_pins=_pin_digests(resolved),
        execution_clients=subset_clients,
        execution_servers=subset_servers,
        capability_evidence=evidence,
        capability_provenance=evidence_provenance,
    )


def resolve_evidence(
    inputs: PlanInputs,
    evidence: CapabilityEvidence | None,
    evidence_provenance: dict | None,
    capability_policy: str,
) -> tuple[CapabilityEvidence, dict]:
    """The evidence a plan uses and the record of it (ledger ``capability_evidence``).

    Default: the ``spec/capability/`` files loaded by `load_inputs`. A caller may pass
    its own evidence (the extensibility check, unit tests); the record then says so.
    """
    capability_files.tier_for(capability_policy, ATOMIC)  # validates the name
    if evidence is None:
        if inputs.capability_evidence is None:
            raise ValueError(
                "no capability evidence: build inputs with load_inputs() (which loads "
                "spec/capability/) or pass evidence= explicitly")
        evidence = inputs.capability_evidence
        record = {"source": capability_files.CAPABILITY_DIR,
                  **(inputs.capability_provenance or {})}
    else:
        record = {"source": "caller-supplied", **(evidence_provenance or {})}
    record.update(
        policy=capability_policy,
        tiers=dict(capability_files.POLICIES[capability_policy]),
        precedence=capability_files.PRECEDENCE,
    )
    return evidence, record


def _pin_digests(lockfile: dict) -> dict:
    """Exact artifact identities that a case ID binds to."""
    pins: dict = {"client": {}, "server": {}}
    for pin in (lockfile.get("axes") or {}).get("iceberg_client_release", []):
        if pin.get("status") == "RESOLVED":
            pins["client"][pin["iceberg_version"]] = [
                a.get("sha512") or a.get("sha256") or a.get("sha1")
                for a in pin.get("artifacts") or []
            ]
    for pin in (lockfile.get("axes") or {}).get("iceberg_catalog_server_release", []):
        if pin.get("status") == "RESOLVED":
            pins["server"][pin["iceberg_version"]] = pin.get("source_commit") or pin.get(
                "image_digest"
            )
    return pins


#: Step 6: the roots the coverage-guided search starts from (planner/roots.py). ``typed``
#: is base plus the typed columns, so the TYPE.* and type-promotion adapters, which
#: bind those columns, have viable states (RL-0050: never explored before).
SEARCH_ROOTS = ("empty", "base", "typed")


def _coverage_pool(
    registry: Registry,
    policy: Policy,
    *,
    table_format: int,
    max_workloads: int | None,
    deadline: coverage_search.Deadline | None,
    memo: dict | None = None,
) -> tuple[list[Workload], GenerationLedger]:
    """D19: coverage-guided search from both roots under the declared budget.

    ``memo``: the empty root is the same abstract state for every initial format (the
    format is bound by the create step), so its deterministic search result is
    computed once per plan and reused; the workloads still carry each format.
    """
    ledger = GenerationLedger()
    max_histories = (policy.histories_per_selected * max_workloads
                     if max_workloads else policy.max_histories)
    pools: list[list[Workload]] = []
    from . import roots as _roots

    for root_index, root_fixture in enumerate(SEARCH_ROOTS):
        seeded = _roots.RECIPES[root_fixture].seeded
        try:
            root, prefix = _roots.build(root_fixture, table_format, registry)
        except _roots.RecipeError as exc:
            ledger.notes.append(f"search root {root_fixture} at V{table_format}: {exc}")
            continue
        # RL-0096: a root without a table is NOT format-independent: the create step
        # binds the format, and it must bind this history's format. Such a root is
        # searched per format with creates constrained to it (no cross-format memo).
        search_policy = policy
        key = (root_fixture, root)
        if not root.table.exists:
            from dataclasses import replace as _replace_policy
            search_policy = _replace_policy(policy, create_format=table_format)
            key = (root_fixture, root, table_format)
        if memo is not None and key in memo:
            kept, stats, goals = memo[key]
            reused = True
        else:
            kept, stats, goals = coverage_search.search(
                root, registry, search_policy, root_fixture=root_fixture,
                max_histories=max_histories, max_evaluations=policy.max_evaluations,
                deadline=deadline)
            reused = False
            if memo is not None:
                memo[key] = (kept, stats, goals)
        workloads = []
        for index, history in enumerate(kept):
            workloads.append(Workload(
                # Step 6: a recipe root's production steps come first; they carry no
                # step classes, so they never count as coverage.
                actions=prefix + history.actions, initial_format=table_format,
                root_fixture=root_fixture, provenance=("search",),
                tags=_coverage_tags(registry, history.actions),
                step_classes=(frozenset(),) * len(prefix) + history.step_classes,
                patterns=history.patterns,
                family_pairs=history.family_pairs, op_pairs=history.op_pairs,
                # Interleave the roots so a selection tie alternates between them.
                rank=len(SEARCH_ROOTS) * index + root_index,
                fixture_steps=len(prefix),
            ))
        pools.append(workloads)
        record = coverage_search.stats_record(stats, goals, registry)
        record.update(root_fixture=root_fixture, initial_format=table_format,
                      reused_from_identical_root=reused,
                      budget={"max_histories": max_histories,
                              "max_evaluations": policy.max_evaluations,
                              "max_semantic_operations": policy.max_semantic_operations,
                              "pattern_target": policy.pattern_target,
                              "saturation_patience": policy.saturation_patience})
        record["explored_coverage"] = coverage_search.coverage_of(
            kept, {a.operation_id for a in registry.ready_adapters()})
        ledger.searches.append(record)
        ledger.add_totals({} if reused else {
            "expansions_evaluated": stats.evaluations,
            "structurally_rejected": sum(stats.not_applicable.values()),
            "unresolved": sum(stats.unresolved.values()),
            "contract_pruned": sum(stats.contract_pruned.values()),
            "histories_explored": len(kept),
        })
    return [w for pool in pools for w in pool], ledger


def build_workload_pool(
    registry: Registry,
    policy: Policy,
    evidence: CapabilityEvidence,
    inputs: PlanInputs,
    *,
    table_format: int,
    curated_limit: int | None = None,
    max_workloads: int | None = None,
    deadline: coverage_search.Deadline | None = None,
    memo: dict | None = None,
) -> tuple[list[Workload], GenerationLedger, list[dict]]:
    """Curated seeds plus generated histories, merged on exact semantic identity.

    ``policy.search_mode`` "coverage" (default, D19): coverage-guided search with a
    budget proportionate to ``max_workloads``; "exhaustive": bounded DFS.
    """
    if policy.search_mode == "coverage":
        generated, generation_ledger = _coverage_pool(
            registry, policy, table_format=table_format, max_workloads=max_workloads,
            deadline=deadline, memo=memo)
        curated, rejections = load_curated(
            inputs.interactions, registry, policy, table_format=table_format,
            limit=curated_limit)
        return union(generated, curated), generation_ledger, rejections
    if policy.search_mode != "exhaustive":
        raise ValueError(f"unknown search_mode {policy.search_mode!r}")
    generated, generation_ledger = explore(
        initial_state(table_format, seeded=False),
        registry,
        policy,
        evidence,
        table_format=table_format,
        root_fixture="empty",
    )
    seeded, seeded_ledger = explore(
        initial_state(table_format, seeded=True),
        registry,
        policy,
        evidence,
        table_format=table_format,
        root_fixture="base",
    )
    generation_ledger.expansions.extend(seeded_ledger.expansions)
    generation_ledger.unresolved.extend(seeded_ledger.unresolved)
    generation_ledger.frontier.extend(seeded_ledger.frontier)
    generation_ledger.rejected.extend(seeded_ledger.rejected)

    curated, rejections = load_curated(
        inputs.interactions, registry, policy, table_format=table_format, limit=curated_limit
    )
    return union(generated, seeded, curated), generation_ledger, rejections


def _resolved_for(inputs: PlanInputs, client: str, server: str) -> dict:
    return {
        "client": {client: inputs.resolved_pins.get("client", {}).get(client)},
        "server": {server: inputs.resolved_pins.get("server", {}).get(server)},
    }


def generate(
    inputs: PlanInputs,
    *,
    policy: Policy | None = None,
    evidence: CapabilityEvidence | None = None,
    max_workloads: int = 6,
    max_transitions_for_paths: int = 2,
    full_atomic: bool = False,
    capability_policy: str = capability_files.DEFAULT_POLICY,
    evidence_provenance: dict | None = None,
    on_plan=None,
) -> tuple[CoverageLedger, list[Obligation]]:
    """Generate and register obligations.

    ``on_plan(obligation, root, schedule)`` (D20, optional) receives every stateful,
    dynamic and curated-atomic plan with the root and schedule it was admitted from,
    admitted or not, so the plan export can write fully specified tests without a
    second generation.
    """
    policy = policy or Policy()
    evidence, evidence_record = resolve_evidence(
        inputs, evidence, evidence_provenance, capability_policy)

    def tier(mode: str) -> str:
        return capability_files.tier_for(capability_policy, mode)

    registry = Registry(inputs.inventory_ids)
    ledger = CoverageLedger()
    ledger.capability_evidence = evidence_record

    # --- 1. register the FULL census, before any gating -------------------------
    ledger.operation_readiness = registry.readiness()
    ledger.configurations = configuration_grid(inputs.clients, inputs.servers, inputs.formats)
    ledger.edges = directed_edges(inputs.clients, inputs.servers)
    ledger.notes.append(
        f"Census registered before capability gating: "
        f"{len(ledger.configurations)} configuration cells, {len(ledger.edges)} directed edges "
        f"across {len(inputs.clients)} client x {len(inputs.servers)} server releases "
        f"x formats {list(inputs.formats)}."
    )

    deadline = coverage_search.Deadline(policy.hard_timeout_s)
    search_memo: dict = {}
    ready = sorted(a.operation_id for a in registry.ready_adapters())
    ledger.search_coverage = {
        "mode": policy.search_mode,
        "eligible_operations": len(ready),
        "policy": {
            "max_semantic_operations": policy.max_semantic_operations,
            "max_consecutive_reads": policy.max_consecutive_reads,
            "max_steps_per_family": dict(policy.max_steps_per_family),
            "histories_per_selected": policy.histories_per_selected,
            "max_histories": policy.max_histories,
            "max_evaluations": policy.max_evaluations,
            "pattern_target": policy.pattern_target,
            "saturation_patience": policy.saturation_patience,
            "hard_timeout_s": policy.hard_timeout_s,
            "max_workloads_selected_per_format": max_workloads,
            "policy_version": policy.policy_version,
        },
        "by_format": {},
    }
    ledger.notes.append(
        f"D19 search: every one of the {len(ready)} READY operations is eligible for "
        "the generated-history search; none is excluded by a flag. Steps are pruned "
        "only per state, by an adapter's recorded model contract, and histories end "
        "where a successor is not modelled. Growth is bounded by a declared budget "
        "(search_coverage.policy) and the result is a declared bound, not full "
        "stateful coverage: see search_coverage for explored and selected coverage "
        "and for every unmet goal."
    )

    execution_clients = inputs.execution_clients or inputs.clients
    execution_servers = inputs.execution_servers or inputs.servers
    ledger.notes.append(
        f"Phase 3 execution subset expanded into detailed obligations: "
        f"clients {list(execution_clients)} x servers {list(execution_servers)}. "
        "This subset does not redefine the census above."
    )

    obligations: list[Obligation] = []

    # --- 2. atomic obligations --------------------------------------------------
    # Every inventory operation stays visible through operation_readiness. Atomic
    # obligations are materialised for adapter-ready operations unless full_atomic
    # is requested, which expands the entire inventory (Phase 4 scale).
    atomic_operations = (
        inputs.inventory_ids if full_atomic else tuple(sorted(registry.adapters))
    )
    for client in execution_clients:
        for server in execution_servers:
            for table_format in inputs.formats:
                for operation_id in atomic_operations:
                    workload = Workload(
                        actions=(bind(operation_id),),
                        initial_format=table_format,
                        provenance=("atomic",),
                    )
                    candidate = candidate_identity(
                        mode=ATOMIC, client=client, server=server,
                        initial_format=table_format,
                        workload_identity=workload.semantic_identity,
                        path=(), placements=(), session_mode="fresh",
                        policy_version=policy.policy_version,
                    )
                    adapter = registry.get(operation_id)
                    status = "REGISTERED" if adapter else "NO_ADAPTER"
                    obligations.append(
                        Obligation(
                            candidate_id=candidate, mode=ATOMIC, client=client,
                            server=server, initial_format=table_format,
                            workload_identity=workload.semantic_identity,
                            operations=(operation_id,), provenance=("atomic",),
                            status=status,
                            reasons=()
                            if adapter
                            else ("adapter not implemented in Phase 3; Phase 4 gap",),
                        )
                    )

    # --- 3. stateful and dynamic obligations ------------------------------------
    edges = ledger.edges
    for table_format in inputs.formats:
        pool, generation_ledger, rejections = build_workload_pool(
            registry, policy, evidence, inputs, table_format=table_format,
            max_workloads=max_workloads, deadline=deadline, memo=search_memo,
        )
        if table_format == inputs.formats[0]:
            ledger.generation_counts = generation_ledger.counts()
            ledger.curated_rejections = rejections
            curated_loaded = [w for w in pool if "curated" in w.provenance]
            ledger.generation_counts["curated_declared"] = len(inputs.interactions)
            ledger.generation_counts["curated_compiled"] = len(curated_loaded)
            ledger.generation_counts["curated_rejected"] = len(rejections)
            ledger.notes.append(
                f"Curated lane: {len(curated_loaded)} of {len(inputs.interactions)} declared "
                f"interactions compiled into workloads; {len(rejections)} retained with "
                "explicit reasons (mostly NO_ADAPTER, a Phase 4 gap). Single-operation "
                "curated records are atomic rather than stateful and are bound as such."
            )

        # Curated histories are mandatory and must never be truncated away; the
        # search lane is what gets bounded. ("Emit all mandatory curated histories",
        # addendum section 5.2.)
        curated_all = [w for w in pool if "curated" in w.provenance]
        eligible = [w for w in pool if len(w) >= 2]
        curated_pool = [w for w in eligible if "curated" in w.provenance]
        search_pool = [w for w in eligible if "curated" not in w.provenance]
        # Curated histories are mandatory and are never truncated away; only the
        # search lane is bounded. Single-action curated records still appear, bound
        # as atomic obligations below.
        if policy.search_mode == "coverage":
            # D19: choose the workloads that together cover the most goals (patterns,
            # operations, meaningful interactions), not the first N by identity hash.
            selected = coverage_search.select(search_pool, max_workloads)
            universe = set(ready)
            ledger.search_coverage["by_format"][str(table_format)] = {
                "searches": generation_ledger.searches,
                "explored": coverage_search.coverage_of(search_pool, universe),
                "selected": coverage_search.coverage_of(selected, universe),
                "selected_workloads": [
                    {"workload": w.semantic_identity, "root_fixture": w.root_fixture,
                     "operations": [a.operation_id for a in w.actions],
                     "patterns": list(w.patterns)} for w in selected],
            }
        else:
            selected = search_pool[:max_workloads]
        pool = curated_pool + selected
        curated_atomic = [w for w in curated_all if len(w) == 1]

        for client in execution_clients:
            for server in execution_servers:
                for workload in curated_atomic:
                    root = initial_state(
                        table_format, seeded=workload.root_fixture != "empty"
                    )
                    schedule = compile_schedule(workload.actions, (), ())
                    admission = validate_stepwise(
                        schedule, root, registry, evidence, client=client, server=server,
                        tier=tier(ATOMIC),
                    )
                    candidate = candidate_identity(
                        mode=ATOMIC, client=client, server=server,
                        initial_format=table_format,
                        workload_identity=workload.semantic_identity,
                        path=(), placements=(), session_mode="fresh",
                        policy_version=policy.policy_version,
                    )
                    obligations.append(
                        _obligation(
                            candidate, ATOMIC, client, server, table_format, workload,
                            (), (), admission, inputs,
                        )
                    )
                    if on_plan is not None:
                        on_plan(obligations[-1], root, schedule)
                for workload in pool:
                    # Replay from the workload's OWN root: a sequence generated from a
                    # seeded fixture is not valid from an empty catalog.
                    root = initial_state(
                        table_format, seeded=workload.root_fixture != "empty"
                    )
                    # Stateful: fixed pins, ordered operations on one evolving table.
                    schedule = compile_schedule(workload.actions, (), ())
                    admission = validate_stepwise(
                        schedule, root, registry, evidence, client=client, server=server,
                        tier=tier(STATEFUL),
                    )
                    candidate = candidate_identity(
                        mode=STATEFUL, client=client, server=server,
                        initial_format=table_format,
                        workload_identity=workload.semantic_identity,
                        path=(), placements=(), session_mode="fresh",
                        policy_version=policy.policy_version,
                    )
                    obligations.append(
                        _obligation(
                            candidate, STATEFUL, client, server, table_format, workload,
                            (), (), admission, inputs,
                        )
                    )
                    if on_plan is not None:
                        on_plan(obligations[-1], root, schedule)

                    # Dynamic: interleave bounded walks at every meaningful boundary.
                    start = Node(client, server)
                    for path in bounded_walks(start, edges, max_transitions_for_paths):
                        from .releases import placement_vectors

                        for placements in placement_vectors(
                            len(workload), len(path),
                            allow_same_boundary=policy.allow_same_boundary,
                        ):
                            schedule = compile_schedule(workload.actions, path, placements)
                            admission = validate_stepwise(
                                schedule, root, registry, evidence,
                                client=client, server=server, tier=tier(DYNAMIC),
                            )
                            path_labels = tuple(t.describe() for t in path)
                            candidate = candidate_identity(
                                mode=DYNAMIC, client=client, server=server,
                                initial_format=table_format,
                                workload_identity=workload.semantic_identity,
                                path=path_labels, placements=placements,
                                session_mode="fresh",
                                policy_version=policy.policy_version,
                            )
                            obligations.append(
                                _obligation(
                                    candidate, DYNAMIC, client, server, table_format,
                                    workload, path_labels, placements, admission, inputs,
                                )
                            )
                            if on_plan is not None:
                                on_plan(obligations[-1], root, schedule)

    ledger.search_coverage["elapsed_s"] = round(deadline.elapsed(), 3)
    ledger.search_coverage["hard_timeout_hit"] = deadline.hit_at is not None
    for obligation in obligations:
        ledger.add(obligation)
    return ledger, obligations


def _obligation(
    candidate_id: str,
    mode: str,
    client: str,
    server: str,
    table_format: int,
    workload: Workload,
    path: tuple[str, ...],
    placements: tuple[int, ...],
    admission,
    inputs: PlanInputs,
) -> Obligation:
    status = "ADMITTED" if admission.admitted else "BLOCKED"
    pending: tuple[dict, ...] = ()
    if not admission.admitted and admission.pending:
        # D20: name the atomic obligations whose recorded pass would unblock each
        # pending step. Only a plan blocked by nothing else is PENDING; a plan with
        # another blocker keeps BLOCKED and still lists what it waits for.
        from . import atomic_suite

        ctx = atomic_suite.link_context(_REPO, inputs)
        pending = tuple(
            dict(key, atomic_candidates=atomic_suite.atomic_links(
                ctx, key["operation_id"], key["client"], key["server"],
                key["table_format"]))
            for key in admission.pending)
        if admission.pending_only:
            status = "BLOCKED_PENDING_ATOMIC_EVIDENCE"
    if admission.admitted and any(
        s.status == "EXPECTED_NEGATIVE" for s in admission.steps
    ):
        status = "ADMITTED_WITH_EXPECTED_NEGATIVE"
    # A case ID is minted only for admitted plans with resolved pins.
    resolved = _resolved_for(inputs, client, server)
    has_pins = bool(resolved["client"].get(client)) and bool(resolved["server"].get(server))
    case_id = case_identity(candidate_id, resolved) if admission.admitted and has_pins else None
    return Obligation(
        candidate_id=candidate_id,
        mode=mode,
        client=client,
        server=server,
        initial_format=table_format,
        workload_identity=workload.semantic_identity,
        operations=tuple(a.operation_id for a in workload.actions),
        path=path,
        placements=placements,
        provenance=workload.provenance,
        origin_ids=workload.origin_ids,
        tags=workload.tags,
        status=status,
        reasons=tuple(admission.reasons),
        case_id=case_id,
        step_decisions=tuple(s.as_dict() for s in admission.steps),
        verification_points=tuple(admission.verification_points),
        pending_atomic_evidence=pending,
    )


def export_plan_record(inputs: PlanInputs, obligation: Obligation, root: PlanningState,
                       schedule, refs: dict) -> dict:
    """A fully specified stateful/dynamic test (planner/export.py, D20)."""
    from . import export

    registry = refs.setdefault("_registry", Registry(inputs.inventory_ids))
    resolved = _resolved_for(inputs, obligation.client, obligation.server)
    state = replace(root, client_pin=obligation.client, server_pin=obligation.server)
    steps = export.schedule_steps(
        registry, state, schedule, obligation.step_decisions,
        inventory_by_op=refs["inventory"], rejection_registry=refs["rejections"],
        verification_points=obligation.verification_points)
    from ..runner.execute import root_statements

    return {
        "export_version": export.EXPORT_VERSION,
        "suite": obligation.mode,
        "candidate_id": obligation.candidate_id,
        "case_id": obligation.case_id,
        "status": obligation.status,
        "reasons": list(obligation.reasons),
        "executable": obligation.status.startswith("ADMITTED") and bool(obligation.case_id),
        "pending_atomic_evidence": list(obligation.pending_atomic_evidence),
        "initial_format": obligation.initial_format,
        "workload_identity": obligation.workload_identity,
        "provenance": list(obligation.provenance),
        "origin_ids": list(obligation.origin_ids),
        "tags": list(obligation.tags),
        "session_mode": obligation.session_mode,
        "path": list(obligation.path),
        "placements": list(obligation.placements),
        "version_bindings": {
            "client": {"release": obligation.client,
                       "pin": resolved["client"].get(obligation.client)},
            "server": {"release": obligation.server,
                       "pin": resolved["server"].get(obligation.server)},
        },
        "test": {
            "fixture": {
                "root": "empty" if not root.table.exists else "base",
                "root_format": obligation.initial_format,
                "root_sql": root_statements(root, table_format=obligation.initial_format),
                "root_state": export.model_summary(root),
            },
            "steps": steps,
            "transitions": [s for s in steps if s["kind"] == "transition"],
        },
    }


def representative_plans(
    inputs: PlanInputs,
    *,
    client: str,
    server: str,
    upgrade_to_server: str | None = None,
    table_format: int = 2,
    policy: Policy | None = None,
    evidence: CapabilityEvidence | None = None,
    capability_policy: str = capability_files.DEFAULT_POLICY,
    evidence_provenance: dict | None = None,
    operations: tuple[str, ...] | None = None,
) -> list[dict]:
    """A small, deterministic set of executable plans covering every mode.

    ``operations`` (`iceberg-compat execute --operation`): instead of the default
    selection, one atomic plan per binding of each named operation, from the root the
    adapter declares (`atomic_root`: ``base``, the default, or ``namespace``) with its
    `atomic_bindings` (else its `parameter_domain`). These are the A-P4-1 capability
    probes. A plan that is not admitted is not returned; the CLI reports which named
    operations produced none. ``None`` keeps the original behaviour exactly.

    Returns atomic, curated-stateful, search-stateful and dynamic plans so WG-12 can
    exercise one of each through the real executor rather than only the planner.
    Each entry carries the compiled schedule and the root it must be replayed from.
    """
    policy = policy or Policy(max_semantic_operations=3, max_binary_transitions=1)
    evidence, evidence_record = resolve_evidence(
        inputs, evidence, evidence_provenance, capability_policy)
    registry = Registry(inputs.inventory_ids)
    pool, _, _ = build_workload_pool(
        registry, policy, evidence, inputs, table_format=table_format
    )

    def admitted(workload: Workload, path, placements, tier: str):
        root = initial_state(table_format, seeded=workload.root_fixture != "empty")
        schedule = compile_schedule(workload.actions, path, placements)
        decision = validate_stepwise(
            schedule, root, registry, evidence, client=client, server=server, tier=tier
        )
        return root, schedule, decision

    selected: list[dict] = []

    def add(kind: str, mode: str, workload: Workload, path=(), placements=()):
        tier = capability_files.tier_for(capability_policy, mode)
        root, schedule, decision = admitted(workload, path, placements, tier)
        if not decision.admitted:
            return False
        path_labels = tuple(t.describe() for t in path)
        candidate = candidate_identity(
            mode=mode, client=client, server=server, initial_format=table_format,
            workload_identity=workload.semantic_identity, path=path_labels,
            placements=placements, session_mode="fresh",
            policy_version=policy.policy_version,
        )
        obligation = _obligation(
            candidate, mode, client, server, table_format, workload,
            path_labels, placements, decision, inputs,
        )
        selected.append(
            {
                "kind": kind,
                "obligation": obligation,
                "schedule": schedule,
                "root": root,
                "workload": workload,
                "registry": registry,
                "evidence": evidence,
                # The executor must resolve capability exactly as admission did.
                "capability_tier": tier,
                "capability_evidence": evidence_record,
            }
        )
        return True

    # Atomic: one target operation from a seeded fixture.
    if operations is not None:
        # One `execute --operation` implementation (Phase 4 merge of Batches C and A):
        # atomic probes only, from the adapter's declared `atomic_root` with its
        # `atomic_bindings` (else `parameter_domain`). Representative stateful and
        # dynamic plans are NOT appended: they are not evidence for the named
        # operations (RL-C-002, RL-A-008).
        for operation_id in dict.fromkeys(operations):
            adapter = registry.get(operation_id)
            if adapter is None:
                continue
            root_name = getattr(adapter, "atomic_root", "base")
            root = atomic_root_state(root_name, table_format)
            bindings = (adapter.atomic_bindings(root) if hasattr(adapter, "atomic_bindings")
                        else adapter.parameter_domain(root, policy))
            for args in bindings:
                workload = Workload(
                    actions=(bind(operation_id, args),), initial_format=table_format,
                    root_fixture=root_name, provenance=("atomic",),
                )
                tier = capability_files.tier_for(capability_policy, ATOMIC)
                schedule = compile_schedule(workload.actions, (), ())
                decision = validate_stepwise(schedule, root, registry, evidence,
                                             client=client, server=server, tier=tier)
                if not decision.admitted:
                    continue
                candidate = candidate_identity(
                    mode=ATOMIC, client=client, server=server, initial_format=table_format,
                    workload_identity=workload.semantic_identity, path=(), placements=(),
                    session_mode="fresh", policy_version=policy.policy_version,
                )
                selected.append({
                    "kind": "atomic",
                    "obligation": _obligation(candidate, ATOMIC, client, server,
                                              table_format, workload, (), (), decision,
                                              inputs),
                    "schedule": schedule, "root": root, "workload": workload,
                    "registry": registry, "evidence": evidence,
                    "capability_tier": tier, "capability_evidence": evidence_record,
                })
        return selected

    for workload in pool:
        if len(workload) == 1 and workload.root_fixture != "empty":
            if add("atomic", ATOMIC, workload):
                break

    # Stateful, curated provenance.
    for workload in pool:
        if "curated" in workload.provenance and len(workload) >= 2:
            if add("stateful_curated", STATEFUL, workload):
                break

    # Stateful, search provenance.
    for workload in pool:
        if "curated" not in workload.provenance and len(workload) >= 2:
            if add("stateful_search", STATEFUL, workload):
                break

    # Dynamic: a real server upgrade placed mid-workload.
    if upgrade_to_server and upgrade_to_server != server:
        edges = directed_edges(inputs.clients, inputs.servers)
        upgrade = next(
            (
                e for e in edges
                if e.direction == "server_upgrade"
                and e.source == Node(client, server)
                and e.target == Node(client, upgrade_to_server)
            ),
            None,
        )
        if upgrade is not None:
            for workload in pool:
                if len(workload) < 2:
                    continue
                placements = placement_vectors(len(workload), 1)
                placed = False
                for placement in placements:
                    if add("dynamic_server_upgrade", DYNAMIC, workload, (upgrade,), placement):
                        placed = True
                        break
                if placed:
                    break
    return selected


#: Roots an atomic probe may start from. ``namespace`` is what `execute.prepare_root`
#: materialises for a table-less root (the namespace is created, the table dropped);
#: ``empty`` keeps Phase 3's model of that root (namespace not modelled).
ATOMIC_ROOTS = ("base", "namespace", "empty")


def atomic_root_state(name: str, table_format: int) -> PlanningState:
    """The abstract root an atomic probe starts from (see `ATOMIC_ROOTS`)."""
    from dataclasses import replace as _replace

    if name == "base":
        return initial_state(table_format, seeded=True)
    if name == "empty":
        return initial_state(table_format, seeded=False)
    if name == "namespace":
        root = initial_state(table_format, seeded=False)
        # The requested format is bound here so a create probe can take it.
        return _replace(root.with_table(_replace(root.table, namespace_exists=True)),
                        initial_format=table_format)
    raise ValueError(f"unknown atomic root {name!r} (known {ATOMIC_ROOTS})")
