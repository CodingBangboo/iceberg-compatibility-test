"""Phase 3 acceptance gate 5 -- upgrade extensions.

The gate, from handover section 7:

    Client-only upgrade/rollback, mixed component orders/directions with
    intermediate validation, and guarded server rollback preserving state.
    No rollback by DB restore.

and the addendum's clarification: representative all-four-direction cases, direct
reverse and upgrade-then-rollback paths, both mixed orders, and at least two
meaningful placement variants.

These are a **separately reported** lane. They never contribute to core acceptance
(gates 2-4), which is why the evidence is written to its own file and the summary
keeps its own denominator.

Two rules the paths here exist to prove:

* a rollback preserves the *current* committed state and format -- it is never
  achieved by restoring an older database or warehouse;
* the same-boundary no-write control is modelled explicitly, not produced by
  accident, and is reported separately from paths with intervening writes.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path

from ..adapters import capability as capability_files
from ..planner.operations import Registry, bind
from ..planner.releases import (
    CLIENT_ROLLBACK,
    CLIENT_UPGRADE,
    SERVER_ROLLBACK,
    SERVER_UPGRADE,
    Node,
    Transition,
    compile_schedule,
    directed_edges,
)
from ..planner.state import PlanningState
from ..planner.workloads import initial_state
from ..services import compose
from ..services.state import StackContext
from . import execute as executor
from . import expected_rejections


@dataclass(frozen=True)
class ExtensionPath:
    """One extension lane case: where to start, what to do, where to place it."""

    key: str
    lane: str
    description: str
    start_client: str
    start_server: str
    directions: tuple[str, ...]
    placements: tuple[int, ...]
    #: True only for the explicitly modelled same-boundary control.
    no_intervening_write: bool = False
    #: Optional per-path workload. Defaults to WORKLOAD_ACTIONS.
    actions: tuple = ()
    #: Table format the case starts at.
    table_format: int = 2


def build_paths(c_old: str, c_new: str, s_old: str, s_new: str) -> list[ExtensionPath]:
    """A representative set covering every requirement of the gate."""
    return [
        ExtensionPath(
            "client_upgrade_b1", "client_only",
            "client upgrade at boundary 1, server fixed",
            c_old, s_old, (CLIENT_UPGRADE,), (1,),
        ),
        ExtensionPath(
            "client_upgrade_b2", "client_only",
            "client upgrade at boundary 2 -- second meaningful placement",
            c_old, s_old, (CLIENT_UPGRADE,), (2,),
        ),
        ExtensionPath(
            "client_rollback_b1", "client_only",
            "client rollback at boundary 1 -- direct reverse edge",
            c_new, s_old, (CLIENT_ROLLBACK,), (1,),
        ),
        ExtensionPath(
            "server_rollback_b1", "server_rollback",
            "guarded server rollback at boundary 1 -- direct reverse edge",
            c_old, s_new, (SERVER_ROLLBACK,), (1,),
        ),
        ExtensionPath(
            "server_roundtrip_write", "server_rollback",
            "server upgrade then rollback WITH an intervening write",
            c_old, s_old, (SERVER_UPGRADE, SERVER_ROLLBACK), (1, 2),
        ),
        ExtensionPath(
            "server_roundtrip_nowrite", "server_rollback",
            "server upgrade then rollback with NO intervening write "
            "(explicit same-boundary control)",
            c_old, s_old, (SERVER_UPGRADE, SERVER_ROLLBACK), (1, 1),
            no_intervening_write=True,
        ),
        ExtensionPath(
            "mixed_server_first", "mixed_transitions",
            "mixed order: server first, then client",
            c_old, s_old, (SERVER_UPGRADE, CLIENT_UPGRADE), (1, 2),
        ),
        ExtensionPath(
            "mixed_client_first", "mixed_transitions",
            "mixed order: client first, then server",
            c_old, s_old, (CLIENT_UPGRADE, SERVER_UPGRADE), (1, 2),
        ),
        # The addendum is explicit: "a rollback must preserve the current format even
        # if an older binary cannot access it". That needs a workload which actually
        # changes format, so it gets its own path rather than riding on the others.
        ExtensionPath(
            "format_upgrade_then_server_rollback", "server_rollback",
            "explicit V2->V3 upgrade, then server rollback; the format must NOT revert",
            c_old, s_new, (SERVER_ROLLBACK,), (2,),
            actions=FORMAT_WORKLOAD_ACTIONS,
        ),
        ExtensionPath(
            "format_upgrade_then_client_rollback", "client_only",
            "explicit V2->V3 upgrade, then client rollback; the format must NOT revert",
            c_new, s_old, (CLIENT_ROLLBACK,), (2,),
            actions=FORMAT_WORKLOAD_ACTIONS,
        ),
    ]


def _resolve_edges(
    path: ExtensionPath,
    clients: tuple[str, ...],
    servers: tuple[str, ...],
    *,
    prefer: dict[str, str] | None = None,
) -> tuple[Transition, ...]:
    """Walk the real edge graph, so the path is connected rather than invented.

    ``prefer`` names the pins this case is meant to reach, so a representative run
    exercises the widest in-scope span (oldest <-> newest) rather than whichever
    adjacent edge happens to sort first. Adjacent edges remain in the census and are
    Phase 4's business; here we want the most meaningful single case.
    """
    prefer = prefer or {}
    edges = directed_edges(clients, servers)
    node = Node(path.start_client, path.start_server)
    resolved: list[Transition] = []
    for direction in path.directions:
        candidates = [e for e in edges if e.source == node and e.direction == direction]
        if not candidates:
            raise ValueError(f"{path.key}: no {direction} edge from {node.describe()}")
        wanted = prefer.get(direction)
        edge = next((e for e in candidates if e.to_pin == wanted), candidates[0])
        resolved.append(edge)
        node = edge.target
    return tuple(resolved)


#: A three-operation workload, so there are two internal boundaries and therefore two
#: meaningful single-edge placements plus a distinct-boundary two-edge placement.
WORKLOAD_ACTIONS = (
    bind("WRITE.insert_values", {"batch": 1, "start_id": 5}),
    bind("DELETE.row_cow", {"column": "p", "value": "b"}),
    bind("READ.scan"),
)

#: Format-evolving workload. The transition is placed at boundary 2, i.e. AFTER the
#: explicit upgrade, so a binary rollback is attempted against a V3 table.
FORMAT_WORKLOAD_ACTIONS = (
    bind("WRITE.insert_values", {"batch": 1, "start_id": 5}),
    bind("FORMAT.upgrade_2_3", {"to": 3}),
    bind("READ.scan"),
)


def run(
    *,
    repo: Path,
    jars_dir: Path,
    clients: tuple[str, ...],
    servers: tuple[str, ...],
    c_old: str,
    c_new: str,
    s_old: str,
    s_new: str,
    project: str = "icebergcompat",
    rest_url: str = "http://localhost:8181",
    table_format: int = 2,
    only: str | None = None,
    bring_up,
    capability_policy: str = capability_files.DEFAULT_POLICY,
) -> dict:
    """Execute the extension lanes. ``bring_up(client, server)`` starts the stack.

    Capability evidence comes from ``spec/capability/`` (D11 wiring); every path is a
    dynamic case, so its tier is ``tier_for(capability_policy, "dynamic")``.
    """
    registry = Registry(
        tuple(
            o["operation_id"]
            for o in __import__("json").loads(
                (repo / "spec" / "phase1" / "operations.json").read_text()
            )
        )
    )
    evidence, evidence_record = capability_files.load_with_provenance(repo)
    capability_tier = capability_files.tier_for(capability_policy, "dynamic")
    evidence_record = capability_files.run_provenance(repo, dict(
        evidence_record, source=capability_files.CAPABILITY_DIR, policy=capability_policy,
        tiers=dict(capability_files.POLICIES[capability_policy]),
        precedence=capability_files.PRECEDENCE))
    # One registry for the whole run, bound to HEAD at run start (O1, D9).
    expectations, expectation_provenance = expected_rejections.load_for_run(repo)
    paths = build_paths(c_old, c_new, s_old, s_new)
    if only:
        paths = [p for p in paths if p.key == only]

    results: list[dict] = []
    for path in paths:
        record: dict = {
            "key": path.key,
            "lane": path.lane,
            "description": path.description,
            "start": {"client": path.start_client, "server": path.start_server},
            "directions": list(path.directions),
            "placements": list(path.placements),
            "no_intervening_write": path.no_intervening_write,
        }
        try:
            edges = _resolve_edges(
                path, clients, servers,
                prefer={
                    SERVER_UPGRADE: s_new, SERVER_ROLLBACK: s_old,
                    CLIENT_UPGRADE: c_new, CLIENT_ROLLBACK: c_old,
                },
            )
        except ValueError as exc:
            record["verdict"] = "BLOCKED_ARTIFACT"
            record["reason"] = str(exc)
            results.append(record)
            continue

        record["path"] = [e.describe() for e in edges]

        if not bring_up(path.start_client, path.start_server):
            record["verdict"] = "INCONCLUSIVE_INFRA"
            record["reason"] = "stack did not become healthy at the starting pins"
            results.append(record)
            continue

        ctx = StackContext(
            project=project, rest_url=rest_url,
            client_release=path.start_client, server_release=path.start_server,
        )
        case_format = path.table_format or table_format
        root = initial_state(case_format, seeded=True)
        prepared = executor.prepare_root(ctx, root, jars_dir, table_format=case_format)
        record["root_preparation"] = {"prepared": prepared.get("prepared")}
        if not prepared.get("prepared"):
            record["verdict"] = "BLOCKED_FIXTURE"
            record["reason"] = "root fixture could not be prepared"
            results.append(record)
            continue

        actions = path.actions or WORKLOAD_ACTIONS
        schedule = compile_schedule(actions, edges, path.placements)
        result = executor.execute_plan(
            ctx,
            candidate_id=f"EXT.{path.key}",
            case_id=None,
            mode="dynamic",
            schedule=schedule,
            root=root,
            registry=registry,
            evidence=evidence,
            jars_dir=jars_dir,
            repo=repo,
            initial_format=case_format,
            expectations=expectations,
            expectation_provenance=expectation_provenance,
            capability_tier=capability_tier,
            capability_provenance=evidence_record,
        )
        payload = result.as_dict()
        record["verdict"] = payload["verdict"]
        record["steps"] = payload["steps"]

        # Gate-specific assertions on top of the generic verdict.
        transition_steps = [s for s in payload["steps"] if s["kind"] == "transition"]
        record["transitions_executed"] = len(transition_steps)
        record["volumes_preserved"] = all(
            all(v == "preserved" for v in (s.get("transition_evidence") or {}).get(
                "preserved_volumes", {"none": "preserved"}
            ).values())
            for s in transition_steps
        )
        record["intermediate_state_validated"] = all(
            (s.get("durability") or {}).get("passed") is True for s in transition_steps
        )
        # A rollback must never be achieved by restoring an older database.
        record["no_db_restore"] = record["volumes_preserved"]
        # For format-evolving paths, show the format actually observed after the
        # transition. The durability comparison already fails on a format change;
        # this surfaces the value so the evidence is readable.
        formats_after = [
            ((s.get("durability") or {}).get("checks") or [])
            for s in transition_steps
        ]
        record["format_after_transition"] = [
            next(
                (c.get("actual") for c in checks
                 if c.get("check") == "metadata_file.format_version"),
                None,
            )
            for checks in formats_after
        ]
        results.append(record)

    lanes: dict[str, dict] = {}
    for record in results:
        bucket = lanes.setdefault(record["lane"], {"executed": 0, "passed": 0, "blocked": 0})
        bucket["executed"] += 1
        if str(record.get("verdict", "")).startswith("PASS"):
            bucket["passed"] += 1
        elif str(record.get("verdict", "")).startswith(("BLOCKED", "INCONCLUSIVE")):
            bucket["blocked"] += 1

    directions_seen = sorted(
        {d for r in results if r.get("verdict", "").startswith("PASS")
         for d in r["directions"]}
    )
    return {
        "gate": "5-upgrade-extensions",
        "capability_evidence": dict(evidence_record, tier=capability_tier),
        "reporting": "separate lane; does not contribute to core acceptance gates 2-4",
        "paths": results,
        "lanes": lanes,
        "directions_executed": directions_seen,
        "all_four_directions_executed": set(directions_seen)
        == {SERVER_UPGRADE, SERVER_ROLLBACK, CLIENT_UPGRADE, CLIENT_ROLLBACK},
        "placement_variants": sorted({tuple(r["placements"]) for r in results}),
        "no_write_control_present": any(r["no_intervening_write"] for r in results),
        "passed": bool(results)
        and all(str(r.get("verdict", "")).startswith("PASS") for r in results),
    }
