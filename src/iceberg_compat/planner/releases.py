"""Release enumeration, the directed transition graph, and interleaving.

Nodes are ``(client_pin, server_pin)``. For every ordered pair of distinct pins of
one component there is a directed edge with the other component held fixed, giving
four transition directions. Adjacent *and* skipped edges are enumerated.

Two rules here are easy to get wrong and are enforced deliberately:

* **No visited-node set.** Bounded walks may revisit nodes, loop, and reach the same
  endpoint by different routes. Pruning by visited node would delete exactly the
  upgrade-then-rollback and round-trip histories the extension lanes require.
* **Same-boundary placements are opt-in.** Two transitions at one boundary is only
  valid as an explicitly modelled no-write control, never as a default.
"""

from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations, combinations_with_replacement
from typing import Iterable, Iterator

#: The four mandatory directions, from scope.json#/mandatory_transition_types.
SERVER_UPGRADE = "server_upgrade"
SERVER_ROLLBACK = "server_rollback"
CLIENT_UPGRADE = "client_upgrade"
CLIENT_ROLLBACK = "client_rollback"
ALL_DIRECTIONS = (SERVER_UPGRADE, SERVER_ROLLBACK, CLIENT_UPGRADE, CLIENT_ROLLBACK)


def release_sort_key(release: str) -> tuple:
    """SemVer-ish ordering.

    Development builds must use reviewed ancestry rather than lexical SHA order, so
    they sort after all stable releases and are flagged for explicit review.
    """
    parts = release.split(".")
    try:
        return (0, tuple(int(p) for p in parts))
    except ValueError:
        return (1, (release,))


@dataclass(frozen=True)
class Node:
    client: str
    server: str

    def describe(self) -> str:
        return f"C{self.client}/S{self.server}"


@dataclass(frozen=True)
class Transition:
    """One directed binary edge."""

    direction: str
    source: Node
    target: Node
    #: True when the two pins are consecutive in the reviewed release order.
    adjacent: bool = True

    @property
    def component(self) -> str:
        return "client" if self.direction.startswith("client") else "server"

    @property
    def from_pin(self) -> str:
        return self.source.client if self.component == "client" else self.source.server

    @property
    def to_pin(self) -> str:
        return self.target.client if self.component == "client" else self.target.server

    def describe(self) -> str:
        arrow = ("^" if self.direction.endswith("upgrade")
                 else "v" if self.direction.endswith("rollback")
                 # Step 7: controls and the multi-actor lane are not binary transitions.
                 else "=" if self.direction.endswith("restart_control")
                 else "+" if self.direction.endswith("actor_join")
                 else "-" if self.direction.endswith("actor_return")
                 else "v")
        return f"{self.direction}[{self.from_pin}{arrow}{self.to_pin}]"

    @property
    def is_binary(self) -> bool:
        """One of the four binary transition directions (not a control or actor)."""
        return self.direction in ALL_DIRECTIONS


def configuration_grid(
    clients: Iterable[str], servers: Iterable[str], formats: Iterable[int]
) -> list[tuple[str, str, int]]:
    """Full C x S x F grid, registered BEFORE any capability gating.

    Includes diagonals. `workload_transition_contract.json#/generation_rule` is
    explicit: register every required obligation before gating, and do not prune the
    raw grid.
    """
    return [
        (c, s, f)
        for c in sorted(clients, key=release_sort_key)
        for s in sorted(servers, key=release_sort_key)
        for f in sorted(formats)
    ]


def directed_edges(clients: Iterable[str], servers: Iterable[str]) -> list[Transition]:
    """All four directions, adjacent and skipped, with the other component fixed."""
    client_list = sorted(clients, key=release_sort_key)
    server_list = sorted(servers, key=release_sort_key)
    edges: list[Transition] = []

    for client in client_list:
        for older, newer in combinations(server_list, 2):
            adjacent = server_list.index(newer) - server_list.index(older) == 1
            edges.append(
                Transition(SERVER_UPGRADE, Node(client, older), Node(client, newer), adjacent)
            )
            edges.append(
                Transition(SERVER_ROLLBACK, Node(client, newer), Node(client, older), adjacent)
            )

    for server in server_list:
        for older, newer in combinations(client_list, 2):
            adjacent = client_list.index(newer) - client_list.index(older) == 1
            edges.append(
                Transition(CLIENT_UPGRADE, Node(older, server), Node(newer, server), adjacent)
            )
            edges.append(
                Transition(CLIENT_ROLLBACK, Node(newer, server), Node(older, server), adjacent)
            )

    return sorted(edges, key=lambda e: (e.direction, e.source.describe(), e.target.describe()))


def census_from_lock(lockfile: dict) -> dict:
    """The release-format census, recomputed from the locked manifests (guide 5.1).

    Stable axes only: pinned-main artifacts live under ``experimental_v4`` and are
    reported in their own block, never added to the stable totals. Edges come from
    `directed_edges`, so the per-direction count is measured rather than derived
    from a formula that assumes the client and server axes have equal length.
    These are census checks, not executable case counts.
    """
    axes = lockfile.get("axes") or {}

    def resolved(axis: str) -> list[str]:
        return sorted(
            (p["iceberg_version"] for p in axes.get(axis) or []
             if p.get("status") == "RESOLVED"),
            key=release_sort_key,
        )

    clients = resolved("iceberg_client_release")
    servers = resolved("iceberg_catalog_server_release")
    formats = sorted(lockfile.get("table_format_versions") or [])
    edges = directed_edges(clients, servers)
    per_direction = {d: sum(1 for e in edges if e.direction == d) for d in ALL_DIRECTIONS}
    census = {
        "clients": clients,
        "servers": servers,
        "table_formats": formats,
        "release_pairs": len(clients) * len(servers),
        "configuration_format_cells": len(configuration_grid(clients, servers, formats)),
        "directed_edges": len(edges),
        "edges_per_direction": per_direction,
        "adjacent_edges": sum(1 for e in edges if e.adjacent),
        "skip_edges": sum(1 for e in edges if not e.adjacent),
        "edge_format_cells": len(edges) * len(formats),
    }
    v4 = lockfile.get("experimental_v4") or {}
    main = v4.get("release_id") or (
        f"main-{v4['client_source_commit'][:12]}" if v4.get("client_source_commit") else None
    )
    if main:
        # Distinct experimental bindings: every pair with main on at least one side.
        main_clients, main_servers = clients + [main], servers + [main]
        pairs = [(c, s) for c in main_clients for s in main_servers
                 if main in (c, s)]
        census["experimental_main"] = {
            "release": main,
            "pairs_with_main": len(pairs),
            "pairs": [f"{c} x {s}" for c, s in pairs],
            "note": "experimental bindings (stable/main and main/main); reported "
                    "separately and never added to the stable census",
        }
    return census


def edges_from(edges: Iterable[Transition], node: Node) -> list[Transition]:
    return [e for e in edges if e.source == node]


def bounded_walks(
    start: Node, edges: Iterable[Transition], max_transitions: int, *, min_transitions: int = 1
) -> list[tuple[Transition, ...]]:
    """Ordered connected transition paths from ``start``.

    No visited set: loops and repeated components are intentional. An
    upgrade-then-rollback round trip returns to its origin node and must survive.
    """
    edge_list = list(edges)
    walks: list[tuple[Transition, ...]] = []

    def walk(node: Node, path: tuple[Transition, ...]) -> None:
        if len(path) >= min_transitions:
            walks.append(path)
        if len(path) >= max_transitions:
            return
        for edge in edges_from(edge_list, node):
            walk(edge.target, path + (edge,))

    walk(start, ())
    return walks


def placement_vectors(
    n_operations: int, k_transitions: int, *, allow_same_boundary: bool = False
) -> list[tuple[int, ...]]:
    """Internal boundaries for a workload of n operations.

    Boundary i sits immediately after operation i and before operation i+1, so the
    valid boundaries are 1..n-1. Transitions before the first or after the last
    operation are not internal placements and are not generated here.
    """
    boundaries = range(1, n_operations)
    if k_transitions == 0:
        return [()]
    if allow_same_boundary:
        return list(combinations_with_replacement(boundaries, k_transitions))
    return list(combinations(boundaries, k_transitions))


@dataclass(frozen=True)
class ScheduleStep:
    kind: str  # "operation" | "transition"
    operation = None
    transition: Transition | None = None
    index: int = 0


def compile_schedule(workload_actions, path: tuple[Transition, ...], placements: tuple[int, ...]):
    """Interleave operations and transitions, preserving order within each.

    Returns a flat ordered list of ``("operation", action)`` and
    ``("transition", edge)`` tuples.
    """
    if len(path) != len(placements):
        raise ValueError(
            f"path has {len(path)} transitions but {len(placements)} placements"
        )
    schedule: list[tuple[str, object]] = []
    # Boundary 0 (Step 7, D21): after the root is built by the starting binaries and
    # before the first operation. `placement_vectors` never yields it; the dynamic
    # suite uses it only for a non-empty root.
    for transition, boundary in zip(path, placements):
        if boundary == 0:
            schedule.append(("transition", transition))
    for position, action in enumerate(workload_actions, start=1):
        schedule.append(("operation", action))
        for transition, boundary in zip(path, placements):
            if boundary == position:
                schedule.append(("transition", transition))
    return tuple(schedule)


def restart_control(node: Node, component: str) -> Transition:
    """A same-pin restart. Explicitly NOT a binary upgrade or rollback.

    `scope.json` lists TPL.SERVER-RESTART and TPL.CLIENT-RESTART as required
    controls, and the contract is clear they must not be counted as transitions.
    """
    return Transition(
        direction=f"{component}_restart_control",
        source=node,
        target=node,
        adjacent=True,
    )


def direction_counts(edges: Iterable[Transition]) -> dict[str, int]:
    counts = {direction: 0 for direction in ALL_DIRECTIONS}
    for edge in edges:
        if edge.direction in counts:
            counts[edge.direction] += 1
    return counts
