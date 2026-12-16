"""Gate 5 path construction, tested without containers.

The execution itself is in artifacts/<run>/gates/gate5-upgrade-extensions.json; these
tests cover the part that can go wrong silently -- whether the generated path set
actually covers everything the gate requires.
"""

from __future__ import annotations

import pytest

from iceberg_compat.planner.releases import (
    CLIENT_ROLLBACK,
    CLIENT_UPGRADE,
    SERVER_ROLLBACK,
    SERVER_UPGRADE,
    Node,
)
from iceberg_compat.runner.extensions import (
    WORKLOAD_ACTIONS,
    build_paths,
    _resolve_edges,
)

CLIENTS = SERVERS = ("1.10.1", "1.10.2", "1.11.0", "1.12.0")
PREFER = {
    SERVER_UPGRADE: "1.12.0",
    SERVER_ROLLBACK: "1.10.1",
    CLIENT_UPGRADE: "1.12.0",
    CLIENT_ROLLBACK: "1.10.1",
}


@pytest.fixture
def paths():
    return build_paths("1.10.1", "1.12.0", "1.10.1", "1.12.0")


class TestCoverage:
    def test_all_four_directions_are_covered(self, paths):
        directions = {d for p in paths for d in p.directions}
        assert directions == {SERVER_UPGRADE, SERVER_ROLLBACK, CLIENT_UPGRADE, CLIENT_ROLLBACK}

    def test_both_mixed_orders_are_present(self, paths):
        by_key = {p.key: p for p in paths}
        assert by_key["mixed_server_first"].directions == (SERVER_UPGRADE, CLIENT_UPGRADE)
        assert by_key["mixed_client_first"].directions == (CLIENT_UPGRADE, SERVER_UPGRADE)

    def test_at_least_two_placement_variants(self, paths):
        single_edge = {p.placements for p in paths if len(p.directions) == 1}
        assert len(single_edge) >= 2, "the gate requires two meaningful placements"
        assert (1,) in single_edge and (2,) in single_edge

    def test_round_trip_with_and_without_intervening_write(self, paths):
        by_key = {p.key: p for p in paths}
        with_write = by_key["server_roundtrip_write"]
        without = by_key["server_roundtrip_nowrite"]
        assert with_write.placements == (1, 2) and not with_write.no_intervening_write
        # The no-write control is the same boundary twice, and is flagged as such.
        assert without.placements == (1, 1) and without.no_intervening_write

    def test_direct_reverse_edges_are_their_own_cases(self, paths):
        """A rollback must be testable directly, not only after an upgrade."""
        by_key = {p.key: p for p in paths}
        assert by_key["client_rollback_b1"].directions == (CLIENT_ROLLBACK,)
        assert by_key["server_rollback_b1"].directions == (SERVER_ROLLBACK,)
        # ...and they start from the newer pin, so the reverse edge really exists.
        assert by_key["client_rollback_b1"].start_client == "1.12.0"
        assert by_key["server_rollback_b1"].start_server == "1.12.0"

    def test_workload_has_enough_boundaries_for_the_placements(self, paths):
        boundaries = len(WORKLOAD_ACTIONS) - 1
        for path in paths:
            assert all(1 <= b <= boundaries for b in path.placements), path.key


class TestEdgeResolution:
    def test_every_path_resolves_to_connected_edges(self, paths):
        for path in paths:
            edges = _resolve_edges(path, CLIENTS, SERVERS, prefer=PREFER)
            assert len(edges) == len(path.directions)
            node = Node(path.start_client, path.start_server)
            for edge in edges:
                assert edge.source == node, f"{path.key} path is not connected"
                node = edge.target

    def test_preference_selects_the_widest_span(self, paths):
        by_key = {p.key: p for p in paths}
        edges = _resolve_edges(by_key["client_upgrade_b1"], CLIENTS, SERVERS, prefer=PREFER)
        assert edges[0].to_pin == "1.12.0"

    def test_round_trip_returns_to_its_origin(self, paths):
        by_key = {p.key: p for p in paths}
        edges = _resolve_edges(by_key["server_roundtrip_write"], CLIENTS, SERVERS, prefer=PREFER)
        start = Node("1.10.1", "1.10.1")
        assert edges[0].source == start
        assert edges[-1].target == start

    def test_mixed_paths_change_both_components(self, paths):
        by_key = {p.key: p for p in paths}
        for key in ("mixed_server_first", "mixed_client_first"):
            edges = _resolve_edges(by_key[key], CLIENTS, SERVERS, prefer=PREFER)
            assert {e.component for e in edges} == {"client", "server"}

    def test_unreachable_direction_raises_rather_than_inventing_an_edge(self):
        from iceberg_compat.runner.extensions import ExtensionPath

        impossible = ExtensionPath(
            "impossible", "client_only", "rollback from the oldest pin",
            "1.10.1", "1.10.1", (CLIENT_ROLLBACK,), (1,),
        )
        with pytest.raises(ValueError, match="no client_rollback edge"):
            _resolve_edges(impossible, CLIENTS, SERVERS, prefer=PREFER)


class TestSeparateReporting:
    def test_lane_labels_separate_the_extension_families(self, paths):
        lanes = {p.lane for p in paths}
        assert lanes == {"client_only", "server_rollback", "mixed_transitions"}
