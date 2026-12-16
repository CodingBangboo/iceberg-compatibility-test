"""Phase 4 Step 2: the release-format census is recomputed from the lockfile.

Guard: 16 pairs / 64 configuration-format cells / 96 directed edges / 384 edge-format
cells, cross-checked against the contract's independently declared counts. Pinned
main never enters the stable census.
"""

from __future__ import annotations

import json

from iceberg_compat.planner.releases import ALL_DIRECTIONS, census_from_lock
from iceberg_compat.reports import status


def test_census_from_the_lock_matches_the_contract(repo_root, spec_dir):
    lock = json.loads((repo_root / "resolved-lock.json").read_text())
    declared = json.loads(
        (spec_dir / "phase2" / "workload_transition_contract.json").read_text()
    )["raw_stable_counts"]
    census = census_from_lock(lock)
    assert census["release_pairs"] == 16
    assert census["configuration_format_cells"] == declared["configuration_format"] == 64
    assert census["configuration_format_cells"] == lock["counts"]["configuration_obligations"]
    assert census["directed_edges"] == declared["directed_binary_edges"] == 96
    assert census["edges_per_direction"] == {
        d: declared["edges_per_direction"] for d in ALL_DIRECTIONS
    }
    assert census["edge_format_cells"] == declared["binary_edge_format"] == 384
    assert census["adjacent_edges"] + census["skip_edges"] == 96


def test_pinned_main_stays_out_of_the_stable_census(repo_root):
    lock = json.loads((repo_root / "resolved-lock.json").read_text())
    census = census_from_lock(lock)
    main = census["experimental_main"]["release"]
    assert main.startswith("main-")
    assert main not in census["clients"] and main not in census["servers"]
    # (4+1) x (4+1) pairs minus the 16 stable ones
    assert census["experimental_main"]["pairs_with_main"] == 9


def test_census_does_not_assume_equal_axes():
    """The old status formula, n_c * C(n_s, 2) per direction, is wrong when the axes
    differ. 3 clients x 4 servers: server directions 3*6=18, client 4*3=12."""
    lock = {
        "axes": {
            "iceberg_client_release": [
                {"iceberg_version": v, "status": "RESOLVED"} for v in ("1.0", "1.1", "1.2")
            ],
            "iceberg_catalog_server_release": [
                {"iceberg_version": v, "status": "RESOLVED"}
                for v in ("1.0", "1.1", "1.2", "1.3")
            ],
        },
        "table_format_versions": [1, 2],
    }
    census = census_from_lock(lock)
    assert census["edges_per_direction"] == {
        "server_upgrade": 18, "server_rollback": 18,
        "client_upgrade": 12, "client_rollback": 12,
    }
    assert census["directed_edges"] == 60 and census["edge_format_cells"] == 120


def test_status_page_uses_the_recomputed_census(repo_root):
    obligations = status.collect(repo_root)["obligations"]
    assert obligations["configuration_cells_recomputed"] == obligations["configuration_cells"] == 64
    assert obligations["edge_format_cells"] == 384
