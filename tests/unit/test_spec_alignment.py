"""The harness must agree with the research specification, not drift from it.

Anything hard-coded in the harness that the spec also states is checked against the
spec here, so a silent narrowing of scope fails the test suite.
"""

from __future__ import annotations

import json

import pytest

from iceberg_compat.model.pins import LEDGER_ONLY_STATUSES
from iceberg_compat.services import attest


@pytest.fixture(scope="module")
def scope(spec_dir):
    return json.loads((spec_dir / "scope.json").read_text())


@pytest.fixture(scope="module")
def verdicts(spec_dir):
    return json.loads((spec_dir / "phase2" / "correctness_verdicts.json").read_text())


@pytest.fixture(scope="module")
def manifest(spec_dir):
    return json.loads((spec_dir / "phase1" / "version_manifest.json").read_text())


def test_status_vocabulary_comes_from_the_spec(verdicts):
    """Our ledger statuses must be exactly the spec's, with nothing invented."""
    spec_statuses = set(verdicts["separate_ledger_statuses"])
    ours = {status.value for status in LEDGER_ONLY_STATUSES}
    assert ours == spec_statuses, f"drift: harness {ours} vs spec {spec_statuses}"


def test_release_floor_is_honoured(manifest, repo_root):
    """No pin below the 1.10.1 floor may appear in the lockfile."""
    floor = tuple(int(p) for p in manifest["release_floor"].split("."))
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    for axis, pins in lockfile["axes"].items():
        for pin in pins:
            version = tuple(int(p) for p in pin["iceberg_version"].split("."))
            assert version >= floor, f"{axis} {pin['iceberg_version']} is below floor {floor}"


def test_all_four_formats_are_registered(manifest, repo_root):
    """V1-V4 all register before capability gating."""
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    assert lockfile["table_format_versions"] == manifest["table_format_versions"] == [1, 2, 3, 4]


def test_configuration_obligations_match_the_declared_grid(repo_root):
    """C x S x formats, registered before gating (64 for the current census)."""
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    counts = lockfile["counts"]
    expected = (
        counts["client_candidates"]
        * counts["server_candidates"]
        * len(lockfile["table_format_versions"])
    )
    assert counts["configuration_obligations"] == expected == 64


def test_blocked_pins_are_registered_not_pruned(manifest, repo_root):
    """Every census candidate appears, blocked or not."""
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    for key, axis in (
        ("client_candidates", "iceberg_client_release"),
        ("catalog_candidates", "iceberg_catalog_server_release"),
    ):
        census = {c["iceberg_release"] for c in manifest[key]}
        present = {pin["iceberg_version"] for pin in lockfile["axes"][axis]}
        assert present == census, f"{axis}: census {census} != lockfile {present}"


def test_v4_is_required_experimental_not_optional(scope):
    policy = scope["format_coverage_policy"]
    assert policy["required_experimental_formats"] == [4]
    assert policy["required_adopted_formats"] == [1, 2, 3]


def test_v4_lane_is_never_a_pass_and_stays_frozen(repo_root):
    """The durable V4 invariants, independent of whether artifacts resolve.

    This test used to additionally assert ``status == "BLOCKED_ARTIFACT"``. That was
    a fact about one day, not an invariant: the pinned-main artifacts were later
    built (V4-R02), so the lane status legitimately became RESOLVED. Keeping the
    assertion would have forced a choice between a red suite and un-building a
    genuine artifact. What must never change is narrower and is asserted here: V4 is
    never a pass, and it is always pinned to an exact commit.
    """
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    v4 = lockfile["experimental_v4"]
    assert v4["is_pass"] is False
    # Frozen to an exact commit: "never execute floating main or latest artifacts".
    assert v4["client_source_commit"] and len(v4["client_source_commit"]) == 40
    assert v4["specification_commit"] and len(v4["specification_commit"]) == 40
    assert v4.get("is_floating_ref") is not True
    assert set(v4["gap_ids"]) >= {"G17"}


def test_resolving_v4_artifacts_did_not_erase_the_remaining_blockers(repo_root):
    """Artifact resolution must not be mistaken for feature coverage.

    Building the pinned-main artifacts cleared the lane-level BLOCKED_ARTIFACT. The
    per-feature blockers it does NOT clear -- features needing a Java fixture helper,
    and the one deliberately unresolved finding -- must still be reported.
    """
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    v4 = lockfile["experimental_v4"]
    remaining = v4["remaining_blockers"]
    assert remaining["needs_a_java_fixture_helper"]["features"]
    assert remaining["unresolved_pending_evidence"]["features"] == [
        "V4-F13 equality-delete prohibition"
    ]
    # Unimplemented upstream is a fact about Iceberg, not a harness blocker, and must
    # not be laundered into BLOCKED_CAPABILITY_UNKNOWN.
    upstream = remaining["unimplemented_upstream"]
    assert upstream["status"] == "NOT_A_HARNESS_BLOCKER"
    assert upstream["features"]


def test_only_two_independent_version_axes(scope, repo_root):
    """Supporting infrastructure must never become a third axis."""
    lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
    assert set(lockfile["axes"]) == set(scope["independent_version_axes"])
    assert "supporting_infrastructure" in lockfile
    assert "axes" not in lockfile["supporting_infrastructure"]


def test_base_fixture_oracle_matches_the_specification(package_dir):
    """SCENARIO_SPECIFICATION.md section 3 fixes the base oracle rows."""
    text = (package_dir / "phase2" / "SCENARIO_SPECIFICATION.md").read_text()
    assert "(1,a,10,x), (2,a,20,null), (3,b,30,z), (4,b,40,w)" in text
    assert attest.expected_base_rows() == [
        {"id": 1, "p": "a", "v": 10, "note": "x"},
        {"id": 2, "p": "a", "v": 20, "note": None},
        {"id": 3, "p": "b", "v": 30, "note": "z"},
        {"id": 4, "p": "b", "v": 40, "note": "w"},
    ]


def test_base_schema_matches_the_fixture_recipe(spec_dir):
    fixtures = json.loads((spec_dir / "phase1" / "fixtures.json").read_text())
    recipe = fixtures["base"]
    assert "id INT NOT NULL, p STRING, v INT, note STRING" in recipe
    assert attest.BASE_SCHEMA in recipe
    assert "two separate commits" in recipe
