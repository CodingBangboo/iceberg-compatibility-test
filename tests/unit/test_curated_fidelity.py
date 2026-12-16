"""RL-0009: a curated interaction compiles only if the compiled history can exercise
its declared intent. Before Phase 4 three did not, yet counted as compiled."""

from __future__ import annotations

import json

import pytest

from iceberg_compat.planner.operations import Registry
from iceberg_compat.planner.workloads import Policy, load_curated


@pytest.fixture(scope="module")
def loaded(repo_root):
    ops = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    interactions = json.loads((repo_root / "spec/phase2/interactions.json").read_text())
    workloads, rejections = load_curated(interactions, Registry(ops), Policy())
    return interactions, workloads, {r["interaction_id"]: r for r in rejections}


def _classes(rejection) -> set[str]:
    return {b["class"] for b in rejection["blockers"]}


def test_nothing_is_dropped(loaded):
    interactions, workloads, rejections = loaded
    compiled = {w.origin_ids[0] for w in workloads}
    assert compiled | set(rejections) == {i["interaction_id"] for i in interactions}
    assert not compiled & set(rejections)
    assert len(interactions) == 44


def test_only_faithful_interactions_compile(loaded):
    _, workloads, _ = loaded
    assert sorted(w.origin_ids[0] for w in workloads) == [
        "INT.failed_merge", "INT.rollback_after_new_write"]


def test_unmodelled_fixture_blocks_compilation(loaded):
    """INT.delete_append needs a position-deleted table; from base it tests nothing."""
    _, _, rejections = loaded
    assert "FIXTURE_NOT_MODELLED" in _classes(rejections["INT.delete_append"])
    assert "FIXTURE_NOT_MODELLED" in _classes(rejections["INT.import_rename"])


def test_concurrency_is_not_compiled_as_one_actor(loaded):
    """INT.append_nonconflicting is two concurrent appends, not one insert."""
    _, _, rejections = loaded
    assert "LANE_REQUIRED" in _classes(rejections["INT.append_nonconflicting"])


def test_every_blocker_is_listed_not_only_the_first(loaded):
    _, _, rejections = loaded
    nested = rejections["INT.nested_rename"]
    assert {"NO_ADAPTER", "FIXTURE_NOT_MODELLED"} <= _classes(nested)


def test_declared_parameters_must_be_bindable(loaded):
    """INT.partition_rename declares rename p -> p_new; the adapter's own domain
    binds v -> value. Without an explicit map that difference would be silent."""
    _, _, rejections = loaded
    assert "PARAMETERS_NOT_BINDABLE" in _classes(rejections["INT.partition_rename"])
