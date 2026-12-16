"""Gate 6 interaction model.

The execution evidence lives in artifacts/<run>/gates/. These tests cover the
distinction the addendum insists on and that is easy to get wrong: actor alternation
is not a binary replacement.

Evidence-backed tests locate the newest matching artifact rather than hard-coding a
run id, and skip when no run exists -- so a fresh clone is not failed by the absence
of a run, and a new run does not break the suite.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from iceberg_compat.runner import interactions


def _latest(repo_root: Path, name: str) -> dict | None:
    matches = sorted((repo_root / "artifacts").glob(f"*/gates/{name}"))
    return json.loads(matches[-1].read_text()) if matches else None


@pytest.fixture
def gate6(repo_root):
    evidence = _latest(repo_root, "gate6-cross-version-interactions.json")
    if evidence is None:
        pytest.skip("no gate 6 run recorded yet")
    return evidence


class TestActorAlternationIsNotATransition:
    def test_zero_transitions_recorded(self, gate6):
        """Switching which release acts changes no deployed binary."""
        assert gate6["total_transitions"] == 0
        for lane in gate6["lanes"]:
            assert lane["transitions"] == 0
            note = lane["transition_note"].lower()
            assert "not a binary replacement" in note or "no binary is replaced" in note

    def test_no_second_engine_is_introduced(self, gate6):
        assert gate6["second_engine_introduced"] is False

    def test_server_container_is_untouched_in_sequential_lanes(self, gate6):
        for lane in gate6["lanes"]:
            if lane["lane"] == "static_history":
                assert lane["server_container_unchanged"] is True


class TestCoexistenceIsGenuine:
    def test_two_distinct_live_sessions_on_different_releases(self, gate6):
        lanes = [l for l in gate6["lanes"] if l["lane"] == "coexistence"]
        if not lanes:
            pytest.skip("coexistence lane was skipped in this run")
        lane = lanes[0]
        starts = {
            side: [e for e in lane[f"events_{side}"] if e["event"] == "session_started"]
            for side in ("a", "b")
        }
        assert starts["a"] and starts["b"], "both sessions must have started"
        # Distinct Spark applications, not one session wearing two hats.
        assert starts["a"][0]["application_id"] != starts["b"][0]["application_id"]
        assert starts["a"][0]["actor_release"] != starts["b"][0]["actor_release"]

    def test_first_actor_stayed_alive_while_the_second_acted(self, gate6):
        lanes = [l for l in gate6["lanes"] if l["lane"] == "coexistence"]
        if not lanes:
            pytest.skip("coexistence lane was skipped in this run")
        lane = lanes[0]
        assert lane["a_alive_while_b_acts"] is True
        assert lane["a_still_alive_after_b_finished"] is True

    def test_each_actor_saw_the_other_s_work(self, gate6):
        lanes = [l for l in gate6["lanes"] if l["lane"] == "coexistence"]
        if not lanes:
            pytest.skip("coexistence lane was skipped in this run")
        lane = lanes[0]
        for key in ("b_sees_a_rows", "b_after_own_write", "a_sees_b_rows_after_refresh"):
            assert lane[key]["match"] is True, key
            assert lane[key]["expected_count"] > 0, f"{key} must not be a vacuous 0/0"

    def test_actor_provenance_is_recorded(self, gate6):
        lanes = [l for l in gate6["lanes"] if l["lane"] == "coexistence"]
        if not lanes:
            pytest.skip("coexistence lane was skipped in this run")
        assert lanes[0]["actor_provenance_recorded"] is True


class TestBothDirections:
    def test_direction_label_follows_the_real_release_order(self, gate6):
        directions = {
            lane["direction"]: (lane["producer_release"], lane["target_release"])
            for lane in gate6["lanes"]
            if lane.get("direction")
        }
        assert set(directions) == {"old_to_new", "new_to_old"}
        assert directions["old_to_new"][0] < directions["old_to_new"][1]
        assert directions["new_to_old"][0] > directions["new_to_old"][1]

    def test_comparisons_are_not_vacuous(self, gate6):
        for lane in gate6["lanes"]:
            for key in ("target_read_comparison", "target_modify_comparison",
                        "producer_refresh_comparison"):
                comparison = lane.get(key)
                if comparison:
                    assert comparison["expected_count"] > 0, f"{lane['lane']}.{key}"


class TestPlanConstruction:
    def test_actor_plans_carry_release_provenance(self):
        plan = interactions._actor_plan("a", "1.10.1", [])
        assert plan["actor"] == "a" and plan["actor_release"] == "1.10.1"

    def test_barriers_are_named_so_two_actors_can_interleave(self, repo_root):
        """A single shared barrier could not sequence two independent sessions."""
        source = (repo_root / "infra/compose/spark/retained_session.py").read_text()
        assert "barrier_dir" in source and 'phase["barrier"]' in source

    def test_target_rows_are_uniquely_marked(self):
        """Provenance must be visible in the data, not only in the log."""
        notes = {row[3] for row in interactions.TARGET_ROWS}
        assert notes.isdisjoint({row[3] for row in interactions.PRODUCER_ROWS})
        assert any(n and "target" in n for n in notes)

    def test_producer_fixture_includes_a_null(self):
        assert any(row[3] is None for row in interactions.PRODUCER_ROWS)
