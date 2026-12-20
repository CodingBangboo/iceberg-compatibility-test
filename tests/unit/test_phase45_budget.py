"""Phase 4.5: budget-constrained joint selection (approved budget 1,000)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest

from iceberg_compat.planner import benchmark as B
from iceberg_compat.planner import budget_selection as BS

PAIRS = [("1.10.1", "1.10.1"), ("1.10.1", "1.12.0"), ("1.12.0", "1.10.1"),
         ("1.12.0", "1.12.0")]


def _atomic(i, op, c, s, fmt, status="ADMITTED"):
    cid = f"AT.{i:05d}"
    return {"candidate_id": cid, "case_id": f"CASE.{cid}", "client": c, "server": s,
            "lane": "adopted", "family": op.split(".")[0], "status": status,
            "initial_format": fmt, "inventory_fixture": "base", "fixture": {"setup": []},
            "operation_id": op}


def _dyn(i, c, s, direction, cells, status="BLOCKED_PENDING_ATOMIC_EVIDENCE"):
    comp = direction.split("_")[0]
    return {"candidate_id": f"DY.{i:05d}", "case_id": f"CASE.DY.{i:05d}", "client": c,
            "server": s, "lane": "adopted", "kind": "transition", "session_mode": "fresh",
            "status": status, "initial_format": 2, "path": [f"{direction}[{c}^{s}]"],
            "placements": [1], "workload_identity": "WL.1", "source": "curated",
            "pending_evidence": [list(x) for x in cells],
            "features": {"directions": [direction], "components": [comp],
                         "ordering": "single", "placement_classes": ["interior"],
                         "rollback_after_format_change": False}}


@pytest.fixture
def frozen(tmp_path: Path) -> B.FrozenSuite:
    ops = ["WRITE.insert", "SCHEMA.add_column", "READ.scan"]
    atomic, n = [], 0
    for c, s in PAIRS:
        for fmt in (1, 2):
            for op in ops:
                atomic.append(_atomic(n, op, c, s, fmt))
                n += 1
    (tmp_path / "atomic-manifest.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in atomic))
    stateful = [{"candidate_id": "ST.1", "case_id": "CASE.ST.1", "client": "1.10.1",
                 "server": "1.12.0", "lane": "adopted", "mode": "stateful",
                 "status": "BLOCKED_PENDING_ATOMIC_EVIDENCE", "source": "curated",
                 "initial_format": 2, "root_fixture": "base", "fixture_steps": 0,
                 "patterns": ["schema_evolution"],
                 "actions": [{"operation_id": "SCHEMA.add_column", "args": {}}] * 2,
                 "pending_atomic_evidence": [{"operation_id": "SCHEMA.add_column",
                                              "client": "1.10.1", "server": "1.12.0",
                                              "table_format": 2}]}]
    (tmp_path / "stateful-manifest.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in stateful))
    d = tmp_path / "dynamic"
    (d / "shards").mkdir(parents=True)
    dyn = [
        _dyn(1, "1.10.1", "1.10.1", "server_upgrade", [("WRITE.insert", "1.10.1", "1.10.1", 2)]),
        _dyn(2, "1.12.0", "1.12.0", "client_rollback", [("WRITE.insert", "1.12.0", "1.12.0", 2)]),
        # needs a cell with no ready atomic case: never a candidate
        _dyn(3, "1.10.1", "1.10.1", "client_upgrade", [("MERGE.into", "1.10.1", "1.10.1", 2)]),
        _dyn(4, "1.12.0", "1.10.1", "server_rollback", [], status="ADMITTED"),
    ]
    with gzip.open(d / "shards" / "00.jsonl.gz", "wt") as fh:
        fh.write("".join(json.dumps(r) + "\n" for r in dyn))
    (d / "workloads.jsonl").write_text(json.dumps({
        "workload_identity": "WL.1", "root_fixture": "base", "fixture_steps": 0,
        "actions": [{"operation_id": "WRITE.insert"}, {"operation_id": "SCHEMA.add_column"}],
        "patterns": []}) + "\n")
    (d / "index.json").write_text(json.dumps({"sha256": "y" * 64, "lines": len(dyn),
                                              "shards": [{"file": "00.jsonl.gz"}]}))
    return B.FrozenSuite(tmp_path)


def test_ample_budget_covers_every_mandatory_goal_deterministically(frozen):
    U = BS.build(frozen)
    a = BS.select(U, 200)
    assert a == BS.select(BS.build(frozen), 200)
    assert a["coverage"]["T1"]["covered"] == a["coverage"]["T1"]["coverable"]
    assert a["uncovered"]["T1"] == []
    assert a["used"] <= a["cap"] == 200 - a["reserve"]


def test_prerequisites_are_selected_with_and_counted_for_their_test(frozen):
    sel = BS.select(BS.build(frozen), 200)
    atomic_cells = {tuple(c["cell"]) for c in sel["chosen"] if c["suite"] == "atomic"}
    for pick in (c for c in sel["chosen"] if c["role"] == "pick"):
        assert {tuple(x) for x in pick["prerequisites"]} <= atomic_cells
    assert sel["used"] == len(sel["chosen"])  # every executed test counts, probes too
    ids = {c["candidate_id"] for c in sel["chosen"]}
    assert "DY.00003" not in ids  # unready prerequisite: never a candidate


def test_a_tight_budget_reports_uncovered_mandatory_goals(frozen):
    sel = BS.select(BS.build(frozen), 4)
    assert sel["used"] <= sel["cap"]
    assert sel["uncovered"]["T1"], "a budget too small must name what it cannot cover"
    assert sel["coverage"]["T1"]["covered"] < sel["coverage"]["T1"]["coverable"]


def test_stage1_cases_are_bench_compatible(frozen):
    sel = BS.select(BS.build(frozen), 200)
    cases = BS.bench_cases(frozen, sel["chosen"])
    assert {c["suite"] for c in cases} == {"atomic"}
    need = {"suite", "case_id", "candidate_id", "stratum", "client", "server",
            "initial_format", "lane", "kind", "session_mode", "transitions", "length"}
    assert all(need <= set(c) for c in cases)
    assert len(cases) == sum(1 for c in sel["chosen"] if c["suite"] == "atomic")


def test_taxonomy_positions_follow_the_breakdown(frozen):
    r = _dyn(9, "1.10.1", "1.12.0", "server_upgrade", [])
    w = {"actions": [{"operation_id": "SCHEMA.add"}, {"operation_id": "SCHEMA.rename"}]}
    assert BS.positions(r, w) == {("server_upgrade", "mid_schema")}
    r["features"]["placement_classes"] = ["after_root"]
    assert BS.positions(r, w) == {("server_upgrade", "after_start")}
    assert BS.relation("1.10.1", "1.12.0") == "old_client_new_server"
    assert BS.relation("1.12.0", "main-3c9c63e64aea") == "with_main"


def test_stage2_selects_admitted_tests_only_within_what_stage1_left(frozen):
    s1 = BS.select(BS.build(frozen), 200)
    cells = {tuple(c["cell"]) for c in s1["chosen"] if c["suite"] == "atomic"}
    s2 = BS.stage2(frozen, cells, stage1_executed=len(cells), budget=40)
    assert s2["cap"] == 40 - len(cells) - 4
    picks = [c for c in s2["chosen"] if c["role"] == "pick"]
    assert picks and all(not c["prerequisites"] for c in picks)  # admitted: none pending
    assert {c["candidate_id"] for c in picks} <= {"DY.00004"}
    assert not [c for c in s2["chosen"] if c["suite"] == "atomic"]  # no new probes
    cases = BS.bench_cases_multi(frozen, picks)
    assert [c["candidate_id"] for c in cases] == ["DY.00004"]
    with pytest.raises(ValueError):  # a pending test is never run in stage 2 (D11)
        BS.bench_cases_multi(frozen, [{"suite": "dynamic", "candidate_id": "DY.00001"}])


def test_raising_the_budget_never_repeats_executed_work(frozen):
    U = BS.build(frozen)
    first = BS.select(U, 30)
    cells = {tuple(c["cell"]) for c in first["chosen"] if c["suite"] == "atomic"}
    done = {c["candidate_id"] for c in first["chosen"]}
    more = BS.continue_plan(frozen, 200, executed=first["used"], measured_cells=cells,
                            executed_candidates=done)
    assert more["cap"] == 200 - more["reserve"] - first["used"]
    again = {c["candidate_id"] for c in more["chosen"]}
    assert not (again & done), "an executed test or probe is never selected twice"
    assert not ({tuple(c["cell"]) for c in more["chosen"] if c["suite"] == "atomic"} & cells)


def test_stage2_never_repicks_an_executed_candidate():
    """Phase 4.5: raising the budget (1,000 -> 3,000) must not repeat Stateful/Dynamic
    tests an earlier tier executed; their goals count as covered."""
    from iceberg_compat.planner import budget_selection as BS

    U = BS.Universe()
    g1, g2 = U.g(2, "a"), U.g(2, "b")
    U.items = [({g1, g2}, frozenset(), (1.0, "ST.done", "CASE.ST.done.x", "stateful", 2)),
               ({g1, g2}, frozenset(), (1.0, "ST.other", "CASE.ST.other.x", "stateful", 2))]
    picked = BS.stage2(None, set(), 0, 1000, {"ST.done"}, universe=U)
    ids = [c.get("candidate_id") for c in picked["chosen"]]
    assert "ST.done" not in ids
    # its goals already count: the other candidate adds nothing new, so nothing is picked
    assert ids == []


def test_continuation_never_plans_a_test_whose_measured_prerequisite_did_not_admit_it(frozen):
    """RL-0148: the suites are regenerated after capability is recorded, so a cell already
    measured that still leaves a test pending did not admit it (BLOCKED_FIXTURE, BCU, an
    unrecordable pass) and never will in this tier. The 7,500 plan counted such cells as
    satisfied: 228 of its 793 projected Stateful/Dynamic picks could never run (D11)."""
    dead = ("WRITE.insert", "1.10.1", "1.10.1", 2)  # DY.00001's only prerequisite
    plan = BS.continue_plan(frozen, 200, executed=1, measured_cells={dead},
                            executed_candidates={"CASE.AT.x"})
    ids = {c["candidate_id"] for c in plan["chosen"]}
    assert "DY.00001" not in ids
    # an unmeasured prerequisite still makes its test plannable (stage 1 measures it)
    assert "DY.00002" in ids
