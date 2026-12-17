"""Phase 4 Step 7: the Dynamic suite generator (D21), its lanes, controls, identity,
replay, revalidation, export completeness, and the runtime attestation it relies on."""

from __future__ import annotations

import json
from itertools import combinations
from pathlib import Path

import pytest

from iceberg_compat.adapters.base import CapabilityEvidence
from iceberg_compat.planner import dynamic_suite as D
from iceberg_compat.planner import plan as planner
from iceberg_compat.planner import stateful_suite as S
from iceberg_compat.planner.operations import bind
from iceberg_compat.planner.releases import (
    Node,
    Transition,
    compile_schedule,
    directed_edges,
)
from iceberg_compat.services import jars as jars_service

REPO = Path(__file__).resolve().parents[2]
MAIN = "main-3c9c63e64aea"


@pytest.fixture(scope="module")
def st_ctx():
    return S.build_context(REPO, planner.load_inputs(REPO), selected=6,
                           clients=("1.12.0",), servers=("1.12.0",), formats=(2,))


@pytest.fixture(scope="module")
def ctx(st_ctx):
    inputs = st_ctx.inputs
    clients, servers = tuple(inputs.clients), tuple(inputs.servers)
    return D.Context(stateful=st_ctx,
                     edges=directed_edges(clients + (MAIN,), servers + (MAIN,)),
                     main_release=MAIN, stable_clients=clients, stable_servers=servers)


@pytest.fixture(scope="module")
def pool(st_ctx):
    """Stateful tests of the 1.12.0 x 1.12.0 cell at V2 (stable pair only)."""
    return [r for r in S.iter_obligations(st_ctx)
            if r["category"] == "test" and r["client"] == "1.12.0"
            and r["server"] == "1.12.0"]


@pytest.fixture(scope="module")
def generated(ctx, pool):
    return list(D.iter_pair(ctx, pool))


@pytest.fixture(scope="module")
def workloads(pool):
    return {r["workload_identity"]: D.workload_line(r) for r in pool}


# --- placement --------------------------------------------------------------------

def test_meaningful_boundaries():
    base = {"actions": [{}] * 3, "fixture_steps": 0, "root_fixture": "base"}
    empty = dict(base, root_fixture="empty")
    recipe = dict(base, root_fixture="typed", fixture_steps=2, actions=[{}] * 4)
    assert D.boundaries(base) == [0, 1, 2]          # the seeded root is completed work
    assert D.boundaries(empty) == [1, 2]            # nothing exists before the create
    assert D.boundaries(recipe) == [2, 3]           # never inside fixture production
    assert D.boundaries(dict(base, actions=[{}])) == [0]


def test_boundary_zero_places_the_transition_before_the_first_operation():
    a, b = bind("WRITE.insert_values"), bind("READ.scan")
    t = Transition("server_upgrade", Node("1.12.0", "1.11.0"), Node("1.12.0", "1.12.0"))
    sched = compile_schedule((a, b), (t,), (0,))
    assert [k for k, _ in sched] == ["transition", "operation", "operation"]
    same = compile_schedule((a, b), (t, t), (1, 1))
    assert [k for k, _ in same] == ["operation", "transition", "transition", "operation"]


# --- tiers and lanes ----------------------------------------------------------------

def test_tiers_lanes_and_controls_are_counted_exactly(ctx, pool, generated):
    multi = D.multi_pool(pool)
    expected = 0
    start = Node("1.12.0", "1.12.0")
    for r in pool:
        bounds = D.boundaries(r)
        if not bounds:
            continue
        one = ctx.walks(start, 1)
        expected += sum(len(bounds) * (2 if e.component == "server" else 1) for (e,) in one)
        expected += 2 * len(bounds)  # restart controls
        if r["candidate_id"] in multi:
            for path in ctx.walks(start, 2):
                n = len(list(combinations(bounds, 2)))
                cls = D.ordering_class(path)
                if cls.startswith("mixed_") or cls == "loop":
                    n += len(bounds)
                expected += n * (2 if all(t.component == "server" for t in path) else 1)
            for path in ctx.walks(start, 4):
                if path[-1].target == start and all(t.adjacent for t in path):
                    n = len(list(combinations(bounds, 4)))
                    expected += n * (2 if all(t.component == "server" for t in path) else 1)
            expected += sum(len(bounds) for (e,) in one if e.component == "client")
    assert len(generated) == expected
    kinds = {r["kind"] for r in generated}
    assert kinds == {D.KIND_TRANSITION, D.KIND_RESTART, D.KIND_MULTI_ACTOR}
    # Every binary direction is generated; restarts and actors are never binary.
    directions = {d for r in generated for d in r["features"]["directions"]}
    assert directions == {"server_upgrade", "server_rollback", "client_upgrade",
                          "client_rollback"}
    for r in generated:
        if r["kind"] != D.KIND_TRANSITION:
            assert r["features"]["binary_transitions"] == 0
    # Retained sessions only for server-only paths.
    for r in generated:
        if r["session_mode"] == D.SESSION_RETAINED:
            assert set(r["features"]["components"]) == {"server"}


def test_lanes_separate_main_and_v4(ctx, generated):
    for r in generated:
        touches_main = any(MAIN in p for p in r["path"])
        assert (r["lane"] == "experimental_main") == touches_main


def test_identity_is_unique_and_never_dedups_by_final_state(generated):
    ids = [r["candidate_id"] for r in generated]
    assert len(ids) == len(set(ids))
    # Mixed orders reaching the same end node at the same boundaries stay distinct.
    by_end: dict = {}
    for r in generated:
        if r["features"]["ordering"].startswith("mixed_"):
            key = (r["workload_identity"], tuple(r["features"]["end_node"]),
                   tuple(r["placements"]), r["session_mode"])
            by_end.setdefault(key, set()).add(r["features"]["ordering"])
    assert any(len(v) == 2 for v in by_end.values())


def test_generation_is_deterministic(ctx, pool, generated):
    again = list(D.iter_pair(ctx, pool))
    assert [r["candidate_id"] for r in again] == [r["candidate_id"] for r in generated]
    assert again == generated


def test_ordering_classes():
    n = Node
    up = Transition("server_upgrade", n("c", "1"), n("c", "2"))
    down = Transition("server_rollback", n("c", "2"), n("c", "1"))
    down2 = Transition("server_rollback", n("c", "2"), n("c", "0"))
    up2 = Transition("server_upgrade", n("c", "2"), n("c", "3"))
    cup = Transition("client_upgrade", n("c", "2"), n("d", "2"))
    assert D.ordering_class((up,)) == "single"
    assert D.ordering_class((up, down)) == "loop"
    assert D.ordering_class((up, up2)) == "repeated"
    assert D.ordering_class((up, down2)) == "partial_reverse"
    assert D.ordering_class((up, cup)) == "mixed_server_first"


# --- replay, revalidation ------------------------------------------------------------

def test_path_labels_round_trip_including_main_and_actors(ctx, generated, workloads):
    samples = {}
    for r in generated:
        samples.setdefault((r["kind"], r["tier"], r["lane"], r["session_mode"]), r)
    assert any(r["lane"] == "experimental_main" for r in samples.values())
    for r in samples.values():
        spec = D.specify(ctx, r, workloads)
        assert tuple(t.describe() for t in spec["plan"].path) == tuple(r["path"])


def test_replay_refuses_a_stale_line(ctx, generated, workloads):
    r = next(x for x in generated if x["status"].startswith("ADMITTED"))
    with pytest.raises(D.ReplayMismatch):
        D.specify(ctx, dict(r, status="BLOCKED"), workloads)


def test_revalidation_keeps_identity_and_links_pending_evidence(ctx, st_ctx, generated,
                                                                workloads):
    import dataclasses

    empty = dataclasses.replace(st_ctx, evidence=CapabilityEvidence({}))
    bare = dataclasses.replace(ctx, stateful=empty)
    for r in generated[:200]:
        again = D.revalidate_record(bare, r, workloads)
        assert again["candidate_id"] == r["candidate_id"]
        if r["status"] == "ADMITTED" and any(c == "A" for c in r["step_codes"]):
            assert again["status"] != "ADMITTED"  # measured support was required
    pending = [r for r in generated if r["status"] == "BLOCKED_PENDING_ATOMIC_EVIDENCE"]
    assert pending and all(r["pending_evidence"] for r in pending)


# --- export ---------------------------------------------------------------------------

def test_every_kind_exports_a_complete_test(ctx, generated, workloads):
    from iceberg_compat.planner import atomic_suite

    refs = atomic_suite.export_refs(REPO)
    seen = set()
    for r in generated:
        key = (r["kind"], r["session_mode"])
        if key in seen:
            continue
        seen.add(key)
        e = D.export_record(ctx, r, workloads, refs)
        assert e["export_version"] == "plan-export/1" and e["suite"] == "dynamic"
        assert e["version_bindings"]["client"]["pin"] and e["version_bindings"]["server"]["pin"]
        assert e["test"]["fixture"]["root_sql"] is not None
        ops = [s for s in e["test"]["steps"] if s["kind"] == "operation"]
        assert ops and all("args" in s and "actor" in s and "session" in s for s in ops)
        trans = e["test"]["transitions"]
        assert len(trans) == len(r["path"])
        for t in trans:
            for field in ("attestation", "expected_state_before", "expected_state_after",
                          "artifacts", "placement_after_operation", "actor_after",
                          "instructions"):
                assert field in t, (key, field)
            assert t["artifacts"]["from"] and t["artifacts"]["to"]
        assert e["controls"]["baseline"] and e["features"]
        if r["kind"] == D.KIND_TRANSITION:
            assert e["controls"]["restart"]
    assert {k for k, _ in seen} == set(D.KINDS)


# --- runtime attestation ---------------------------------------------------------------

def test_runtime_matches_by_version_or_commit():
    stable = {"version": "1.12.0"}
    assert jars_service.runtime_matches(stable, "1.12.0", "212aa894")
    assert not jars_service.runtime_matches(stable, "1.11.0", None)
    main = {"commit": "3c9c63e64aea7c51fc8d824cf27e14a312fccba6"}
    # The main build reports a snapshot label as its version (measured: '3c9c63e.dirty').
    assert not jars_service.runtime_matches({"version": MAIN}, "3c9c63e.dirty", None)
    assert jars_service.runtime_matches(main, "3c9c63e.dirty",
                                        "3c9c63e64aea7c51fc8d824cf27e14a312fccba6")
    assert jars_service.runtime_matches(main, None, "3c9c63e.dirty")
    assert not jars_service.runtime_matches(main, None, "212aa894e919")
    assert not jars_service.runtime_matches(main, None, "3c9c")  # too short to attest


def test_expected_runtime_reads_the_manifest():
    jars_dir = REPO / "infra" / "jars"
    if not (jars_dir / MAIN / "MANIFEST.json").exists():
        pytest.skip("jars are not linked in this checkout")
    assert jars_service.expected_runtime(jars_dir, "1.12.0") == {"version": "1.12.0"}
    assert jars_service.expected_runtime(jars_dir, MAIN)["commit"].startswith("3c9c63e64aea")


def test_committed_summary_is_present_and_consistent():
    path = REPO / "reports" / "dynamic_suite.json"
    if not path.exists():
        pytest.skip("summary not written yet")
    summary = json.loads(path.read_text())
    assert summary["lines"] == sum(s["lines"] for s in summary["shards"])
    assert summary["summary"]["generated"] == summary["lines"]
    s = summary["summary"]
    assert s["admitted"] + s["pending_atomic_evidence"] + s["blocked_other"] == s["generated"]


def test_the_live_session_interaction_is_seeded_into_the_retained_lane(ctx):
    seeds = D.lane_seed_records(ctx, "stable", "1.12.0", "1.12.0")
    assert {tuple(r["origin_ids"]) for r in seeds} == {("INT.server_live_session",)}
    assert all(D.boundaries(r) == [0] for r in seeds)
    plans = list(D.iter_pair(ctx, seeds[1:2]))
    retained = [p for p in plans if p["session_mode"] == D.SESSION_RETAINED]
    assert retained and all(set(p["features"]["components"]) == {"server"} for p in retained)
    assert {p["placements"][0] for p in retained} == {0}
    # Concurrency and fault interactions stay with their own lanes (gates 6 and 9).
    assert set(D.LANE_SEED_FAMILIES) == {"server_forward_live"}


def test_a_delete_fixture_below_v2_is_pruned_and_curated_is_inapplicable():
    """RL-0078: measured in run-s7-dynamic, DELETE.equality_read in a V1 history was
    BLOCKED_FIXTURE ('Deletes are supported in V2 and above'). As for atomic cells
    (RL-0052), a fixture that cannot exist at the format makes the step inapplicable."""
    from iceberg_compat.planner.operations import Registry
    from iceberg_compat.planner.workloads import Policy, initial_state, load_curated

    inputs = planner.load_inputs(REPO)
    registry = Registry(inputs.inventory_ids)
    v1, v2 = initial_state(1, seeded=True), initial_state(2, seeded=True)
    for op in ("DELETE.equality_read", "DELETE.position_read", "MERGE.existing_deletes"):
        adapter = registry.get(op)
        args = next(iter(adapter.parameter_domain(v2, Policy())))
        assert (adapter.model_contract(v1, args) or "").startswith("FIXTURE_FORMAT"), op
        assert adapter.model_contract(v2, args) is None, op
    record = next(r for r in inputs.interactions if r["interaction_id"] == "INT.equality_newer")
    compiled, rejected = load_curated([record], registry, Policy(), table_format=1)
    assert not compiled and rejected[0]["blockers"][0]["class"] == "FIXTURE_FORMAT"
    assert S.BLOCKER_CATEGORY["FIXTURE_FORMAT"] == "inapplicable"


# --- D22: pooled applications --------------------------------------------------------

def test_split_sql_respects_quotes_and_comments():
    from iceberg_compat.runner.sql_pool import split_sql

    text = ("INSERT INTO t VALUES (1, 'a;b', \"c;d\");\n-- a comment; not a split\n"
            "SELECT `x;y` FROM t /* also; not */ ;  ;\nSELECT 'it''s'")
    assert split_sql(text) == [
        "INSERT INTO t VALUES (1, 'a;b', \"c;d\")",
        "SELECT `x;y` FROM t",
        "SELECT 'it''s'",
    ]
    assert split_sql("SELECT 1;") == ["SELECT 1"]


def test_run_sql_routes_to_the_pool_except_with_extra_conf(monkeypatch):
    from iceberg_compat.adapters import spark

    calls = []

    class FakePool:
        def run(self, container, statements, jars, timeout):
            calls.append((container, statements, jars))
            return spark.SqlResult(0, '{"a": 1}', "", [{"a": 1}])

    previous = spark.set_pool(FakePool())
    try:
        assert spark.run_sql("c", "SELECT 1", "jars").rows == [{"a": 1}]
        assert calls == [("c", "SELECT 1", "jars")]
        monkeypatch.setattr(spark.subprocess, "run", lambda *a, **k: type(
            "R", (), {"returncode": 0, "stdout": "", "stderr": ""})())
        spark.run_sql("c", "SELECT 1", "jars", extra_conf=["--conf", "x=y"])
        assert len(calls) == 1  # extra conf: its own process, never the pool
    finally:
        spark.set_pool(previous)
