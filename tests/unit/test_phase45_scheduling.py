"""Phase 4.5 P02: scheduling reorders whole cases only, deterministically."""

from __future__ import annotations

import itertools
import json
import random
from pathlib import Path

from iceberg_compat.runner import bench
from iceberg_compat.runner import scheduling as S

REPO = Path(__file__).resolve().parents[2]


def _case(i, suite, server, client="1.12.0", path=(), session="fresh"):
    return {"case_id": f"CASE.{suite[0]}{i:03d}", "suite": suite, "server": server,
            "client": client, "path": list(path), "session_mode": session,
            "fixture_complexity": "simple", "root": "base"}


def _cases():
    servers = ["1.10.1", "1.10.2", "1.11.0", "1.12.0"]
    out = []
    for i, (s, c) in enumerate(itertools.product(servers, ["1.10.1", "1.12.0"])):
        out.append(_case(i, "atomic", s, c))
        out.append(_case(i, "stateful", s, c))
    out.append(_case(1, "dynamic", "1.10.1", path=["server_upgrade[1.10.1^1.12.0]"]))
    out.append(_case(2, "dynamic", "1.12.0", path=["server_rollback[1.12.0^1.10.1]",
                                                   "client_upgrade[1.10.1^1.12.0]"]))
    out.append(_case(3, "dynamic", "1.11.0", path=["client_upgrade[1.11.0^1.12.0]"],
                     session="retained"))
    return out


def test_end_server_follows_the_last_server_transition():
    assert S.end_server(_case(1, "dynamic", "1.10.1",
                              path=["server_upgrade[1.10.1^1.12.0]"])) == "1.12.0"
    assert S.end_server(_case(1, "dynamic", "1.12.0",
                              path=["server_rollback[1.12.0^1.10.1]",
                                    "client_upgrade[1.10.1^1.12.0]"])) == "1.10.1"
    assert S.end_server(_case(1, "dynamic", "1.11.0",
                              path=["client_upgrade[1.11.0^1.12.0]"])) == "1.11.0"


def test_schedule_is_a_deterministic_permutation_of_whole_cases():
    cases = _cases()
    a = S.schedule(cases)
    shuffled = cases[:]
    random.Random(7).shuffle(shuffled)
    b = S.schedule(shuffled)
    assert [c["case_id"] for c in a] == [c["case_id"] for c in b]
    assert sorted(map(id, a)) == sorted(map(id, cases))  # the same objects, unchanged
    assert all(c == d for c, d in zip(sorted(a, key=lambda c: c["case_id"]),
                                      sorted(cases, key=lambda c: c["case_id"])))


def test_schedule_reduces_server_changes_and_follows_dynamic_end_servers():
    cases = _cases()
    scheduled = S.schedule(cases)
    assert S.server_changes(scheduled) < S.server_changes(bench.canonical_order(cases))
    # after the 1.10.1 -> 1.12.0 upgrade case the walk continues on 1.12.0
    i = next(k for k, c in enumerate(scheduled) if c["case_id"] == "CASE.d001")
    if i + 1 < len(scheduled):
        assert S.requirements(scheduled[i + 1]).start_server in ("1.12.0",)


def test_scheduling_key_is_not_case_identity():
    c = _case(1, "atomic", "1.10.1")
    r = S.requirements(c)
    assert "case_id" not in r.as_dict()
    assert r.key()[0] == "1.10.1"


def test_committed_selection_schedules_to_the_same_case_set():
    path = REPO / "reports" / "phase45" / "benchmark_selection.json"
    sel = json.loads(path.read_text())
    order = S.schedule(sel["cases"])
    assert sorted(c["case_id"] for c in order) == sorted(c["case_id"] for c in sel["cases"])
    assert S.server_changes(order) < S.server_changes(bench.canonical_order(sel["cases"]))
