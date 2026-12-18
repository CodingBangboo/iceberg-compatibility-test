"""Phase 4.5 P11: semantic differential between two runs of the same cases."""

from __future__ import annotations

import json

from iceberg_compat.runner import bench, checkpoint


def _run(tmp, name, payloads):
    run = tmp / name
    store = checkpoint.Store(run / "run.db")
    cases = [{"case_id": cid, "suite": "atomic"} for cid in payloads]
    store.initialise({"fingerprints": {"x": name}}, cases)
    for cid, payload in payloads.items():
        att = store.claim(cid, "w0")
        ev = run / "attempts" / att / f"{cid}.json"
        ev.parent.mkdir(parents=True)
        ev.write_text(json.dumps(payload))
        store.commit_terminal(cid, att, ev)
    store.close()
    return run


def _payload(verdict="PASS_SUPPORTED", rows=({"id": 1},), snapshot=1, path="s3://a/x"):
    return {"verdict": verdict, "client": "1.12.0", "server": "1.12.0", "initial_format": 2,
            "root_preparation": {"prepared": True},
            "steps": [{"kind": "operation", "label": "WRITE.insert", "verdict": verdict,
                       "comparison": {"match": True}, "actual_rows": list(rows),
                       "grading": {"mutation": {"mutated": False},
                                   "commit_state": {"snapshot": snapshot, "path": path}}}]}


def test_identical_semantics_ignore_ids_and_paths(tmp_path):
    a = _run(tmp_path, "a", {"C1": _payload(snapshot=1, path="s3://a/1")})
    b = _run(tmp_path, "b", {"C1": _payload(snapshot=99, path="s3://b/2")})
    out = bench.differential(a, b)
    assert out["identical"] == 1 and not out["divergent"]


def test_verdict_rows_or_missing_cases_diverge(tmp_path):
    a = _run(tmp_path, "a", {"C1": _payload(), "C2": _payload(), "C3": _payload()})
    b = _run(tmp_path, "b", {"C1": _payload(verdict="BLOCKED_FIXTURE"),
                             "C2": _payload(rows=({"id": 2},))})
    out = bench.differential(a, b)
    bad = {r["case_id"] for r in out["divergent"]}
    assert bad == {"C1", "C2", "C3"}
