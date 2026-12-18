"""Phase 4.5 P01: benchmark selection and census over frozen manifests."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path

import pytest

from iceberg_compat.planner import benchmark as B

PAIRS = [("1.10.1", "1.10.1"), ("1.10.1", "1.12.0"), ("1.12.0", "1.10.1"),
         ("1.12.0", "1.12.0")]


def _atomic(i, fam, status="ADMITTED", lane="adopted", fmt=2):
    c, s = PAIRS[i % len(PAIRS)]
    cid = f"AT.{fam}{i:04d}"
    return {"candidate_id": cid, "case_id": f"CASE.{cid}" if status.startswith("ADMITTED")
            else None, "client": c, "server": s, "lane": lane, "family": fam,
            "status": status, "initial_format": fmt, "inventory_fixture": "base",
            "fixture": {"setup": []}, "operation_id": f"{fam}.op"}


def _stateful(i, mode="atomic", status="ADMITTED", lane="adopted", source="curated"):
    c, s = PAIRS[i % len(PAIRS)]
    cid = f"ST.{mode}{lane}{i:04d}"
    n = 3 if mode == "stateful" else 1
    return {"candidate_id": cid, "case_id": f"CASE.{cid}", "client": c, "server": s,
            "lane": lane, "mode": mode, "status": status, "source": source,
            "initial_format": 1 + i % 3, "root_fixture": "base", "fixture_steps": 0,
            "actions": [{"operation_id": "WRITE.insert", "args": {}}] * n}


def _dynamic(i, path, kind="transition", session="fresh", lane="adopted",
             status="ADMITTED_WITH_EXPECTED_NEGATIVE"):
    c, s = PAIRS[i % len(PAIRS)]
    cid = f"DY.{i:05d}"
    return {"candidate_id": cid, "case_id": f"CASE.{cid}", "client": c, "server": s,
            "lane": lane, "kind": kind, "session_mode": session, "status": status,
            "initial_format": 2, "path": [f"{p}[a^b]" for p in path],
            "workload_identity": "WL.1", "source": "curated"}


@pytest.fixture
def frozen(tmp_path: Path) -> B.FrozenSuite:
    atomic = []
    for k, fam in enumerate(B.ATOMIC_FAMILIES):
        atomic += [_atomic(k * 10 + j, fam) for j in range(4)]
    atomic += [_atomic(900 + j, "WRITE", "ADMITTED_EXPECTED_NEGATIVE") for j in range(6)]
    atomic += [_atomic(950 + j, "READ", "BLOCKED_FIXTURE") for j in range(5)]
    atomic += [_atomic(970 + j, "READ", lane="experimental_main") for j in range(8)]
    (tmp_path / "atomic-manifest.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in atomic))
    stateful = ([_stateful(i) for i in range(12)]
                + [_stateful(100 + i, mode="stateful") for i in range(2)])
    (tmp_path / "stateful-manifest.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in stateful))
    d = tmp_path / "dynamic"
    (d / "shards").mkdir(parents=True)
    dyn = [_dynamic(i, [p]) for i, p in enumerate(
        ["client_upgrade", "client_rollback", "server_upgrade", "server_rollback"] * 3)]
    dyn += [_dynamic(50, ["client_upgrade", "server_upgrade"])]
    dyn += [_dynamic(60, ["server_upgrade"], status="BLOCKED_PENDING_ATOMIC_EVIDENCE")]
    with gzip.open(d / "shards" / "00.jsonl.gz", "wt") as fh:
        fh.write("".join(json.dumps(r) + "\n" for r in dyn))
    (d / "workloads.jsonl").write_text(json.dumps({
        "workload_identity": "WL.1", "actions": [{"operation_id": "WRITE.insert"}],
        "root_fixture": "base", "fixture_steps": 0}) + "\n")
    (d / "index.json").write_text(json.dumps({
        "sha256": "x" * 64, "lines": len(dyn), "shards": [{"file": "00.jsonl.gz"}]}))
    return B.FrozenSuite(tmp_path)


def test_selection_is_deterministic_admitted_only_and_unique(frozen):
    a = B.select(frozen, seed="s1")
    assert a == B.select(frozen, seed="s1")
    ids = [c["case_id"] for c in a["cases"]]
    assert len(ids) == len(set(ids))
    assert all(c["status"].startswith("ADMITTED") for c in a["cases"])
    assert not any(c["case_id"].startswith("CASE.DY.00060") for c in a["cases"])
    # every adopted family stratum is filled
    got = {s["stratum"]: s for s in a["strata"]}
    for fam in B.ATOMIC_FAMILIES:
        assert got[f"atomic:adopted:{fam}"]["state"] == "OK"
    # a different seed may pick different cases, never different strata states
    b = B.select(frozen, seed="s2")
    assert [s["state"] for s in a["strata"]] == [s["state"] for s in b["strata"]]


def test_missing_and_short_strata_are_reported_not_fabricated(frozen):
    sel = B.select(frozen)
    states = {s["stratum"]: s["state"] for s in sel["strata"]}
    assert states["stateful:search_generated"] == "MISSING"
    assert states["dynamic:multi_transition_gt2"] == "MISSING"
    assert states["dynamic:adopted:multi_actor"] == "MISSING"
    assert states["stateful:adopted:multi_step"] == "SHORT"  # 2 admitted, quota 4
    missing = {s["stratum"] for s in sel["missing_strata"]}
    assert "dynamic:adopted:multi_actor" in missing
    assert not any(c["stratum"] in missing for c in sel["cases"])


def test_spread_balances_pairs(frozen):
    sel = B.select(frozen)
    fams = [c for c in sel["cases"] if c["stratum"].startswith("atomic:adopted:")
            and c["stratum"].split(":")[-1] in B.ATOMIC_FAMILIES]
    per_pair = {}
    for c in fams:
        per_pair[(c["client"], c["server"])] = per_pair.get((c["client"], c["server"]), 0) + 1
    assert len(per_pair) == 4 and max(per_pair.values()) - min(per_pair.values()) <= 1


def test_selected_records_and_fingerprints(frozen):
    sel = B.select(frozen)
    recs = B.selected_records(frozen, sel)
    assert set(recs) == {c["case_id"] for c in sel["cases"]}
    fp = B.fingerprints(frozen)
    assert fp["atomic_manifest_sha256"] == hashlib.sha256(
        frozen.atomic.read_bytes()).hexdigest()
    bad = dict(sel, cases=sel["cases"] + [dict(sel["cases"][0], case_id="CASE.nope")])
    with pytest.raises(KeyError):
        B.selected_records(frozen, bad)
    # changing a frozen input changes its fingerprint
    with open(frozen.stateful, "a") as fh:
        fh.write(json.dumps(_stateful(999)) + "\n")
    assert B.fingerprints(frozen) != fp


def test_census_counts_admitted_only(frozen):
    c = B.census(frozen)
    assert c["suites"]["atomic"]["obligations"] == 21 * 4 + 6 + 5 + 8
    assert c["suites"]["atomic"]["admitted"] == 21 * 4 + 6 + 8
    assert c["suites"]["dynamic"]["admitted"] == 13
    assert c["suites"]["dynamic"]["admitted_by"]["transitions"] == {"1": 12, "2": 1}
    assert c["admitted_total"] == sum(s["admitted"] for s in c["suites"].values())
