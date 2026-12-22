"""Phase 4.5 P07: durable checkpoint, idempotent terminal commits, safe resume."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from iceberg_compat.runner import bench, checkpoint as C

REPO = Path(__file__).resolve().parents[2]

CASES = [{"case_id": f"CASE.AT.{i}", "suite": "atomic"} for i in range(4)]
FP = {"fingerprints": {"a": "1", "b": "2"}}


def _evidence(path: Path, verdict="PASS_SUPPORTED") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"verdict": verdict}))
    return path


def test_claim_commit_is_atomic_and_idempotent(tmp_path):
    s = C.Store(tmp_path / "run.db")
    assert s.initialise(FP, CASES) == "new"
    a = s.claim("CASE.AT.0", "w0")
    assert a and s.claim("CASE.AT.0", "w1") is None  # never two holders
    ev = _evidence(tmp_path / "e0.json")
    assert s.commit_terminal("CASE.AT.0", a, ev) is True
    assert s.commit_terminal("CASE.AT.0", a, ev) is False  # idempotent
    with pytest.raises(C.CommitRefused):
        s.commit_terminal("CASE.AT.0", "ATT.other", ev)
    b = s.claim("CASE.AT.1", "w0")
    with pytest.raises(C.CommitRefused):  # incomplete evidence never commits
        s.commit_terminal("CASE.AT.1", b, tmp_path / "missing.json")
    assert s.counts() == {"PENDING": 2, "RUNNING": 1, "TERMINAL": 1, "RECOVERY_REQUIRED": 0}


def test_resume_refuses_changed_inputs_or_case_list(tmp_path):
    s = C.Store(tmp_path / "run.db")
    s.initialise(FP, CASES)
    with pytest.raises(C.ResumeRefused):
        s.initialise({"fingerprints": {"a": "1", "b": "CHANGED"}}, CASES)
    with pytest.raises(C.ResumeRefused):
        s.initialise(FP, list(reversed(CASES)))
    assert s.initialise(FP, CASES) == "resumed"


def test_abandoned_claims_commit_from_evidence_or_need_recovery(tmp_path):
    s = C.Store(tmp_path / "run.db")
    s.initialise(FP, CASES)
    a0 = s.claim("CASE.AT.0", "w0")
    s.set_evidence_path(a0, _evidence(tmp_path / "e0.json"))  # killed after evidence
    a1 = s.claim("CASE.AT.1", "w0")
    s.set_evidence_path(a1, tmp_path / "e1.json")  # killed before writing it
    report = s.recover_abandoned(alive=lambda pid, host: False)
    assert report["committed_from_evidence"] == ["CASE.AT.0"]
    assert report["recovery_required"] == ["CASE.AT.1"]
    # never blindly re-queued: recovery needs proof no client is left
    with pytest.raises(C.CommitRefused):
        s.requeue_after_quarantine("CASE.AT.1", {"no_client_process_left": False})
    s.requeue_after_quarantine("CASE.AT.1", {"no_client_process_left": True})
    assert "CASE.AT.1" in s.pending()
    outcomes = [a["outcome"] for a in s.attempts("CASE.AT.1")]
    assert outcomes == [C.ATTEMPT_QUARANTINED]  # the old attempt is kept, labelled


def test_live_claims_are_never_stolen(tmp_path):
    s = C.Store(tmp_path / "run.db")
    s.initialise(FP, CASES)
    s.claim("CASE.AT.0", "w0")
    report = s.recover_abandoned(alive=lambda pid, host: True)
    assert report["still_running"] == ["CASE.AT.0"]


def test_terminal_evidence_tampering_is_detected(tmp_path):
    s = C.Store(tmp_path / "run.db")
    s.initialise(FP, CASES)
    a = s.claim("CASE.AT.0", "w0")
    ev = _evidence(tmp_path / "e0.json")
    s.commit_terminal("CASE.AT.0", a, ev)
    assert s.verify_terminal() == []
    ev.write_text(json.dumps({"verdict": "FAIL_COMPATIBILITY"}))
    assert s.verify_terminal() == ["CASE.AT.0"]


# --------------------------------------------------------------------------- driver

DRIVER = textwrap.dedent("""
    import json, os, sys
    from pathlib import Path
    from iceberg_compat.runner import bench, timing

    out = Path(sys.argv[1]); recover = sys.argv[2] == "recover"
    sel = json.loads(Path(sys.argv[3]).read_text())

    class FakeRunner(bench.Runner):
        def prepare(self, suites):
            pass
        def run_case(self, suite, record, out_dir):
            with timing.phase("operation"):
                import time; time.sleep(0.05 if "slow" not in record else 5)
            out_dir.mkdir(parents=True, exist_ok=True)
            once = Path(os.environ["STACK_DOWN_FILE"] + ".once")
            if record.get("kills_store") and not once.exists():
                once.write_text("killed")
                Path(os.environ["STACK_DOWN_FILE"]).write_text("down")
            path = out_dir / bench.evidence_name(suite, record)
            payload = {"verdict": "PASS_SUPPORTED", "case_id": record["case_id"]}
            path.write_text(json.dumps(payload))
            return payload

    bench.Runner = FakeRunner
    bench.ResourceSampler.start = lambda self: self
    bench.quarantine_worker_clients = lambda project: {"no_client_process_left": True}
    bench.capture_left_state = lambda project, rest_url: {"table_exists": False}
    _down = os.environ.get("STACK_DOWN_FILE")
    bench.stack_down = lambda project: (
        [project + "-object-store"] if _down and Path(_down).exists() else [])
    records = {c["case_id"]: dict(c, slow=True) if c.get("slow") else c
               for c in sel["cases"]}
    res = bench.run_selection(
        Path("."), sel, records, policy=bench.Policy(), project="p", rest_url="u",
        jars_dir=Path("."), out_dir=out, dynamic_dir=Path("."), label="t",
        recover=recover, echo=lambda *a: None)
    print(json.dumps({**res["store_counts"], "stopped": res["stopped"]} if res["stopped"]
                     else res["store_counts"]))
""")


def _selection(tmp_path: Path, kills_store_at: int | None = None) -> Path:
    cases = []
    for i in range(4):
        cases.append({"kills_store": i == kills_store_at,
                      "case_id": f"CASE.AT.{i}", "candidate_id": f"AT.{i}",
                      "suite": "atomic", "stratum": "s", "client": "1.12.0",
                      "server": "1.12.0", "initial_format": 2, "lane": "adopted",
                      "kind": "atomic", "session_mode": "fresh", "transitions": 0,
                      "length": 1, "slow": i == 2})
    path = tmp_path / "sel.json"
    path.write_text(json.dumps({"cases": cases, "inputs": {"x": 1}, "seed": "t",
                                "selection_version": "t"}))
    return path


def _drive(tmp_path: Path, sel: Path, *, kill: str | None = None, recover=False):
    env = dict(os.environ, PYTHONPATH=str(REPO / "src"),
               STACK_DOWN_FILE=str(tmp_path / "stack-down"))
    env.pop(bench.KILL_ENV, None)
    if kill:
        env[bench.KILL_ENV] = kill
    script = tmp_path / "drive.py"
    script.write_text(DRIVER)
    return subprocess.run(
        [sys.executable, str(script), str(tmp_path / "out"),
         "recover" if recover else "no", str(sel)],
        capture_output=True, text=True, env=env, cwd=REPO, timeout=120)


@pytest.mark.parametrize("point,expect_recovery", [
    ("before-execution", True),   # claimed, nothing run, no evidence
    ("during-write", True),       # killed inside the operation
    ("after-evidence", False),    # evidence written, commit not made -> committed
    ("after-commit", False),      # committed -> skipped on resume
])
def test_kill_and_resume_loses_and_double_counts_nothing(tmp_path, point, expect_recovery):
    sel = _selection(tmp_path)
    killed = _drive(tmp_path, sel, kill=f"{point}@3")  # case 3 is the slow one
    assert killed.returncode == 137, killed.stderr[-2000:]
    resumed = _drive(tmp_path, sel)
    assert resumed.returncode == 0, resumed.stderr[-2000:]
    counts = json.loads(resumed.stdout.strip().splitlines()[-1])
    if expect_recovery:
        # an interrupted attempt is never retried blindly
        assert counts == {"PENDING": 0, "RUNNING": 0, "TERMINAL": 3,
                          "RECOVERY_REQUIRED": 1}
        recovered = _drive(tmp_path, sel, recover=True)
        assert recovered.returncode == 0, recovered.stderr[-2000:]
        counts = json.loads(recovered.stdout.strip().splitlines()[-1])
    assert counts == {"PENDING": 0, "RUNNING": 0, "TERMINAL": 4, "RECOVERY_REQUIRED": 0}
    store = C.Store(tmp_path / "out" / "run.db")
    terminal = store.terminal_records()
    assert sorted(r["case_id"] for r in terminal) == [f"CASE.AT.{i}" for i in range(4)]
    attempts = store.attempts("CASE.AT.2")
    assert len([a for a in attempts if a["outcome"] == C.ATTEMPT_COMMITTED]) == 1
    if expect_recovery:
        assert [a["outcome"] for a in attempts] == [C.ATTEMPT_QUARANTINED,
                                                     C.ATTEMPT_COMMITTED]
        # the fresh attempt wrote to its own directory; nothing of the old was replaced
        assert len({Path(a["evidence"]).parent for a in attempts}) == 2
    metrics = [json.loads(l) for l in (tmp_path / "out" / "metrics.jsonl").read_text()
               .splitlines()]
    committed = [m for m in metrics if m["state"] == C.TERMINAL]
    assert len({m["case_id"] for m in committed}) == len(committed) <= 4


def test_rl0155_a_dead_stack_service_stops_the_worker_and_grades_nothing(tmp_path):
    """RL-0155: p45b's object store was OOM-killed and the worker went on: 107
    BLOCKED_FIXTURE and 7 inconclusive results in 12 minutes. A service lost during
    a case leaves that case RECOVERY_REQUIRED (not committed); no later case is
    claimed; the rest stay PENDING for a run on the restored stack."""
    sel = _selection(tmp_path, kills_store_at=1)
    done = _drive(tmp_path, sel)
    assert done.returncode == 0, done.stderr[-2000:]
    counts = json.loads(done.stdout.strip().splitlines()[-1])
    assert counts["TERMINAL"] == 1 and counts["RECOVERY_REQUIRED"] == 1
    assert counts["PENDING"] == 2 and counts["RUNNING"] == 0
    assert counts["stopped"]["services"] == ["p-object-store"]
    assert counts["stopped"]["after_case"] == "CASE.AT.1"
    # restored stack: the run resumes, and the interrupted case is rerun, never graded
    (tmp_path / "stack-down").unlink()
    resumed = _drive(tmp_path, sel, recover=True)
    assert resumed.returncode == 0, resumed.stderr[-2000:]
    counts = json.loads(resumed.stdout.strip().splitlines()[-1])
    assert counts == {"PENDING": 0, "RUNNING": 0, "TERMINAL": 4, "RECOVERY_REQUIRED": 0}


def test_rl0155_a_stack_down_before_a_claim_claims_nothing(tmp_path):
    sel = _selection(tmp_path)
    (tmp_path / "stack-down").write_text("down")
    done = _drive(tmp_path, sel)
    counts = json.loads(done.stdout.strip().splitlines()[-1])
    assert counts["PENDING"] == 4 and counts["TERMINAL"] == 0
    assert counts["stopped"]["before_case"] == "CASE.AT.0"


def test_rl0155_stack_down_names_services_not_running():
    state = {"p-object-store": "false", "p-rest": "<exit 1>"}
    run = lambda *args, timeout: state.get(args[-1], "true")
    assert bench.stack_down("p", run=run) == ["p-object-store", "p-rest"]
    assert bench.stack_down("p", run=lambda *a, timeout: "true") == []
