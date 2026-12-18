"""Phase 4 Step 9 (final harness reliability audit): regression tests for the defects
the audit confirmed. One test (or a few) per ledger entry; the entry names the defect.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from iceberg_compat.planner.operations import CapabilityEvidence, Registry
from iceberg_compat.planner.releases import Node, Transition
from iceberg_compat.planner.workloads import initial_state
from iceberg_compat.runner import execute, transitions
from iceberg_compat.services import compose
from iceberg_compat.services import state as state_service
from iceberg_compat.services.state import StackContext

REPO = Path(__file__).resolve().parents[2]


# ----------------------------------------------------------------------------------
# RL-0089: one shared infra/compose/.env for every stack of a checkout
# ----------------------------------------------------------------------------------

def _env(path: Path, project: str, image: str = "img:a") -> None:
    path.write_text(f"COMPOSE_PROJECT_NAME={project}\nICEBERG_SERVER_IMAGE={image}\n"
                    "REST_PORT=8181\n")


def test_env_file_refuses_a_file_rendered_for_another_project(tmp_path, monkeypatch):
    shared = tmp_path / ".env"
    _env(shared, "stack-a")
    monkeypatch.setattr(compose, "ENV_FILE", shared)
    assert compose.env_file("stack-a") == shared
    with pytest.raises(compose.ComposeError, match="rendered for project 'stack-a'"):
        compose.env_file("stack-b")


def test_env_file_prefers_the_projects_own_file(tmp_path, monkeypatch):
    shared = tmp_path / ".env"
    _env(shared, "stack-a")
    own = tmp_path / ".env.stack-b"
    _env(own, "stack-b", "img:b")
    monkeypatch.setattr(compose, "ENV_FILE", shared)
    assert compose.env_file("stack-b") == own


def test_a_transition_on_one_stack_never_rewrites_another_stacks_file(tmp_path,
                                                                      monkeypatch):
    shared = tmp_path / ".env"
    _env(shared, "stack-a", "img:a")
    own = tmp_path / ".env.stack-b"
    _env(own, "stack-b", "img:b")
    monkeypatch.setattr(compose, "ENV_FILE", shared)
    transitions._set_env("ICEBERG_SERVER_IMAGE", "img:new", "stack-b")
    assert "ICEBERG_SERVER_IMAGE=img:a" in shared.read_text()
    assert "ICEBERG_SERVER_IMAGE=img:new" in own.read_text()
    assert transitions._read_env("stack-b")["ICEBERG_SERVER_IMAGE"] == "img:new"


# ----------------------------------------------------------------------------------
# RL-0090: a server transition was graded on durability alone
# ----------------------------------------------------------------------------------

def _evidence(**kw) -> transitions.TransitionEvidence:
    base = dict(component="iceberg_catalog_server_release", from_pin="1.10.1",
                to_pin="1.12.0", container_before="aaa", container_after="bbb",
                readiness=True, image_expected="img:1.12.0", image_running="img:1.12.0")
    base.update(kw)
    return transitions.TransitionEvidence(**base)


@pytest.mark.parametrize("kw,ok", [
    ({}, True),
    ({"container_after": "aaa"}, False),             # recreate did nothing
    ({"readiness": False}, False),                   # never became healthy
    ({"image_running": "img:1.10.1"}, False),        # old server still running
    ({"errors": ["up failed: port in use"]}, False),
    ({"image_expected": None, "image_running": None}, False),
])
def test_transition_evidence_succeeds_only_when_the_pinned_image_runs(kw, ok):
    evidence = _evidence(**kw)
    assert evidence.succeeded is ok
    assert evidence.as_dict()["effective_runtime_matches_pin"] is (
        evidence.image_running == evidence.image_expected and bool(evidence.image_expected))


def _server_transition() -> Transition:
    return Transition("server_upgrade", Node("1.12.0", "1.10.1"), Node("1.12.0", "1.12.0"))


def _run_with_transition(monkeypatch, evidence, *, durable=True):
    observation = {"n": 0}

    def capture(ctx, namespace, table):
        observation["n"] += 1
        return {"n": 1 if durable else observation["n"]}

    monkeypatch.setattr(state_service, "capture", capture)
    monkeypatch.setattr(state_service, "compare",
                        lambda a, b, expect_new_snapshots=False: {"passed": a == b})
    monkeypatch.setattr(transitions, "replace_server", lambda *a, **k: evidence)
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    return execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.10.1"),
        candidate_id="c", case_id=None, mode="dynamic",
        schedule=(("transition", _server_transition()),),
        root=initial_state(2, seeded=True), registry=Registry(inventory, []),
        evidence=CapabilityEvidence(), jars_dir=Path("/nonexistent"), repo=REPO,
        initial_format=2)


def test_failed_server_replacement_is_infra_not_a_pass(monkeypatch):
    # Before RL-0090 the old server kept running, nothing about the table changed, and
    # the "upgrade" step was PASS_SUPPORTED.
    result = _run_with_transition(monkeypatch, _evidence(image_running="img:1.10.1"))
    step = result.steps[0]
    assert step.verdict == execute.INCONCLUSIVE_INFRA
    assert "not attested" in step.reason


def test_attested_server_replacement_with_preserved_state_passes(monkeypatch):
    result = _run_with_transition(monkeypatch, _evidence())
    assert result.steps[0].verdict == execute.PASS_SUPPORTED


def test_attested_replacement_that_lost_state_is_still_a_correctness_failure(monkeypatch):
    result = _run_with_transition(monkeypatch, _evidence(), durable=False)
    assert result.steps[0].verdict == execute.FAIL_CORRECTNESS


# ----------------------------------------------------------------------------------
# RL-0091: nothing stopped two runners from sharing one stack
# ----------------------------------------------------------------------------------

def test_a_second_runner_on_the_same_stack_is_refused(tmp_path, monkeypatch):
    import subprocess
    import sys

    from iceberg_compat.services import stacklock

    monkeypatch.setenv("ICEBERG_COMPAT_LOCK_DIR", str(tmp_path))
    with stacklock.hold("stack-a", "first runner"):
        # A different process (as a second runner from another worktree would be).
        probe = subprocess.run(
            [sys.executable, "-c",
             "from iceberg_compat.services import stacklock\n"
             "try:\n"
             "    stacklock.hold('stack-a').__enter__()\n"
             "except stacklock.StackBusy as e:\n"
             "    print('BUSY', e)\n"
             "with stacklock.hold('stack-b'):\n"
             "    print('OTHER-OK')\n"],
            capture_output=True, text=True, env={**__import__('os').environ},
        )
        assert "BUSY" in probe.stdout and "first runner" in probe.stdout
        assert "OTHER-OK" in probe.stdout
    # Released with the holder: a later runner proceeds.
    with stacklock.hold("stack-a"):
        pass


@pytest.mark.parametrize("argv,locked", [
    (["atomic-suite", "run", "--project", "p"], True),
    (["atomic-suite", "generate"], False),
    (["atomic-suite", "export"], False),
    (["stateful-suite", "run", "--project", "p"], True),
    (["stateful-suite", "revalidate"], False),
    (["dynamic-suite", "run"], True),
    (["dynamic-suite", "verify"], False),
    (["doctor", "--client", "1.12.0", "--server", "1.12.0"], True),
    (["render-env", "--client", "1.12.0", "--server", "1.12.0"], False),
])
def test_only_commands_that_act_on_a_stack_take_its_lock(argv, locked):
    from iceberg_compat import cli

    assert cli._uses_stack(cli.build_parser().parse_args(argv)) is locked


# ----------------------------------------------------------------------------------
# RL-0092: an environment failure under a SUPPORTED claim became FAIL_COMPATIBILITY
# ----------------------------------------------------------------------------------

from iceberg_compat.runner import v4_verdicts as _v  # noqa: E402

_NO_MUTATION = {"mutated": False, "source": "test"}


def _classify(messages, infra):
    return _v.classify_step(
        operation="WRITE.insert_values", client="1.12.0", server="1.12.0",
        succeeded=False, messages=messages, registry=_v.Registry(expectations=[], sha256=None),
        mutation=_NO_MUTATION, table_format=2, claimed=_v.CLAIM_SUPPORTED, infra=infra)


@pytest.mark.parametrize("message", [
    "Error response from daemon: container abc is not running",
    "java.lang.OutOfMemoryError: Java heap space",
    "java.lang.ClassNotFoundException: org.apache.iceberg.spark.SparkCatalog",
    "Caused by: java.net.ConnectException: Connection refused",
])
def test_environment_signatures_are_inconclusive_infra_not_compatibility(message):
    signature = _v.infrastructure_failure([message])
    assert signature
    graded = _classify([message], {"signature": signature, "alive": True})
    assert graded["verdict"] == _v.INCONCLUSIVE_INFRA


def test_a_rejection_after_which_the_stack_is_down_is_inconclusive_infra():
    graded = _classify(["org.apache.iceberg.exceptions.RESTException: boom"],
                       {"signature": None, "alive": False})
    assert graded["verdict"] == _v.INCONCLUSIVE_INFRA


def test_killed_client_process_is_an_environment_failure():
    assert "137" in _v.infrastructure_failure([], 137)
    assert _v.infrastructure_failure([], 1) is None


def test_a_genuine_iceberg_rejection_on_a_live_stack_stays_fail_compatibility():
    # S8-F11's message: a real cross-version read failure, stack alive.
    msg = ["java.lang.UnsupportedOperationException: Custom types are not yet supported"]
    assert _v.infrastructure_failure(msg) is None
    graded = _classify(msg, {"signature": None, "alive": True})
    assert graded["verdict"] == _v.FAIL_COMPATIBILITY


def test_no_infra_marker_is_an_iceberg_or_catalog_message():
    # The markers must never match a registered expected rejection's message.
    from iceberg_compat.runner import expected_rejections as er

    registry = er.load(REPO)
    for expectation in registry.expectations:
        text = f"{expectation.exception}: {expectation.message}"
        assert _v.infrastructure_failure([text]) is None, expectation.id


# ----------------------------------------------------------------------------------
# RL-0094: atomic and stateful runs assumed the stack ran the record's server
# ----------------------------------------------------------------------------------

def test_server_attestation_asks_docker_not_the_pin(monkeypatch):
    wanted = transitions.server_image_for("1.12.0", REPO)
    ctx = StackContext(project="p")
    monkeypatch.setattr(compose, "running_image", lambda c: wanted)
    assert transitions.attest_server(ctx, "1.12.0", REPO)["matches_pin"] is True
    monkeypatch.setattr(compose, "running_image",
                        lambda c: transitions.server_image_for("1.10.1", REPO))
    assert transitions.attest_server(ctx, "1.12.0", REPO)["matches_pin"] is False
    monkeypatch.setattr(compose, "running_image", lambda c: None)  # no container
    assert transitions.attest_server(ctx, "1.12.0", REPO)["matches_pin"] is False


@pytest.mark.parametrize("module", ["atomic_run", "stateful_run"])
def test_runners_attest_the_server_before_every_case(module):
    import importlib
    import inspect

    source = inspect.getsource(importlib.import_module(f"iceberg_compat.runner.{module}"))
    body = source[source.index("def run_records"):]
    assert body.index("attest_server(") < body.index("prepare_")


# ----------------------------------------------------------------------------------
# RL-0095: the empty root created the namespace its model says is absent; roots
# whose SQL failed were reported prepared
# ----------------------------------------------------------------------------------

from dataclasses import replace as _replace  # noqa: E402

from iceberg_compat.adapters.spark import SqlResult  # noqa: E402


def _roots():
    empty = initial_state(2, seeded=False)
    namespace = empty.with_table(_replace(empty.table, namespace_exists=True))
    return empty, namespace


def test_empty_root_runs_no_client_sql_and_names_the_harness_action():
    empty, namespace = _roots()
    statements = execute.root_statements(empty, table_format=2)
    assert len(statements) == 1 and statements[0].startswith("-- HARNESS")
    assert "CREATE NAMESPACE" not in " ".join(statements)
    assert any("CREATE NAMESPACE" in s
               for s in execute.root_statements(namespace, table_format=2))


def _fake_db(monkeypatch, *, absent=True, ok=True):
    calls = []

    def psql(ctx, sql):
        calls.append(sql)
        out = ("0" if absent else "2") if sql.startswith("SELECT") else ""
        return __import__("subprocess").CompletedProcess([], 0 if ok else 1, out, "x")
    monkeypatch.setattr(execute, "_psql", psql)
    monkeypatch.setattr(execute, "clear_leftover_table",
                        lambda ctx, ns, t: {"ok": ok, "removed_pointers": []})
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")
    return calls


def test_empty_root_is_prepared_only_when_the_namespace_is_verified_absent(monkeypatch):
    empty, _ = _roots()
    ctx = StackContext(project="p", client_release="1.12.0")
    monkeypatch.setattr(execute.spark, "run_sql",
                        lambda *a, **k: pytest.fail("the client must not run"))
    calls = _fake_db(monkeypatch, absent=True)
    out = execute.prepare_root(ctx, empty, Path("/x"), table_format=2)
    assert out["prepared"] is True and out["namespace_absent_verified"] is True
    assert any("iceberg_namespace_properties" in c for c in calls)
    _fake_db(monkeypatch, absent=False)
    assert execute.prepare_root(ctx, empty, Path("/x"), table_format=2)["prepared"] is False


def test_namespace_root_with_failed_sql_is_not_prepared(monkeypatch):
    _, namespace = _roots()
    ctx = StackContext(project="p", client_release="1.12.0")
    _fake_db(monkeypatch)
    monkeypatch.setattr(execute.spark, "run_sql",
                        lambda *a, **k: SqlResult(1, "", "java.lang.RuntimeException: x", []))
    assert execute.prepare_root(ctx, namespace, Path("/x"), table_format=2)["prepared"] is False


def test_a_failed_leftover_cleanup_means_the_base_root_is_not_prepared(monkeypatch):
    base = initial_state(2, seeded=True)
    ctx = StackContext(project="p", client_release="1.12.0")
    _fake_db(monkeypatch, ok=False)
    monkeypatch.setattr(execute.spark, "run_sql", lambda *a, **k: SqlResult(0, "", "", []))
    assert execute.prepare_root(ctx, base, Path("/x"), table_format=2)["prepared"] is False


def test_clear_namespace_sql_escapes_like_wildcards():
    sql = execute.clear_namespace_sql("w_g")
    assert "LIKE 'w\\_g.%'" in sql and "= 'w_g'" in sql


# ----------------------------------------------------------------------------------
# RL-0099: the V1 partition model renamed a voided field unconditionally
# ----------------------------------------------------------------------------------

def _partitioned_v1():
    from iceberg_compat.adapters import registry
    adapters = {a.operation_id: a for a in registry.discover()}
    state = initial_state(1, seeded=True)
    state = adapters["PART.add_identity"].expected_effect(
        state, {"source": "p", "transform": "identity"}, "success").state
    return adapters, state


def _spec(state):
    from iceberg_compat.adapters.families.part import current_spec
    return [(n, t) for n, t, _s, _f in current_spec(state.table)]


def test_v1_replace_with_a_new_default_name_keeps_the_voided_name():
    # MEASURED (s9-r1b-atomic-1101, 1.10.1; control on 1.12.0): 'p' is kept.
    adapters, state = _partitioned_v1()
    after = adapters["PART.replace"].expected_effect(
        state, {"name": "p", "source": "p", "transform": "truncate[1]"}, "success").state
    assert _spec(after) == [("p", "void"), ("p_trunc_1", "truncate[1]")]


def test_v1_re_adding_a_dropped_field_renames_the_void_one():
    adapters, state = _partitioned_v1()
    dropped = adapters["PART.drop"].expected_effect(state, {"name": "p"}, "success").state
    assert _spec(dropped) == [("p", "void")]
    readded = adapters["PART.add_identity"].expected_effect(
        dropped, {"source": "p", "transform": "identity"}, "success").state
    assert _spec(readded) == [("p_1000", "void"), ("p", "identity")]


# ----------------------------------------------------------------------------------
# RL-0096: empty-root histories were searched once and relabelled V1-V4
# ----------------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", [1, 3])
def test_empty_root_search_only_creates_tables_at_the_history_format(fmt):
    from dataclasses import replace as dc_replace

    from iceberg_compat.adapters import registry as adapter_registry
    from iceberg_compat.planner import coverage_search, roots
    from iceberg_compat.planner.workloads import Policy

    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    registry = Registry(inventory, list(adapter_registry.discover()))
    root, _prefix = roots.build("empty", fmt, registry)
    policy = dc_replace(Policy(), create_format=fmt)
    kept, _stats, _goals = coverage_search.search(
        root, registry, policy, root_fixture="empty", max_histories=40,
        max_evaluations=4000)
    assert kept
    adapters = {a.operation_id: a for a in registry.ready_adapters()}
    for history in kept:
        state = root
        for action in history.actions:
            after = adapters[action.operation_id].expected_effect(
                state, dict(action.args), "success").state
            if after is not None and not state.table.exists and after.table.exists:
                assert after.table.format_version == fmt, history.actions
            state = after or state


# ----------------------------------------------------------------------------------
# RL-0098: CAT operations built their own tables at the release default format
# ----------------------------------------------------------------------------------

@pytest.mark.parametrize("op", ["CAT.cached_reload", "CAT.endpoint_discovery",
                                "CAT.purge_owner", "CAT.credentials"])
def test_cat_operation_tables_take_the_cell_format(op, monkeypatch):
    from iceberg_compat.adapters import registry as adapter_registry
    from iceberg_compat.adapters.families import cat

    adapter = {a.operation_id: a for a in adapter_registry.discover()}[op]
    state = initial_state(3, seeded=True)
    issued: list[str] = []

    class _Run:
        ok, returncode, stdout, stderr, rows = True, 0, "", "", []

    monkeypatch.setattr(cat.sp, "run_sql", lambda ctx, jars, statements, **k:
                        (issued.extend(statements), _Run())[1])
    monkeypatch.setattr(cat.sp, "catalog_entry", lambda *a, **k: {"exists": True})
    monkeypatch.setattr(cat, "rest_get", lambda *a, **k: {"status": 200, "body": {}})
    try:
        adapter.prepare_surface(StackContext(project="p"), state, {}, "cp")
    except Exception:  # noqa: BLE001 - only the SQL it issued matters here
        pass
    creates = [s for s in issued if s.upper().startswith("CREATE TABLE")]
    assert creates, issued
    assert all("'format-version'='3'" in s for s in creates), creates


def test_gate9_cases_in_a_cell_use_the_cell_format():
    from iceberg_compat.runner import failures

    harness = failures.Harness.__new__(failures.Harness)
    issued = []
    harness.sql = lambda statements, timeout=420: (issued.extend(statements),
                                                    SqlResult(0, "", "", []))[1]
    harness.table_format = 4
    harness.fixture("t")
    assert any("'format-version'='4'" in s for s in issued)


# ----------------------------------------------------------------------------------
# RL-0100: an S3 error body read as an empty listing
# ----------------------------------------------------------------------------------

def test_object_listing_refuses_an_s3_error_body(monkeypatch):
    import subprocess as sp

    from iceberg_compat.oracles import storage

    error = ('<?xml version="1.0"?><Error><Code>SlowDown</Code><Message>Please reduce '
             'your request rate</Message></Error>')
    seen = {}

    def run(cmd, **kw):
        seen["cmd"] = cmd
        return sp.CompletedProcess(cmd, 0, error, "")
    monkeypatch.setattr(storage.subprocess, "run", run)
    with pytest.raises(storage.StorageError):
        storage.list_objects("c", "warehouse", "wg/t/", access_key="a", secret_key="b")
    assert "--fail" in seen["cmd"]


def test_maint_listing_refuses_an_s3_error_body(monkeypatch):
    import subprocess as sp

    from iceberg_compat.adapters.families import _maint_physical as mp
    from iceberg_compat.oracles import storage

    monkeypatch.setattr(mp.subprocess, "run", lambda cmd, **kw: sp.CompletedProcess(
        cmd, 0, b"<Error><Code>AccessDenied</Code></Error>", b""))
    with pytest.raises(storage.StorageError):
        mp.list_with_mtime(StackContext(project="p"), "wg/t/")


# ----------------------------------------------------------------------------------
# RL-0101: per-statement reconciliation (S8-F7) and metadata-only commits
# ----------------------------------------------------------------------------------

from iceberg_compat.runner import reconciliation as _rec  # noqa: E402

_S8F7 = ["CREATE TABLE wg.t (id INT) USING iceberg PARTITIONED BY (p)",
         "INSERT INTO wg.t VALUES (1, 'a', -1, 'x')"]
_S8F7_STDERR = ("26/12/17 ERROR SparkSQLDriver: Failed in [INSERT INTO wg.t VALUES (1, "
                "'a', -1, 'x')]\norg.apache.iceberg.exceptions.CommitStateUnknownException: "
                "Service failed: 500")


def _obs(pointer=None, snaps=(), objects=()):
    return {"catalog_db_pointer": pointer, "rest_pointer": pointer,
            "table_exists": pointer is not None, "snapshot_ids": list(snaps),
            "objects": list(objects), "errors": []}


def test_s8_f7_two_commit_step_reconciles_the_failing_insert_as_aborted():
    # The recorded S8-F7 evidence: no table before; after, metadata 00000 and no snapshot.
    index = _rec.failing_statement_index(_S8F7, _S8F7_STDERR)
    assert index == 1
    out = _rec.reconcile(_obs(), _obs("m0.json", (), ("wg/t/data/x.parquet",)),
                         statements=_S8F7, failing_index=index)
    assert out["outcome"] == _rec.ABORTED
    assert out["statement_level"]["earlier_statements_moved_pointer"] is True


def test_failing_insert_after_an_insert_committed_is_counted_per_statement():
    statements = ["INSERT INTO wg.t VALUES (1)", "INSERT INTO wg.t VALUES (2)"]
    stderr = "Failed in [INSERT INTO wg.t VALUES (2)]"
    idx = _rec.failing_statement_index(statements, stderr)
    assert idx == 1
    one = _rec.reconcile(_obs("m1", (1,)), _obs("m2", (1, 2)), statements=statements,
                         failing_index=idx)
    two = _rec.reconcile(_obs("m1", (1,)), _obs("m3", (1, 2, 3)), statements=statements,
                         failing_index=idx)
    assert one["outcome"] == _rec.ABORTED and two["outcome"] == _rec.COMMITTED


def test_unseparable_earlier_commits_stay_unknown():
    statements = ["DELETE FROM wg.t WHERE id = 1", "INSERT INTO wg.t VALUES (2)"]
    out = _rec.reconcile(_obs("m1", (1,)), _obs("m2", (1, 2)), statements=statements,
                         failing_index=1)
    assert out["outcome"] == _rec.UNKNOWN


def test_reconcile_is_pure_so_it_can_never_retry_or_delete(monkeypatch):
    """Instruction 5: unknown commits are reconciled from evidence, never by retrying
    or deleting. reconcile() decides from captured observations alone."""
    def boom(*a, **k):
        raise AssertionError("reconcile must not run anything")
    monkeypatch.setattr(_rec.subprocess, "run", boom, raising=False)
    out = _rec.reconcile(_obs(), _obs("m0.json"), statements=_S8F7, failing_index=1)
    assert out["outcome"] == _rec.ABORTED


# ----------------------------------------------------------------------------------
# RL-0102: adopted matrix took main-lane, mutation-control and invalid results
# ----------------------------------------------------------------------------------

def _exec_doc(tmp, run, name, **doc):
    path = tmp / "artifacts" / run / "execution" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc))


def test_adopted_matrix_excludes_main_server_mutation_and_invalid_results(tmp_path):
    from iceberg_compat.reports import matrix

    base = dict(verdict="PASS_SUPPORTED", initial_format=2, kind="atomic")
    _exec_doc(tmp_path, "r1", "a.json", client="1.12.0", server="1.12.0", **base)
    _exec_doc(tmp_path, "r1", "b.json", client="1.12.0", server="main-3c9c63e64aea",
              **base)                                    # F-08: stable client, main server
    _exec_doc(tmp_path, "r1", "c.json", client="1.12.0", server="1.12.0",
              mutation_test=True, **dict(base, verdict="FAIL_CORRECTNESS"))
    _exec_doc(tmp_path, "r1-mutation", "d.json", client="1.12.0", server="1.12.0",
              **dict(base, verdict="FAIL_CORRECTNESS"))
    _exec_doc(tmp_path, "r1", "e.json", client="1.12.0", server="1.12.0",
              manifest_record={"lane": "experimental_v4"},
              **dict(base, initial_format=3))            # V3 -> V4 upgrade variant
    _exec_doc(tmp_path, "r1", "f.json", client="1.12.0", server="1.12.0",
              **dict(base, verdict="FAIL_CORRECTNESS"))
    (tmp_path / "spec/reconciliation").mkdir(parents=True)
    (tmp_path / matrix.INVALIDATED).write_text(json.dumps({"entries": [
        {"path": "artifacts/r1/execution/f.json", "reason": "contaminated"}]}))
    cases, _ = matrix.collect(tmp_path)
    lanes = {c.source.rsplit("/", 1)[-1]: c.lane for c in cases}
    assert lanes == {"a.json": "adopted", "b.json": "experimental_v4_main",
                     "c.json": "control_mutation", "d.json": "control_mutation",
                     "e.json": "experimental_v4"}


# ----------------------------------------------------------------------------------
# RL-0103: expected-rejection matching across exceptions; driver line crowded out
# ----------------------------------------------------------------------------------

def _er(eid):
    from iceberg_compat.runner import expected_rejections as er
    return {e.id: e for e in er.load(REPO).expectations}[eid]


def test_type_and_message_from_different_exceptions_do_not_match():
    e = _er("ER-MERGE-001")
    unrelated = [f"{e.exception}: some unrelated runtime failure",
                 "x", "y", f"WARN Something: {e.message}"]
    assert not e.matches(unrelated)
    assert e.matches([f"{e.exception}: {e.message} more text"])


def test_driver_exception_survives_executor_noise():
    noise = "\n".join(f"26/12/17 ERROR Executor: Exception in task {i}.0 in stage 1.0 "
                      f"java.lang.RuntimeException: task {i}" for i in range(20))
    driver = ("26/12/17 ERROR SparkSQLDriver: Failed in [X]\n"
              "org.apache.spark.SparkException: Job aborted due to stage failure")
    summary = _v.exception_summary(noise + "\n" + driver)
    assert any("Job aborted" in line for line in summary), summary


# ----------------------------------------------------------------------------------
# RL-0105: invalid fixture and malformed statement reached Iceberg verdicts
# ----------------------------------------------------------------------------------

def test_measured_cell_rejected_by_the_clients_parser_is_a_harness_statement():
    graded = _v.classify_step(
        operation="WRITE.insert_values", client="1.12.0", server="1.12.0",
        succeeded=False, registry=_v.Registry(expectations=[], sha256=None),
        messages=["org.apache.spark.sql.catalyst.parser.ParseException: "
                  "[PARSE_SYNTAX_ERROR] Syntax error at or near ')'"],
        mutation=_NO_MUTATION, table_format=2, claimed=_v.CLAIM_SUPPORTED,
        infra={"signature": None, "alive": True}, claim_basis="measured")
    assert graded["verdict"] == _v.BLOCKED_CAPABILITY_UNKNOWN
    assert graded["observed"] == "HARNESS_STATEMENT_REJECTED_BY_PARSER"


def test_unknown_injected_fault_is_refused(monkeypatch):
    monkeypatch.setenv(execute.FAULT_ENV, "nonsense")
    with pytest.raises(ValueError):
        execute._injected_fault()


def test_injected_fault_results_are_a_control_population(tmp_path):
    from iceberg_compat.reports import matrix

    _exec_doc(tmp_path, "r1", "a.json", client="1.12.0", server="1.12.0",
              verdict="INCONCLUSIVE_INFRA", initial_format=2,
              injected_fault="stop-rest-before-operation")
    cases, _ = matrix.collect(tmp_path)
    assert [c.lane for c in cases] == ["control_fault"]


# ----------------------------------------------------------------------------------
# RL-0106: failing results lacked client output, pins and replay instructions
# ----------------------------------------------------------------------------------

def test_client_output_keeps_the_end_of_a_long_trace_and_is_redacted():
    trace = "x" * (execute.OUTPUT_CAP * 2) + "\nCaused by: the root cause"
    out = execute._client_output(SqlResult(1, "", trace, []))
    assert out["returncode"] == 1 and out["stderr"].endswith("the root cause")
    assert out["stderr"].startswith("[...truncated...]")
    from iceberg_compat.services import redact
    raw = "fs.s3a.secret.key=password AWS_SECRET_ACCESS_KEY=password"
    assert execute._client_output(SqlResult(1, "", raw, []))["stderr"] == \
        redact.redact_text(raw)


def test_case_provenance_names_every_client_of_a_dynamic_path(monkeypatch):
    monkeypatch.setattr(compose, "running_image", lambda c: "img:1.12.0")
    record = {"client": "1.12.0", "server": "1.12.0", "candidate_id": "DY.x",
              "case_id": None, "path": ["client_rollback[1.12.0v1.10.1]",
                                        "server_upgrade[1.12.0^main-3c9c63e64aea]"]}
    prov = execute.case_provenance(suite="dynamic", record=record, repo=REPO,
                                   jars_dir=REPO / "infra" / "jars", project="p",
                                   rest_url="http://x", manifest=None,
                                   ctx=StackContext(project="p"))
    assert set(prov["pins"]["client_jars"]) == {"1.10.1", "1.12.0"}
    assert prov["pins"]["server_image_running"] == "img:1.12.0"
    assert "dynamic-suite run" in prov["replay"]["command"]
    assert "--candidate-id DY.x" in prov["replay"]["command"]
    assert prov["replay"]["git_head"]


def test_a_failing_step_keeps_its_client_output_and_commit_state(monkeypatch):
    from tests.unit import test_execute_grading as g  # reuse the fake world

    world, root = g.seeded_world()
    world.behaviour = {"INSERT INTO": g.ok_insert}
    result = g.run(monkeypatch, world, root,
                   [g.bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    assert result.steps[0].verdict == "PASS_SUPPORTED"
    assert "client_output" not in result.steps[0].as_dict()
    world2, root2 = g.seeded_world()
    world2.behaviour = {"INSERT INTO": g.rejected("java.lang.RuntimeException: boom\n")}
    failed = g.run(monkeypatch, world2, root2,
                   [g.bind("WRITE.insert_values", {"batch": 1, "start_id": 3})])
    step = failed.steps[0].as_dict()
    assert step["client_output"]["stderr"].strip().endswith("boom")


# ----------------------------------------------------------------------------------
# RL-0107: history skip counted as a pass; pkill prefix; truncated generation;
# a timed-out client kept running in the container
# ----------------------------------------------------------------------------------

def test_misaligned_history_step_still_asserts_relation_checks():
    from iceberg_compat.adapters import registry as adapter_registry

    adapter = {a.operation_id: a for a in adapter_registry.discover()}["REF.tag_create"]
    state = initial_state(2, seeded=True)
    meta_b = {"table-uuid": "u", "snapshots": [{"snapshot-id": 1}, {"snapshot-id": 2}],
              "refs": {}, "snapshot-log": []}
    meta_lost = dict(meta_b, snapshots=[{"snapshot-id": 2}])
    out = adapter.evaluate(state, state, {"name": "t1"}, meta_b, meta_lost,
                           {"alignment_problems": ["model 2 vs log 3"]}, "")
    assert out["passed"] is False  # a lost snapshot is still caught
    assert out["token_alignment_not_checked"] == ["model 2 vs log 3"]
    assert not any("alignment not checked" in c["check"] for c in out["checks"])


def test_session_kill_pattern_is_anchored(monkeypatch):
    from iceberg_compat.runner import sessions

    seen = []
    monkeypatch.setattr(sessions, "_exec", lambda c, cmd: seen.append(cmd))
    s = sessions.Session.__new__(sessions.Session)
    s.process, s.container, s.work = None, "c", "/tmp/pool-1"
    s.kill()
    assert "pool-1( |$)" in seen[0]


def test_a_timed_out_client_is_killed_inside_the_container(monkeypatch):
    import subprocess as sp

    from iceberg_compat.adapters import spark

    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        if "spark-sql" in " ".join(cmd):
            raise sp.TimeoutExpired(cmd, 1)
        return sp.CompletedProcess(cmd, 1, "", "")  # pgrep: nothing left
    monkeypatch.setattr(spark.subprocess, "run", run)
    monkeypatch.setattr(spark, "_POOL", None)
    with pytest.raises(sp.TimeoutExpired) as info:
        spark.run_sql("c", "SELECT 1", "cp", timeout=1)
    marker = next(a.split("=", 1)[1] for a in calls[0] if a.startswith("spark.app.name="))
    assert any(c[:4] == ["docker", "exec", "c", "pkill"] and marker in c for c in calls)
    assert info.value.in_container_process_killed is True


# ----------------------------------------------------------------------------------
# RL-0108: mutation controls only ever perturbed the first operation step
# ----------------------------------------------------------------------------------

def test_transition_mutation_is_detected_by_the_durability_oracle(monkeypatch):
    real = state_service.StateObservation(table={"snapshot_ids": [11, 12],
                                                 "snapshot_parents": {}})
    monkeypatch.setattr(state_service, "capture", lambda *a: real)
    monkeypatch.setattr(transitions, "replace_server", lambda *a, **k: _evidence())
    monkeypatch.setenv(execute.MUTATION_TARGET_ENV, "transition")
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    result = execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.10.1"),
        candidate_id="c", case_id=None, mode="dynamic",
        schedule=(("transition", _server_transition()),),
        root=initial_state(2, seeded=True), registry=Registry(inventory, []),
        evidence=CapabilityEvidence(), jars_dir=Path("/nonexistent"), repo=REPO,
        initial_format=2, inject_wrong_expectation=True)
    assert result.steps[0].verdict == execute.FAIL_CORRECTNESS


def test_last_operation_mutation_target(monkeypatch):
    from tests.unit import test_execute_grading as g

    monkeypatch.setenv(execute.MUTATION_TARGET_ENV, "last")
    world, root = g.seeded_world()
    world.behaviour = {"INSERT INTO": g.ok_insert}
    g._install(monkeypatch, world)
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    from iceberg_compat.planner.operations import PHASE3_ADAPTERS, bind
    actions = [bind("WRITE.insert_values", {"batch": 1, "start_id": 3}),
               bind("WRITE.insert_values", {"batch": 2, "start_id": 4})]
    result = execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="stateful",
        schedule=tuple(("operation", a) for a in actions), root=root,
        registry=Registry(inventory, list(PHASE3_ADAPTERS)),
        evidence=CapabilityEvidence(), jars_dir=Path("/nonexistent"), repo=REPO,
        initial_format=2, inject_wrong_expectation=True)
    assert [s.verdict for s in result.steps] == ["PASS_SUPPORTED", "FAIL_CORRECTNESS"]


def test_unknown_mutation_target_is_refused(monkeypatch):
    monkeypatch.setenv(execute.MUTATION_TARGET_ENV, "middle")
    with pytest.raises(ValueError):
        execute._mutation_target()


# ----------------------------------------------------------------------------------
# RL-0109 / RL-0110: real table format; expected-rejection scope; cache under the pool
# ----------------------------------------------------------------------------------

def test_a_step_on_a_table_at_another_format_is_blocked(monkeypatch):
    from tests.unit import test_execute_grading as g

    world, root = g.seeded_world()  # model: V2
    world.behaviour = {"INSERT INTO": g.ok_insert}
    g._install(monkeypatch, world)
    real = execute.reconciliation.capture_commit_state
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state",
                        lambda c, t, n: dict(real(c, t, n), format_version=1))
    result = g.run(monkeypatch, world, root,
                   [g.bind("WRITE.insert_values", {"batch": 1, "start_id": 3})],
                   install=False)
    assert result.steps[0].verdict == "BLOCKED_FIXTURE"
    assert world.server_lines == 0


def test_stable_only_guards_do_not_apply_to_the_main_build():
    from iceberg_compat.runner import expected_rejections as er

    registry = er.load(REPO)
    for eid in ("ER-MAINT-001", "ER-READ-002", "ER-UPDATE-001"):
        e = {x.id: x for x in registry.expectations}[eid]
        op = sorted(e.operations)[0]
        assert e.applies(client="1.12.0", server="1.12.0", operation=op)
        assert not e.applies(client="main-3c9c63e64aea", server="1.12.0", operation=op)
    spark_guard = {x.id: x for x in registry.expectations}["ER-MERGE-001"]
    assert spark_guard.applies(client="main-3c9c63e64aea", server="1.12.0",
                               operation=sorted(spark_guard.operations)[0])


def test_metadata_cache_read_never_runs_in_the_session_pool(monkeypatch):
    from iceberg_compat.adapters import registry as adapter_registry
    from iceberg_compat.adapters import spark

    class Pool:
        def run(self, *a, **k):
            raise AssertionError("READ.metadata_cache ran in the pool")
    monkeypatch.setattr(spark, "_POOL", Pool())
    seen = {}

    def run(cmd, **kw):
        seen["cmd"] = cmd
        import subprocess as sp
        return sp.CompletedProcess(cmd, 0, "", "")
    monkeypatch.setattr(spark.subprocess, "run", run)
    adapter = {a.operation_id: a for a in adapter_registry.discover()}["READ.metadata_cache"]
    adapter.run_statements(StackContext(project="p"), ["SELECT 1"], "cp")
    assert "spark.sql.catalog.ic.cache-enabled=true" in seen["cmd"]


# ----------------------------------------------------------------------------------
# RL-0111: secondary fixture tables were dropped only through the client under test
# ----------------------------------------------------------------------------------

def test_undroppable_aux_table_is_cleared_harness_side(monkeypatch):
    import subprocess as sp

    from iceberg_compat.adapters.families import _dataplane as dp

    class Probe:
        ctx = StackContext(project="p")

        def sql(self, statements):
            return SqlResult(1, "", "org.apache.iceberg.exceptions.RESTException: "
                                    "Cannot parse missing list: manifests", [])

    class Fr:
        probe, sql = Probe(), []

    psql = []
    monkeypatch.setattr(dp.subprocess, "run", lambda cmd, **kw: (
        psql.append(cmd), sp.CompletedProcess(cmd, 0, "s3://x/m.json\n", ""))[1])
    fr = Fr()
    dp._drop_table(fr, "wg.ba_other")
    assert any("DELETE FROM iceberg_tables" in " ".join(c) and "'ba_other'" in " ".join(c)
               for c in psql)
    assert any(line.startswith("-- HARNESS: catalog row of wg.ba_other") for line in fr.sql)


# ----------------------------------------------------------------------------------
# RL-0112: metadata oracle: pure DDL committing a snapshot; unreadable source
# ----------------------------------------------------------------------------------

def test_pure_ddl_must_not_commit_a_snapshot():
    from iceberg_compat.adapters import registry as adapter_registry

    adapter = {a.operation_id: a for a in adapter_registry.discover()}["SCHEMA.add_optional"]
    before = initial_state(2, seeded=True)
    args = {"name": "c_x", "type": "int"}
    after = adapter.expected_effect(before, args, "success").state
    expectation = adapter.metadata_expectation(before, after, args)
    assert expectation["after"]["snapshot_count_delta"] == 0


def test_unreadable_metadata_source_is_unestablished_not_wrong():
    from iceberg_compat.oracles import metadata_facts

    out = metadata_facts.evaluate({"after": {"format_version": 2}},
                                  {"errors": []}, {"errors": ["metadata.json: 503"]})
    assert out["established"] is False and out["passed"] is False


# ----------------------------------------------------------------------------------
# RL-0113: 1.10.x streaming reads cannot use the harness's local checkpoint
# ----------------------------------------------------------------------------------

@pytest.mark.parametrize("client,op", [
    ("1.10.1", "STREAM.read_start"), ("1.10.2", "STREAM.read_delete_reject"),
    ("1.11.0", "STREAM.read_start"), ("1.12.0", "STREAM.read_rate"),
    ("1.10.1", "STREAM.write_append"),
])
def test_streaming_reads_are_no_longer_blocked_after_c01(client, op):
    """RL-0113 lifted by Phase 4.5 C01: no client is technically blocked any more."""
    from dataclasses import replace as dc_replace

    from iceberg_compat.adapters import registry as adapter_registry
    from iceberg_compat.adapters.base import Capability

    adapter = {a.operation_id: a for a in adapter_registry.discover()}[op]
    state = dc_replace(initial_state(2, seeded=True), client_pin=client, server_pin="1.12.0")
    decision = adapter.capability(state, {}, CapabilityEvidence())
    assert decision.capability is not Capability.BLOCKED_FIXTURE


def test_stream_read_checkpoints_are_in_object_storage_for_every_client():
    from iceberg_compat.adapters import registry as adapter_registry
    from iceberg_compat.adapters.families.stream import READ_CHECKPOINT_ROOT

    adapters = {a.operation_id: a for a in adapter_registry.discover()}
    _, read_cp = adapters["STREAM.read_start"]._paths({"run": "r1"})
    _, write_cp = adapters["STREAM.write_append"]._paths({"run": "r1"})
    assert read_cp.startswith(READ_CHECKPOINT_ROOT + "/") and read_cp.startswith("s3://")
    assert not write_cp.startswith("s3://")
    assert "/wg/" not in read_cp  # outside every table location the oracles list


# ----------------------------------------------------------------------------------
# RL-0114: recreated volumes; client jars not re-verified at a transition
# ----------------------------------------------------------------------------------

def test_a_recreated_volume_fails_the_transition_attestation():
    assert _evidence(preserved_volumes={"db": "preserved", "wh": "preserved"}).succeeded
    assert not _evidence(preserved_volumes={"db": "CHANGED", "wh": "preserved"}).succeeded


def test_volume_identity_includes_its_creation_time(monkeypatch):
    import subprocess as sp
    seen = {}

    def run(cmd, **kw):
        seen["cmd"] = cmd
        return sp.CompletedProcess(cmd, 0, "/var/lib/docker/volumes/x|2026-12-17T10:00:00Z\n", "")
    monkeypatch.setattr(transitions.subprocess, "run", run)
    assert transitions._volume_mountpoint("x").endswith("2026-12-17T10:00:00Z")
    assert "{{.CreatedAt}}" in " ".join(seen["cmd"])


def test_client_transition_requires_verified_jars(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(execute.spark, "effective_iceberg_build",
                        lambda c, cp: {"version": "1.12.0", "commit": None})
    monkeypatch.setattr(execute.jars_service, "verify",
                        lambda d, r: ["1.12.0: iceberg-spark-runtime.jar sha512 mismatch"])
    t = SimpleNamespace(from_pin="1.10.1", to_pin="1.12.0")
    out = execute._client_runtime_evidence(StackContext(project="p"), t, REPO / "infra/jars",
                                           "1.12.0")
    assert out["effective_runtime_matches_pin"] is False
    assert out["jar_checksum_problems"]


# ----------------------------------------------------------------------------------
# RL-0115: pattern classifier counted column DDL as row changes, other tables as reads
# ----------------------------------------------------------------------------------

def _adapters():
    from iceberg_compat.adapters import registry as adapter_registry
    return {a.operation_id: a for a in adapter_registry.discover()}


def test_column_ddl_is_a_schema_change_not_a_row_change():
    from iceberg_compat.planner import patterns

    a = _adapters()
    before = initial_state(2, seeded=True)
    for op, args in (("SCHEMA.add_optional", {"name": "c_x", "type": "int"}),
                     ("SCHEMA.rename_top", {"column": "note", "to": "note2"})):
        try:
            after = a[op].expected_effect(before, args, "success").state
        except Exception:  # noqa: BLE001 - binding differs; use the domain
            args = list(a[op].parameter_domain(before, __import__(
                "iceberg_compat.planner.workloads", fromlist=["Policy"]).Policy()))[0]
            after = a[op].expected_effect(before, args, "success").state
        classes = patterns.classify_step(a[op], before, after, negative=False, args=args)
        assert "schema_change" in classes and "row_change" not in classes, (op, classes)


def test_a_read_of_another_table_does_not_fill_a_read_role():
    from iceberg_compat.planner import patterns
    from iceberg_compat.planner.workloads import Policy

    a = _adapters()
    state = initial_state(2, seeded=True)
    scan = a["READ.scan"]
    assert "read" in patterns.classify_step(scan, state, state, negative=False, args={})

    class OtherTable:
        operation_id = "READ.other"
        tags = ()

        def compile(self, s, args, actor):
            return ["SELECT * FROM wg.ba_typed"]
    assert patterns.classify_step(OtherTable(), state, state, negative=False,
                                  args={}) == frozenset()


# ----------------------------------------------------------------------------------
# RL-0116: add_files cannot write its import manifests in this environment
# ----------------------------------------------------------------------------------

@pytest.mark.parametrize("op", ["MIG.add_files_path", "MIG.add_files_table",
                                "MIG.add_files_filter", "MIG.add_files_duplicate"])
def test_add_files_is_no_longer_technically_blocked_after_c01(op):
    """RL-0116 lifted by Phase 4.5 C01 (D23)."""
    from dataclasses import replace as dc_replace

    from iceberg_compat.adapters.base import Capability

    adapter = _adapters()[op]
    state = dc_replace(initial_state(2, seeded=True), client_pin="1.12.0",
                       server_pin="1.12.0")
    decision = adapter.capability(state, {}, CapabilityEvidence())
    assert decision.capability is not Capability.BLOCKED_ARTIFACT


# ----------------------------------------------------------------------------------
# RL-0117: an unobservable durability state was graded FAIL_CORRECTNESS
# ----------------------------------------------------------------------------------

def test_a_durability_capture_error_is_infra_not_lost_state(monkeypatch):
    calls = {"n": 0}

    def capture(ctx, namespace, table):
        calls["n"] += 1
        return state_service.StateObservation(
            table={"snapshot_ids": [1]},
            errors=[] if calls["n"] == 1 else ["catalog REST: connection refused"])
    monkeypatch.setattr(state_service, "capture", capture)
    monkeypatch.setattr(transitions, "replace_server", lambda *a, **k: _evidence())
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    result = execute.execute_plan(
        StackContext(project="t", rest_url="http://x", client_release="1.12.0",
                     server_release="1.10.1"),
        candidate_id="c", case_id=None, mode="dynamic",
        schedule=(("transition", _server_transition()),),
        root=initial_state(2, seeded=True), registry=Registry(inventory, []),
        evidence=CapabilityEvidence(), jars_dir=Path("/nonexistent"), repo=REPO,
        initial_format=2)
    assert result.steps[0].verdict == execute.INCONCLUSIVE_INFRA


def test_fold_refuses_unknown_verdicts_and_never_passes_a_not_applicable_step():
    assert _v.fold(["PASS_SUPPORTED", "NOT_APPLICABLE"]) == _v.NOT_RUN
    with pytest.raises(ValueError):
        _v.fold(["PASS_SUPPORTED", "FAIL_CORECTNESS"])


# ----------------------------------------------------------------------------------
# RL-0118: retention after a server transition proven by the retained application
# ----------------------------------------------------------------------------------

def test_retention_needs_the_retained_application_to_answer():
    from iceberg_compat.runner import sessions

    class S:
        def __init__(self, answers):
            self.answers, self.application_id = answers, "app-1"

        def identity(self):
            return {"application_id": self.application_id}

        def alive(self):
            return True

        def run_sql(self, statements):
            if not self.answers:
                raise sessions.SessionError("a different application answered")
            return SqlResult(0, "ns\n", "", [])

    driver = sessions.SessionDriver.__new__(sessions.SessionDriver)
    driver.events = []
    driver.actors = {"A": S(True)}
    ok = driver.after_server_transition()
    assert ok["client_application_retained"] is True
    assert ok["post_transition_probe"]["A"]["answered"] is True
    driver.actors = {"A": S(False)}
    assert driver.after_server_transition()["client_application_retained"] is False


# ----------------------------------------------------------------------------------
# RL-0120: V3 deletion vectors are not position-delete files to rewrite
# ----------------------------------------------------------------------------------

def test_deletion_vectors_are_not_rewrite_targets(monkeypatch):
    from iceberg_compat.adapters.families import maint

    obs = {"x": 1}
    deletes = {"wg/t/data/a-deletes.parquet": {"content": 1, "partition": {"p": "m"}},
               "wg/t/data/b-deletes.puffin": {"content": 1, "partition": {"p": "m"}}}
    monkeypatch.setattr(maint.mp, "live_deletes", lambda o: deletes)
    for op in ("MAINT.rewrite_position_deletes", "MAINT.rewrite_position_filter"):
        adapter = _adapters()[op]
        assert list(adapter.targeted(obs)) == ["wg/t/data/a-deletes.parquet"]
    only_dv = {"wg/t/data/b-deletes.puffin": {"content": 1, "partition": {"p": "m"}}}
    monkeypatch.setattr(maint.mp, "live_deletes", lambda o: only_dv)
    check = _adapters()["MAINT.rewrite_position_deletes"].validate(None, {}, obs, {})
    assert check["position_delete_files_to_rewrite"]["passed"] is False
