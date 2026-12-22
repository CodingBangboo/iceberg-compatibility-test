"""Phase 4.5 C01 (D23): an S3-capable Hadoop filesystem on every client, pinned."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from iceberg_compat.adapters import spark
from iceberg_compat.services import jars

REPO = Path(__file__).resolve().parents[2]


def test_support_jars_are_pinned_and_version_matched():
    support = {j["coordinate"]: j for j in jars.client_support_jars()}
    assert set(support) == {"org.apache.hadoop:hadoop-aws:3.3.4",
                            "com.amazonaws:aws-java-sdk-bundle:1.12.262"}
    for j in support.values():
        assert len(j["sha256"]) == 64 and len(j["sha1"]) == 40
        assert j["url"].startswith("https://repo1.maven.org/maven2/")
        assert j["url"].endswith("/" + j["file"])


def test_every_client_invocation_carries_the_classpath_and_s3a_conf():
    conf = spark.catalog_conf()
    pairs = dict(zip(conf[0::2], conf[1::2])).values()
    flat = list(conf)
    assert "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" in flat
    assert "spark.hadoop.fs.s3a.path.style.access=true" in flat
    cp = next(v for v in flat if v.startswith("spark.driver.extraClassPath="))
    for j in jars.client_support_jars():
        assert f"/opt/iceberg-jars/_support/{j['file']}" in cp
    # credentials come from the container environment, never from the command line
    assert not any("secret" in v.lower() or "access.key" in v.lower() for v in flat)
    assert pairs


def test_tampered_or_missing_support_jars_fail_verification(tmp_path):
    pins = tmp_path / "pins.json"
    data = b"jar bytes"
    pins.write_text(json.dumps({"jars": {"x": {
        "coordinate": "g:a:1", "url": "https://repo1.maven.org/maven2/g/a/1/a-1.jar",
        "file": "a-1.jar", "sha256": hashlib.sha256(data).hexdigest(), "sha1": "0" * 40,
        "client_classpath": True}, "server_only": {"coordinate": "g:b:1"}}}))
    assert jars.verify_support(tmp_path, pins) == ["_support: a-1.jar missing; run fetch-jars"]
    (tmp_path / "_support").mkdir()
    (tmp_path / "_support" / "a-1.jar").write_bytes(data)
    assert jars.verify_support(tmp_path, pins) == []
    (tmp_path / "_support" / "a-1.jar").write_bytes(b"tampered")
    assert jars.verify_support(tmp_path, pins) == ["_support: a-1.jar sha256 mismatch"]
    assert jars.support_classpath(pins_file=pins) == "/opt/iceberg-jars/_support/a-1.jar"


def test_support_jars_are_reconstructible_in_the_provenance_audit():
    from iceberg_compat.reports import provenance

    report = provenance.audit(REPO)
    arts = {i["artifact"]: i for i in report["items"]}
    for j in jars.client_support_jars():
        item = arts[f"jar/_support/{j['file']}"]
        assert item["route"] == provenance.REDOWNLOADABLE
        assert j["sha256"] in item["reference"]


def test_add_files_filter_expects_only_the_filtered_partition():
    """Found live after C01 (p45-c01-rerun-1.12.0): the oracle expected every source row,
    so a correct import of partition p=a was graded FAIL_CORRECTNESS."""
    from iceberg_compat.adapters.families import mig

    rows = mig._filtered_rows()
    assert rows and all(r["p"] == "a" for r in rows)
    assert len(rows) < len(mig._source_rows())  # the source really has other partitions
    source = Path(mig.__file__).read_text()
    # the compiled SQL and the expectation use the same constants (no drift)
    assert "partition_filter => map('{FILTER_COLUMN}', '{FILTER_VALUE}')" in source
    assert (mig.FILTER_COLUMN, mig.FILTER_VALUE) == ("p", "a")


def test_per_statement_reconciliation_aborts_when_nothing_moved():
    """RL-0125 (found in p45-b1000-stage1): a two-statement read step (CALL
    create_changelog_view; SELECT) whose CALL failed was UNKNOWN although the pointer,
    the snapshot set and REST were unchanged."""
    from iceberg_compat.runner import reconciliation as R

    state = {"catalog_db_pointer": "s3://w/m1.json", "rest_pointer": "s3://w/m1.json",
             "snapshot_ids": [1, 2], "objects": ["a", "b"], "errors": []}
    stmts = ["CALL system.create_changelog_view(table => 'wg.t')", "SELECT 1 FROM v"]
    out = R.reconcile(state, dict(state), statements=stmts, failing_index=0)
    assert out["outcome"] == R.ABORTED and out["orphan_count"] == 0
    assert R.mutation_from(out)["mutated"] is False
    # anything that did move still cannot be attributed and stays UNKNOWN
    moved = dict(state, catalog_db_pointer="s3://w/m2.json", rest_pointer="s3://w/m2.json")
    assert R.reconcile(state, moved, statements=stmts, failing_index=1)["outcome"] == R.UNKNOWN


def test_incremental_rewrite_starts_at_the_metadata_before_the_last_commit():
    """RL-0126 (found in p45-b1000-stage1): start_version was metadata_files[1], an earlier
    version than intended whenever the fixture's log has more than three versions."""
    from iceberg_compat.adapters.families import mig

    op = mig.MigOp("MIG.rewrite_path_incremental")
    files = [f"s3://w/t/metadata/0000{i}-x.metadata.json" for i in range(4)]
    prepared = {"run": "r", "fixture": {"location": "s3://w/t", "metadata_files": files,
                                        "pointer": files[-1]}}
    from iceberg_compat.planner.workloads import initial_state

    sql = " ".join(op._statements(initial_state(2, seeded=True), prepared))
    assert "start_version => '00002-x.metadata.json'" in sql


def test_pooled_statement_split_keeps_optimizer_hints():
    """RL-0127: the root cause of the Step 7 pool-vs-fresh divergence."""
    from iceberg_compat.runner.sql_pool import split_sql

    text = ("ALTER TABLE wg.t SET TBLPROPERTIES ('a'='b'); /* plain comment; */ "
            "INSERT INTO wg.t SELECT /*+ COALESCE(1) */ * FROM VALUES (1) AS v(id);"
            "-- trailing; comment\nDELETE FROM wg.t WHERE id = 2")
    assert split_sql(text) == [
        "ALTER TABLE wg.t SET TBLPROPERTIES ('a'='b')",
        "INSERT INTO wg.t SELECT /*+ COALESCE(1) */ * FROM VALUES (1) AS v(id)",
        "DELETE FROM wg.t WHERE id = 2"]


def test_rl0133_rejection_baseline_counts_the_earlier_statements():
    """RL-0133 (found in p45-b1000-stage1b, reproduced fresh and pooled): FORMAT.v3_dv
    at V4 (main x main) runs ALTER; INSERT 504,505; DELETE 504 and the DELETE is
    rejected ('Cannot add new delete files in v4'). The ALTER and INSERT are their own
    committed transactions, so the unchanged state is the pre-DELETE state; graded
    against the pre-step rows, the two inserted rows read as a forbidden mutation."""
    from iceberg_compat.adapters.families import format as fam
    from iceberg_compat.planner.workloads import initial_state

    adapter = next(a for a in fam.ADAPTERS if a.operation_id == "FORMAT.v3_dv") \
        if hasattr(fam, "ADAPTERS") else fam.MorDeleteAfterFormat("FORMAT.v3_dv", 3, False)
    state = initial_state(3, seeded=True)
    args = {"start_id": 504}
    ids = lambda s: sorted(r["id"] for r in s.table.rows.as_dicts())  # noqa: E731
    before = ids(state)
    assert ids(adapter.rejection_baseline(state, args, 0)) == before
    assert ids(adapter.rejection_baseline(state, args, 1)) == before
    assert ids(adapter.rejection_baseline(state, args, 2)) == sorted(before + [504, 505])


def test_rl0136_a_tombstone_does_not_keep_a_file_alive():
    """RL-0136 (p45-b1000-stage2 MAINT.expire_branch after DELETE.row_cow, reproduced
    fresh and pooled): the retained snapshot's manifests carried the copy-on-write
    DELETE's own status-2 entries for the rewritten files; expiring their ancestors
    legitimately deleted them, but the oracle counted the tombstones as dependencies."""
    from iceberg_compat.adapters.families import _maint_physical as mp

    obs = {
        "metadata": {"snapshots": [{"snapshot-id": 2, "manifest-list": "s3://warehouse/l2.avro"}]},
        "manifest_lists": {"2": [{"manifest_path": "s3://warehouse/m.avro"}]},
        "manifests": {"s3://warehouse/m.avro": [
            {"status": 2, "file": {"file_path": "s3://warehouse/d/old.parquet"}},
            {"status": 1, "file": {"file_path": "s3://warehouse/d/live.parquet"}},
            {"status": 0, "file": {"file_path": "s3://warehouse/d/new.parquet"}}]},
    }
    every = mp.reachable_from(obs, 2)
    live = mp.reachable_from(obs, 2, live_only=True)
    assert "d/old.parquet" in every and "d/old.parquet" not in live
    assert {"d/live.parquet", "d/new.parquet", "m.avro"} <= live


def test_rl0140_schema_merge_add_row_has_every_table_column():
    """RL-0140 (p45-b1000-stage2b, same-version 1.12.0 V4): six optional columns added
    earlier, then SCHEMA.schema_merge_add; the client wrote the row with NULL in them,
    the model's row omitted them, and the comparison reported silently wrong results."""
    from iceberg_compat.adapters.families import schema as fam
    from iceberg_compat.planner.workloads import initial_state

    adapter = fam.SchemaMerge("SCHEMA.schema_merge_add", "add")
    state = initial_state(2, seeded=True)
    add = fam.SchemaMerge  # noqa: F841 - adapter class under test
    from iceberg_compat.adapters.families._evolution import SchemaField, schema_with_fields
    s = state.table.schema
    s2 = schema_with_fields(s, s.fields + (SchemaField(s.next_field_id, "c_dec", "decimal(9,2)", False),),
                            next_id=s.next_field_id + 1)
    from dataclasses import replace
    state = state.with_table(replace(state.table, schema=s2, rows=fam.add_column_to_rows(state.table.rows, "c_dec", None)))
    after = adapter.expected_effect(state, {}, "success").state
    new = [r for r in after.table.rows.as_dicts() if r["id"] == fam.MERGE_ADD_ROW["id"]][0]
    assert new["c_dec"] is None and new["extra"] == fam.MERGE_ADD_ROW["extra"]
    assert set(new) == set(after.table.schema.names())


def test_rl0141_the_sorted_fixture_is_modelled():
    """RL-0141 (p45-b1000-stage2b, same-version 1.12.0 V4): WRITE.distribution_range's
    fixture 'sorted' set WRITE ORDERED BY v, but its model changed nothing, so the next
    step (SORT.global) saw an unmodelled sort order and failed its metadata oracle."""
    from iceberg_compat.adapters.families import write as fam
    from iceberg_compat.adapters.families._evolution import evo
    from iceberg_compat.planner.workloads import initial_state

    state = initial_state(2, seeded=True)
    after = fam.SORTED.model(state, {})
    table = evo(after.table)
    assert table.default_sort_order_id == 1
    order = dict(table.sort_orders)[1]
    assert [(f[1], f[2], f[3]) for f in order] == [("identity", "asc", "nulls-first")]


def test_rl0143_unprunable_delete_files_are_in_the_filtered_rewrite():
    """RL-0143 (p45-b3000-stage2, 1.10.1 x 1.10.2): a position delete written before the
    table was partitioned (no p in its partition) cannot be pruned by where p = 'm' and
    is rewritten; the oracle had counted it among the files outside the filter."""
    from iceberg_compat.adapters.families import maint as fam

    adapter = fam.RewritePositionDeletesFiltered()
    deletes = {"d/old-deletes.parquet": {"content": 1, "partition": {}},
               "d/p=m/x-deletes.parquet": {"content": 1, "partition": {"p": "m"}},
               "d/p=n/y-deletes.parquet": {"content": 1, "partition": {"p": "n"}}}
    import iceberg_compat.adapters.families._maint_physical as mp
    original = mp.live_deletes
    mp.live_deletes = lambda obs: deletes
    try:
        targeted = set(adapter.targeted({}))
    finally:
        mp.live_deletes = original
    assert targeted == {"d/old-deletes.parquet", "d/p=m/x-deletes.parquet"}


def test_rl0144_case_sensitive_read_follows_the_table_state():
    """RL-0144 (p45-b3000-rerun5, same-version 1.10.2): after MERGE.combined deleted id 2,
    READ.case_sensitive still expected the base row id 2."""
    from types import SimpleNamespace
    from iceberg_compat.adapters.families import read as fam
    from iceberg_compat.planner.workloads import initial_state

    expected = fam._case_sensitive_expected
    state = initial_state(2, seeded=True)
    full = expected(SimpleNamespace(after=state))
    assert {(r["mode"], r["a"]) for r in full} == {("insensitive", 1), ("sensitive", 2)}
    from dataclasses import replace
    no2 = state.with_table(replace(state.table, rows=state.table.rows.delete_where("id", 2)))
    assert {(r["mode"], r["a"]) for r in expected(SimpleNamespace(after=no2))} == {("insensitive", 1)}


def test_rl0145_a_partitioning_recipe_moves_the_evolution_state():
    """RL-0145 (p45-b5000-stage2, 1.10.1 x 1.12.0 V1): MAINT.stats_partition's recipe
    'partitioned' runs ADD PARTITION FIELD p; the model moved only the bare
    PartitionModel, so the next step's metadata oracle (SCHEMA.drop_top) expected the
    unpartitioned spec 0 as default and reported silently wrong results."""
    from iceberg_compat.adapters.families import _maint_fixtures as mf
    from iceberg_compat.adapters.families._evolution import evo
    from iceberg_compat.planner.workloads import initial_state

    for fmt in (1, 2):
        state = initial_state(fmt, seeded=True)
        after = mf.apply_recipe(state, mf.recipes("wg.t")["partitioned"])
        table = evo(after.table)
        assert table.default_spec_id == 1
        assert sorted(dict(table.specs)) == [1]  # spec 0 (unpartitioned) is implicit
        assert table.partition_spec.spec_id == 1
        assert [f[0] for f in table.partition_spec.fields] == ["p"]
        assert table.partition_spec.historical_spec_ids == (0,)


def test_rl0146_rewrite_selects_only_partition_groups_reaching_min_input_files():
    """RL-0146 (p45-b5000-stage2, 1.11.0 x 1.12.0 V2): MAINT.rewrite_zorder with
    min-input-files=2 on a table partitioned by p (files: a x2, b x1, c x1). Iceberg
    groups files by partition and rewrites only groups of >= 2 files; the oracle had
    expected every live data file to be replaced."""
    from iceberg_compat.adapters.families import maint as fam

    files = {"d/p=a/1.parquet": {"content": 0, "partition": {"p": "a"}},
             "d/p=a/2.parquet": {"content": 0, "partition": {"p": "a"}},
             "d/p=b/3.parquet": {"content": 0, "partition": {"p": "b"}},
             "d/p=c/4.parquet": {"content": 0, "partition": {"p": "c"}}}
    assert set(fam.rewrite_groups(files, 2)) == {"d/p=a/1.parquet", "d/p=a/2.parquet"}
    assert set(fam.rewrite_groups(files, 1)) == set(files)  # rewrite-all
    # unpartitioned: one group; a pre-partitioning file is coerced to p = None
    flat = {"x/1.parquet": {"content": 0, "partition": {}}, "x/2.parquet": {"content": 0}}
    assert set(fam.rewrite_groups(flat, 2)) == set(flat)
    mixed = {"x/old.parquet": {"content": 0, "partition": {}}, **files}
    assert "x/old.parquet" not in fam.rewrite_groups(mixed, 2)
    assert fam.RewriteZOrder.min_input_files == 2 and fam.RewriteMergeOnRead.min_input_files == 1


def _lineage_ctx(fmt, row_id):
    from types import SimpleNamespace as NS

    from iceberg_compat.adapters.families import _v3
    from iceberg_compat.adapters.families._dataplane import Observed, OpContext
    from iceberg_compat.planner.workloads import BASE_COMMIT_BATCHES

    rows = [{"id": r["id"], "row_id": row_id(n), "seq": None}
            for n, r in enumerate(r for b in BASE_COMMIT_BATCHES for r in b)]
    probe = NS(sql=lambda stmts: NS(ok=True, rows=rows))
    state = NS(namespace="ns", table_name="t", table=NS(format_version=fmt))
    op = OpContext(probe=probe, before=state, after=state, args={}, run=None, fixture={})
    obs = Observed()
    _v3._lineage(op, obs)
    return obs


def test_rl0150_row_lineage_oracle_claims_no_row_ids_below_v3_and_never_crashes():
    """RL-0150: FORMAT.v3_row_lineage below V3 is an expected negative whose rewrite
    succeeds anyway; the executor then runs the success oracle. V2 rows have no _row_id
    (null), and sorting nulls crashed the whole case (TypeError). Below V3 the lineage
    facts do not exist: the oracle asserts none, so the step grades as capability drift
    (BLOCKED_CAPABILITY_UNKNOWN), never a crash or a false FAIL_CORRECTNESS."""
    obs = _lineage_ctx(2, lambda n: None)
    assert not [f for f in obs.expected if "row ids" in str(f) or "sequence" in str(f)]
    # at V3, null row ids are a real mismatch: reported, not a crash
    obs3 = _lineage_ctx(3, lambda n: None)
    assert obs3.expected != obs3.actual


def test_rl0151_orphan_default_cutoff_is_a_window_not_a_point(monkeypatch):
    """RL-0151: remove_orphan_files without older_than cuts at (Spark's clock at the call)
    - 3 days; the oracle only knows the newest object's time before the call. Leftover
    files written exactly 3 days earlier (the tiers have run for 3 days) fall between
    the two: Iceberg rightly removed them and the oracle called it FAIL_CORRECTNESS.
    Files older than the earliest possible cutoff must go, files newer than the latest
    possible cutoff must stay, files in between may go either way."""
    from iceberg_compat.adapters.families import maint

    monkeypatch.setattr(maint.mp, "referenced", lambda obs: {"live"})
    day = 24 * 3600 * 1000
    t0 = maint.mp.parse_iso("2026-12-21T04:30:00Z")

    def iso(ms):
        import datetime
        return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).isoformat()

    before = {"objects": {"old": {"last_modified": iso(t0 - 4 * day)},
                          "edge": {"last_modified": iso(t0 - 3 * day + 60_000)},
                          "new": {"last_modified": iso(t0)},
                          "live": {"last_modified": iso(t0 - 5 * day)}}}
    lo, hi = t0 - 3 * day, t0 - 3 * day + 5 * 60_000
    ok = maint.orphan_removal_check(before, {"old", "edge"}, lo, hi)
    assert ok["passed"], ok
    assert maint.orphan_removal_check(before, {"old"}, lo, hi)["passed"]
    assert not maint.orphan_removal_check(before, {"edge"}, lo, hi)["passed"]  # old kept
    assert not maint.orphan_removal_check(before, {"old", "new"}, lo, hi)["passed"]
    assert not maint.orphan_removal_check(before, {"old", "live"}, lo, hi)["passed"]


def test_rl0152_tag_and_branch_reads_drop_only_the_row_written_after_the_ref():
    """RL-0152: the tag/branch read oracles expected "current rows minus every row with
    TAGGED_EXTRA's id (5)". A root that already holds its own row 5 (the multi-spec
    root's e5) lost it from the expectation, and a correct tag read was graded
    FAIL_CORRECTNESS. Only the one row the fixture wrote after the ref is excluded."""
    from iceberg_compat.adapters.families import read
    from iceberg_compat.adapters.families._dataplane import TAGGED_EXTRA, row

    base = [row(1, "a", 10, "x"), row(5, "a", 50, "e5"), row(6, "b", 60, "e6")]
    rows = base + [dict(TAGGED_EXTRA, extra=None)]
    assert read.without_tagged_extra(rows) == base
    assert read.without_tagged_extra(base) == base


def test_rl0153_storage_read_retries_a_transient_curl_failure_and_keeps_its_message(monkeypatch):
    """A 35-page listing died on one transient page failure (INCONCLUSIVE_INFRA), and the
    300-char error kept only the URL, so curl's own message was lost."""
    import subprocess as sp
    from iceberg_compat.oracles import storage

    calls = []

    def flaky(cmd, **kw):
        calls.append(cmd)
        if len(calls) == 1:
            return sp.CompletedProcess(cmd, 56, "", "curl: (56) Recv failure: Connection reset by peer")
        return sp.CompletedProcess(cmd, 0, "<ListBucketResult><Key>k</Key></ListBucketResult>", "")

    monkeypatch.setattr(storage.subprocess, "run", flaky)
    monkeypatch.setattr(storage.time, "sleep", lambda s: None)
    assert storage.list_objects("c", "b", prefix="p/", access_key="a", secret_key="s") == ["k"]
    assert len(calls) == 2

    def always(cmd, **kw):
        return sp.CompletedProcess(cmd, 56, "", "curl: (56) Recv failure: Connection reset by peer")

    monkeypatch.setattr(storage.subprocess, "run", always)
    try:
        storage.list_objects("c", "b", prefix="p/" + "x" * 400, access_key="a", secret_key="s")
    except storage.StorageError as exc:
        assert str(exc).startswith("curl: (56) Recv failure")
        assert "attempts" in str(exc)
    else:
        raise AssertionError("a persistent failure must still raise")


def test_capability_recorder_locates_evidence_recorded_through_another_worktree(tmp_path):
    """A worker run from a second worktree records evidence under that worktree's path
    (a symlink to the same artifacts directory); the recorder failed with ValueError."""
    from pathlib import Path
    from iceberg_compat.adapters.capability_recorder import _run_relative, RecorderError

    real = tmp_path / "run" / "artifacts"
    (real / "R1" / "attempts" / "A").mkdir(parents=True)
    other = tmp_path / "run2"
    other.mkdir()
    (other / "artifacts").symlink_to(real)
    ev = other / "artifacts" / "R1" / "attempts" / "A" / "x.json"
    assert _run_relative(ev, real, "R1") == Path("R1/attempts/A/x.json")
    elsewhere = tmp_path / "dev" / "artifacts" / "R1" / "attempts" / "A" / "x.json"
    assert _run_relative(elsewhere, real, "R1") == Path("R1/attempts/A/x.json")
    try:
        _run_relative(tmp_path / "nowhere" / "x.json", real, "R1")
    except RecorderError:
        pass
    else:
        raise AssertionError("a path outside the run must be refused")


def test_rl0154_drop_readd_counts_a_reused_schema_as_not_added():
    """MEASURED (p45-b7500-stage2, 1.10.1 x 1.12.0 V2): a second drop_readd of `note`
    dropped back to [id, p, v], which the table already had as schema 1; Iceberg reused
    it, so the step added 1 schema, not 2. The first drop_readd adds 2."""
    from iceberg_compat.oracles.metadata_facts import check, observe

    def f(i, n, t="string", req=False):
        return {"id": i, "name": n, "type": t, "required": req}

    base = [f(1, "id", "int", True), f(2, "p"), f(3, "v", "int")]

    def md(schemas, current):
        return {"format-version": 2, "current-schema-id": current,
                "schemas": [{"schema-id": k, "type": "struct", "fields": v}
                            for k, v in enumerate(schemas)]}

    want = {"schemas_added_drop_then_add": {"dropped_ids": [5], "added": 1}}
    before = observe(md([base + [f(4, "note")], base, base + [f(5, "note")]], 2))
    after = observe(md([base + [f(4, "note")], base, base + [f(5, "note")],
                        base + [f(6, "note")]], 3))
    assert check(want, after, before=before)["passed"]

    first = {"schemas_added_drop_then_add": {"dropped_ids": [4], "added": 1}}
    b0 = observe(md([base + [f(4, "note")]], 0))
    a0 = observe(md([base + [f(4, "note")], base, base + [f(5, "note")]], 2))
    assert check(first, a0, before=b0)["passed"]
    # a reuse is not an excuse for a missing add
    assert not check(want, before, before=before)["passed"]
    # nor does it excuse an extra schema when nothing was reusable
    assert not check(first, after, before=b0)["passed"]


def test_rl0155_a_root_that_failed_on_an_unreachable_store_is_infra_not_fixture():
    """Recorded on p45b at 16:05 (object store OOM-killed): the REST server's own
    S3 client could not resolve the store. The preparation said nothing about the
    fixture, so it must not grade BLOCKED_FIXTURE."""
    from iceberg_compat.runner import execute
    prepared = {
        "prepared": False, "root_fixture": "base",
        "leftover_cleared": {"ok": True, "error": None},
        "root_causes": ["org.apache.iceberg.exceptions.ServiceFailureException: Server "
                        "error: SdkClientException: Received an UnknownHostException "
                        "when attempting to interact with a service. See cause for the "
                        "exact endpoint that is failing to resolve."],
        "stderr_tail": ["\tat py4j.Gateway.invoke(Gateway.java:282)"]}
    assert "host not resolvable" in execute.preparation_infra_failure(prepared)
    # a fixture that failed for its own reason stays a fixture result
    own = dict(prepared, root_causes=["org.apache.iceberg.exceptions.ValidationException: "
                                      "Cannot add field p as an identifier field"])
    assert execute.preparation_infra_failure(own) is None
    assert execute.preparation_infra_failure({"prepared": False}) is None


def _fake_logs(monkeypatch, logs: dict):
    from iceberg_compat.runner import execute
    monkeypatch.setattr(execute.compose, "logs", lambda c, tail=200: logs[c])


def test_rl0149_a_namespace_request_is_observed_through_the_catalog_database(monkeypatch):
    """NS.exists writes no REST log line; the catalog server's own SQL on its
    database is the signal. The harness's psql statements never count."""
    from iceberg_compat.runner import execute
    from iceberg_compat.services.state import StackContext
    ctx = StackContext(project="p", rest_url="u")
    jdbc = "2026-12-21 10:00:00 UTC [7] app=PostgreSQL JDBC Driver LOG:  execute <unnamed>: SELECT 1"
    psql = "2026-12-21 10:00:00 UTC [8] app=psql LOG:  statement: DELETE FROM iceberg_tables"
    logs = {ctx.rest_container: "a\nb", ctx.db_container: "\n".join([jdbc, psql])}
    _fake_logs(monkeypatch, logs)
    before = execute.request_marks(ctx)
    assert before == {"rest_log_lines": 2, "catalog_db_statements": 1}
    logs[ctx.db_container] += "\n" + jdbc          # the server ran SQL: a request
    ev = execute._observe_request_boundary(ctx, before)
    assert ev["request_observed_at_server"] is True
    assert ev["server_log_lines_added"] == 0 and ev["catalog_db_statements_added"] == 1
    assert ev["observed_by"] == ["catalog database statements"]


def test_rl0149_harness_sql_and_a_quiet_catalog_are_not_a_request(monkeypatch):
    from iceberg_compat.runner import execute
    from iceberg_compat.services.state import StackContext
    ctx = StackContext(project="p", rest_url="u")
    psql = "2026-12-21 10:00:00 UTC [8] app=psql LOG:  statement: SELECT count(*)"
    logs = {ctx.rest_container: "a", ctx.db_container: psql}
    _fake_logs(monkeypatch, logs)
    before = execute.request_marks(ctx)
    logs[ctx.db_container] += "\n" + psql            # only the harness's own psql
    ev = execute._observe_request_boundary(ctx, before)
    assert ev["request_observed_at_server"] is False and ev["observed_by"] == []


def test_rl0149_without_the_statement_log_the_channel_is_unavailable_not_zero(monkeypatch):
    """A stack whose Postgres does not log statements must not read as 'no request':
    the channel is None and only the REST log decides (the former behaviour)."""
    from iceberg_compat.runner import execute
    from iceberg_compat.services.state import StackContext
    ctx = StackContext(project="p", rest_url="u")
    logs = {ctx.rest_container: "a", ctx.db_container: "LOG:  database system is ready"}
    _fake_logs(monkeypatch, logs)
    before = execute.request_marks(ctx)
    assert before["catalog_db_statements"] is None
    logs[ctx.rest_container] += "\nGET /v1/namespaces/wg/tables/t"
    ev = execute._observe_request_boundary(ctx, before)
    assert ev["catalog_db_statements_added"] is None
    assert ev["request_observed_at_server"] is True and ev["observed_by"] == ["rest application log"]
    # the old integer mark still works
    assert execute._observe_request_boundary(ctx, 1)["request_observed_at_server"] is True


def test_rl0149_compose_turns_the_catalog_statement_log_on():
    text = (REPO / "infra/compose/docker-compose.yml").read_text()
    assert "log_statement=all" in text and "app=%a" in text


def test_a4536_operation_floor_only_appends_to_the_selection():
    """A-45-36: the floor keeps the first k picks exactly and adds the fewest
    histories that hold a floored operation; unexplored operations stay uncovered."""
    from types import SimpleNamespace as N
    from iceberg_compat.planner import coverage_search as cs

    def h(rank, *ops, patterns=()):
        return N(actions=[N(operation_id=o) for o in ops], patterns=list(patterns),
                 family_pairs=[], op_pairs=[], rank=rank)
    hs = [h(0, "WRITE.a", "MAINT.b", patterns=["maintenance"]), h(1, "WRITE.a", "READ.c"),
          h(2, "WRITE.a", "NS.set", "TABLE.list"), h(3, "WRITE.a", "NS.set"),
          h(4, "WRITE.a", "VIEW.drop")]
    plain = cs.select(list(hs), 1)
    floored = cs.select(list(hs), 1, floor_ops=("NS.set", "TABLE.list", "VIEW.drop",
                                                 "VIEW.never_explored"))
    assert floored[:1] == plain                     # unchanged prefix
    assert [x.rank for x in floored[1:]] == [2, 4]  # one history covers two floored ops
    assert cs.select(list(hs), 1, floor_ops=()) == plain


def test_a4536_the_stateful_floor_names_registered_operations():
    import csv
    from iceberg_compat.planner import stateful_suite
    ops = {r["operation_id"] for r in csv.DictReader(open(REPO / "spec/phase1/operations.csv"))}
    assert set(stateful_suite.FLOOR_OPS) <= ops and len(stateful_suite.FLOOR_OPS) == 24


def test_rl0156_update_cow_mor_model_adds_one_to_the_current_value():
    """RL-0156: `SET v = v + 1 WHERE id = 2` was modelled as v = 21 (right only for the
    seeded fixture's v = 20). After an earlier step set id 2's v to 200, Iceberg's
    correct 201 was graded FAIL_CORRECTNESS. The model must add 1 to the current value."""
    from iceberg_compat.adapters import registry
    from iceberg_compat.adapters.families import _dataplane as dp
    from iceberg_compat.planner.workloads import initial_state

    adapters = {a.operation_id: a for a in registry.discover()}
    seeded = initial_state(2, seeded=True)
    rows = [dict(r, v=200) if r["id"] == 2 else r for r in dp.rows_of(seeded)]
    rows.append({"id": 9, "p": "a", "v": None, "note": "n"})
    before = dp.with_rows(seeded, rows, "overwrite")
    for op in ("UPDATE.cow", "UPDATE.mor"):
        after = adapters[op].expected_effect(before, {}, "success").state.table.rows.as_dicts()
        by_id = {r["id"]: r["v"] for r in after}
        assert by_id[2] == 201, op
        assert by_id[9] is None, op
        assert {i: v for i, v in by_id.items() if i != 2} == {
            r["id"]: r["v"] for r in rows if r["id"] != 2}, op
        # the seeded fixture still yields 21
        base = adapters[op].expected_effect(seeded, {}, "success").state.table.rows.as_dicts()
        assert {r["id"]: r["v"] for r in base}[2] == 21, op
