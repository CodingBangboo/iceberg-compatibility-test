"""Adapter defects found by Step 5's representative atomic validation (live runs).

RL-0051: the spark-sql CLI prints ``SHOW TABLES`` as bare table names, one per line
(Spark's Hive-style result formatting of ShowTablesExec), not as tab-separated
namespace/tableName/isTemporary rows. MEASURED on clients 1.10.1 and 1.12.0 against
server 1.12.0: stdout was ``'tb\\n'`` for one table, while ``SHOW VIEWS`` printed
``'s5probe\\tv1\\tfalse\\n'``. CAT.pagination and TABLE.list parsed only the
tab-separated form, so a correct listing read as empty (FAIL_CORRECTNESS in
run-s5-representative). Neither adapter had run live before Step 5.
"""

from __future__ import annotations

from iceberg_compat.adapters.families import _special as sp
from iceberg_compat.adapters.families import cat
from iceberg_compat.adapters.families.table import parse_show_tables, show_tables_names
from iceberg_compat.planner.workloads import initial_state

CLI_STDOUT = "t0\nt1\nt2\nt3\nt4\n"  # measured form (run-s5-representative)


def _rows(stdout: str) -> list[list[str]]:
    return [line.split("\t") for line in stdout.splitlines() if line.strip()]


def test_show_tables_bare_names_are_read():
    assert show_tables_names(_rows(CLI_STDOUT)) == ["t0", "t1", "t2", "t3", "t4"]
    assert parse_show_tables(_rows("t\nt_aux\n")) == [{"table": "t"}, {"table": "t_aux"}]


def test_show_tables_three_column_form_still_read_and_filtered_by_namespace():
    rows = [["p4e_page", "t0", "false"], ["other", "x", "false"]]
    assert show_tables_names(rows) == ["t0", "x"]
    assert show_tables_names(rows, "p4e_page") == ["t0"]


def test_pagination_oracle_accepts_the_cli_form_and_still_catches_errors(monkeypatch):
    adapter = cat.Pagination()
    tables = adapter.tables()
    monkeypatch.setattr(sp, "catalog_names", lambda ctx, ns: {"readable": True,
                                                               "tables": tables})
    state = initial_state(2, seeded=True)
    ok = sp.SurfaceResult(0, CLI_STDOUT, "", [], {"rows": _rows(CLI_STDOUT)})
    assert adapter.verify_success(None, state, {}, ok, "cp")["match"] is True
    # Negative controls: mutation, a missing table, a duplicate.
    assert adapter.verify_success(None, state, {}, ok, "cp", mutate=True)["match"] is False
    short = sp.SurfaceResult(0, "", "", [], {"rows": _rows("t0\nt1\n")})
    assert adapter.verify_success(None, state, {}, short, "cp")["match"] is False
    dup = sp.SurfaceResult(0, "", "", [], {"rows": _rows(CLI_STDOUT + "t0\n")})
    assert adapter.verify_success(None, state, {}, dup, "cp")["match"] is False


def test_pagination_run_surface_keeps_lines_without_a_tab(monkeypatch):
    class Run:
        returncode, stdout, stderr = 0, CLI_STDOUT, ""

    monkeypatch.setattr(sp, "run_sql", lambda *a, **k: Run())
    result = cat.Pagination().run_surface(None, None, {}, [], "cp")
    assert result.evidence["rows"] == [[f"t{i}"] for i in range(5)]


def test_mig_history_fixture_controls_its_file_layout(monkeypatch):
    """RL-0054: one data file per fixture commit, or the 'data_files_in_storage'
    check depends on Spark's task split (3 files for 2 commits on client 1.10.1)."""
    from iceberg_compat.adapters.families import mig

    captured: list[str] = []

    class Stop(Exception):
        pass

    def run_sql(ctx, jars, statements, **kwargs):
        captured.extend(statements)
        raise Stop

    monkeypatch.setattr(sp, "run_sql", run_sql)
    monkeypatch.setattr(sp, "list_prefix", lambda ctx, prefix: [])
    adapter = next(a for a in mig.ADAPTERS if a.operation_id == "MIG.rewrite_path_full")
    try:
        adapter.prepare_surface(None, initial_state(2, seeded=True), {}, "cp")
    except Stop:
        pass
    inserts = [s for s in captured if s.startswith("INSERT INTO")]
    assert len(inserts) == len(mig.SOURCE_BATCHES)
    assert all("COALESCE(1)" in s for s in inserts), inserts


def test_mig_history_fixture_ignores_objects_of_an_earlier_run(monkeypatch):
    """RL-0056: DROP TABLE does not purge and the table is re-created at the same
    location, so an earlier run's data files stay under the prefix (MEASURED:
    run-s5-postfix listed 5 files, 2 of them from this fixture)."""
    from iceberg_compat.adapters.families import mig

    old = ["wg/p4e_rewrite_path_full/data/old-1.parquet",
           "wg/p4e_rewrite_path_full/data/old-2.parquet"]
    new = ["wg/p4e_rewrite_path_full/data/new-1.parquet",
           "wg/p4e_rewrite_path_full/data/new-2.parquet"]
    monkeypatch.setattr(sp, "list_prefix", lambda ctx, prefix: sorted(old + new))
    monkeypatch.setattr(sp, "entry_with_metadata", lambda ctx, ns, name: {
        "metadata_location": "m2", "metadata": {"snapshots": [{"snapshot-id": 1},
                                                              {"snapshot-id": 2}]}})
    adapter = next(a for a in mig.ADAPTERS if a.operation_id == "MIG.rewrite_path_full")
    state = initial_state(2, seeded=True)
    ok = adapter.validate_fixture(None, state, {"preexisting_data_objects": old}, "cp")
    assert ok["match"] is True and ok["data_objects"] == new
    try:
        adapter.validate_fixture(None, state, {"preexisting_data_objects": []}, "cp")
        raise AssertionError("leftover objects must fail validation without the baseline")
    except mig.FixtureInvalid:
        pass


def test_table_list_expectation_excludes_views():
    """RL-0057: SHOW TABLES excludes views; iceberg_tables holds both."""
    from iceberg_compat.adapters.families import table

    class Probe:
        def table_names(self, ns):
            return {"t", "ba_other"}

        def tables(self, ns):  # what the catalog DB holds, views included
            return {"t", "ba_other", "p4e_describe"}

    class Op:
        probe = Probe()
        after = initial_state(2, seeded=True)

    assert table._list_expected(Op()) == [{"table": "ba_other"}, {"table": "t"}]
