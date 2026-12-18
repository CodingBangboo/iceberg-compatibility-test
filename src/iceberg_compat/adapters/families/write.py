"""WRITE family adapters.

Phase 3's ``InsertValues`` is unchanged (moved verbatim in Step 3). Phase 4 Batch A
adds every other WRITE.* operation as an `OpSpec` on the shared parameterised adapter
(`_dataplane.DataPlaneAdapter`): typed arguments, a fixture validated from
independent sources before use, an abstract effect, and an oracle that reads rows
from a fresh client and physical facts from object storage. Capability evidence is
``spec/capability/write.json``; expected rejections are
``spec/expected_rejections/write.json``.

``WRITE.conditional_overwrite`` is the DataFrame ``overwrite(condition)`` the inventory
names, one commit (D16). Phase 3's two-commit DELETE+INSERT emulation is now a
test-only fixture in ``tests/unit/_emulated_overwrite.py``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from .. import contracts
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq, _literal
from ._dataplane import (
    BRANCH_HEAD_LIMIT,
    BRANCH,
    COLS,
    EVOLVED_ROWS,
    SPARK_DOCS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    canon,
    current_summary,
    default_spec,
    fact,
    fq,
    fresh_reads,
    fx_branched,
    fx_evolved_partition,
    fx_partitioned,
    fx_sorted,
    main_rows,
    model_branched,
    model_evolved_partition,
    model_partitioned,
    physical,
    py_rows,
    refs_fact,
    row,
    rows_of,
    sort_order,
    values_sql,
    with_rows,
    with_snapshot,
)

FAMILY = "WRITE"


class InsertValues(BaseAdapter):
    """Gate 7: append."""

    operation_id = "WRITE.insert_values"
    minimum_format = 1
    tags = ("data_evolution",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        base = len(state.table.rows) + 1
        return [{"batch": 1, "start_id": base}]

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "append is supported on all in-scope formats",
            evidence="observed end-to-end in gate 2 and gate 3",
        )

    def _rows(self, state, args) -> list[dict]:
        start = int(args.get("start_id", len(state.table.rows) + 1))
        names = state.table.schema.names()
        row = {"id": start, "p": "b", "v": start * 10, "note": f"r{start}"}
        return [{k: row.get(k) for k in names}]

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        table = state.table
        table = replace(table, rows=table.rows.append(self._rows(state, args)))
        table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        return Effect(state.with_table(table))

    def compile(self, state, args, actor) -> list[str]:
        rows = self._rows(state, args)
        values = ", ".join(
            "(" + ", ".join(_literal(r[k]) for k in state.table.schema.names()) + ")"
            for r in rows
        )
        return [f"INSERT INTO {_fq(state)} VALUES {values}"]


# ----------------------------------------------------------------------------
# Batch A specs
# ----------------------------------------------------------------------------

DOC_WRITES = SPARK_DOCS["writes"]
DOC_DF = SPARK_DOCS["writes"] + "#writing-with-dataframes"
NEW_ROWS = (row(5, "c", 50, "n5"), row(6, "a", 60, None))
OVERWRITE_ROW = row(90, "b", 900, "overwritten")


def appended(rows) -> callable:
    def effect(state, args):
        return with_rows(state, rows_of(state) + [dict(r) for r in rows], "append")
    return effect


def _claim(what: str, doc: str = DOC_WRITES) -> dict:
    return {"claim": f"{what} is documented Iceberg/Spark behaviour", "evidence": doc}


PARTITIONED = Fixture("partitioned", fx_partitioned, model_partitioned)
EVOLVED_PARTITION = Fixture("evolved_partition", fx_evolved_partition, model_evolved_partition)
BRANCHED = Fixture("branched", fx_branched, model_branched)
WAP = Fixture("branched+wap", lambda fr: fx_branched(fr, wap=True), model_branched)
def model_sorted(state, args):
    """Phase 4.5 (RL-0141): fx_sorted runs ``WRITE ORDERED BY v`` (default order v ASC,
    nulls first; metadata only, no snapshot). Without this model the planner's state
    kept no sort order, and the next step's metadata oracle saw an unmodelled one."""
    from ._evolution import set_sort_order
    from .sort import _parse, _sort_fields
    return state.with_table(set_sort_order(state.table, _sort_fields(state, _parse("v"))))


SORTED = Fixture("sorted", fx_sorted, model_sorted)


def _set_props(props: dict) -> Fixture:
    def run(fr):
        clause = ", ".join(f"'{k}'='{v}'" for k, v in sorted(props.items()))
        if not fr.run([f"ALTER TABLE {fq(fr.state)} SET TBLPROPERTIES ({clause})"],
                      "table properties"):
            return False
        meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
        for key, value in props.items():
            fr.check(f"property {key}", (meta.get("properties") or {}).get(key) == value,
                     value, (meta.get("properties") or {}).get(key))
        return not fr.failed
    return Fixture("props:" + ",".join(f"{k}={v}" for k, v in sorted(props.items())), run)


def _branch_rows(tag: str, rows_fn):
    """A fresh read of branch ``ba_b1`` and of ``main``: the branch moves, main does not."""
    def oracle(op, obs):
        before_rows = rows_of(op.before)  # main == branch when the fixture created it
        fresh_reads(op, obs, [
            (tag, f"{fq(op.after)} VERSION AS OF '{BRANCH}'", COLS, rows_fn(before_rows)),
            ("main", fq(op.after), COLS, before_rows),
        ])
        refs_fact(op, obs, moved=[BRANCH], fixed=["main"])
    return oracle


def _files_partitioned(op, obs):
    """Hash/none distribution: every new data file sits under exactly one partition."""
    from ._dataplane import _diff, file_kinds
    _, _meta, new = _diff(op)
    paths = [k.split("/data/", 1)[-1] for k in new["data"]]
    values = sorted({p.split("/", 1)[0] for p in paths})
    want = sorted({f"p={r['p']}" for r in NEW_ROWS})
    obs.add("new data files lie under their partition (object storage)", want, values)


def _sort_order_fact(op, obs):
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    obs.add("sort order v ASC retained (metadata.json)", [["v", "asc"]], sort_order(meta))


def _summary_reconciles(op, obs):
    """The committed summary reconciles with the listing and the model (WRITE.snapshot_summary)."""
    from ._dataplane import _diff
    _, meta, new = _diff(op)
    summary = current_summary(meta)
    obs.evidence["summary"] = summary
    obs.add("summary.operation", "append", summary.get("operation"))
    obs.add("summary.added-records equals rows written", str(len(NEW_ROWS)),
            summary.get("added-records"))
    obs.add("summary.added-data-files equals new data files in storage",
            str(len(new["data"])), summary.get("added-data-files"))
    obs.add("summary.total-records equals the model", str(len(op.after.table.rows)),
            summary.get("total-records"))


def _property_fact(key: str, value: str):
    def oracle(op, obs):
        meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
        obs.add(f"property {key} persisted (metadata.json)", value,
                (meta.get("properties") or {}).get(key))
    return oracle


def _df_append(rows) -> callable:
    return lambda s, a: [
        f"df = spark.createDataFrame({py_rows(rows)}, BASE_SCHEMA)",
        f"df.writeTo('{fq(s)}').append()",
    ]


def _new_table(name: str):
    def effect(state, args):
        return state  # the target table is the auxiliary table, not wg.t
    return effect


def _aux_rows(name: str, rows_fn, cols=COLS):
    def oracle(op, obs):
        fresh_reads(op, obs, [(name, f"{op.after.namespace}.{name}", cols,
                               rows_fn(op))])
    return oracle


def _aux_absent(name: str) -> Fixture:
    from ._dataplane import fx_absent_tables
    return Fixture(f"absent:{name}", lambda fr: fx_absent_tables(fr, [name]))


def _aux_meta(name: str, label: str, expected, actual):
    def oracle(op, obs):
        meta = op.probe.metadata(op.after.namespace, name)
        obs.add(label, expected(op), actual(meta) if meta is not None else "<absent>")
    return oracle


def _uuid_of(name: str):
    def oracle(op, obs):
        before = (op.fixture.get("captured") or {}).get("target") or {}
        meta = op.probe.metadata(op.after.namespace, name) or {}
        obs.add(f"{name}: same table UUID as before (replace keeps identity)",
                before.get("uuid"), meta.get("table-uuid"))
    return oracle


def _history_retained(op, obs):
    before = (op.fixture.get("captured") or {}).get("target") or {}
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    now = [s.get("snapshot-id") for s in meta.get("snapshots") or []]
    obs.add("prior snapshots retained after replace (metadata.json)", True,
            set(before.get("snapshot_ids") or []) <= set(now))
    obs.add("a new current snapshot after replace", True,
            meta.get("current-snapshot-id") not in (before.get("snapshot_ids") or []))


REPLACEMENT = (row(70, "r", 700, "replaced"), row(71, "r", 710, None))


def _fixture_rows(state) -> list[dict]:
    """The rows `EVOLVED_PARTITION` appended (the newest ones, in the new spec)."""
    return rows_of(state)[-len(EVOLVED_ROWS):]


def _spec0_rows(state) -> list[dict]:
    return rows_of(state)[:-len(EVOLVED_ROWS)]


#: D19: replace() / createOrReplace() reset what the model does not track.
_REPLACE_LIMIT = contracts.reason(
    "REPLACE_RESETS", "the replacement's schema comes from the DataFrame (BASE_SCHEMA "
    "nullability), and its partition spec and sort order are reset")
DF_CREATED = "ba_dfcreate"


SPECS = (
    OpSpec(
        "WRITE.insert_select",
        lambda s, a: [f"INSERT INTO {fq(s)} SELECT id + 100, p, v, note FROM {fq(s)} WHERE p = 'a'"],
        lambda s, a: with_rows(s, rows_of(s) + [dict(r, id=r["id"] + 100) for r in rows_of(s)
                                                if r["p"] == "a"], "append"),
        (main_rows(), physical("append")), minimum_format=1,
        tags=("data_evolution",), **_claim("INSERT INTO ... SELECT"),
    ),
    OpSpec(
        "WRITE.append_df", _df_append(NEW_ROWS), appended(NEW_ROWS),
        (main_rows(), physical("append")), minimum_format=1, dataframe=True,
        tags=("data_evolution",), **_claim("DataFrameWriterV2 append", DOC_DF),
    ),
    OpSpec(
        "WRITE.append_reordered",
        lambda s, a: [f"INSERT INTO {fq(s)} (note, v, p, id) VALUES ('n5', 50, 'c', 5)"],
        appended((row(5, "c", 50, "n5"),)), (main_rows(), physical("append")),
        minimum_format=1, **_claim("INSERT with a reordered column list (name-based mapping)"),
    ),
    OpSpec(
        "WRITE.append_null",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES (5, NULL, NULL, NULL)"],
        appended((row(5, None, None, None),)), (main_rows(), physical("append")),
        minimum_format=1, **_claim("appending nulls to optional columns"),
    ),
    OpSpec(
        "WRITE.append_duplicate",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES (1, 'a', 10, 'x'), (1, 'a', 10, 'x')"],
        appended((row(1, "a", 10, "x"), row(1, "a", 10, "x"))),
        (main_rows(), physical("append")), minimum_format=1,
        **_claim("duplicate rows are retained (no primary-key enforcement)"),
    ),
    OpSpec(
        "WRITE.append_empty",
        lambda s, a: [f"INSERT INTO {fq(s)} SELECT * FROM {fq(s)} WHERE false"],
        # Rows unchanged. Whether a no-op snapshot is committed is left open by the
        # inventory ("allow documented no-op snapshot behavior"), so it is not asserted.
        lambda s, a: s, (main_rows(),), minimum_format=1,
        **_claim("appending an empty input"),
    ),
    OpSpec(
        "WRITE.append_invalid_required",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES (NULL, 'a', 1, 'null id')"],
        None, (), outcome="reject", minimum_format=1,
        evidence="spec/phase1/operations.json: 'Reject; no visible data commit'",
    ),
    OpSpec(
        "WRITE.append_bad_type",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES ('not-an-int', 'a', 1, 'bad')"],
        None, (), outcome="reject", minimum_format=1,
        evidence="spec/phase1/operations.json: 'Reject; no partial append' (ANSI store assignment)",
    ),
    OpSpec(
        "WRITE.static_overwrite_all",
        lambda s, a: ["SET spark.sql.sources.partitionOverwriteMode=static",
                      f"INSERT OVERWRITE {fq(s)} VALUES {values_sql([OVERWRITE_ROW])}"],
        lambda s, a: with_rows(s, [dict(OVERWRITE_ROW)], "overwrite"),
        (main_rows(), physical("overwrite")), fixture=PARTITIONED, minimum_format=1,
        **_claim("static INSERT OVERWRITE of the whole table"),
    ),
    OpSpec(
        "WRITE.static_overwrite_partition",
        lambda s, a: ["SET spark.sql.sources.partitionOverwriteMode=static",
                      f"INSERT OVERWRITE {fq(s)} PARTITION (p = 'a') SELECT 91, 910, 'pa'"],
        lambda s, a: with_rows(s, [r for r in rows_of(s) if r["p"] != "a"]
                               + [row(91, "a", 910, "pa")], "overwrite"),
        (main_rows(), physical("overwrite")), fixture=PARTITIONED, minimum_format=1,
        **_claim("static INSERT OVERWRITE ... PARTITION"),
    ),
    OpSpec(
        "WRITE.dynamic_overwrite",
        lambda s, a: ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
                      f"INSERT OVERWRITE {fq(s)} VALUES (92, 'a', 920, 'dyn')"],
        lambda s, a: with_rows(s, [r for r in rows_of(s) if r["p"] != "a"]
                               + [row(92, "a", 920, "dyn")], "overwrite"),
        (main_rows(), physical("overwrite")), fixture=PARTITIONED, minimum_format=1,
        **_claim("dynamic partition overwrite"),
    ),
    OpSpec(
        "WRITE.dynamic_empty",
        lambda s, a: ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
                      f"INSERT OVERWRITE {fq(s)} SELECT * FROM {fq(s)} WHERE false"],
        lambda s, a: s, (main_rows(),), fixture=PARTITIONED, minimum_format=1,
        **_claim("dynamic overwrite with an empty input replaces no partition"),
    ),
    OpSpec(
        "WRITE.conditional_outside",
        lambda s, a: [
            f"df = spark.createDataFrame({py_rows([row(93, 'a', 930, 'outside')])}, BASE_SCHEMA)",
            "from pyspark.sql.functions import col",
            f"df.writeTo('{fq(s)}').overwrite(col('p') == 'b')",
        ],
        # DataFrameWriterV2.overwrite(condition) is "overwrite rows matching the given
        # filter condition with the contents of the data frame"; it states no
        # requirement that the new rows match, so the documented outcome is: p='b'
        # rows gone, the new row appended. A rejection would be graded as unpredicted.
        lambda s, a: with_rows(s, [r for r in rows_of(s) if r["p"] != "b"]
                               + [row(93, "a", 930, "outside")], "overwrite"),
        (main_rows(), physical("overwrite")), minimum_format=1, dataframe=True,
        **_claim("DataFrameWriterV2 overwrite(condition)", DOC_DF),
    ),
    OpSpec(
        "WRITE.multi_spec_overwrite",
        lambda s, a: ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
                      f"INSERT OVERWRITE {fq(s)} VALUES (94, 'a', 940, 'ms')"],
        # Dynamic overwrite replaces the touched partition OF THE CURRENT SPEC: the
        # spec-1 file for p='a' (the fixture's row 5) is replaced; every row written
        # before the fixture is in spec 0 (the fixture needs an unpartitioned table)
        # and is a different partition tuple, so it is not touched. D19: the model
        # selects the fixture's own rows (the last ones appended) rather than "id >= 5",
        # which held only at the base root.
        lambda s, a: with_rows(s, _spec0_rows(s) + [r for r in _fixture_rows(s) if r["p"] != "a"]
                               + [row(94, "a", 940, "ms")], "overwrite"),
        (main_rows(),), fixture=EVOLVED_PARTITION, minimum_format=1,
        **_claim("dynamic overwrite after partition evolution (current-spec partitions)"),
    ),
    OpSpec(
        "WRITE.df_create",
        lambda s, a: [
            f"df = spark.createDataFrame({py_rows(NEW_ROWS)}, BASE_SCHEMA)",
            f"df.writeTo('{s.namespace}.{DF_CREATED}').using('iceberg')"
            f".tableProperty('format-version', '{s.table.format_version or 2}')"
            f".partitionedBy(df.p).create()",
        ],
        lambda s, a: s,
        (_aux_rows(DF_CREATED, lambda op: [dict(r) for r in NEW_ROWS]),
         _aux_meta(DF_CREATED, "created spec is identity(p) (metadata.json)",
                   lambda op: [{"source": "p", "transform": "identity"}],
                   default_spec),
         _aux_meta(DF_CREATED, "created at the requested format",
                   lambda op: op.after.table.format_version or 2,
                   lambda m: m.get("format-version"))),
        fixture=_aux_absent(DF_CREATED), minimum_format=1, dataframe=True,
        **_claim("DataFrameWriterV2 create", DOC_DF),
    ),
    OpSpec(
        "WRITE.df_replace",
        lambda s, a: [
            f"df = spark.createDataFrame({py_rows(REPLACEMENT)}, BASE_SCHEMA)",
            f"df.writeTo('{fq(s)}').using('iceberg').replace()",
        ],
        lambda s, a: with_rows(s, [dict(r) for r in REPLACEMENT], "overwrite"),
        (main_rows(), _uuid_of("t"), _history_retained), minimum_format=1, dataframe=True,
        successor_limitation=_REPLACE_LIMIT,
        **_claim("DataFrameWriterV2 replace", DOC_DF),
    ),
    OpSpec(
        "WRITE.df_create_or_replace",
        lambda s, a: [
            f"df = spark.createDataFrame({py_rows(REPLACEMENT)}, BASE_SCHEMA)",
            f"df.writeTo('{fq(s)}').using('iceberg').createOrReplace()",
        ],
        lambda s, a: with_rows(s, [dict(r) for r in REPLACEMENT], "overwrite"),
        (main_rows(), _uuid_of("t"), _history_retained), minimum_format=1, dataframe=True,
        successor_limitation=_REPLACE_LIMIT,
        **_claim("DataFrameWriterV2 createOrReplace", DOC_DF),
    ),
    OpSpec(
        "WRITE.branch_insert",
        lambda s, a: [f"INSERT INTO {fq(s)}.branch_{BRANCH} VALUES {values_sql(NEW_ROWS)}"],
        lambda s, a: s,  # main is unchanged
        (_branch_rows("branch", lambda rows: rows + [dict(r) for r in NEW_ROWS]),),
        fixture=BRANCHED, minimum_format=1,
        **_claim("SQL INSERT into a branch identifier", SPARK_DOCS["branching"]),
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
    OpSpec(
        "WRITE.branch_df",
        lambda s, a: [
            f"df = spark.createDataFrame({py_rows(NEW_ROWS)}, BASE_SCHEMA)",
            f"df.writeTo('{fq(s)}.branch_{BRANCH}').append()",
        ],
        lambda s, a: s,
        (_branch_rows("branch", lambda rows: rows + [dict(r) for r in NEW_ROWS]),),
        fixture=BRANCHED, minimum_format=1, dataframe=True,
        **_claim("DataFrame append to a branch identifier", SPARK_DOCS["branching"]),
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
    OpSpec(
        "WRITE.branch_wap",
        lambda s, a: [f"SET spark.wap.branch={BRANCH}",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        lambda s, a: s,
        (_branch_rows("branch", lambda rows: rows + [dict(r) for r in NEW_ROWS]),),
        fixture=WAP, minimum_format=1,
        **_claim("write-audit-publish to a branch (spark.wap.branch)", SPARK_DOCS["branching"]),
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
    OpSpec(
        "WRITE.file_parquet",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.format.default'='parquet')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append:parquet")), minimum_format=1,
        **_claim("write.format.default=parquet", SPARK_DOCS["config"]),
    ),
    OpSpec(
        "WRITE.file_avro",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.format.default'='avro')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append:avro")), minimum_format=1,
        **_claim("write.format.default=avro", SPARK_DOCS["config"]),
    ),
    OpSpec(
        "WRITE.file_orc",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.format.default'='orc')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append:orc")), minimum_format=1,
        **_claim("write.format.default=orc", SPARK_DOCS["config"]),
    ),
    OpSpec(
        "WRITE.distribution_none",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.distribution-mode'='none')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append"), _files_partitioned),
        fixture=PARTITIONED, minimum_format=1,
        **_claim("write.distribution-mode=none", SPARK_DOCS["writes"] + "#writing-distribution-modes"),
    ),
    OpSpec(
        "WRITE.distribution_hash",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.distribution-mode'='hash')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append"), _files_partitioned),
        fixture=PARTITIONED, minimum_format=1,
        **_claim("write.distribution-mode=hash", SPARK_DOCS["writes"] + "#writing-distribution-modes"),
    ),
    OpSpec(
        "WRITE.distribution_range",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.distribution-mode'='range')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), physical("append"), _sort_order_fact),
        fixture=SORTED, minimum_format=1,
        **_claim("write.distribution-mode=range with a sort order", SPARK_DOCS["writes"] + "#writing-distribution-modes"),
    ),
    OpSpec(
        "WRITE.file_size",
        lambda s, a: [f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.target-file-size-bytes'='1048576')",
                      f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        # Exact rows only; the size is a target, not a correctness guarantee.
        appended(NEW_ROWS), (main_rows(), _property_fact("write.target-file-size-bytes", "1048576")),
        minimum_format=1, **_claim("write.target-file-size-bytes", SPARK_DOCS["config"]),
    ),
    OpSpec(
        "WRITE.snapshot_summary",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES {values_sql(NEW_ROWS)}"],
        appended(NEW_ROWS), (main_rows(), _summary_reconciles), minimum_format=1,
        **_claim("snapshot summary metrics", "https://iceberg.apache.org/spec/#snapshots"),
    ),
)


#: The DataFrame-API execution of WRITE.conditional_overwrite (``overwrite(condition)``,
#: one OverwriteByExpression commit): the operation the inventory names. Registered by
#: decision D16 (user, 2026-12-16). The Phase 3 emulation (DELETE then INSERT, two
#: commits) moved to tests/unit/_emulated_overwrite.py as a test-only fixture.
CONDITIONAL_OVERWRITE_DF = OpSpec(
    "WRITE.conditional_overwrite",
    lambda s, a: [
        f"df = spark.createDataFrame({py_rows([OVERWRITE_ROW])}, BASE_SCHEMA)",
        "from pyspark.sql.functions import col",
        f"df.writeTo('{fq(s)}').overwrite(col('p') == 'b')",
    ],
    lambda s, a: with_rows(s, [r for r in rows_of(s) if r["p"] != "b"]
                           + [dict(OVERWRITE_ROW)], "overwrite"),
    (main_rows(), physical("overwrite")), minimum_format=1, dataframe=True,
    tags=("data_evolution",),
)


#: D16's real DataFrame adapter. It names column `p`, which the search can rename or
#: drop (KeyError: 'p', RL-0041); since D19 its base-column contract (SCHEMA_BINDING)
#: keeps it out of exactly those states instead of out of the search.
_CONDITIONAL_OVERWRITE = DataPlaneAdapter(CONDITIONAL_OVERWRITE_DF)

DISPOSITIONS: tuple[Disposition, ...] = ()

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    InsertValues(),
    _CONDITIONAL_OVERWRITE,
) + tuple(DataPlaneAdapter(spec) for spec in SPECS)
