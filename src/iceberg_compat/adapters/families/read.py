"""READ family adapters.

Phase 3's ``ReadScan`` is unchanged. Phase 4 Batch A adds every other READ.*
operation as an `OpSpec` on the shared parameterised adapter
(`_dataplane.DataPlaneAdapter`). A read's oracle is its own output (the client under
test's answer) compared with the abstract model, plus "the read committed nothing".
Capability evidence is ``spec/capability/read.json``; expected rejections are
``spec/expected_rejections/read.json``.

``READ.snapshot_id_sql`` (``ReadTaggedSnapshot``): Phase 3 bound it to a ref name and
compiled ``VERSION AS OF '<ref>'``, a tag/branch read, not the inventory's "time
travel by snapshot ID" (RL-A-005). Its binding and search participation are kept;
the statement now uses the ref's snapshot **id**, resolved at run time from
metadata.json in object storage. Its atomic probe reads the base root's first
snapshot by id.
"""

from __future__ import annotations

import struct
from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq
from ._dataplane import (
    AUX_NESTED,
    AUX_TYPED,
    BRANCH,
    COLS,
    EVOLVED_ROWS,
    NESTED_ROWS,
    SPARK_DOCS,
    TAG,
    TAGGED_EXTRA,
    TYPED_COLS,
    TYPED_ROWS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    default_spec,
    fq,
    fx_branched,
    fx_evolved_partition,
    fx_evolved_schema,
    fx_expired,
    fx_format_files,
    fx_history,
    fx_nested,
    fx_tagged,
    fx_typed,
    model_branched,
    model_evolved_partition,
    model_evolved_schema,
    model_tagged,
    no_commit,
    own_rows,
    row,
    rows_of,
    values_sql,
    with_rows,
    with_snapshot,
)

FAMILY = "READ"

DOC = SPARK_DOCS["queries"]


class ReadScan(BaseAdapter):
    operation_id = "READ.scan"
    minimum_format = 1
    tags = ("data_evolution",)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "full scan is the baseline read",
            evidence="observed end-to-end in gate 2",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..spark import json_row

        return [f"SELECT {json_row(*state.table.schema.names())} FROM {_fq(state)}"]


# ----------------------------------------------------------------------------
# Batch A specs
# ----------------------------------------------------------------------------

def jrow(*cols: str) -> str:
    return f"to_json(struct({', '.join(cols)}), map('ignoreNullFields', 'false'))"


def without_tagged_extra(rows: list[dict]) -> list[dict]:
    """The rows at the ref: everything but the ONE row the fixture wrote after it
    (RL-0152: matched on every base column, never on the id alone, which a root may
    reuse)."""
    keys = ("id", "p", "v", "note")
    out = list(rows)
    for i in range(len(out) - 1, -1, -1):
        if all(out[i].get(k) == TAGGED_EXTRA[k] for k in keys):
            del out[i]
            break
    return out


def jnamed(**exprs: str) -> str:
    inner = ", ".join(f"'{k}', {v}" for k, v in exprs.items())
    return f"to_json(named_struct({inner}), map('ignoreNullFields', 'false'))"


def _project(rows, cols):
    return [{c: r.get(c) for c in cols} for r in rows]


#: The base root's two commits (``planner.workloads.BASE_COMMIT_BATCHES``; imported
#: lazily there would be circular, so `test_batch_a` pins that they are equal).
FIRST_BATCH = [row(1, "a", 10, "x"), row(2, "a", 20, None)]
SECOND_BATCH = [row(3, "b", 30, "z"), row(4, "b", 40, "w")]
APPENDED = row(5, "c", 50, "inc")


def _case_sensitive_expected(op) -> list[dict]:
    """Phase 4.5 (RL-0144): from the table's current rows, not the base rows; an earlier
    step (e.g. MERGE.combined) may have removed id 2 or changed id 1."""
    rows = rows_of(op.after)
    return ([{"mode": "insensitive", "a": r["id"], "b": r.get("note")}
             for r in rows if r.get("id") == 1]
            + [{"mode": "sensitive", "a": r["id"], "b": r.get("note")}
               for r in rows if r.get("id") == 2])


def _read_spec(op_id, statements, expected, fixture=None, *, claim, doc=DOC,
               minimum_format=1, dataframe=False, extra=()) -> OpSpec:
    return OpSpec(op_id, statements, lambda s, a: s,
                  (own_rows(expected), no_commit) + tuple(extra),
                  fixture=fixture or Fixture("none", lambda fr: True),
                  minimum_format=minimum_format, claim=claim, evidence=doc,
                  dataframe=dataframe, tags=("historical_state",)
                  if "snapshot" in op_id or "tag" in op_id or "branch" in op_id else ())


HISTORY = Fixture("history", fx_history)
TYPED = Fixture("typed", fx_typed)
NESTED = Fixture("nested", fx_nested)
EVOLVED_PARTITION = Fixture("evolved_partition", fx_evolved_partition, model_evolved_partition)
EVOLVED_SCHEMA = Fixture("evolved_schema", fx_evolved_schema, model_evolved_schema)
TAGGED = Fixture("tagged", fx_tagged, model_tagged)
EXPIRED = Fixture("expired", fx_expired)


def _diverged(fr) -> bool:
    """A branch at the current snapshot, then a main-only commit: branch != main."""
    if not fx_branched(fr):
        return False
    fr.state = model_branched(fr.state, fr.args)
    return fr.run([f"INSERT INTO {fq(fr.state)} VALUES {values_sql([TAGGED_EXTRA])}"],
                  "diverge main from the branch")


def _model_diverged(state, args):
    state = model_branched(state, args)
    return with_rows(state, rows_of(state) + [dict(TAGGED_EXTRA)], "append")


BRANCH_DIVERGED = Fixture("branched+main_diverged", _diverged, _model_diverged)


def _bucket_partitioned(fr) -> bool:
    t = fq(fr.state)
    if not fr.run([f"ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id)",
                   f"INSERT OVERWRITE {t} SELECT * FROM {t}"], "hidden bucket partition"):
        return False
    meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
    spec = default_spec(meta)
    fr.check("default spec is bucket[2](id) (metadata.json)",
             spec == [{"source": "id", "transform": "bucket[2]"}],
             [{"source": "id", "transform": "bucket[2]"}], spec)
    return not fr.failed


def _model_bucket(state, args):
    from ._dataplane import add_partition_field
    return with_snapshot(add_partition_field(state, "id", "bucket[2]"), "overwrite")


BUCKETED = Fixture("partitioned(bucket[2](id))", _bucket_partitioned, _model_bucket)


def _append_history(extra_kind: str):
    """Three snapshots: the base root's two appends, then one more commit."""
    def run(fr):
        if not fx_history(fr):
            return False
        t = fq(fr.state)
        statement = (f"INSERT INTO {t} VALUES {values_sql([APPENDED])}" if extra_kind == "append"
                     else f"DELETE FROM {t} WHERE p = 'a'")
        if not fr.run([statement], f"third snapshot ({extra_kind})"):
            return False
        meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
        snaps = meta.get("snapshots") or []
        ops = [(s.get("summary") or {}).get("operation") for s in snaps]
        want = ["append", "append", extra_kind if extra_kind == "append" else "delete"]
        fr.check("snapshot operations (metadata.json)", ops == want, want, ops)
        if len(snaps) == 3:
            fr.bindings["snap2"] = str(snaps[1].get("snapshot-id"))
        return not fr.failed

    def model(state, args):
        if extra_kind == "append":
            return with_rows(state, rows_of(state) + [dict(APPENDED)], "append")
        return with_rows(state, [r for r in rows_of(state) if r["p"] != "a"], "delete")
    return Fixture(f"history+{extra_kind}", run, model)


# --- Iceberg partition transforms, implemented from the spec (independent oracle) ---

def _murmur3_32(data: bytes, seed: int = 0) -> int:
    c1, c2 = 0xCC9E2D51, 0x1B873593
    h = seed & 0xFFFFFFFF
    n = len(data) // 4
    for i in range(n):
        k = struct.unpack_from("<I", data, i * 4)[0]
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        k = (k * c2) & 0xFFFFFFFF
        h ^= k
        h = ((h << 13) | (h >> 19)) & 0xFFFFFFFF
        h = (h * 5 + 0xE6546B64) & 0xFFFFFFFF
    tail = data[n * 4:]
    k = 0
    if len(tail) >= 3:
        k ^= tail[2] << 16
    if len(tail) >= 2:
        k ^= tail[1] << 8
    if len(tail) >= 1:
        k ^= tail[0]
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        k = (k * c2) & 0xFFFFFFFF
        h ^= k
    h ^= len(data)
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    return h - (1 << 32) if h & 0x80000000 else h


def iceberg_bucket(value, n: int):
    """Spec "Bucket Transform Details": int/long hash the 8-byte little-endian long."""
    if value is None:
        return None
    data = struct.pack("<q", value) if isinstance(value, int) else str(value).encode("utf-8")
    return (_murmur3_32(data) & 0x7FFFFFFF) % n


def iceberg_truncate(value, width: int):
    if value is None:
        return None
    if isinstance(value, int):
        return value - (((value % width) + width) % width)
    return str(value)[:width]


def _years_months(date: str | None):
    if date is None:
        return None, None
    y, m, _ = (int(x) for x in date.split("-"))
    return y - 1970, (y - 1970) * 12 + (m - 1)


def _system_functions_expected(op):
    out = []
    for r in TYPED_ROWS:
        years, months = _years_months(r["dt"])
        out.append({"k": r["k"], "bk": iceberg_bucket(r["k"], 16),
                    "bs": iceberg_bucket(r["s"], 16), "tk": iceberg_truncate(r["k"], 10),
                    "ts": iceberg_truncate(r["s"], 3), "y": years, "m": months})
    return out


def _metadata_cache_statements(s, a):
    """Two independent clients in one process: catalog ``ic`` caches the table,
    catalog ``ic2`` (same REST server, its own client) commits, ``ic`` refreshes."""
    conf = {
        "spark.sql.catalog.ic2": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.ic2.type": "rest",
        "spark.sql.catalog.ic2.uri": "http://rest:8181",
        "spark.sql.catalog.ic2.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.ic2.warehouse": "s3://warehouse/",
        "spark.sql.catalog.ic2.s3.endpoint": "http://object-store:9000",
        "spark.sql.catalog.ic2.s3.path-style-access": "true",
    }
    sets = [f"SET `{k}`=`{v}`" for k, v in conf.items()]
    return sets + [
        f"SELECT count(*) FROM ic.{fq(s)}",
        f"INSERT INTO ic2.{fq(s)} VALUES {values_sql([APPENDED])}",
        f"REFRESH TABLE ic.{fq(s)}",
        f"SELECT {jrow(*COLS)} FROM ic.{fq(s)}",
    ]


def _df_read(option: str | None, value: str | None, target: str = "") -> callable:
    def statements(s, a):
        reader = "spark.read.format('iceberg')"
        if option:
            reader += f".option('{option}', '{value}')"
        return [f"emit({reader}.load('{target or fq(s)}'))"]
    return statements


class ReadTaggedSnapshot(DataPlaneAdapter):
    """READ.snapshot_id_sql: time travel by snapshot ID (see module docstring)."""

    #: Phase 3 operation, re-implemented by Batch A (RL-0041). Since D19 every adapter
    #: is in the search; this class only keeps the Phase 3 parameter binding.

    def __init__(self) -> None:
        super().__init__(OpSpec(
            "READ.snapshot_id_sql",
            lambda s, a: [f"SELECT {jrow(*s.table.schema.names())} FROM {fq(s)} "
                          f"VERSION AS OF {{{{snapshot_id}}}}"],
            lambda s, a: s,
            (own_rows(self._expected), no_commit),
            fixture=Fixture("snapshot id of a ref, or the first snapshot", self._resolve),
            minimum_format=1, tags=("historical_state",),
            # D19: the SQL and the expectation use the current column names.
            schema_agnostic=True, contract=self._rows_known,
            claim="time travel by snapshot id (VERSION AS OF <id>)", evidence=DOC,
        ))

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"ref": name} for name, _ in state.table.refs if name != "main"]

    def atomic_bindings(self, state) -> list[dict]:
        return [{"snapshot": "first"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if "ref" in args and not any(name == args.get("ref") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, f"no ref {args.get('ref')!r}")
        return Decision(Applicability.APPLICABLE)

    @staticmethod
    def _resolve(fr) -> bool:
        if "ref" in fr.args:
            meta = fr.probe.metadata(fr.state.namespace, fr.state.table_name) or {}
            ref = (meta.get("refs") or {}).get(fr.args["ref"]) or {}
            fr.check(f"ref {fr.args['ref']} resolves to a snapshot id (metadata.json)",
                     ref.get("snapshot-id") is not None, "an id", ref)
            fr.bindings["snapshot_id"] = str(ref.get("snapshot-id"))
            return not fr.failed
        if not fx_history(fr):
            return False
        fr.bindings["snapshot_id"] = fr.bindings["snap1"]
        return True

    @staticmethod
    def _rows_known(state, args) -> str | None:
        """D19: `_expected` returns the current rows for a ref, and FIRST_BATCH for the
        first snapshot. Both hold only where the model knows them."""
        from .. import contracts
        from ._history import is_base_root
        if "ref" in args:
            token = dict(state.table.refs).get(args["ref"])
            current = state.table.current_snapshot
            if current is not None and token == current.token:
                # RL-0070: time travel reads the snapshot's schema; the current rows
                # and columns are the prediction only if the schema is unchanged.
                now = tuple((f.field_id, f.name, f.type) for f in state.table.schema.fields)
                if current.schema_sig and current.schema_sig != now:
                    return contracts.reason(
                        "ROWS_AT_SNAPSHOT", f"ref {args['ref']!r} points at {token}, "
                        "written under an earlier schema; time travel reads that schema, "
                        "which the model does not keep")
                return None
            return contracts.reason(
                "ROWS_AT_SNAPSHOT", f"ref {args['ref']!r} points at {token}, main at "
                f"{current.token if current else None}; rows at {token} are not modelled")
        if is_base_root(state):
            return None
        return contracts.reason("BASE_ROOT_ONLY", "the first snapshot's rows are known "
                                "only at the seeded base root")

    @staticmethod
    def _expected(op) -> list[dict]:
        names = op.after.table.schema.names()
        if "ref" in op.args:
            # Phase 3 semantics: the ref was created at the current state in the
            # histories the search builds, so its rows are the current rows.
            return _project(rows_of(op.after), names)
        return _project(FIRST_BATCH, names)


SPECS = (
    _read_spec("READ.projection", lambda s, a: [f"SELECT {jrow('id', 'note')} FROM {fq(s)}"],
               lambda op: _project(rows_of(op.after), ("id", "note")),
               claim="column projection"),
    _read_spec("READ.filter",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} WHERE id = 2 OR (v >= 30 AND v < 40)"],
               lambda op: [r for r in rows_of(op.after) if r["id"] == 2 or 30 <= (r["v"] or 0) < 40],
               claim="equality and range filters"),
    _read_spec("READ.null_filter",
               lambda s, a: [
                   f"SELECT {jnamed(q=repr('is_null'), k='k')} FROM {s.namespace}.{AUX_TYPED} WHERE s IS NULL",
                   f"SELECT {jnamed(q=repr('not_null'), k='k')} FROM {s.namespace}.{AUX_TYPED} WHERE s IS NOT NULL"],
               lambda op: [{"q": "is_null", "k": r["k"]} for r in TYPED_ROWS if r["s"] is None]
               + [{"q": "not_null", "k": r["k"]} for r in TYPED_ROWS if r["s"] is not None],
               TYPED, claim="IS NULL / IS NOT NULL three-valued logic"),
    _read_spec("READ.partition_filter",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} WHERE id = 3"],
               lambda op: [r for r in rows_of(op.after) if r["id"] == 3],
               BUCKETED, claim="filter on the source of a hidden partition transform"),
    _read_spec("READ.multi_spec_filter",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} WHERE p = 'b'"],
               lambda op: [r for r in rows_of(op.after) if r["p"] == "b"],
               EVOLVED_PARTITION, claim="filter across two partition-spec generations"),
    _read_spec("READ.nested_projection",
               # Python 3.11 (requires-python >= 3.11): no same-quote nesting inside an
               # f-string, so the projection is built outside it (RL-0037).
               lambda s, a: ["SELECT " + jnamed(id='id', a='s.a', b='s.b', first='arr[0]',
                                                k="m['k']") + " "
                             f"FROM {s.namespace}.{AUX_NESTED}"],
               lambda op: [{"id": r["id"], "a": r["s"]["a"], "b": r["s"]["b"],
                            "first": r["arr"][0] if r["arr"] else None, "k": r["m"].get("k")}
                           for r in NESTED_ROWS],
               NESTED, claim="nested struct/array/map projection"),
    _read_spec("READ.vectorized",
               lambda s, a: [
                   "SET spark.sql.iceberg.vectorization.enabled=true",
                   f"SELECT to_json(named_struct('mode', 'on', 'r', struct({', '.join(TYPED_COLS)})), map('ignoreNullFields', 'false')) FROM {s.namespace}.{AUX_TYPED}",
                   "SET spark.sql.iceberg.vectorization.enabled=false",
                   f"SELECT to_json(named_struct('mode', 'off', 'r', struct({', '.join(TYPED_COLS)})), map('ignoreNullFields', 'false')) FROM {s.namespace}.{AUX_TYPED}"],
               lambda op: [{"mode": m, "r": dict(r)} for m in ("on", "off") for r in TYPED_ROWS],
               TYPED, claim="vectorized and row-based Parquet reads agree", doc=SPARK_DOCS["config"]),
    _read_spec("READ.case_sensitive",
               lambda s, a: [
                   "SET spark.sql.caseSensitive=false",
                   f"SELECT {jnamed(mode=repr('insensitive'), a='ID', b='NOTE')} FROM {fq(s)} WHERE Id = 1",
                   "SET spark.sql.caseSensitive=true",
                   f"SELECT {jnamed(mode=repr('sensitive'), a='id', b='note')} FROM {fq(s)} WHERE id = 2"],
               _case_sensitive_expected,
               claim="case-insensitive resolution by default, exact names when sensitive",
               doc=SPARK_DOCS["config"]),
    _read_spec("READ.system_functions",
               lambda s, a: [f"SELECT {jnamed(k='k', bk='ic.system.bucket(16, k)', bs='ic.system.bucket(16, s)', tk='ic.system.truncate(10, k)', ts='ic.system.truncate(3, s)', y='ic.system.years(dt)', m='ic.system.months(dt)')} "
                             f"FROM {s.namespace}.{AUX_TYPED}"],
               _system_functions_expected, TYPED,
               claim="Iceberg transform functions (system.bucket/truncate/years/months)",
               doc=SPARK_DOCS["functions"]),
    _read_spec("READ.catalog_df", lambda s, a: [f"emit(spark.table('{fq(s)}'))"],
               lambda op: rows_of(op.after), claim="DataFrameReader by catalog identifier",
               dataframe=True),
    OpSpec("READ.metadata_cache", _metadata_cache_statements,
           lambda s, a: with_rows(s, rows_of(s) + [dict(APPENDED)], "append"),
           (own_rows(lambda op: rows_of(op.after)),), minimum_format=1,
           claim="an explicitly refreshed client observes another client's commit",
           evidence=SPARK_DOCS["config"] + "#catalog-configuration", own_process=True),
    _read_spec("READ.format_parquet", lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)}"],
               lambda op: rows_of(op.after),
               Fixture("parquet files", lambda fr: fx_format_files(fr, "parquet"),
                       lambda s, a: with_snapshot(s, "overwrite")),
               claim="reading Parquet data files"),
    _read_spec("READ.format_avro", lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)}"],
               lambda op: rows_of(op.after),
               Fixture("avro files", lambda fr: fx_format_files(fr, "avro"),
                       lambda s, a: with_snapshot(s, "overwrite")),
               claim="reading Avro data files"),
    _read_spec("READ.format_orc", lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)}"],
               lambda op: rows_of(op.after),
               Fixture("orc files", lambda fr: fx_format_files(fr, "orc"),
                       lambda s, a: with_snapshot(s, "overwrite")),
               claim="reading ORC data files"),
    _read_spec("READ.metadata_projection",
               lambda s, a: [f"SELECT {jrow('id', 'p', 'value', 'note', 'extra')} FROM {fq(s)}"],
               lambda op: rows_of(op.after), EVOLVED_SCHEMA,
               claim="old files read through the evolved schema by field id"),
    _read_spec("READ.incremental_bounded",
               _df_read(None, None),  # replaced below with both bounds
               lambda op: SECOND_BATCH, _append_history("append"),
               claim="incremental append read between two snapshots", dataframe=True),
    _read_spec("READ.incremental_open", _df_read(None, None),
               lambda op: SECOND_BATCH + [dict(APPENDED)], _append_history("append"),
               claim="incremental append read with no end snapshot", dataframe=True),
    _read_spec("READ.incremental_nonappend", _df_read(None, None),
               # Batch incremental reads only consider append snapshots ("Currently gets
               # only the data from append operation"): the later delete snapshot is
               # skipped, so only the second batch is returned. A rejection would be
               # graded as unpredicted; this is never treated as a CDC claim.
               lambda op: SECOND_BATCH, _append_history("delete"),
               claim="incremental read skips non-append snapshots", dataframe=True),
    _read_spec("READ.snapshot_time_sql",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} "
                             "TIMESTAMP AS OF timestamp_millis({{ts1_ms}})"],
               lambda op: FIRST_BATCH, HISTORY,
               claim="time travel by timestamp selects the latest snapshot at or before it"),
    _read_spec("READ.snapshot_id_df", _df_read("snapshot-id", "{{snap1}}"),
               lambda op: FIRST_BATCH, HISTORY, claim="DataFrame read option snapshot-id",
               dataframe=True),
    _read_spec("READ.snapshot_time_df", _df_read("as-of-timestamp", "{{ts1_ms}}"),
               lambda op: FIRST_BATCH, HISTORY, claim="DataFrame read option as-of-timestamp",
               dataframe=True),
    _read_spec("READ.branch_sql",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} VERSION AS OF '{BRANCH}'"],
               lambda op: without_tagged_extra(rows_of(op.after)),
               BRANCH_DIVERGED, claim="query a branch by name", doc=SPARK_DOCS["branching"]),
    _read_spec("READ.tag_sql",
               lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} VERSION AS OF '{TAG}'"],
               lambda op: without_tagged_extra(rows_of(op.after)),
               TAGGED, claim="query a tag by name", doc=SPARK_DOCS["branching"]),
    _read_spec("READ.branch_df", _df_read("branch", BRANCH),
               lambda op: without_tagged_extra(rows_of(op.after)),
               BRANCH_DIVERGED, claim="DataFrame read option branch",
               doc=SPARK_DOCS["branching"], dataframe=True),
    _read_spec("READ.tag_df", _df_read("tag", TAG),
               lambda op: without_tagged_extra(rows_of(op.after)),
               TAGGED, claim="DataFrame read option tag", doc=SPARK_DOCS["branching"],
               dataframe=True),
    OpSpec("READ.expired_snapshot",
           lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} VERSION AS OF {{{{snap1}}}}"],
           None, (), fixture=EXPIRED, outcome="reject", minimum_format=1,
           evidence="spec/phase1/operations.json: 'Documented missing snapshot rejection'"),
    OpSpec("READ.unknown_snapshot",
           lambda s, a: [f"SELECT {jrow(*COLS)} FROM {fq(s)} VERSION AS OF 123456789"],
           None, (), outcome="reject", minimum_format=1,
           evidence="spec/phase1/operations.json: 'Missing snapshot rejection'"),
)


def _incremental(start: str, end: str | None):
    def statements(s, a):
        reader = f"spark.read.format('iceberg').option('start-snapshot-id', '{{{{{start}}}}}')"
        if end:
            reader += f".option('end-snapshot-id', '{{{{{end}}}}}')"
        return [f"emit({reader}.load('{fq(s)}'))"]
    return statements


_INCREMENTAL = {
    "READ.incremental_bounded": _incremental("snap1", "snap2"),
    "READ.incremental_open": _incremental("snap1", None),
    "READ.incremental_nonappend": _incremental("snap1", None),
}
SPECS = tuple(
    OpSpec(**{**spec.__dict__, "statements": _INCREMENTAL[spec.operation_id]})
    if spec.operation_id in _INCREMENTAL else spec
    for spec in SPECS
)

DISPOSITIONS = (
    Disposition(
        "READ.path_df", "NOT_APPLICABLE",
        "a direct-path read bypasses the catalog, and the inventory says the bypass is "
        "'not counted as catalog coverage'; this study's axis is client x REST catalog",
        "spec/phase1/operations.json READ.path_df expected.assertions; deck scope "
        "(Spark clients x REST catalog servers). See docs/phase4/batches/batch-a.md for "
        "the measured attempt",
    ),
)

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (ReadTaggedSnapshot(), ReadScan()) + tuple(DataPlaneAdapter(s) for s in SPECS)
