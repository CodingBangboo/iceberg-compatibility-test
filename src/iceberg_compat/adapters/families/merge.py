"""MERGE family adapters.

Phase 3's ``MergeDuplicateSource`` is unchanged (moved verbatim in Step 3); RL-0005
re-measures it through ``execute.py`` against ER-MERGE-001. Phase 4 Batch A adds the
other MERGE.* operations as `OpSpec` values on the shared parameterised adapter
(`_dataplane.DataPlaneAdapter`). Capability evidence is ``spec/capability/merge.json``;
expected rejections are ``spec/expected_rejections/merge.json``.
"""

from __future__ import annotations

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq
from ._dataplane import (
    BRANCH_HEAD_LIMIT,
    AUX_TYPED,
    needs_row_change,
    BRANCH,
    COLS,
    SPARK_DOCS,
    TYPED_COLS,
    TYPED_ROWS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    _diff,
    fq,
    fresh_reads,
    fx_branched,
    fx_evolved_partition,
    fx_evolved_schema,
    fx_partitioned,
    fx_single_file,
    fx_typed,
    main_rows,
    model_branched,
    model_evolved_partition,
    model_evolved_schema,
    model_partitioned,
    model_single_file,
    physical,
    refs_fact,
    row,
    rows_of,
    with_rows,
)
from .delete import MIXED_DELETED

FAMILY = "MERGE"


class MergeDuplicateSource(BaseAdapter):
    """Gate 7: MERGE duplicate-match rejection -- a safe-negative case.

    Deck slide 6 lists this as 'Expected safe rejection'. It is modelled as an
    EXPECTED_NEGATIVE edge: the assertion is that the state is unchanged and no
    partial commit occurred, never that the statement succeeded.
    """

    operation_id = "MERGE.duplicate_source"
    minimum_format = 1
    tags = ("data_evolution",)

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists or len(state.table.rows) == 0:
            return Decision(Applicability.NOT_APPLICABLE, "needs an existing populated table")
        return Decision(
            Applicability.EXPECTED_NEGATIVE,
            "ambiguous multiple source rows matching one target row must be rejected",
        )

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            "rejection behaviour itself is the documented contract",
            evidence="deck slide 6; SCENARIO_SPECIFICATION.md MERGE oracle table",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        # Only ever a rejection; state must be untouched.
        return Effect(state, outcome="expected_rejection",
                      reason="duplicate source match must not commit")

    def compile(self, state, args, actor) -> list[str]:
        fq = _fq(state)
        return [
            f"MERGE INTO {fq} t USING ("
            f"SELECT 1 AS id, 'x' AS note UNION ALL SELECT 1 AS id, 'y' AS note"
            f") s ON t.id = s.id "
            f"WHEN MATCHED THEN UPDATE SET t.note = s.note"
        ]

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "expect": "rejection with no committed change",
            "rows_must_equal": before.table.rows.as_dicts(),
            "snapshot_count_must_equal": len(before.table.snapshot_history),
            "forbidden": "any new committed snapshot",
        }


# ----------------------------------------------------------------------------
# Batch A specs
# ----------------------------------------------------------------------------

DOC = SPARK_DOCS["writes"] + "#merge-into"


def source(rows) -> str:
    values = ", ".join(
        "(" + ", ".join("NULL" if r[c] is None else (repr(r[c]) if isinstance(r[c], str) else str(r[c]))
                        for c in COLS) + ")" for r in rows)
    return f"(SELECT * FROM VALUES {values} AS s(id, p, v, note))"


def merge(target: str, src_rows, clauses: str) -> str:
    return f"MERGE INTO {target} t USING {source(src_rows)} s ON t.id = s.id {clauses}"


def model(fn):
    def effect(state, args):
        return with_rows(state, fn([dict(r) for r in rows_of(state)]), "overwrite")
    return effect


def _set(rows, id_, **changes):
    return [dict(r, **changes) if r["id"] == id_ else r for r in rows]


def _not_matched(rows, source_rows) -> list[dict]:
    """Source rows with no target row of the same id (``ON t.id = s.id``).

    D19: the models below used to append their insert rows unconditionally, which
    holds only where the key is absent, as at the base root. In a generated history
    the key may already exist (an earlier MERGE inserted it) or a matched key may be
    gone (an earlier delete), so WHEN NOT MATCHED is modelled as Spark evaluates it.
    The base-root predictions are unchanged."""
    present = {r["id"] for r in rows}
    return [dict(r) for r in source_rows if r["id"] not in present]


UPD = (row(2, "a", 200, "upd"),)
INS = (row(7, "c", 70, "ins"),)


def single_file(mode: str) -> Fixture:
    return Fixture(f"single_file(write.merge.mode={mode})",
                   lambda fr: fx_single_file(fr, {"write.merge.mode": mode}),
                   model_single_file)


def _mode_merge(mode: str):
    return lambda s, a: [
        f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.merge.mode'='{mode}')",
        merge(fq(s), UPD, "WHEN MATCHED THEN UPDATE SET v = s.v, note = s.note"),
    ]


@needs_row_change
def _moved_partition(op, obs):
    _, _meta, new = _diff(op)
    parts = sorted({k.split("/data/", 1)[-1].split("/", 1)[0] for k in new["data"]})
    obs.add("the moved row was written under its new partition (object storage)",
            True, "p=b" in parts)


def _null_keys(op, obs):
    want = [dict(r, s="merged") if r["k"] is None else dict(r) for r in TYPED_ROWS]
    fresh_reads(op, obs, [("typed", f"{op.after.namespace}.{AUX_TYPED}", TYPED_COLS, want)])


def _branch_merge(op, obs):
    before_rows = rows_of(op.before)
    fresh_reads(op, obs, [
        ("branch", f"{fq(op.after)} VERSION AS OF '{BRANCH}'", COLS,
         _set(before_rows, 3, note="branch-merge")),
        ("main", fq(op.after), COLS, before_rows),
    ])
    refs_fact(op, obs, moved=[BRANCH], fixed=["main"])


def _has_two_spec_generations_and_ids(*ids):
    def rule(state):
        from ._evolution import evo
        if len(evo(state.table).specs) < 2:
            return "PARTITION_LAYOUT: needs two partition-spec generations"
        have = {r.get("id") for r in rows_of(state)}
        if not set(ids) <= have or "note" not in state.table.schema.names():
            return f"SCHEMA_BINDING: needs rows {sorted(ids)} and column note"
        return None
    return rule


SPECS = (
    OpSpec(
        "MERGE.insert",
        lambda s, a: [merge(fq(s), UPD + INS, "WHEN NOT MATCHED THEN INSERT *")],
        model(lambda rows: rows + _not_matched(rows, UPD + INS)),
        (main_rows(),), minimum_format=1, claim="MERGE ... WHEN NOT MATCHED THEN INSERT",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.update",
        lambda s, a: [merge(fq(s), UPD + INS, "WHEN MATCHED THEN UPDATE SET v = s.v, note = s.note")],
        model(lambda rows: _set(rows, 2, v=200, note="upd")),
        (main_rows(),), minimum_format=1, claim="MERGE ... WHEN MATCHED THEN UPDATE",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.delete",
        lambda s, a: [merge(fq(s), UPD + INS, "WHEN MATCHED THEN DELETE")],
        model(lambda rows: [r for r in rows if r["id"] != 2]),
        (main_rows(),), minimum_format=1, claim="MERGE ... WHEN MATCHED THEN DELETE",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.combined",
        lambda s, a: [merge(fq(s), (row(2, "a", 0, "del"), row(3, "b", 300, "upd")) + INS,
                            "WHEN MATCHED AND s.note = 'del' THEN DELETE "
                            "WHEN MATCHED THEN UPDATE SET v = s.v, note = s.note "
                            "WHEN NOT MATCHED THEN INSERT *")],
        model(lambda rows: _set([r for r in rows if r["id"] != 2], 3, v=300, note="upd")
              + _not_matched(rows, (row(2, "a", 0, "del"), row(3, "b", 300, "upd")) + INS)),
        (main_rows(),), minimum_format=1, claim="MERGE with delete, update and insert clauses",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.conditional",
        lambda s, a: [merge(fq(s), (row(2, "a", 200, "c2"), row(3, "b", 300, "c3")),
                            "WHEN MATCHED AND s.v > 250 THEN UPDATE SET v = s.v, note = s.note")],
        model(lambda rows: _set(rows, 3, v=300, note="c3")),
        (main_rows(),), minimum_format=1, claim="MERGE with a conditional matched clause",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.clause_order",
        lambda s, a: [merge(fq(s), (row(2, "a", 200, None), row(3, "b", 50, None)),
                            "WHEN MATCHED AND s.v > 100 THEN UPDATE SET note = 'first' "
                            "WHEN MATCHED THEN UPDATE SET note = 'second'")],
        model(lambda rows: _set(_set(rows, 2, note="first"), 3, note="second")),
        (main_rows(),), minimum_format=1, claim="the first applicable MATCHED clause wins",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.conditional_insert",
        lambda s, a: [merge(fq(s), (row(7, "c", 70, "in"), row(8, "c", -1, "out")),
                            "WHEN NOT MATCHED AND s.v > 0 THEN INSERT *")],
        model(lambda rows: rows + [r for r in _not_matched(rows, (row(7, "c", 70, "in"),
                                                                 row(8, "c", -1, "out")))
                                   if r["v"] > 0]),
        (main_rows(),), minimum_format=1, claim="MERGE with a conditional NOT MATCHED clause",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.not_matched_by_source",
        lambda s, a: [merge(fq(s), (row(1, "a", 10, "x"), row(2, "a", 20, None)),
                            "WHEN NOT MATCHED BY SOURCE THEN DELETE")],
        model(lambda rows: [r for r in rows if r["id"] in (1, 2)]),
        (main_rows(),), minimum_format=1, claim="MERGE ... WHEN NOT MATCHED BY SOURCE",
        evidence=DOC,
    ),
    OpSpec(
        "MERGE.null_keys",
        lambda s, a: [f"MERGE INTO {s.namespace}.{AUX_TYPED} t USING "
                      f"(SELECT CAST(NULL AS INT) AS k, 'merged' AS s) src "
                      f"ON t.k <=> src.k WHEN MATCHED THEN UPDATE SET t.s = src.s"],
        lambda s, a: s, (_null_keys,), minimum_format=1,
        fixture=Fixture("typed", fx_typed),
        claim="null-safe equality (<=>) matches null keys", evidence=DOC,
    ),
    OpSpec(
        "MERGE.cow", _mode_merge("copy-on-write"),
        model(lambda rows: _set(rows, 2, v=200, note="upd")),
        (main_rows(), physical("cow")), fixture=single_file("copy-on-write"), minimum_format=1,
        claim="copy-on-write MERGE rewrites affected files", evidence=DOC,
    ),
    OpSpec(
        "MERGE.mor", _mode_merge("merge-on-read"),
        model(lambda rows: _set(rows, 2, v=200, note="upd")),
        (main_rows(), physical("mor")), fixture=single_file("merge-on-read"), minimum_format=2,
        claim="merge-on-read MERGE masks old rows with deletes (V2) / DVs (V3)", evidence=DOC,
    ),
    OpSpec(
        "MERGE.partition_move",
        lambda s, a: [merge(fq(s), (row(1, "b", 10, "x"),), "WHEN MATCHED THEN UPDATE SET p = s.p")],
        model(lambda rows: _set(rows, 1, p="b")),
        (main_rows(), _moved_partition), minimum_format=1,
        fixture=Fixture("partitioned", fx_partitioned, model_partitioned),
        claim="MERGE that changes a partition source moves the row", evidence=DOC,
    ),
    OpSpec(
        "MERGE.schema_evolved",
        lambda s, a: [f"MERGE INTO {fq(s)} t USING (SELECT 2 AS id, 222 AS value, 'x2' AS extra) s "
                      f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value, extra = s.extra"],
        model(lambda rows: [dict(r, value=222, extra="x2") if r["id"] == 2 else r for r in rows]),
        (main_rows(),), minimum_format=1,
        fixture=Fixture("evolved_schema", fx_evolved_schema, model_evolved_schema),
        claim="MERGE after rename/add column maps fields by id", evidence=DOC,
    ),
    OpSpec(
        "MERGE.partition_evolved",
        lambda s, a: [merge(fq(s), (row(1, "a", 10, "m1"), row(5, "a", 50, "m5")),
                            "WHEN MATCHED THEN UPDATE SET note = s.note")],
        model(lambda rows: _set(_set(rows, 1, note="m1"), 5, note="m5")),
        (main_rows(),), minimum_format=1,
        fixture=Fixture("evolved_partition", fx_evolved_partition, model_evolved_partition),
        claim="MERGE across two partition-spec generations", evidence=DOC,
        # Step 6: the statement names ids 1 and 5 and columns note; the model updates
        # matched rows generically; main_rows reads the model. So a history that
        # produced two spec generations and holds both ids suffices.
        inherits=_has_two_spec_generations_and_ids(1, 5),
    ),
    OpSpec(
        "MERGE.existing_deletes",
        lambda s, a: [merge(fq(s), (row(1, "a", 111, "res"), row(3, "b", 333, "upd")),
                            "WHEN MATCHED THEN UPDATE SET v = s.v, note = s.note "
                            "WHEN NOT MATCHED THEN INSERT *")],
        # Rows 1 (equality-deleted) and 2 (position-deleted / DV) are gone, so source
        # row 1 is NOT matched and is inserted fresh; row 2 must not come back.
        model(lambda rows: _set(rows, 3, v=333, note="upd")
              + _not_matched(rows, (row(1, "a", 111, "res"), row(3, "b", 333, "upd")))),
        (main_rows(),), fixture=MIXED_DELETED, minimum_format=2,
        claim="MERGE over existing position/equality deletes", evidence=DOC,
    ),
    OpSpec(
        "MERGE.branch",
        lambda s, a: [merge(f"{fq(s)}.branch_{BRANCH}", (row(3, "b", 30, "branch-merge"),),
                            "WHEN MATCHED THEN UPDATE SET note = s.note")],
        lambda s, a: s, (_branch_merge,), minimum_format=1,
        fixture=Fixture("branched", fx_branched, model_branched),
        claim="MERGE into a branch identifier", evidence=SPARK_DOCS["branching"],
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
    OpSpec(
        "MERGE.fail_expression",
        lambda s, a: [merge(fq(s), UPD, "WHEN MATCHED THEN UPDATE SET "
                                        "v = CAST(raise_error('batch-a merge failure') AS INT)")],
        None, (), outcome="reject", minimum_format=1,
        evidence="spec/phase1/operations.json: 'No partial committed modification'",
    ),
)

DISPOSITIONS = (
    Disposition(
        "MERGE.df", "NOT_APPLICABLE",
        "the inventory scopes it 'where available'; the pinned client runtime is Spark "
        "3.5, whose Dataset API has no mergeInto (added in Spark 4.0)",
        "MEASURED: javap -p org.apache.spark.sql.Dataset from the pinned image's "
        "spark-sql_2.12-3.5.10.jar lists no mergeInto method (docs/phase4/batches/batch-a.md)",
    ),
)

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (MergeDuplicateSource(),) + tuple(DataPlaneAdapter(s) for s in SPECS)
