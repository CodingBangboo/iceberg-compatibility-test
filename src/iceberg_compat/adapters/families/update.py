"""UPDATE family adapters (Phase 4 Batch A; new module).

Every UPDATE.* operation is an `OpSpec` on the shared parameterised adapter
(`_dataplane.DataPlaneAdapter`). Copy-on-write and merge-on-read run on the
single-file layout (F-03) and assert the physical representation. Capability
evidence is ``spec/capability/update.json``; expected rejections are
``spec/expected_rejections/update.json``.
"""

from __future__ import annotations

from ._dataplane import (
    BRANCH_HEAD_LIMIT,
    AUX_NESTED,
    needs_row_change,
    BRANCH,
    COLS,
    NESTED_ROWS,
    SPARK_DOCS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    _diff,
    fq,
    fresh_reads,
    fx_branched,
    fx_nested,
    fx_partitioned,
    fx_single_file,
    main_rows,
    model_branched,
    model_partitioned,
    model_single_file,
    physical,
    refs_fact,
    rows_of,
    with_rows,
)

FAMILY = "UPDATE"

DOC = SPARK_DOCS["writes"] + "#update"


def single_file(mode: str) -> Fixture:
    return Fixture(f"single_file(write.update.mode={mode})",
                   lambda fr: fx_single_file(fr, {"write.update.mode": mode}),
                   model_single_file)


def updated(match, changes: dict):
    def effect(state, args):
        rows = [dict(r, **changes) if match(r) else r for r in rows_of(state)]
        return with_rows(state, rows, "overwrite")
    return effect


def incremented(match, column: str, by: int = 1):
    """``SET column = column + by``: relative to the current state, not the seeded
    fixture's values (RL-0156); NULL stays NULL as in SQL."""
    def effect(state, args):
        rows = [dict(r, **{column: None if r[column] is None else r[column] + by})
                if match(r) else r for r in rows_of(state)]
        return with_rows(state, rows, "overwrite")
    return effect


@needs_row_change
def _moved_partition(op, obs):
    _, _meta, new = _diff(op)
    parts = sorted({k.split("/data/", 1)[-1].split("/", 1)[0] for k in new["data"]})
    obs.add("the moved row was written under its new partition (object storage)",
            True, "p=b" in parts)


def _nested_rows(op, obs):
    want = []
    for r in NESTED_ROWS:
        r = dict(r)
        if r["id"] == 1:
            r["s"] = dict(r["s"], a=99)
        want.append(r)
    fresh_reads(op, obs, [("nested", f"{op.after.namespace}.{AUX_NESTED}",
                           ("id", "s", "arr", "m"), want)])


def _branch_update(op, obs):
    before_rows = rows_of(op.before)
    fresh_reads(op, obs, [
        ("branch", f"{fq(op.after)} VERSION AS OF '{BRANCH}'", COLS,
         [dict(r, v=0) if r["p"] == "b" else r for r in before_rows]),
        ("main", fq(op.after), COLS, before_rows),
    ])
    refs_fact(op, obs, moved=[BRANCH], fixed=["main"])


def _mode_update(mode: str):
    return lambda s, a: [
        f"ALTER TABLE {fq(s)} SET TBLPROPERTIES ('write.update.mode'='{mode}')",
        f"UPDATE {fq(s)} SET v = v + 1 WHERE id = 2",
    ]


SPECS = (
    OpSpec(
        "UPDATE.cow", _mode_update("copy-on-write"),
        incremented(lambda r: r["id"] == 2, "v"),
        (main_rows(), physical("cow")), fixture=single_file("copy-on-write"),
        minimum_format=1, tags=("data_evolution",),
        claim="copy-on-write UPDATE rewrites affected data files", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.mor", _mode_update("merge-on-read"),
        incremented(lambda r: r["id"] == 2, "v"),
        (main_rows(), physical("mor")), fixture=single_file("merge-on-read"),
        minimum_format=2, tags=("data_evolution",),
        claim="merge-on-read UPDATE masks old rows with deletes (V2) / DVs (V3)", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.no_match",
        lambda s, a: [f"UPDATE {fq(s)} SET v = 0 WHERE id = -1"],
        lambda s, a: s, (main_rows(),), minimum_format=1,
        claim="an UPDATE matching no rows changes nothing", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.null",
        lambda s, a: [f"UPDATE {fq(s)} SET note = NULL WHERE id = 3"],
        updated(lambda r: r["id"] == 3, {"note": None}), (main_rows(),), minimum_format=1,
        claim="UPDATE sets an optional field to null", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.required_null",
        lambda s, a: [f"UPDATE {fq(s)} SET id = NULL WHERE id = 1"],
        None, (), outcome="reject", minimum_format=1,
        evidence="spec/phase1/operations.json: 'Reject with no committed data change'",
    ),
    OpSpec(
        "UPDATE.partition_move",
        lambda s, a: [f"UPDATE {fq(s)} SET p = 'b' WHERE id = 1"],
        updated(lambda r: r["id"] == 1, {"p": "b"}),
        (main_rows(), _moved_partition), minimum_format=1,
        fixture=Fixture("partitioned", fx_partitioned, model_partitioned),
        claim="UPDATE of a partition source column moves the row", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.nested",
        lambda s, a: [f"UPDATE {s.namespace}.{AUX_NESTED} SET s.a = 99 WHERE id = 1"],
        lambda s, a: s, (_nested_rows,), minimum_format=1,
        fixture=Fixture("nested", fx_nested),
        claim="UPDATE of a nested struct field preserves its siblings", evidence=DOC,
    ),
    OpSpec(
        "UPDATE.branch",
        lambda s, a: [f"UPDATE {fq(s)}.branch_{BRANCH} SET v = 0 WHERE p = 'b'"],
        lambda s, a: s, (_branch_update,), minimum_format=1,
        fixture=Fixture("branched", fx_branched, model_branched),
        claim="UPDATE on a branch identifier", evidence=SPARK_DOCS["branching"],
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
)

DISPOSITIONS: tuple[Disposition, ...] = ()

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = tuple(DataPlaneAdapter(s) for s in SPECS)
