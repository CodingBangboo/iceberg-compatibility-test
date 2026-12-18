"""DELETE family adapters.

Phase 4 Batch A. Every DELETE.* operation is an `OpSpec` on the shared parameterised
adapter (`_dataplane.DataPlaneAdapter`). Capability evidence is
``spec/capability/delete.json``; expected rejections are
``spec/expected_rejections/delete.json``.

**Layout control (F-03).** ``DELETE.row_cow`` and ``DELETE.row_mor`` (Phase 3 names,
bindings and search participation kept) now first rewrite the table into one data
file and validate it, so a predicate that matches some rows of the file cannot become
a whole-file metadata delete. Before, on the base root (two INSERT batches, one file
per batch or per row), ``DELETE ... WHERE p = 'b'`` dropped whole files: a metadata
delete, whatever ``write.delete.mode`` said, and nothing checked the representation
(RL-A-003). Their oracle now asserts it: copy-on-write rewrites a data file and writes
no delete file; merge-on-read writes a position delete on V2 and a deletion vector on
V3, and removes no data file.

**RL-0014 (format floor), MEASURED.** A merge-on-read DELETE on a V1 table with the
single-file layout takes Spark's position-delta path, writes a position delete file
and is refused at commit by Iceberg core ``MergingSnapshotProducer`` with
``java.lang.IllegalArgumentException: Deletes are supported in V2 and above``; it does
not fall back to copy-on-write. Registered as ER-DELETE-001 with the source guard.
"""

from __future__ import annotations

from typing import Iterable

from ...planner.state import ArtifactExpectation
from ._dataplane import (
    BRANCH_HEAD_LIMIT,
    AUX_TYPED,
    BRANCH,
    COLS,
    SPARK_DOCS,
    TYPED_COLS,
    TYPED_ROWS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    current_summary,
    fq,
    fresh_reads,
    fx_branched,
    fx_equality_delete,
    fx_mor_delete,
    fx_partitioned,
    fx_single_file,
    fx_typed,
    main_rows,
    model_branched,
    model_partitioned,
    model_single_file,
    no_commit,
    own_rows,
    physical,
    refs_fact,
    row,
    rows_of,
    snapshots_retained,
    with_rows,
)

FAMILY = "DELETE"

DOC = SPARK_DOCS["writes"] + "#delete-from"
JSON = "to_json(struct(id, p, v, note), map('ignoreNullFields', 'false'))"


def single_file(mode: str) -> Fixture:
    return Fixture(f"single_file(write.delete.mode={mode})",
                   lambda fr: fx_single_file(fr, {"write.delete.mode": mode}),
                   model_single_file)


def _deleted(where_id: int | None = None, column: str = "id", value=None):
    def model(state, args):
        rows = [r for r in rows_of(state) if r.get(column) != value]
        return with_rows(state, rows, "delete")
    return model


def mor_deleted(where: str, column: str, value, strict: str | None = None) -> Fixture:
    """Single file + a Spark merge-on-read delete: a position delete (V2) / DV (V3).

    ``strict`` demands one representation whatever the format: a position-delete
    fixture on V3 (where Spark writes a DV instead) then fails validation and the step
    is BLOCKED_FIXTURE, rather than silently reading a DV under a position-delete name.
    """
    def run(fr):
        want = strict or ("dv" if (fr.state.table.format_version or 2) >= 3
                          else "position_delete")
        return fx_mor_delete(fr, where, want)
    return single_file("merge-on-read") + Fixture(f"mor_delete({where})", run,
                                                  _deleted(column=column, value=value))


def eq_deleted(column: str, value, raw: str) -> Fixture:
    return Fixture(f"equality_delete({column}={raw})",
                   lambda fr: fx_equality_delete(fr, column, raw),
                   _deleted(column=column, value=value))


POSITION_DELETED = mor_deleted("id = 2", "id", 2, strict="position_delete")
EQUALITY_DELETED = single_file("merge-on-read") + eq_deleted("id", 1, "1")
EQUALITY_NULL = single_file("merge-on-read") + eq_deleted("note", None, "null")
MIXED_DELETED = mor_deleted("id = 2", "id", 2) + eq_deleted("id", 1, "1")
TYPED = Fixture("typed", fx_typed)
PARTITIONED = Fixture("partitioned", fx_partitioned, model_partitioned)
BRANCHED = Fixture("branched", fx_branched, model_branched)


def fx_rebuilt_at(fmt: int) -> Fixture:
    """Recreate the seeded base root at format ``fmt`` (same rows, same two commits).

    Used only where the operation's fixture cannot exist on a table created at the
    cell's format but can be inherited through an explicit upgrade (D20).
    """
    def run(fr):
        from ...planner.workloads import initial_state
        from ...runner.execute import root_statements

        ns, name = fr.state.namespace, fr.state.table_name
        root = initial_state(fmt, seeded=True, namespace=ns, table=name)
        if not fr.run(root_statements(root, table_format=fmt), f"rebuild the base root at V{fmt}"):
            return False
        meta = fr.probe.metadata(ns, name) or {}
        fr.check(f"base root rebuilt at V{fmt} (metadata.json)", meta.get("format-version") == fmt,
                 fmt, meta.get("format-version"))
        return not fr.failed
    return Fixture(f"rebuilt_at_v{fmt}", run)


def fx_upgraded_to(fmt: int) -> Fixture:
    """Explicit format upgrade of the fixture table, keeping UUID and delete files."""
    def run(fr):
        ns, name = fr.state.namespace, fr.state.table_name
        before = fr.probe.metadata(ns, name) or {}
        if not fr.run([f"ALTER TABLE {fq(fr.state)} SET TBLPROPERTIES ('format-version'='{fmt}')"],
                      f"upgrade the fixture to V{fmt}"):
            return False
        after = fr.probe.metadata(ns, name) or {}
        fr.check(f"format-version {fmt} after the upgrade (metadata.json)",
                 after.get("format-version") == fmt, fmt, after.get("format-version"))
        fr.check("table UUID unchanged by the upgrade", before.get("table-uuid") ==
                 after.get("table-uuid"), before.get("table-uuid"), after.get("table-uuid"))
        kept = current_summary(after).get("total-delete-files")
        fr.check("inherited position delete file still live after the upgrade",
                 kept not in (None, "0"), ">=1", kept)
        return not fr.failed
    return Fixture(f"upgraded_to_v{fmt}", run)


#: D20: V3 forbids ADDING position delete files (spec: deletion vectors replace them),
#: so a table *created* at V3 cannot hold the position_deleted fixture. A V2 table with
#: a real position delete, explicitly upgraded to V3, holds one legitimately, and V3
#: readers must still apply it. That is the V3 cell of the position-delete operations;
#: the binding ``inherited_from: 2`` records the production path in every manifest line.
POSITION_DELETED_INHERITED_V3 = (
    fx_rebuilt_at(2) + mor_deleted("id = 2", "id", 2, strict="position_delete")
    + fx_upgraded_to(3))


class _PositionDeleted(DataPlaneAdapter):
    """Position-delete operations: native fixture at V2, inherited by upgrade at V3+."""

    def atomic_bindings(self, state) -> list[dict]:
        fmt = state.table.format_version
        if fmt is not None and fmt >= 3:
            return [dict(self.spec.args, inherited_from=2)]
        return [dict(self.spec.args)]

    def _fixture(self, args: dict) -> Fixture:
        return POSITION_DELETED_INHERITED_V3 if args.get("inherited_from") else self.spec.fixture

    def fixture_state(self, state, args):
        return self._fixture(args).model(state, args)

    def model_contract(self, state, args):
        clean = self._clean(args)
        if clean.get("inherited_from"):
            from ._dataplane import _rule_base_root

            # The inherited fixture rebuilds the table: only from the seeded base root.
            violation = _rule_base_root(state, POSITION_DELETED_INHERITED_V3.name)
            if violation:
                return violation
        return super().model_contract(state, args)

    def prepare_fixture(self, ctx, state, args, jars) -> dict:
        if not args.get("inherited_from"):
            return super().prepare_fixture(ctx, state, args, jars)
        original = self.spec
        object.__setattr__(self, "spec", _with_fixture(original, POSITION_DELETED_INHERITED_V3))
        try:
            return super().prepare_fixture(ctx, state, args, jars)
        finally:
            object.__setattr__(self, "spec", original)


def _with_fixture(spec: OpSpec, fixture: Fixture) -> OpSpec:
    from dataclasses import replace as _replace
    return _replace(spec, fixture=fixture)


def read_spec(op_id: str, fixture: Fixture, minimum_format: int, claim: str) -> OpSpec:
    """A read of a table whose deletes a producer wrote: the client must apply them."""
    return OpSpec(
        op_id,
        lambda s, a: [f"SELECT {JSON} FROM {fq(s)}"],
        lambda s, a: s,
        (own_rows(lambda op: rows_of(op.after)), no_commit),
        fixture=fixture, minimum_format=minimum_format,
        claim=claim, evidence="https://iceberg.apache.org/spec/#row-level-deletes",
    )


class _Searchable(DataPlaneAdapter):
    """Phase 3 delete adapters: binding and bounded-search participation kept."""

    #: Phase 3 operation, re-implemented by Batch A (RL-0041). Since D19 every adapter
    #: is in the search; this class only keeps the Phase 3 parameter binding.

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"column": "p", "value": "b"}]

    def atomic_bindings(self, state) -> list[dict]:
        return [{"column": "p", "value": "b"}]


def _delete_rows(mode: str):
    def statements(state, args):
        column, value = args.get("column", "p"), args.get("value", "b")
        from ..base import _literal
        return [f"ALTER TABLE {fq(state)} SET TBLPROPERTIES ('write.delete.mode'='{mode}')",
                f"DELETE FROM {fq(state)} WHERE {column} = {_literal(value)}"]
    return statements


def _delete_effect(artifact: bool):
    def effect(state, args):
        column, value = args.get("column", "p"), args.get("value", "b")
        out = with_rows(state, [r for r in rows_of(state) if r.get(column) != value], "delete")
        if artifact:
            current = state.table.format_version or 2
            kind = "deletion_vector" if current >= 3 else "position_delete"
            table = out.table
            from dataclasses import replace
            out = out.with_table(replace(table, artifact_expectations=table.artifact_expectations
                                         + (ArtifactExpectation(kind, f"merge-on-read delete on V{current}"),)))
        return out
    return effect


class DeleteRowsCow(_Searchable):
    """Gate 7: delete semantics (copy-on-write), single-file layout (F-03)."""

    def __init__(self) -> None:
        super().__init__(OpSpec(
            "DELETE.row_cow", _delete_rows("copy-on-write"), _delete_effect(False),
            (main_rows(), physical("cow")), fixture=single_file("copy-on-write"),
            minimum_format=1, tags=("data_evolution",),
            claim="copy-on-write delete is supported from V1", evidence=DOC,
        ))


class DeleteRowsMor(_Searchable):
    """Gate 7/8: delete semantics (merge-on-read), single-file layout (F-03)."""

    def __init__(self) -> None:
        super().__init__(OpSpec(
            "DELETE.row_mor", _delete_rows("merge-on-read"), _delete_effect(True),
            (main_rows(), physical("mor")), fixture=single_file("merge-on-read"),
            minimum_format=2, tags=("data_evolution",),
            claim="merge-on-read delete writes position deletes (V2) or DVs (V3)",
            evidence=DOC,
        ))


def _branch_delete(op, obs):
    before_rows = rows_of(op.before)
    fresh_reads(op, obs, [
        ("branch", f"{fq(op.after)} VERSION AS OF '{BRANCH}'", COLS,
         [r for r in before_rows if r["p"] != "b"]),
        ("main", fq(op.after), COLS, before_rows),
    ])
    refs_fact(op, obs, moved=[BRANCH], fixed=["main"])


SPECS = (
    OpSpec(
        "DELETE.metadata_partition",
        lambda s, a: [f"DELETE FROM {fq(s)} WHERE p = 'a'"],
        lambda s, a: with_rows(s, [r for r in rows_of(s) if r["p"] != "a"], "delete"),
        (main_rows(), physical("metadata_delete")), fixture=PARTITIONED, minimum_format=1,
        claim="a delete aligned with an identity partition drops whole files", evidence=DOC,
    ),
    OpSpec(
        "DELETE.no_match",
        lambda s, a: [f"DELETE FROM {fq(s)} WHERE id = -1"],
        # Rows unchanged; whether an empty snapshot is committed is not asserted.
        lambda s, a: s, (main_rows(),), minimum_format=1,
        claim="a delete matching no rows changes nothing", evidence=DOC,
    ),
    OpSpec(
        "DELETE.all",
        lambda s, a: [f"DELETE FROM {fq(s)}"],
        lambda s, a: with_rows(s, [], "delete"),
        (main_rows(), physical("metadata_delete"), snapshots_retained), minimum_format=1,
        claim="deleting every row keeps history until expiry", evidence=DOC,
    ),
    OpSpec(
        "DELETE.null_predicate",
        lambda s, a: [f"DELETE FROM {s.namespace}.{AUX_TYPED} WHERE s IS NULL"],
        lambda s, a: s,
        (lambda op, obs: fresh_reads(op, obs, [(
            "typed", f"{op.after.namespace}.{AUX_TYPED}", TYPED_COLS,
            [dict(r) for r in TYPED_ROWS if r["s"] is not None])]),),
        fixture=TYPED, minimum_format=1,
        claim="DELETE ... WHERE c IS NULL removes only null rows", evidence=DOC,
    ),
    OpSpec(
        "DELETE.branch",
        lambda s, a: [f"DELETE FROM {fq(s)}.branch_{BRANCH} WHERE p = 'b'"],
        lambda s, a: s, (_branch_delete,), fixture=BRANCHED, minimum_format=1,
        claim="DELETE on a branch identifier", evidence=SPARK_DOCS["branching"],
        successor_limitation=BRANCH_HEAD_LIMIT,
    ),
    read_spec("DELETE.position_read", POSITION_DELETED, 2,
              "readers apply position deletes (V2; inherited by a V2 -> V3 upgrade at V3)"),
    OpSpec(
        "DELETE.position_sequence",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES (5, 'a', 50, 'after')"],
        lambda s, a: with_rows(s, rows_of(s) + [row(5, "a", 50, "after")], "append"),
        (main_rows(), physical("append")), fixture=POSITION_DELETED, minimum_format=2,
        claim="a position delete applies only to its referenced file/position",
        evidence="https://iceberg.apache.org/spec/#position-delete-files",
    ),
    read_spec("DELETE.equality_read", EQUALITY_DELETED, 2,
              "readers apply equality deletes"),
    OpSpec(
        "DELETE.equality_sequence",
        lambda s, a: [f"INSERT INTO {fq(s)} VALUES (1, 'n', 11, 'newer')"],
        lambda s, a: with_rows(s, rows_of(s) + [row(1, "n", 11, "newer")], "append"),
        (main_rows(), physical("append")), fixture=EQUALITY_DELETED, minimum_format=2,
        claim="an equality delete applies only to data with a lower sequence number",
        evidence="https://iceberg.apache.org/spec/#equality-delete-files",
    ),
    read_spec("DELETE.equality_null", EQUALITY_NULL, 2,
              "an equality delete of a null value matches null data values"),
    read_spec("DELETE.mixed_delete", MIXED_DELETED, 2,
              "readers apply position (or DV) and equality deletes together"),
    read_spec("DELETE.deletion_vector", mor_deleted("id = 2", "id", 2, strict="dv"), 3,
              "readers apply V3 deletion vectors"),
)

DISPOSITIONS: tuple[Disposition, ...] = ()

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
#: D20: the position-delete operations take the inherited V3 fixture at V3+.
_POSITION_OPS = ("DELETE.position_read", "DELETE.position_sequence")

ADAPTERS = (DeleteRowsCow(), DeleteRowsMor()) + tuple(
    (_PositionDeleted if s.operation_id in _POSITION_OPS else DataPlaneAdapter)(s)
    for s in SPECS)
