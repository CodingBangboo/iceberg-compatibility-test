"""Shared machinery for the history & metadata families: SNAP, REF, META (Batch C).

Not a family module (the leading underscore keeps `adapters/registry.py` from
discovering it). It holds what the three families have in common:

* **Fixtures, modelled and produced.** The history fixtures of
  ``spec/phase1/fixtures.json`` (``tagged``, ``branched``, ``diverged``,
  ``cherrypicked``, ``staged``, ``position_deleted``, ``evolved_partition``) are built
  from the planner's seeded ``base`` root. Each one is a model update (rows, snapshot
  history, refs) AND the Spark SQL that produces it, and each step is validated from
  metadata.json in object storage before the target operation runs. A fixture that
  does not validate makes the step ``BLOCKED_FIXTURE``; it is never used.
* **Runtime identities.** The planner never guesses snapshot ids
  (`planner/state.py`). They are bound at execution time from metadata.json, read
  from object storage through the catalog database's pointer -- never through the
  client under test, and never from a metadata table (finding F-01 makes metadata
  tables unreadable on one cell).
* **The history oracle.** After a successful step, metadata.json is read again and
  compared with the predicted model: the snapshot log, current snapshot, every ref,
  new snapshots and their parents, the table UUID, plus operation-specific checks.
  "Exit code 0" is never the evidence.

How model tokens map to real snapshot ids. ``TableState.snapshot_history`` is
treated as main's pointer log: every model entry corresponds to one entry of the
table's ``snapshot-log``. An append adds a new token; a rollback, a
set-current-snapshot or a fast-forward appends an entry that REUSES an existing
token (main moved to an existing snapshot), exactly as Iceberg appends a
``snapshot-log`` entry when main moves (``TableMetadata.Builder.setRef``, 1.10.1
line 1320-1327). A snapshot that only a non-main ref points at is a token that is in
``refs`` but not in the history; a staged WAP snapshot is ``w_<wap id>``. The mapping
is checked for consistency (one token, one id; one id, one token), which is itself a
history assertion.

Hooks used by `runner/execute.py` (minimal framework change RL-C-001):
``prepare_runtime`` (fixture + id binding, before the commit-state capture),
``verify_runtime`` (the oracle, after a successful step) and, for the DataFrame
operation only, ``run_statements``.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Callable, Iterable

from ...planner.state import PlanningState, SnapshotToken, TableState, TypedMultiset
from ..base import (
    Applicability,
    BaseAdapter,
    Capability,
    CapabilityDecision,
    Decision,
    Effect,
    _fq,
    _literal,
)

#: Rows of the seeded ``base`` root, per snapshot token. Copied from
#: `planner.workloads.BASE_COMMIT_BATCHES` lazily (that module imports the families).
COLUMNS = ("id", "p", "v", "note")


def _base_batches() -> tuple[tuple[dict, ...], ...]:
    from ...planner.workloads import BASE_COMMIT_BATCHES

    return BASE_COMMIT_BATCHES


def root_rows() -> dict[str, list[dict]]:
    """Rows visible at each base-root snapshot: ``s1`` (first commit), ``s2``."""
    b1, b2 = _base_batches()
    return {"s1": [dict(r) for r in b1], "s2": [dict(r) for r in (*b1, *b2)]}


_BASE_CACHE: dict[int, TableState] = {}


def base_table(table_format: int) -> TableState:
    if table_format not in _BASE_CACHE:
        from ...planner.workloads import initial_state

        _BASE_CACHE[table_format] = initial_state(table_format, seeded=True).table
    return _BASE_CACHE[table_format]


def is_base_root(state: PlanningState) -> bool:
    """Is this exactly the planner's seeded ``base`` root (two commits, main only)?

    Fixture-bound bindings apply only here, because only here are the rows of
    every snapshot known to the model (`TableState` keeps current rows, not rows per
    snapshot). An empty-root history with two inserts has the same token shape but
    different rows, so the whole table is compared, not the shape.
    """
    fmt = state.table.format_version
    return bool(state.table.exists and fmt is not None and state.table == base_table(fmt))


def row(id_: int, p: str, v: int, note: str | None) -> dict:
    return {"id": id_, "p": p, "v": v, "note": note}


#: Rows the fixture producers write. Distinct ids, so a row in the wrong place shows.
FX = {
    "tagged": row(5, "c", 50, "fx5"),
    "branched": row(6, "c", 60, "fx6"),
    "diverged_main": row(101, "d", 1010, "main"),
    "diverged_audit": row(102, "d", 1020, "audit"),
    "staged": row(7, "e", 70, "staged"),
    "staged_overwrite": row(8, "f", 80, "overwrite"),
    "evolved_a": row(9, "g", 90, "ev"),
    "evolved_b": row(10, "a", 100, "ev"),
    "pd_keep": row(11, "h", 110, "pd"),
    "pd_drop": row(12, "h", 120, "pd"),
}
TAG = "fx_tag"
BRANCH = "fx_branch"
AUDIT = "fx_audit"
WAP_ID = "fxwap"
WAP_OVERWRITE_ID = "fxow"


def values(rows: Iterable[dict]) -> str:
    return ", ".join("(" + ", ".join(_literal(r.get(c)) for c in COLUMNS) + ")" for r in rows)


def staged_token(wap_id: str) -> str:
    return f"w_{wap_id}"


def ref_token(name: str, index: int) -> str:
    """A snapshot only a non-main ref points at (it is not on main's log)."""
    return f"x{index}_{name}"


# --------------------------------------------------------------------------------
# Model operations on TableState
# --------------------------------------------------------------------------------

def append(table: TableState, rows: list[dict], kind: str = "append") -> TableState:
    table = replace(table, rows=table.rows.append(rows))
    return table.with_snapshot(kind, len(table.snapshot_history) + 1)


def move_main(table: TableState, token: str, rows: list[dict], kind: str) -> TableState:
    """Main moves to an EXISTING snapshot: one snapshot-log entry, no new snapshot."""
    # RL-0070: the snapshot keeps the schema it was written under.
    sig = next((t.schema_sig for t in table.snapshot_history if t.token == token), ())
    entry = SnapshotToken(token=token, operation_index=len(table.snapshot_history) + 1,
                          kind=kind, parent=None, schema_sig=sig)
    refs = dict(table.refs)
    refs["main"] = token
    return replace(table, rows=TypedMultiset.from_dicts(rows),
                   snapshot_history=table.snapshot_history + (entry,),
                   refs=tuple(sorted(refs.items())))


def set_ref(table: TableState, name: str, token: str | None) -> TableState:
    refs = dict(table.refs)
    if token is None:
        refs.pop(name, None)
    else:
        refs[name] = token
    return replace(table, refs=tuple(sorted(refs.items())))


def ref_of(table: TableState, name: str) -> str | None:
    return dict(table.refs).get(name)


def history_tokens(table: TableState) -> set[str]:
    return {t.token for t in table.snapshot_history}


# --------------------------------------------------------------------------------
# Fixtures: model + SQL + validation
# --------------------------------------------------------------------------------

@dataclass
class Check:
    name: str
    passed: bool
    detail: object = None

    def as_dict(self) -> dict:
        return {"check": self.name, "passed": bool(self.passed), "detail": self.detail}


@dataclass
class FixtureStep:
    """One spark-sql invocation of a fixture, with what it must leave behind."""

    label: str
    sql: Callable[[str, dict], list[str]]          # (fq, ids) -> statements
    model: Callable[[TableState], TableState]
    #: (meta_before, meta_after, ids_before) -> checks on what the step produced.
    validate: Callable[[dict, dict, dict], list[Check]]
    #: Tokens whose ids must be known before this step's SQL can be rendered.
    needs: tuple[str, ...] = ()


@dataclass
class FixtureModel:
    name: str
    steps: list[FixtureStep] = field(default_factory=list)
    #: Rows visible at each token the fixture makes addressable.
    rows_at: dict[str, list[dict]] = field(default_factory=dict)
    #: Ref types the fixture creates (``tag`` / ``branch``).
    ref_types: dict[str, str] = field(default_factory=dict)
    minimum_format: int = 1
    note: str = ""


def _snap(meta: dict, sid) -> dict:
    for s in meta.get("snapshots") or []:
        if s.get("snapshot-id") == sid:
            return s
    return {}


def new_snapshots(before: dict, after: dict) -> list[dict]:
    old = {s.get("snapshot-id") for s in before.get("snapshots") or []}
    return [s for s in after.get("snapshots") or [] if s.get("snapshot-id") not in old]


def _op(s: dict) -> str | None:
    return (s.get("summary") or {}).get("operation")


def _ref(meta: dict, name: str) -> dict:
    return (meta.get("refs") or {}).get(name) or {}


def _one_new(before, after, *, parent, operation=None, current=None,
             summary: dict | None = None) -> list[Check]:
    new = new_snapshots(before, after)
    checks = [Check("fixture: exactly one new snapshot", len(new) == 1,
                    [s.get("snapshot-id") for s in new])]
    if len(new) == 1:
        s = new[0]
        checks.append(Check("fixture: new snapshot's parent", s.get("parent-snapshot-id") == parent,
                            {"expected": parent, "actual": s.get("parent-snapshot-id")}))
        if operation is not None:
            checks.append(Check("fixture: new snapshot's operation", _op(s) == operation,
                                {"expected": operation, "actual": _op(s)}))
        for key, value in (summary or {}).items():
            got = (s.get("summary") or {}).get(key)
            checks.append(Check(f"fixture: summary {key}", got == value,
                                {"expected": value, "actual": got}))
        if current == "new":
            checks.append(Check("fixture: main moved to the new snapshot",
                                after.get("current-snapshot-id") == s.get("snapshot-id")))
    if current == "unchanged":
        checks.append(Check("fixture: main unchanged",
                            after.get("current-snapshot-id") == before.get("current-snapshot-id"),
                            {"before": before.get("current-snapshot-id"),
                             "after": after.get("current-snapshot-id")}))
    return checks


def fixture_model(name: str | None, table: TableState) -> FixtureModel:
    """The fixture ``name`` applied (in the model) to the base root ``table``."""
    rows = root_rows()
    fx = FixtureModel(name or "history", rows_at=dict(rows), ref_types={"main": "branch"})
    if not name or name == "history":
        fx.note = ("labelled deviation: the inventory's `history` fixture is 'base plus "
                   "append id 5'; the base root's two commits are used as is, because "
                   "every history assertion needs only one ancestor and a current "
                   "snapshot")
        return fx
    s2_rows = rows["s2"]
    if name in ("tagged", "tagged_wap"):
        wap = name == "tagged_wap"
        fx.ref_types[TAG] = "tag"
        fx.rows_at["s3"] = s2_rows + [FX["tagged"]]

        def sql(fq, ids, wap=wap):
            out = [f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.wap.enabled'='true')"] if wap else []
            return out + [f"ALTER TABLE {fq} CREATE TAG `{TAG}` AS OF VERSION {ids['s1']}",
                          f"INSERT INTO {fq} VALUES {values([FX['tagged']])}"]

        def validate(b, a, ids):
            checks = _one_new(b, a, parent=ids["s2"], operation="append", current="new")
            r = _ref(a, TAG)
            checks.append(Check("fixture: tag at the first snapshot",
                                r.get("type") == "tag" and r.get("snapshot-id") == ids["s1"], r))
            return checks

        fx.steps.append(FixtureStep(
            "tag the first snapshot, then append id 5 to main", sql,
            lambda t: append(set_ref(t, TAG, "s1"), [FX["tagged"]]), validate, needs=("s1",)))
        return fx
    if name == "branched":
        tok = ref_token(BRANCH, 3)
        fx.ref_types[BRANCH] = "branch"
        fx.rows_at[tok] = s2_rows + [FX["branched"]]

        def sql(fq, ids):
            return [f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.wap.enabled'='true')",
                    f"ALTER TABLE {fq} CREATE BRANCH `{BRANCH}`",
                    f"SET spark.wap.branch={BRANCH}",
                    f"INSERT INTO {fq} VALUES {values([FX['branched']])}"]

        def validate(b, a, ids):
            checks = _one_new(b, a, parent=ids["s2"], operation="append", current="unchanged")
            r = _ref(a, BRANCH)
            new = new_snapshots(b, a)
            checks.append(Check("fixture: branch head is the branch-only append",
                                r.get("type") == "branch" and bool(new)
                                and r.get("snapshot-id") == new[0].get("snapshot-id"), r))
            return checks

        fx.steps.append(FixtureStep(
            "branch at the current snapshot, append id 6 to the branch only", sql,
            lambda t: set_ref(t, BRANCH, tok), validate))
        return fx
    if name in ("diverged", "cherrypicked"):
        tok = ref_token(AUDIT, 4)
        fx.ref_types[AUDIT] = "branch"
        fx.rows_at["s3"] = s2_rows + [FX["diverged_main"]]
        fx.rows_at[tok] = rows["s1"] + [FX["diverged_audit"]]

        def sql(fq, ids):
            return [f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.wap.enabled'='true')",
                    f"ALTER TABLE {fq} CREATE BRANCH `{AUDIT}` AS OF VERSION {ids['s1']}",
                    f"INSERT INTO {fq} VALUES {values([FX['diverged_main']])}",
                    f"SET spark.wap.branch={AUDIT}",
                    f"INSERT INTO {fq} VALUES {values([FX['diverged_audit']])}"]

        def validate(b, a, ids):
            new = new_snapshots(b, a)
            by_parent = {s.get("parent-snapshot-id"): s for s in new}
            main_new = by_parent.get(ids["s2"], {})
            audit_new = by_parent.get(ids["s1"], {})
            return [
                Check("fixture: exactly two new snapshots", len(new) == 2,
                      [s.get("snapshot-id") for s in new]),
                Check("fixture: main advanced by an append on s2",
                      bool(main_new) and a.get("current-snapshot-id") == main_new.get("snapshot-id")
                      and _op(main_new) == "append"),
                Check("fixture: audit forked at s1 and advanced by its own append",
                      bool(audit_new) and _ref(a, AUDIT).get("snapshot-id")
                      == audit_new.get("snapshot-id") and _op(audit_new) == "append"
                      and _ref(a, AUDIT).get("type") == "branch", _ref(a, AUDIT)),
            ]

        def model(t, tok=tok):
            return append(set_ref(t, AUDIT, tok), [FX["diverged_main"]])

        fx.steps.append(FixtureStep(
            "fork audit at s1; append id 101 to main and id 102 to audit", sql, model,
            validate, needs=("s1",)))
        if name == "cherrypicked":
            fx.rows_at["s4"] = fx.rows_at["s3"] + [FX["diverged_audit"]]

            def sql2(fq, ids, tok=tok):
                return [f"CALL ic.system.cherrypick_snapshot('{fq}', {ids[tok]})"]

            def validate2(b, a, ids, tok=tok):
                return _one_new(b, a, parent=ids["s3"], operation="append", current="new",
                                summary={"source-snapshot-id": str(ids[tok])})

            fx.steps.append(FixtureStep(
                "cherry-pick the audit append onto main once", sql2,
                lambda t: append(t, [FX["diverged_audit"]]), validate2, needs=(tok, "s3")))
        return fx
    if name in ("staged", "staged_overwrite"):
        overwrite = name == "staged_overwrite"
        wap_id = WAP_OVERWRITE_ID if overwrite else WAP_ID
        tok = staged_token(wap_id)
        fx.rows_at[tok] = ([FX["staged_overwrite"]] if overwrite
                           else s2_rows + [FX["staged"]])

        def sql(fq, ids, overwrite=overwrite, wap_id=wap_id):
            out = [f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.wap.enabled'='true')",
                   f"SET spark.wap.id={wap_id}"]
            if overwrite:
                return out + ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
                              f"INSERT OVERWRITE {fq} VALUES {values([FX['staged_overwrite']])}"]
            return out + [f"INSERT INTO {fq} VALUES {values([FX['staged']])}"]

        def validate(b, a, ids, overwrite=overwrite, wap_id=wap_id):
            summary = {"wap.id": wap_id}
            if overwrite:
                summary["replace-partitions"] = "true"
            return _one_new(b, a, parent=ids["s2"],
                            operation="overwrite" if overwrite else "append",
                            current="unchanged", summary=summary)

        fx.steps.append(FixtureStep(
            ("stage a WAP dynamic overwrite" if overwrite else "stage a WAP append of id 7"),
            sql, lambda t: t, validate))
        return fx
    if name == "position_deleted":
        # DEFECT FIXED (RL-C-010, run-p4c-v2-*-s1120): the first recipe deleted id 1
        # from the base rows. Each base insert may land as one file per row, and a
        # DELETE matching a whole file is a metadata delete (finding F-03): no position
        # delete was written and the fixture validation refused it. The pair below is
        # written as ONE file (COALESCE(1)), so deleting one of its two rows can only
        # be a row-level delete.
        fx.minimum_format = 2
        pair = [FX["pd_keep"], FX["pd_drop"]]
        fx.rows_at["s3"] = s2_rows + pair
        fx.rows_at["s4"] = s2_rows + [FX["pd_keep"]]

        def sql(fq, ids, pair=pair):
            return [f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
                    f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {values(pair)} "
                    f"AS v({', '.join(COLUMNS)})",
                    f"DELETE FROM {fq} WHERE id = {FX['pd_drop']['id']}"]

        def validate(b, a, ids):
            new = new_snapshots(b, a)
            by_parent = {s.get("parent-snapshot-id"): s for s in new}
            appended = by_parent.get(ids["s2"], {})
            deleted = by_parent.get(appended.get("snapshot-id"), {})
            summary = deleted.get("summary") or {}
            return [
                Check("fixture: exactly two new snapshots (append, then delete)", len(new) == 2,
                      [s.get("snapshot-id") for s in new]),
                Check("fixture: the pair was appended as ONE data file",
                      (appended.get("summary") or {}).get("added-data-files") == "1",
                      appended.get("summary")),
                Check("fixture: main is the delete, child of the append",
                      bool(deleted) and a.get("current-snapshot-id") == deleted.get("snapshot-id")),
                Check("fixture: one position delete recorded (file or DV), no data file removed",
                      summary.get("total-position-deletes") == "1"
                      and int(summary.get("total-delete-files") or 0) >= 1
                      and summary.get("deleted-data-files") in (None, "0"), summary),
            ]

        def model(t, pair=pair):
            t = append(t, pair)
            t = replace(t, rows=t.rows.delete_where("id", FX["pd_drop"]["id"]))
            return t.with_snapshot("delete", len(t.snapshot_history) + 1)

        fx.note = ("labelled deviation for META.files / META.all_delete_files, whose "
                   "inventory fixture is `mixed_deleted` (position AND equality delete): "
                   "Spark cannot write an equality delete; only the position-delete half "
                   "is produced")
        fx.steps.append(FixtureStep(
            "append ids 11, 12 as one file; merge-on-read DELETE of id 12", sql, model, validate))
        return fx
    if name == "evolved_partition":
        fx.rows_at["s3"] = s2_rows + [FX["evolved_a"], FX["evolved_b"]]

        def sql(fq, ids):
            return [f"ALTER TABLE {fq} ADD PARTITION FIELD p",
                    f"INSERT INTO {fq} VALUES {values([FX['evolved_a'], FX['evolved_b']])}"]

        def validate(b, a, ids):
            checks = _one_new(b, a, parent=ids["s2"], operation="append", current="new")
            specs = a.get("partition-specs") or []
            checks.append(Check("fixture: a second partition spec is the default",
                                len(specs) == 2 and a.get("default-spec-id") not in (None, 0),
                                {"specs": len(specs), "default": a.get("default-spec-id")}))
            return checks

        fx.note = ("the base root is unpartitioned, so `partitioned` + evolution is "
                   "produced as unpartitioned -> identity(p): two specs, old and new files")
        fx.steps.append(FixtureStep(
            "add partition field p, append ids 9 and 10", sql,
            lambda t: append(t, [FX["evolved_a"], FX["evolved_b"]]), validate))
        return fx
    raise ValueError(f"unknown fixture {name!r}")


def apply_fixture_model(name: str | None, table: TableState) -> tuple[TableState, FixtureModel]:
    fx = fixture_model(name, table)
    for step in fx.steps:
        table = step.model(table)
    return table, fx


# --------------------------------------------------------------------------------
# Token <-> snapshot id, from metadata.json
# --------------------------------------------------------------------------------

def map_tokens(table: TableState, meta: dict, seed: dict | None = None
               ) -> tuple[dict[str, int], list[str]]:
    """Bind model tokens to real snapshot ids; return the mapping and any problems."""
    problems: list[str] = []
    mapping: dict[str, int] = {}
    log = [e.get("snapshot-id") for e in meta.get("snapshot-log") or []]
    hist = [t.token for t in table.snapshot_history]
    if len(log) != len(hist):
        problems.append(
            f"model has {len(hist)} main pointer entries {hist}, metadata snapshot-log has "
            f"{len(log)} {log}")
    for token, sid in zip(hist, log):
        if token in mapping and mapping[token] != sid:
            problems.append(f"token {token} maps to two snapshots {mapping[token]} and {sid}")
        mapping.setdefault(token, sid)
    refs = meta.get("refs") or {}
    for name, token in table.refs:
        if token in mapping:
            continue
        sid = (refs.get(name) or {}).get("snapshot-id")
        if sid is not None:
            mapping[token] = sid
    for s in meta.get("snapshots") or []:
        wap = (s.get("summary") or {}).get("wap.id")
        if wap and staged_token(wap) not in mapping:
            mapping[staged_token(wap)] = s.get("snapshot-id")
    for token, sid in (seed or {}).items():
        mapping.setdefault(token, sid)
    by_id: dict[int, str] = {}
    for token, sid in mapping.items():
        if sid in by_id and by_id[sid] != token:
            problems.append(f"snapshot {sid} is both {by_id[sid]} and {token}")
        by_id.setdefault(sid, token)
    return mapping, problems


def ancestry(meta: dict, sid) -> list:
    """sid, its parent, ... from metadata.json parent links (newest first)."""
    parents = {s.get("snapshot-id"): s.get("parent-snapshot-id")
               for s in meta.get("snapshots") or []}
    out, seen = [], set()
    while sid is not None and sid not in seen and sid in parents:
        out.append(sid)
        seen.add(sid)
        sid = parents[sid]
    return out


def generic_checks(before: TableState, after: TableState, meta_before: dict,
                   meta_after: dict, ids_before: dict, *, new_snapshots_expected: int,
                   new_parents: dict[str, str] | None = None) -> tuple[list[Check], dict]:
    """The history oracle every Batch C step gets, from metadata.json only."""
    ids_after, problems = map_tokens(after.table, meta_after, seed=ids_before)
    checks = [Check("model tokens align with metadata.json (snapshot-log, refs)",
                    not problems, problems)]
    moved = {t: (ids_before[t], ids_after.get(t)) for t in ids_before
             if t in ids_after and ids_after[t] != ids_before[t]}
    checks.append(Check("every pre-existing token keeps its snapshot id", not moved, moved))
    current_token = after.table.current_snapshot.token if after.table.current_snapshot else None
    checks.append(Check("current snapshot is the predicted one",
                        current_token is not None
                        and meta_after.get("current-snapshot-id") == ids_after.get(current_token),
                        {"token": current_token, "expected": ids_after.get(current_token),
                         "actual": meta_after.get("current-snapshot-id")}))
    real_refs = {n: r.get("snapshot-id") for n, r in (meta_after.get("refs") or {}).items()}
    model_refs = {n: ids_after.get(t) for n, t in after.table.refs}
    checks.append(Check("refs (names and snapshot ids) equal the prediction",
                        real_refs == model_refs, {"expected": model_refs, "actual": real_refs}))
    lost = sorted({s.get("snapshot-id") for s in meta_before.get("snapshots") or []}
                  - {s.get("snapshot-id") for s in meta_after.get("snapshots") or []})
    checks.append(Check("no snapshot lost", not lost, lost))
    new = new_snapshots(meta_before, meta_after)
    checks.append(Check("number of new snapshots", len(new) == new_snapshots_expected,
                        {"expected": new_snapshots_expected,
                         "actual": [s.get("snapshot-id") for s in new]}))
    for token, parent_token in (new_parents or {}).items():
        sid = ids_after.get(token)
        snap = _snap(meta_after, sid)
        checks.append(Check(f"new snapshot {token}'s parent is {parent_token}",
                            bool(snap) and snap.get("parent-snapshot-id")
                            == ids_after.get(parent_token),
                            {"expected": ids_after.get(parent_token),
                             "actual": snap.get("parent-snapshot-id")}))
    checks.append(Check("table uuid unchanged",
                        meta_before.get("table-uuid") == meta_after.get("table-uuid")))
    return checks, ids_after


# --------------------------------------------------------------------------------
# I/O: metadata.json through the catalog DB pointer, object listing
# --------------------------------------------------------------------------------

def read_metadata(ctx, namespace: str, table: str) -> tuple[str | None, dict | None, str | None]:
    """(pointer, parsed metadata.json, error). Never through the client under test."""
    from ...oracles import storage as storage_oracle
    from ...runner import reconciliation

    readable, pointer = reconciliation._catalog_db_pointer(ctx, table, namespace)
    if not readable:
        return None, None, "catalog database unreadable"
    if not pointer:
        return None, None, "no catalog row for the table"
    try:
        meta = storage_oracle.read_table_metadata(
            ctx.object_store_container, pointer,
            access_key=ctx.access_key, secret_key=ctx.secret_key)
    except storage_oracle.StorageError as exc:
        return pointer, None, f"metadata.json unreadable: {exc}"[:300]
    return pointer, meta, None


def list_table_objects(ctx, meta: dict) -> set[str] | None:
    """Every object key under the table location, as ``s3://bucket/key`` URIs."""
    from ...oracles import storage as storage_oracle

    location = (meta.get("location") or "").rstrip("/")
    try:
        bucket, key = storage_oracle.parse_s3_uri(location + "/")
    except storage_oracle.StorageError:
        bucket, key = storage_oracle.parse_s3_uri(location + "/x")
        key = key[:-1]
    try:
        keys = storage_oracle.list_objects(ctx.object_store_container, bucket, prefix=key,
                                           access_key=ctx.access_key, secret_key=ctx.secret_key)
    except storage_oracle.StorageError:
        return None
    return {f"s3://{bucket}/{k}" for k in keys}


MARKER = "BATCHC_ROW "


def marker_select(columns: Iterable[str], source: str) -> str:
    """A SELECT whose rows print as ``BATCHC_ROW {json}``.

    The marker keeps these rows out of `spark._parse_json_rows`, so the executor's
    own row oracle still reads the TABLE back and compares it with the model, while
    this family's oracle parses the metadata-table rows separately.
    """
    from ..spark import json_row

    return f"SELECT concat('{MARKER}', {json_row(*columns)}) FROM {source}"


def marker_select_named(pairs: Iterable[tuple[str, str]], source: str) -> str:
    """Like `marker_select`, with explicit field names (``named_struct``)."""
    body = ", ".join(f"'{name}', {expr}" for name, expr in pairs)
    return (f"SELECT concat('{MARKER}', to_json(named_struct({body}), "
            f"map('ignoreNullFields', 'false'))) FROM {source}")


def marker_rows(stdout: str) -> list[dict]:
    out = []
    for line in re.sub(r"\x1b\[[0-9;]*m", "", stdout or "").splitlines():
        line = line.strip()
        if line.startswith(MARKER):
            try:
                out.append(json.loads(line[len(MARKER):]))
            except json.JSONDecodeError:
                continue
    return out


def tab_rows(stdout: str, width: int) -> list[list[str]]:
    """Plain spark-sql result lines with ``width`` tab-separated fields (CALL output)."""
    out = []
    for line in (stdout or "").splitlines():
        parts = line.rstrip("\n").split("\t")
        if len(parts) == width and all(p.strip() for p in parts):
            out.append([p.strip() for p in parts])
    return out


def iso_utc(ms: int) -> str:
    """A Spark TIMESTAMP literal (UTC session) for epoch milliseconds."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


# --------------------------------------------------------------------------------
# Base class for every Batch C adapter
# --------------------------------------------------------------------------------

@dataclass
class Obs:
    """What an operation-specific check sees."""

    before: PlanningState
    after: PlanningState
    meta_before: dict
    meta_after: dict
    ids_before: dict
    ids_after: dict
    stdout: str
    rows_at: dict
    objects: set[str] | None = None
    pointer: str | None = None


class HistoryAdapter(BaseAdapter):
    """A Batch C operation: typed binding, fixture, runtime ids, history oracle.

    Subclasses set ``operation_id``, ``fixture``, ``binding`` and implement
    ``target_sql`` and ``op_effect`` (and ``op_checks``). ``negative = True`` makes
    the binding a structural EXPECTED_NEGATIVE: the assertion is a safe rejection,
    graded only against ``spec/expected_rejections/`` (D9/D10), never a success.
    """

    minimum_format = 1
    fixture: str | None = None
    #: Typed parameters of the single atomic binding (besides ``fixture``).
    binding: dict = {}
    negative = False
    negative_reason = ""
    #: Ids the SQL needs at run time (fixture steps add their own).
    needs_ids = True
    evidence_url = "https://iceberg.apache.org/docs/latest/spark-procedures/"
    support_reason = ""
    #: Snapshots the operation itself adds, for the history oracle.
    new_snapshots = 0
    #: Refuse to run (BLOCKED_FIXTURE) when the model and the snapshot log do not
    #: align. Only a natural-binding adapter that needs no ids may relax this; its
    #: oracle then checks relations alone and records why.
    strict_alignment = True
    tags = ("historical_state",)

    # -- parameters and preconditions -------------------------------------------
    def args(self) -> dict:
        out = dict(self.binding)
        out["fixture"] = self.fixture or "history"
        return out

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if not is_base_root(state):
            return []
        if (state.table.format_version or 0) < self._fixture_floor():
            return []
        return [self.args()]

    def _fixture_floor(self) -> int:
        return fixture_model(self.fixture, base_table(2)).minimum_format if self.fixture else 1

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if args.get("_runtime") is None and not is_base_root(state):
            return Decision(Applicability.NOT_APPLICABLE,
                            f"fixture {args.get('fixture')!r} is built from the seeded base "
                            "root only (rows per snapshot are not modelled elsewhere)")
        if self.negative:
            return Decision(Applicability.EXPECTED_NEGATIVE, self.negative_reason)
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            self.support_reason or f"{self.operation_id} is documented Spark/Iceberg API",
            evidence=self.evidence_url,
        )

    # -- model -------------------------------------------------------------------
    def _fixture_applied(self, state, args) -> tuple[PlanningState, dict]:
        runtime = args.get("_runtime")
        if runtime is not None:
            return state, dict(runtime.get("rows_at") or {})
        table, fx = apply_fixture_model(args.get("fixture"), state.table)
        return state.with_table(table), dict(fx.rows_at)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        state, rows_at = self._fixture_applied(state, args)
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        if self.negative:
            return Effect(None, unknown=True,
                          reason=f"{self.operation_id} is modelled only as a safe rejection")
        table = self.op_effect(state.table, args, rows_at)
        if table is None:
            return Effect(None, unknown=True, reason=f"{self.operation_id}: no effect model")
        return Effect(state.with_table(table))

    def op_effect(self, table: TableState, args: dict, rows_at: dict) -> TableState | None:
        return table

    # -- execution ---------------------------------------------------------------
    def compile(self, state, args, actor) -> list[str]:
        runtime = args.get("_runtime") or {}
        return self.target_sql(_fq(state), args, runtime.get("ids") or {}, runtime)

    def target_sql(self, fq: str, args: dict, ids: dict, runtime: dict) -> list[str]:
        raise NotImplementedError(self.operation_id)

    def prepare_runtime(self, ctx, state, args, jars) -> dict:
        """Produce and validate the fixture, then bind runtime ids (execute.py hook)."""
        from .. import spark

        evidence: dict = {"fixture": args.get("fixture"), "steps": []}
        pointer, meta, error = read_metadata(ctx, state.namespace, state.table_name)
        if error:
            return {"ok": False, "reason": f"pre-fixture metadata: {error}", "evidence": evidence}
        ids, problems = map_tokens(state.table, meta)
        evidence["root_validation"] = {"pointer": pointer, "ids": ids, "problems": problems}
        if problems and not self.strict_alignment:
            return {"ok": True, "state": state, "meta": meta, "evidence": evidence,
                    "runtime": {"ids": {}, "rows_at": {}, "alignment_problems": problems,
                                "snapshots": {}, "ref_types": {}}}
        if problems:
            return {"ok": False, "evidence": evidence, "reason": (
                "the root does not match the model (fixture validation before use): "
                + "; ".join(problems))}
        table = state.table
        fx = None
        if is_base_root(state):
            fx = fixture_model(args.get("fixture"), table)
        rows_at = dict(fx.rows_at) if fx else {}
        fq = _fq(state)
        for step in (fx.steps if fx else []):
            missing = [t for t in step.needs if t not in ids]
            if missing:
                return {"ok": False, "evidence": evidence,
                        "reason": f"fixture step {step.label!r} lacks ids for {missing}"}
            statements = step.sql(fq, ids)
            run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
            record = {"label": step.label, "sql": statements, "returncode": run.returncode}
            evidence["steps"].append(record)
            if not run.ok:
                from ...runner import v4_verdicts

                record["exception_summary"] = v4_verdicts.exception_summary(
                    (run.stderr or "") + "\n" + (run.stdout or ""))
                return {"ok": False, "evidence": evidence,
                        "reason": f"fixture step {step.label!r} failed to execute"}
            _, meta_after, error = read_metadata(ctx, state.namespace, state.table_name)
            if error:
                return {"ok": False, "evidence": evidence, "reason": f"fixture metadata: {error}"}
            checks = step.validate(meta, meta_after, ids)
            table = step.model(table)
            new_ids, problems = map_tokens(table, meta_after, seed=ids)
            checks.append(Check("fixture: model tokens align with metadata.json",
                                not problems, problems))
            record["validation"] = [c.as_dict() for c in checks]
            if not all(c.passed for c in checks):
                return {"ok": False, "evidence": evidence, "reason": (
                    f"fixture step {step.label!r} did not validate: "
                    + "; ".join(c.name for c in checks if not c.passed))}
            meta, ids = meta_after, new_ids
        runtime = {"ids": ids, "rows_at": rows_at,
                   "snapshots": {s.get("snapshot-id"): {
                       "parent": s.get("parent-snapshot-id"),
                       "timestamp_ms": s.get("timestamp-ms"),
                       "summary": s.get("summary")} for s in meta.get("snapshots") or []},
                   "ref_types": dict(fx.ref_types) if fx else {}}
        evidence["bound_ids"] = ids
        evidence["fixture_note"] = fx.note if fx else ""
        checks = self.runtime_checks(runtime, args)
        evidence["runtime_checks"] = [c.as_dict() for c in checks]
        if not all(c.passed for c in checks):
            return {"ok": False, "evidence": evidence, "reason": (
                "runtime binding did not validate: "
                + "; ".join(c.name for c in checks if not c.passed))}
        return {"ok": True, "state": state.with_table(table), "runtime": runtime,
                "meta": meta, "evidence": evidence}

    def runtime_checks(self, runtime: dict, args: dict) -> list[Check]:
        """Extra preconditions on the bound runtime values (default: none)."""
        return []

    def verify_runtime(self, ctx, before, after, args, run, prepared) -> dict:
        """The history oracle (execute.py hook), from metadata.json in object storage."""
        pointer, meta_after, error = read_metadata(ctx, before.namespace, before.table_name)
        if error:
            return {"passed": False, "reason": f"post-step metadata: {error}", "checks": []}
        meta_before = (prepared or {}).get("meta") or {}
        runtime = (prepared or {}).get("runtime") or {}
        objects = list_table_objects(ctx, meta_after) if self.wants_objects else None
        return self.evaluate(before, after, args, meta_before, meta_after,
                             runtime, (run.stdout if run is not None else "") or "", objects,
                             pointer=pointer)

    wants_objects = False
    #: Effect-free (a read). The planner bounds consecutive read-only steps
    #: (`Policy.max_consecutive_reads`) for these as for READ.* (RL-C-003).
    read_only = False

    def evaluate(self, before, after, args, meta_before, meta_after, runtime, stdout,
                 objects=None, pointer: str | None = None) -> dict:
        """Pure: every check from the two metadata documents and the step output."""
        ids_before = dict(runtime.get("ids") or {})
        if runtime.get("alignment_problems"):
            # Relations only: the model's snapshot count differs from the log (an
            # earlier step's model counts snapshots differently). Recorded, not hidden.
            ids_after, _ = map_tokens(after.table, meta_after)
            # RL-0107 (auditor C-11): the skip used to be a PASSING check. Now the
            # relation-only checks that need no token alignment are asserted, and the
            # skip is evidence, not an assertion.
            lost = sorted({x.get("snapshot-id") for x in meta_before.get("snapshots") or []}
                          - {x.get("snapshot-id") for x in meta_after.get("snapshots") or []})
            new = new_snapshots(meta_before, meta_after)
            checks = [
                Check("no snapshot lost", not lost, lost),
                Check("number of new snapshots", len(new) == self.new_snapshots,
                      {"expected": self.new_snapshots,
                       "actual": [x.get("snapshot-id") for x in new]}),
                Check("table uuid unchanged",
                      meta_before.get("table-uuid") == meta_after.get("table-uuid")),
            ]
            alignment_skipped = runtime["alignment_problems"]
        else:
            alignment_skipped = None
            new_parents = self.new_parents(before.table, after.table)
            checks, ids_after = generic_checks(
                before, after, meta_before, meta_after, ids_before,
                new_snapshots_expected=self.new_snapshots, new_parents=new_parents)
        obs = Obs(before, after, meta_before, meta_after, ids_before, ids_after, stdout,
                  dict(runtime.get("rows_at") or {}), objects, pointer)
        checks.extend(self.op_checks(obs, args, runtime))
        out = {"passed": all(c.passed for c in checks),
               "source": "metadata.json read from object storage through the catalog "
                         "DB pointer (not the client under test)",
               "checks": [c.as_dict() for c in checks]}
        if alignment_skipped:
            out["token_alignment_not_checked"] = alignment_skipped
        return out

    def new_parents(self, before: TableState, after: TableState) -> dict[str, str]:
        """New main tokens and their model parents (branch-only ones: op_checks)."""
        old = history_tokens(before)
        return {t.token: t.parent for t in after.snapshot_history
                if t.token not in old and t.parent is not None}

    def op_checks(self, obs: Obs, args: dict, runtime: dict) -> list[Check]:
        return []

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "kind": "history oracle: metadata.json from object storage (verify_runtime)",
            "refs": dict(after.table.refs) if after else None,
            "main_log": [t.token for t in after.table.snapshot_history] if after else None,
            "rows": after.table.rows.as_dicts() if after else None,
        }


def ref_check(obs: Obs, name: str, *, token: str | None, type_: str | None = None,
              absent: bool = False) -> list[Check]:
    real = (obs.meta_after.get("refs") or {}).get(name)
    if absent:
        return [Check(f"ref {name} absent", real is None, real)]
    out = [Check(f"ref {name} points at {token}",
                 bool(real) and real.get("snapshot-id") == obs.ids_after.get(token),
                 {"expected": obs.ids_after.get(token), "actual": (real or {}).get("snapshot-id")})]
    if type_:
        out.append(Check(f"ref {name} is a {type_}", bool(real) and real.get("type") == type_, real))
    return out


def ref_unchanged(obs: Obs, name: str) -> Check:
    before = (obs.meta_before.get("refs") or {}).get(name)
    after = (obs.meta_after.get("refs") or {}).get(name)
    return Check(f"ref {name} byte-identical (snapshot, type, retention)", before == after,
                 {"before": before, "after": after})
