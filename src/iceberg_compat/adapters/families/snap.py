"""SNAP family adapters: rollback, set-current, cherry-pick, WAP, fast-forward, ancestry.

Phase 4 Step 4, Batch C. Every operation is a Spark stored procedure
(``CALL ic.system.<procedure>``) bound to snapshot ids read from metadata.json at run
time, on a fixture from ``spec/phase1/fixtures.json`` produced and validated before
use (`_history`). The oracle reads metadata.json again afterwards: main's pointer
log, the current snapshot, every ref, new snapshots and their parents, and the
summary fields the operation must write (``source-snapshot-id`` for a cherry-pick).
The executor separately reads the table back and compares the rows with the model.

Semantics the models encode, verified in the Iceberg source at both corner tags
(apache-iceberg-1.10.1 and 1.12.0; identical in these respects):

* ``CherryPickOperation``: an append whose parent is NOT the current snapshot is
  re-applied as a new snapshot carrying ``source-snapshot-id``; a cherry-pick whose
  parent IS the current snapshot is a fast-forward -- main moves to the picked
  snapshot itself and no snapshot is created (``apply()``, 1.10.1 lines 176-192).
  ``publish_changes`` cherry-picks the staged WAP snapshot, so publishing a WAP
  write staged on the current snapshot is a fast-forward too.
* ``SetSnapshotOperation.rollbackToTime`` picks the latest ancestor strictly older
  than the timestamp (``<``, 1.10.1 line 151).

Negative variants (``rollback_nonancestor``, ``cherry_duplicate``,
``fast_forward_diverged``) are structural EXPECTED_NEGATIVE edges, graded only
against ``spec/expected_rejections/snap.json``.

Capability evidence: ``spec/capability/snap.json``.
"""

from __future__ import annotations

from . import _history as h
from ._history import Check, HistoryAdapter

FAMILY = "SNAP"

PROCEDURES = "https://iceberg.apache.org/docs/latest/spark-procedures/"


def _table_arg(fq: str) -> str:
    return f"'{fq}'"


class Procedure(HistoryAdapter):
    evidence_url = PROCEDURES
    support_reason = "documented Iceberg Spark procedure"


class RollbackToSnapshot(Procedure):
    operation_id = "SNAP.rollback_id"
    binding = {"to": "s1"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.rollback_to_snapshot({_table_arg(fq)}, {ids[args['to']]})"]

    def op_effect(self, table, args, rows_at):
        return h.move_main(table, args["to"], rows_at[args["to"]], "rollback")

    def op_checks(self, obs, args, runtime):
        out = h.tab_rows(obs.stdout, 2)
        want = [str(obs.ids_before[obs.before.table.current_snapshot.token]),
                str(obs.ids_after[args["to"]])]
        return [Check("procedure output (previous, current) agrees with metadata.json",
                      out == [want], {"expected": [want], "actual": out})]


class RollbackToTimestamp(Procedure):
    operation_id = "SNAP.rollback_time"
    binding = {"after": "s1", "before": "s2"}

    def instant(self, runtime, args) -> int | None:
        first, second = args["after"], args["before"]
        snaps = runtime.get("snapshots") or {}
        ids = runtime.get("ids") or {}
        t1 = (snaps.get(ids.get(first)) or {}).get("timestamp_ms")
        t2 = (snaps.get(ids.get(second)) or {}).get("timestamp_ms")
        if t1 is None or t2 is None or t1 >= t2:
            return None
        # Strictly between when possible; else t2 itself (rollbackToTime uses `<`).
        return t1 + (t2 - t1) // 2 if t2 - t1 >= 2 else t2

    def runtime_checks(self, runtime, args) -> list[Check]:
        return [Check("two ancestors with distinct timestamps to roll back between",
                      self.instant(runtime, args) is not None)]

    def target_sql(self, fq, args, ids, runtime):
        when = self.instant(runtime, args)
        return ["SET spark.sql.session.timeZone=UTC",
                f"CALL ic.system.rollback_to_timestamp({_table_arg(fq)}, "
                f"TIMESTAMP '{h.iso_utc(when)}')"]

    def op_effect(self, table, args, rows_at):
        target = args["after"]
        return h.move_main(table, target, rows_at[target], "rollback")


class RollbackNonAncestor(Procedure):
    operation_id = "SNAP.rollback_nonancestor"
    fixture = "diverged"
    binding = {"to": h.ref_token(h.AUDIT, 4)}
    negative = True
    negative_reason = ("rollback requires an ancestor of the current state; the audit "
                       "branch head is not one")

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.rollback_to_snapshot({_table_arg(fq)}, {ids[args['to']]})"]


class SetCurrentSnapshot(Procedure):
    operation_id = "SNAP.set_current"
    fixture = "diverged"
    binding = {"to": h.ref_token(h.AUDIT, 4)}

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.set_current_snapshot({_table_arg(fq)}, {ids[args['to']]})"]

    def op_effect(self, table, args, rows_at):
        return h.move_main(table, args["to"], rows_at[args["to"]], "set_current")


class SetCurrentByRef(Procedure):
    operation_id = "SNAP.set_ref"
    fixture = "branched"
    binding = {"ref": h.BRANCH}
    needs_ids = False

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.set_current_snapshot(table => {_table_arg(fq)}, "
                f"ref => '{args['ref']}')"]

    def op_effect(self, table, args, rows_at):
        token = h.ref_of(table, args["ref"])
        return h.move_main(table, token, rows_at[token], "set_current")


class CherryPickAppend(Procedure):
    operation_id = "SNAP.cherry_append"
    fixture = "diverged"
    binding = {"snapshot": h.ref_token(h.AUDIT, 4)}
    new_snapshots = 1

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.cherrypick_snapshot({_table_arg(fq)}, {ids[args['snapshot']]})"]

    def op_effect(self, table, args, rows_at):
        # The audit append (id 102) re-applied on main's head, as a NEW snapshot:
        # its parent (s1) is not the current snapshot, so this is not a fast-forward.
        return h.append(table, [h.FX["diverged_audit"]])

    def op_checks(self, obs, args, runtime):
        new = h.new_snapshots(obs.meta_before, obs.meta_after)
        summary = (new[0].get("summary") if len(new) == 1 else None) or {}
        source = str(obs.ids_before[args["snapshot"]])
        return [Check("new snapshot records source-snapshot-id = the picked snapshot",
                      summary.get("source-snapshot-id") == source,
                      {"expected": source, "actual": summary.get("source-snapshot-id")}),
                Check("new snapshot is an append", summary.get("operation") == "append",
                      summary.get("operation"))]


class CherryPickOverwrite(Procedure):
    """Cherry-pick a staged dynamic overwrite (``replace-partitions=true``).

    The base table is unpartitioned, so the overwrite replaces the single partition;
    it was staged on the current snapshot, so by `CherryPickOperation.apply` the pick
    is a fast-forward: main moves to the staged snapshot, nothing new is written. A
    non-fast-forward overwrite pick on an unpartitioned table would be refused once
    main had new files ("Cannot cherry-pick replace partitions with changed
    partition"); that variant is not this operation.
    """

    operation_id = "SNAP.cherry_overwrite"
    fixture = "staged_overwrite"
    binding = {"snapshot": h.staged_token(h.WAP_OVERWRITE_ID)}

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.cherrypick_snapshot({_table_arg(fq)}, {ids[args['snapshot']]})"]

    def op_effect(self, table, args, rows_at):
        token = args["snapshot"]
        return h.move_main(table, token, rows_at[token], "cherrypick_fast_forward")

    def op_checks(self, obs, args, runtime):
        snap = h._snap(obs.meta_after, obs.ids_after.get(args["snapshot"]))
        summary = snap.get("summary") or {}
        return [Check("the picked snapshot is a dynamic (replace-partitions) overwrite",
                      summary.get("operation") == "overwrite"
                      and summary.get("replace-partitions") == "true", summary)]


class CherryPickDuplicate(Procedure):
    operation_id = "SNAP.cherry_duplicate"
    fixture = "cherrypicked"
    binding = {"snapshot": h.ref_token(h.AUDIT, 4)}
    negative = True
    negative_reason = ("the audit append was already cherry-picked onto main; picking it "
                       "again must not duplicate its rows")

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.cherrypick_snapshot({_table_arg(fq)}, {ids[args['snapshot']]})"]


class PublishWap(Procedure):
    operation_id = "SNAP.publish_wap"
    fixture = "staged"
    binding = {"wap_id": h.WAP_ID}
    needs_ids = False

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.publish_changes({_table_arg(fq)}, '{args['wap_id']}')"]

    def op_effect(self, table, args, rows_at):
        # Staged on the current snapshot, so publishing is a fast-forward (see module).
        token = h.staged_token(args["wap_id"])
        return h.move_main(table, token, rows_at[token], "publish_fast_forward")

    def op_checks(self, obs, args, runtime):
        snap = h._snap(obs.meta_after, obs.meta_after.get("current-snapshot-id"))
        return [Check("main now points at the staged snapshot carrying wap.id",
                      (snap.get("summary") or {}).get("wap.id") == args["wap_id"],
                      snap.get("summary"))]


class FastForward(Procedure):
    operation_id = "SNAP.fast_forward"
    fixture = "branched"
    binding = {"branch": "main", "to": h.BRANCH}
    needs_ids = False

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.fast_forward({_table_arg(fq)}, '{args['branch']}', "
                f"'{args['to']}')"]

    def op_effect(self, table, args, rows_at):
        token = h.ref_of(table, args["to"])
        return h.move_main(table, token, rows_at[token], "fast_forward")

    def op_checks(self, obs, args, runtime):
        out = h.tab_rows(obs.stdout, 3)
        token = h.ref_of(obs.before.table, args["to"])
        want = [args["branch"], str(obs.ids_before[obs.before.table.current_snapshot.token]),
                str(obs.ids_after.get(token))]
        return [h.ref_unchanged(obs, args["to"]),
                Check("procedure output (branch, previous, updated) agrees with metadata.json",
                      out == [want], {"expected": [want], "actual": out})]


class FastForwardDiverged(Procedure):
    operation_id = "SNAP.fast_forward_diverged"
    fixture = "diverged"
    binding = {"branch": "main", "to": h.AUDIT}
    negative = True
    negative_reason = "main's head is not an ancestor of the audit head: no fast-forward"
    needs_ids = False

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.fast_forward({_table_arg(fq)}, '{args['branch']}', "
                f"'{args['to']}')"]


class AncestorsOf(Procedure):
    operation_id = "SNAP.ancestors"
    binding = {}
    needs_ids = False
    read_only = True

    def target_sql(self, fq, args, ids, runtime):
        return [f"CALL ic.system.ancestors_of({_table_arg(fq)})"]

    def op_checks(self, obs, args, runtime):
        chain = h.ancestry(obs.meta_after, obs.meta_after.get("current-snapshot-id"))
        stamps = {s.get("snapshot-id"): s.get("timestamp-ms")
                  for s in obs.meta_after.get("snapshots") or []}
        want = [[str(sid), str(stamps[sid])] for sid in chain]
        got = h.tab_rows(obs.stdout, 2)
        return [Check("reported ancestry equals metadata.json parent links (ids and "
                      "timestamps, newest first)", got == want and bool(want),
                      {"expected": want, "actual": got})]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    RollbackToSnapshot(),
    RollbackToTimestamp(),
    RollbackNonAncestor(),
    SetCurrentSnapshot(),
    SetCurrentByRef(),
    CherryPickAppend(),
    CherryPickOverwrite(),
    CherryPickDuplicate(),
    PublishWap(),
    FastForward(),
    FastForwardDiverged(),
    AncestorsOf(),
)
