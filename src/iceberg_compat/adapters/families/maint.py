"""MAINT family adapters (Phase 4 Step 4, Batch D).

``MAINT.rewrite_binpack`` was moved verbatim from ``planner/operations.py`` in Phase 4
Step 3; Batch D keeps its operation id, compiled SQL and row oracle and adds the
physical oracle. Every other MAINT adapter is new here. `adapters/registry.py`
discovers this module through ``FAMILY`` and ``ADAPTERS``; measured capability is
``spec/capability/maint.json``; expected rejections are
``spec/expected_rejections/maint.json``.

Every procedure runs through Spark ``CALL system.*`` on the client under test. Each
adapter grades on two independent oracles, both required:

* **rows**: the executor compares the table's rows with the state model's prediction
  (maintenance must preserve logical content, and a fixture's own rows are modelled);
* **physical**: `physical_verify` asserts what the procedure did to the table's files,
  derived from the catalog DB pointer, ``metadata.json``, Avro manifests and the
  object listing (`_maint_physical`). Expected sets are computed from the
  pre-operation observation, never from the procedure's own output.

Capability claims cite the pinned runtime jars: every procedure class used here is
present in ``iceberg-spark-runtime-3.5_2.12`` for 1.10.1, 1.10.2, 1.11.0 and 1.12.0
(MEASURED by ``unzip -l``; Batch D worklog). A claim admits a probe in the observe
tier; only a measured run (``capability-record``) becomes evidence.
"""

from __future__ import annotations

import json
from typing import Iterable

from ..base import (Applicability, BaseAdapter, Capability, CapabilityDecision, Decision,
                    Effect, _fq)
from . import _maint_physical as mp
from ._maint_fixtures import (ORPHAN_CUTOFF, ORPHAN_CUTOFF_MS, PhysicalMixin,
                              expire_tokens, live_tokens, mark, marked, ref_tokens)

FAMILY = "MAINT"

_JARS = ("MEASURED: procedure class present in iceberg-spark-runtime-3.5_2.12 jars "
         "1.10.1/1.10.2/1.11.0/1.12.0 (unzip -l; docs/phase4/batches/batch-d.md)")


def _claim(procedure: str) -> CapabilityDecision:
    return CapabilityDecision(
        Capability.SUPPORTED,
        f"system.{procedure} is a documented Spark procedure on every stable pin",
        evidence=f"https://iceberg.apache.org/docs/latest/spark-procedures/ ; {_JARS}")


class _Maint(PhysicalMixin, BaseAdapter):
    minimum_format = 1
    tags = ("maintenance",)
    procedure = ""

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return _claim(self.procedure)

    def structural_precondition(self, state, args) -> Decision:
        refusal = self.fixture_precondition(state, args)
        if refusal is not None:
            return refusal
        return self.precondition(self.physical_fixture_state(state, args), args)

    def precondition(self, state, args) -> Decision:
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(self.effect(self.physical_fixture_state(state, args), args))

    def effect(self, state, args):
        return state

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {
            "rows_must_equal_exactly": after.table.rows.as_dicts() if after else None,
            "physical": f"{type(self).__name__}.oracle over object-storage observations",
        }


# ---------------------------------------------------------------------------
# Shared physical assertions
# ---------------------------------------------------------------------------

def _removed(before: dict, after: dict) -> set[str]:
    return set(before.get("objects") or {}) - set(after.get("objects") or {})


def _added(before: dict, after: dict) -> set[str]:
    return set(after.get("objects") or {}) - set(before.get("objects") or {})


def _current_readable(after: dict) -> dict:
    """Everything the current snapshot depends on still exists in storage."""
    needed = mp.reachable_from(after, mp.current_id(after), live_only=True)  # RL-0136
    missing = sorted(needed - set(after.get("objects") or {}))
    return mp.check(not missing and bool(needed), "all present", missing or "all present",
                    "manifest list, manifests and content files of the current snapshot")


def _new_snapshot(before: dict, after: dict) -> list[dict]:
    old = set(mp.snapshot_ids(before))
    return [s for s in after["metadata"]["snapshots"] if s["snapshot-id"] not in old]


def _pointer_unchanged(before: dict, after: dict) -> dict:
    return mp.check(before.get("pointer") == after.get("pointer"), before.get("pointer"),
                    after.get("pointer"), "no commit: authoritative catalog-DB pointer")


def _record_sum(files: dict) -> int:
    return sum(int(f.get("record_count") or 0) for f in files.values())


# ---------------------------------------------------------------------------
# Snapshot expiration
# ---------------------------------------------------------------------------

def _expirable(state) -> list[str]:
    """Live, not current, not referenced by any ref (tags/branches protect)."""
    table = state.table
    current = table.current_snapshot.token if table.current_snapshot else None
    protected = ref_tokens(table) | {current}
    return [t for t in live_tokens(table) if t not in protected]


def _has_branch(state) -> bool:
    return any(name == "maint_br" for name, _ in state.table.refs)


class _Expire(_Maint):
    procedure = "expire_snapshots"

    def precondition(self, state, args) -> Decision:
        if _has_branch(state):
            return Decision(Applicability.NOT_APPLICABLE,
                            "a retained branch changes expiry; only MAINT.expire_branch models it")
        if not self.expired_tokens(state, args):
            return Decision(Applicability.NOT_APPLICABLE, "no eligible snapshot to expire")
        return Decision(Applicability.APPLICABLE)

    def expired_tokens(self, state, args) -> set[str]:
        return set(_expirable(state))

    def effect(self, state, args):
        return expire_tokens(state, self.expired_tokens(state, args))

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        mapping = prepared["token_map"]
        expired_tokens = self.expired_tokens(before_state, args)
        expired = sorted(mapping[t] for t in expired_tokens)
        retained = [mapping[t] for t in live_tokens(before_state.table)
                    if t not in expired_tokens]
        keep: set[str] = set()
        for sid in retained:
            # RL-0136: a tombstone in a retained snapshot does not keep a file alive.
            keep |= mp.reachable_from(before, sid, live_only=True)
        gone: set[str] = set()
        for sid in expired:
            gone |= mp.reachable_from(before, sid)
        stats_of_expired = {
            mp.key_of(s.get("statistics-path"))
            for s in before["metadata"]["statistics"] + before["metadata"]["partition_statistics"]
            if s.get("snapshot-id") in expired}
        expected_removed = ((gone | stats_of_expired) - keep) & set(before["objects"])
        removed = _removed(before, after)
        refs_before = {k: v.get("snapshot-id") for k, v in before["metadata"]["refs"].items()}
        refs_after = {k: v.get("snapshot-id") for k, v in after["metadata"]["refs"].items()}
        return {
            "expired_exactly_the_eligible_snapshots": mp.check(
                sorted(mp.snapshot_ids(after)) == sorted(retained), sorted(retained),
                sorted(mp.snapshot_ids(after)),
                f"expired tokens {sorted(expired_tokens)} -> {expired}"),
            "current_snapshot_unchanged": mp.check(
                mp.current_id(after) == mp.current_id(before), mp.current_id(before),
                mp.current_id(after)),
            "refs_unchanged": mp.check(refs_after == refs_before, refs_before, refs_after,
                                       "tags and branches still point where they did"),
            "removed_exactly_the_files_only_expired_snapshots_used": mp.check(
                removed == expected_removed, sorted(expected_removed), sorted(removed),
                "computed from the pre-operation manifests: reachable from an expired "
                "snapshot and from no retained one"),
            "every_retained_snapshot_still_readable": mp.check(
                not (keep - set(after["objects"])), [], sorted(keep - set(after["objects"])),
                "no object a retained snapshot depends on was deleted"),
            "metadata_pointer_moved": mp.check(
                after.get("pointer") != before.get("pointer"), "a new metadata.json",
                after.get("pointer")),
        }


class ExpireByTime(_Expire):
    """``older_than`` = the current snapshot's commit time: every older unprotected
    snapshot is eligible, the current one never is."""

    operation_id = "MAINT.expire_time"

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.expire_snapshots(table => '{_fq(state)}', "
                f"older_than => TIMESTAMP '{{{{ts:current}}}}', retain_last => 1)"]


class ExpireRetainLast(_Expire):
    """All snapshots are old enough by time; ``retain_last => 2`` alone keeps the
    current snapshot and its parent. Fixture ``retain3`` (a third snapshot) makes the
    count, not the time, decide."""

    operation_id = "MAINT.expire_retain"
    recipe = "retain3"
    retain_last = 2

    def expired_tokens(self, state, args) -> set[str]:
        live = live_tokens(state.table)
        kept = set(live[-self.retain_last:]) | ref_tokens(state.table)
        return {t for t in live if t not in kept}

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.expire_snapshots(table => '{_fq(state)}', "
                f"older_than => TIMESTAMP '{{{{ts_after:current}}}}', "
                f"retain_last => {self.retain_last})"]


class ExpireIds(_Expire):
    """Explicit ``snapshot_ids``: exactly the named eligible snapshot expires."""

    operation_id = "MAINT.expire_ids"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        candidates = _expirable(state)
        return [{"token": candidates[0]}] if candidates else []

    def expired_tokens(self, state, args) -> set[str]:
        token = args.get("token")
        return {token} if token in _expirable(state) else set()

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.expire_snapshots(table => '{_fq(state)}', "
                f"snapshot_ids => array({{{{sid:{args['token']}}}}}))"]


class ExpireProtectedByTag(ExpireByTime):
    """Fixture ``tagged``: tag the current snapshot, then commit again. Expiry by time
    must keep the tagged snapshot and everything it reads."""

    operation_id = "MAINT.expire_protected"
    recipe = "tagged"
    tags = ("maintenance", "historical_state")

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        out = super().oracle(before_state, success_state, args, prepared, after, stdout)
        tagged = (after["metadata"]["refs"].get("maint_keep") or {}).get("snapshot-id")
        needed = mp.reachable_from(after, tagged, live_only=True) if tagged else set()  # RL-0136
        missing = sorted(needed - set(after["objects"]))
        out["tagged_snapshot_still_readable"] = mp.check(
            tagged in mp.snapshot_ids(after) and needed and not missing,
            "tag resolves; every object it reads exists", {"tag": tagged, "missing": missing})
        return out


class ExpireWithBranchRetention(_Expire):
    """Fixture ``branched``: a branch at the old head retaining 2 snapshots, then two
    commits on main. Expiry by time removes only the main-only snapshot; the branch's
    two ancestors survive although they are old enough."""

    operation_id = "MAINT.expire_branch"
    recipe = "branched"
    tags = ("maintenance", "historical_state")
    branch_min_snapshots = 2

    def precondition(self, state, args) -> Decision:
        if not self.expired_tokens(state, args):
            return Decision(Applicability.NOT_APPLICABLE, "no eligible snapshot to expire")
        return Decision(Applicability.APPLICABLE)

    def expired_tokens(self, state, args) -> set[str]:
        live = live_tokens(state.table)
        head = dict(state.table.refs).get("maint_br")
        if head not in live:
            return set()
        branch_kept = set(live[: live.index(head) + 1][-self.branch_min_snapshots:])
        return {t for t in _expirable(state) if t not in branch_kept}

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.expire_snapshots(table => '{_fq(state)}', "
                f"older_than => TIMESTAMP '{{{{ts:current}}}}', retain_last => 1)"]


class ExpireCurrentRejected(_Maint):
    """Safe negative: expiring the current snapshot by id must be refused and must
    change nothing. Expected rejection ER-MAINT-001 (RemoveSnapshots guard)."""

    operation_id = "MAINT.expire_current"
    procedure = "expire_snapshots"

    def structural_precondition(self, state, args) -> Decision:
        table = state.table
        if not table.exists or table.current_snapshot is None:
            return Decision(Applicability.NOT_APPLICABLE, "no current snapshot")
        current = table.current_snapshot.token
        if any(token == current for name, token in table.refs if name != "main"):
            return Decision(Applicability.NOT_APPLICABLE,
                            "another ref also holds the current snapshot; the refusal "
                            "message would list it too, so it is not the registered case")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        "expiring the current snapshot must be refused")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(None, unknown=True,
                      reason="expiring the current snapshot has no success model")

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.expire_snapshots(table => '{_fq(state)}', "
                f"snapshot_ids => array({{{{sid:current}}}}))"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        return {"rejection_expected": mp.check(False, "rejected", "succeeded")}


# ---------------------------------------------------------------------------
# Orphan file cleanup
# ---------------------------------------------------------------------------

def _eligible(obs: dict, cutoff_ms: int) -> set[str]:
    referenced = mp.referenced(obs)
    return {k for k, meta in (obs.get("objects") or {}).items()
            if k not in referenced
            and (mp.parse_iso(meta.get("last_modified")) or cutoff_ms) < cutoff_ms}


def orphan_removal_check(before: dict, removed: set[str], lo_ms: int, hi_ms: int) -> dict:
    """RL-0151: Iceberg's cutoff is known only to lie in [lo_ms, hi_ms]. Every orphan
    older than lo_ms must be removed; nothing outside the orphans older than hi_ms may
    be (files in between may go either way)."""
    must, may = _eligible(before, lo_ms), _eligible(before, hi_ms)
    note = "eligible = unreferenced AND older than the cutoff, computed beforehand"
    if hi_ms != lo_ms:
        note += (f"; cutoff known only within [{lo_ms}, {hi_ms}] ms: "
                 f"{len(may - must)} file(s) in that window may go either way")
    return mp.check(must <= removed <= may, sorted(must), sorted(removed), note)


class _Orphan(_Maint):
    """Orphans are planted in object storage (backdated, `_maint_fixtures`), because
    the procedure refuses an ``older_than`` within the last 24 hours. Listing uses
    ``prefix_listing => true``: MEASURED, the Hadoop listing path fails with "No
    FileSystem for scheme s3" on this stack, which stores tables through S3FileIO."""

    recipe = "orphan"
    procedure = "remove_orphan_files"
    dry_run = False
    location: str | None = None
    explicit_cutoff = True

    def sql(self, state, args, actor) -> list[str]:
        parts = [f"table => '{_fq(state)}'", "prefix_listing => true"]
        if self.explicit_cutoff:
            parts.append(f"older_than => TIMESTAMP '{ORPHAN_CUTOFF}'")
        if self.dry_run:
            parts.append("dry_run => true")
        if self.location:
            parts.append(f"location => '{self.location.format(fq=_fq(state).replace('.', '/'))}'")
        return [f"CALL system.remove_orphan_files({', '.join(parts)})"]

    def precondition(self, state, args) -> Decision:
        if marked(state, "orphan_cleanup"):
            return Decision(Applicability.NOT_APPLICABLE,
                            "orphan cleanup already ran in this history; nothing new is orphaned")
        return Decision(Applicability.APPLICABLE)

    def effect(self, state, args):
        return mark(state, "orphan_cleanup", self.operation_id)

    def cutoff_ms(self, prepared: dict) -> int:
        return ORPHAN_CUTOFF_MS

    def cutoff_window(self, prepared: dict) -> tuple[int, int]:
        """The earliest and latest cutoff Iceberg can have used (RL-0151)."""
        c = self.cutoff_ms(prepared)
        return c, c

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        eligible = _eligible(before, self.cutoff_ms(prepared))
        planted = [p for p in prepared["fixture"].get("planted") or []]
        removed = _removed(before, after)
        referenced = mp.referenced(before)
        out = {
            "no_commit": _pointer_unchanged(before, after),
            "no_referenced_object_removed": mp.check(
                not (removed & referenced), [], sorted(removed & referenced),
                "referenced = metadata log, every snapshot's manifest list, manifests and "
                "content files, statistics files"),
            "current_snapshot_readable": _current_readable(after),
        }
        if self.dry_run:
            listed = {mp.key_of(line.strip()) for line in stdout.splitlines()
                      if line.strip().startswith(("s3://", "s3a://", "s3n://"))}
            listed.discard(None)
            out["dry_run_lists_exactly_the_eligible_orphans"] = mp.check(
                listed == eligible, sorted(eligible), sorted(listed))
            out["dry_run_removes_nothing"] = mp.check(not removed, [], sorted(removed))
        else:
            out["removed_exactly_the_eligible_orphans"] = orphan_removal_check(
                before, removed, *self.cutoff_window(prepared))
        for item in planted:
            should_go = item["backdated"] and not self.dry_run
            out[f"planted_{item['label']}_{'removed' if should_go else 'retained'}"] = mp.check(
                (item["key"] in removed) == should_go, should_go, item["key"] in removed,
                item["key"])
        return out


class OrphanDryRun(_Orphan):
    operation_id = "MAINT.orphan_dry"
    dry_run = True


class OrphanDelete(_Orphan):
    operation_id = "MAINT.orphan_delete"


class OrphanRecentRetained(_Orphan):
    """Default ``older_than`` (three days before the call): the old orphan goes, the
    recent one stays."""

    operation_id = "MAINT.orphan_recent"
    recipe = "orphan_old_and_recent"
    explicit_cutoff = False

    def cutoff_ms(self, prepared: dict) -> int:
        observed = [mp.parse_iso(m.get("last_modified"))
                    for m in (prepared["observation"].get("objects") or {}).values()]
        newest = max(v for v in observed if v is not None)
        return newest - 3 * 24 * 3600 * 1000

    def cutoff_window(self, prepared: dict) -> tuple[int, int]:
        # RL-0151: Iceberg cuts at (its clock at the call) - 3 days. The call comes after
        # the newest observed object and before this oracle runs; 2 minutes of margin
        # for the host and Docker VM clocks.
        import time
        return (self.cutoff_ms(prepared),
                int(time.time() * 1000) - 3 * 24 * 3600 * 1000 + 120_000)


class OrphanSchemeMismatch(_Orphan):
    """``location`` given as ``s3a://``: every live file is listed under a scheme that
    differs from the ``s3://`` paths in metadata. The documented handling (default
    ``equal_schemes`` maps s3a/s3n to s3) must still recognise them as live."""

    operation_id = "MAINT.orphan_mismatch"
    location = "s3a://warehouse/{fq}"


# ---------------------------------------------------------------------------
# Data-file rewrites
# ---------------------------------------------------------------------------

def rewrite_groups(files: dict, min_input_files: int) -> dict:
    """``files`` restricted to partition groups of at least ``min_input_files`` files.
    A file written under a spec without a field gets None for it (coercion to the
    union partition type)."""
    names = sorted({n for v in files.values() for n in (v.get("partition") or {})})
    groups: dict[tuple, list[str]] = {}
    for key, v in files.items():
        part = v.get("partition") or {}
        groups.setdefault(tuple(part.get(n) for n in names), []).append(key)
    return {k: files[k] for keys in groups.values() if len(keys) >= min_input_files
            for k in keys}


class _Rewrite(_Maint):
    procedure = "rewrite_data_files"
    min_live_data_files = 2

    def precondition(self, state, args) -> Decision:
        if len(live_tokens(state.table)) < 2:
            # Phase 3's precondition for MAINT.rewrite_binpack, kept for the family.
            return Decision(Applicability.NOT_APPLICABLE, "needs at least two snapshots to compact")
        last = state.table.current_snapshot
        if last is not None and last.kind in ("compact", "replace"):
            return Decision(Applicability.NOT_APPLICABLE,
                            "the last commit was a rewrite: nothing small left to compact")
        return Decision(Applicability.APPLICABLE)

    def effect(self, state, args):
        table = state.table.with_snapshot("compact", len(state.table.snapshot_history) + 1)
        return state.with_table(table)

    #: ``min-input-files`` of the SQL (``rewrite-all`` qualifies every group: 1).
    min_input_files = 2

    def validate(self, state, args, obs, prepared) -> dict:
        count = len(self.selected(obs))
        return {"enough_small_data_files": mp.check(
            count >= self.min_live_data_files, f">= {self.min_live_data_files}", count,
            "data files in partition groups that reach min-input-files (RL-0146)")}

    def candidates(self, before: dict) -> dict:
        return mp.live_data(before)

    def selected(self, before: dict) -> dict:
        """The files the procedure rewrites: candidates grouped by partition (each file's
        partition coerced to the union of every spec's fields, as RewriteDataFiles
        groups them), keeping only groups of at least ``min-input-files`` files. Every
        file is far below the minimum file size, so the size thresholds never select a
        smaller group (RL-0146: a partition holding one file is not rewritten)."""
        return rewrite_groups(self.candidates(before), self.min_input_files)

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        live_before = mp.live_data(before)
        live_after = mp.live_data(after)
        selected = self.selected(before)
        untouched = {k: v for k, v in live_before.items() if k not in selected}
        added = {k: v for k, v in live_after.items() if k not in live_before}
        new = _new_snapshot(before, after)
        expected_rows = len(success_state.table.rows)
        deletes_after = mp.live_deletes(after)
        out = {
            "new_replace_snapshot": mp.check(
                bool(new) and all((s.get("summary") or {}).get("operation") == "replace"
                                  for s in new),
                "replace", [(s.get("summary") or {}).get("operation") for s in new]),
            "selected_files_no_longer_live": mp.check(
                not (set(selected) & set(live_after)), [],
                sorted(set(selected) & set(live_after))),
            "fewer_files_replace_them": mp.check(
                0 < len(added) < len(selected), f"1..{len(selected) - 1}", len(added)),
            "unselected_files_untouched": mp.check(
                all(k in live_after for k in untouched), sorted(untouched),
                sorted(set(untouched) & set(live_after))),
            "rewritten_files_still_in_storage": mp.check(
                not (set(selected) - set(after["objects"])), [],
                sorted(set(selected) - set(after["objects"])),
                "a rewrite never deletes files older snapshots read"),
            "current_snapshot_readable": _current_readable(after),
        }
        if not deletes_after:
            out["live_record_count_equals_rows"] = mp.check(
                _record_sum(live_after) == expected_rows, expected_rows,
                _record_sum(live_after), "no live deletes: data files hold exactly the rows")
        else:
            out["no_rows_lost"] = mp.check(
                _record_sum(live_after) >= expected_rows, f">= {expected_rows}",
                _record_sum(live_after))
        return out


class RewriteDataFiles(_Rewrite):
    """Gate 7: maintenance. Logical rows must be unchanged; physical layout may not.

    Phase 3 adapter (SQL unchanged); Batch D adds the physical oracle: every live data
    file is replaced by fewer files, nothing is lost, older files remain readable.
    """

    operation_id = "MAINT.rewrite_binpack"

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        # Unchanged from Phase 3: no documentation claim, evidence only. WG-10
        # (test_capability_loss_after_a_transition_blocks_the_suffix) relies on this
        # adapter blocking when evidence is withdrawn, so Batch D does not add a claim.
        # Consequence, recorded in the Batch D worklog: its atomic probe is
        # BLOCKED_CAPABILITY_UNKNOWN until a measured entry exists.
        return evidence.lookup(self.operation_id, state)

    def sql(self, state, args, actor) -> list[str]:
        return [
            f"CALL system.rewrite_data_files(table => '{_fq(state)}', "
            f"options => map('min-input-files','2'))"
        ]


class RewriteSort(_Rewrite):
    operation_id = "MAINT.rewrite_sort"
    sort_order = "id DESC NULLS LAST"

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', strategy => 'sort', "
                f"sort_order => '{self.sort_order}', options => map('min-input-files','2'))"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        out = super().oracle(before_state, success_state, args, prepared, after, stdout)
        before = prepared["observation"]
        out["table_sort_order_unchanged"] = mp.check(
            after["metadata"]["default_sort_order_id"] == before["metadata"]["default_sort_order_id"],
            before["metadata"]["default_sort_order_id"], after["metadata"]["default_sort_order_id"],
            "a rewrite with an explicit sort order does not change the table's sort order")
        return out


class RewriteZOrder(RewriteSort):
    """No false ordering guarantee: the table's sort order is not changed and the
    rewritten files do not claim the table's (identity) order."""

    operation_id = "MAINT.rewrite_zorder"
    sort_order = "zorder(id, v)"

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        out = super().oracle(before_state, success_state, args, prepared, after, stdout)
        before = prepared["observation"]
        added = {k: v for k, v in mp.live_data(after).items() if k not in mp.live_data(before)}
        claims = sorted({v.get("sort_order_id") for v in added.values()}, key=str)
        out["rewritten_files_claim_no_table_order"] = mp.check(
            all(c in (None, 0) for c in claims), "sort_order_id null or 0 (unsorted)", claims)
        return out


class RewriteHilbertRejected(_Maint):
    """No Hilbert strategy is reachable through Spark SQL on any stable pin: the
    procedure accepts only ``binpack`` or ``sort`` (RewriteDataFilesProcedure, 1.10.1
    lines 185-186, 1.12.0 lines 201-202) and the sort-order grammar has only
    ``zorder``. 1.12.0's core API adds a ``hilbert`` default method, which the Spark
    3.5 runtime does not implement and the procedure cannot reach. Safe negative;
    expected rejection ER-MAINT-002."""

    operation_id = "MAINT.rewrite_hilbert"
    procedure = "rewrite_data_files"

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.KNOWN_UNSUPPORTED,
            "strategy 'hilbert' is refused by RewriteDataFilesProcedure on every stable pin",
            evidence="explicit_guard_in_source: apache/iceberg RewriteDataFilesProcedure.java "
                     "(1.10.1 L185-186, 1.10.2 L186, 1.11.0 L202, 1.12.0 L201-202)",
            basis="explicit_guard_in_source")

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists or state.table.current_snapshot is None:
            return Decision(Applicability.NOT_APPLICABLE, "no table with data")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(None, unknown=True, reason="no Hilbert rewrite success model")

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', "
                f"strategy => 'hilbert', options => map('min-input-files','2'))"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        return {"rejection_expected": mp.check(False, "rejected", "succeeded")}


class RewriteFiltered(_Rewrite):
    """``where => "p = 'a'"``: only files whose rows all have p = 'a' (manifest bounds,
    decoded independently) are rewritten; the others stay live and untouched."""

    operation_id = "MAINT.rewrite_filter"
    value_hex = "a".encode().hex()

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', where => \"p = 'a'\", "
                f"options => map('min-input-files','2'))"]

    def candidates(self, before: dict) -> dict:
        return {k: v for k, v in mp.live_data(before).items()
                if (v.get("lower_bounds") or {}).get("2") == self.value_hex
                and (v.get("upper_bounds") or {}).get("2") == self.value_hex}

    def validate(self, state, args, obs, prepared) -> dict:
        selected = self.selected(obs)
        others = len(mp.live_data(obs)) - len(selected)
        return {
            "at_least_two_matching_files": mp.check(len(selected) >= 2, ">= 2", len(selected)),
            "at_least_one_other_file": mp.check(others >= 1, ">= 1", others),
        }


class RewritePartialProgress(_Rewrite):
    operation_id = "MAINT.rewrite_partial"

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', options => map("
                f"'min-input-files','2','partial-progress.enabled','true',"
                f"'partial-progress.max-commits','10'))"]


class RewriteMergeOnRead(_Rewrite):
    """Fixture ``mixed_deleted``: one data file with a position delete (Spark MoR) and
    an equality delete (pinned Java fixture helper, gate 8). After compaction the
    deleted rows stay deleted: no resurrection, and the live data files hold exactly
    the visible rows."""

    operation_id = "MAINT.rewrite_mor"
    minimum_format = 2
    recipe = "mixed_deleted"
    min_live_data_files = 1
    min_input_files = 1  # rewrite-all

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', "
                f"options => map('rewrite-all','true'))"]

    def validate(self, state, args, obs, prepared) -> dict:
        deletes = mp.live_deletes(obs)
        kinds = sorted({d.get("content") for d in deletes.values()})
        return {"position_and_equality_deletes_live": mp.check(
            1 in kinds and 2 in kinds, [1, 2], kinds,
            "content 1 = position deletes (or DV), 2 = equality deletes")}

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        out = super().oracle(before_state, success_state, args, prepared, after, stdout)
        out.pop("live_record_count_equals_rows", None)
        out.pop("no_rows_lost", None)
        out.pop("fewer_files_replace_them", None)
        live_after = mp.live_data(after)
        out["deletes_materialised_in_rewritten_files"] = mp.check(
            _record_sum(live_after) == len(success_state.table.rows),
            len(success_state.table.rows), _record_sum(live_after),
            "the rewritten files hold exactly the visible rows: deleted rows were dropped, "
            "not carried forward")
        return out


# ---------------------------------------------------------------------------
# Manifest rewrites
# ---------------------------------------------------------------------------

class RewriteManifests(_Maint):
    operation_id = "MAINT.rewrite_manifests"
    procedure = "rewrite_manifests"
    content = 0

    def precondition(self, state, args) -> Decision:
        last = state.table.current_snapshot
        if last is not None and last.kind == "manifest_rewrite":
            return Decision(Applicability.NOT_APPLICABLE, "manifests were just rewritten")
        return Decision(Applicability.APPLICABLE)

    def effect(self, state, args):
        table = state.table.with_snapshot("manifest_rewrite",
                                          len(state.table.snapshot_history) + 1)
        return state.with_table(table)

    def validate(self, state, args, obs, prepared) -> dict:
        count = len(mp.manifests_of(obs, content=self.content))
        return {"at_least_two_manifests": mp.check(count >= 2, ">= 2", count)}

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_manifests(table => '{_fq(state)}')"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        m_before = mp.manifests_of(before, content=self.content)
        m_after = mp.manifests_of(after, content=self.content)
        return {
            "live_file_set_unchanged": mp.check(
                set(mp.live_files(after)) == set(mp.live_files(before)),
                sorted(mp.live_files(before)), sorted(mp.live_files(after)),
                "data and delete files, from the decoded manifests"),
            "manifests_replaced_by_fewer": mp.check(
                0 < len(m_after) < len(m_before) and not set(m_after) & set(m_before),
                f"fewer than {len(m_before)}, all new", m_after),
            "new_replace_snapshot": mp.check(
                [(s.get("summary") or {}).get("operation") for s in _new_snapshot(before, after)]
                == ["replace"], ["replace"],
                [(s.get("summary") or {}).get("operation") for s in _new_snapshot(before, after)]),
            "current_snapshot_readable": _current_readable(after),
        }


class RewriteDeleteManifests(RewriteManifests):
    """Fixture ``mixed_deleted``: a position-delete manifest and an equality-delete
    manifest. RewriteManifestsSparkAction rewrites delete manifests separately
    (1.10.1 line 211)."""

    operation_id = "MAINT.rewrite_delete_manifests"
    minimum_format = 2
    recipe = "mixed_deleted"
    content = 1


# ---------------------------------------------------------------------------
# Position delete rewrites
# ---------------------------------------------------------------------------

class RewritePositionDeletes(_Maint):
    """Fixture ``position_deleted_twice``: two position deletes on one data file. The
    rewrite replaces them; the same rows stay deleted and every surviving delete file
    references a live data file."""

    operation_id = "MAINT.rewrite_position_deletes"
    minimum_format = 2
    procedure = "rewrite_position_delete_files"
    recipe = "position_deleted_twice"
    where: str | None = None

    def effect(self, state, args):
        table = state.table.with_snapshot("delete_rewrite",
                                          len(state.table.snapshot_history) + 1)
        return state.with_table(table)

    def targeted(self, obs: dict) -> dict:
        # RL-0120: a V3 deletion vector (.puffin) is not a position-delete FILE the
        # action rewrites (MEASURED: 1.10.1 and 1.12.0 leave it live, same-version
        # baselines s9-bl-rewritepos-*); at V3 the precondition is unproducible natively.
        return {k: v for k, v in mp.live_deletes(obs).items()
                if v.get("content") == 1 and not k.endswith(".puffin")}

    def validate(self, state, args, obs, prepared) -> dict:
        count = len(self.targeted(obs))
        return {"position_delete_files_to_rewrite": mp.check(count >= 1, ">= 1", count)}

    def sql(self, state, args, actor) -> list[str]:
        where = f", where => \"{self.where}\"" if self.where else ""
        return [f"CALL system.rewrite_position_delete_files(table => '{_fq(state)}', "
                f"options => map('rewrite-all','true'){where})"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        targeted = self.targeted(before)
        others = {k: v for k, v in mp.live_deletes(before).items() if k not in targeted}
        deletes_after = mp.live_deletes(after)
        new = {k: v for k, v in deletes_after.items() if k not in mp.live_deletes(before)}
        live_data_after = set(mp.live_data(after))
        dangling = sorted(k for k, v in new.items()
                          if v.get("referenced_data_file")
                          and mp.key_of(v["referenced_data_file"]) not in live_data_after)
        return {
            "targeted_delete_files_replaced": mp.check(
                not (set(targeted) & set(deletes_after)) and bool(new), "replaced",
                {"still_live": sorted(set(targeted) & set(deletes_after)), "new": sorted(new)}),
            "other_delete_files_untouched": mp.check(
                all(k in deletes_after for k in others), sorted(others),
                sorted(set(others) & set(deletes_after))),
            "data_files_unchanged": mp.check(
                set(mp.live_data(after)) == set(mp.live_data(before)),
                sorted(mp.live_data(before)), sorted(mp.live_data(after))),
            "new_delete_files_reference_live_data": mp.check(not dangling, [], dangling),
            "current_snapshot_readable": _current_readable(after),
        }


class RewritePositionDeletesFiltered(RewritePositionDeletes):
    """Fixture ``partitioned_position_deleted``: partitions m and n each carry
    position deletes. ``where => "p = 'm'"`` rewrites only m's."""

    operation_id = "MAINT.rewrite_position_filter"
    recipe = "partitioned_position_deleted"
    where = "p = 'm'"

    def targeted(self, obs: dict) -> dict:
        m = "m".encode().hex()
        # Phase 4.5 (RL-0143): a delete file written under a spec WITHOUT the p
        # partition field (e.g. before the fixture partitioned the table) cannot be
        # pruned by "p = 'm'": the filter projects to always-true on that spec, so the
        # action includes it. MEASURED (p45-b3000-stage2, 1.10.1 x 1.10.2): such a file
        # was rewritten and the oracle had expected it untouched.
        return {k: v for k, v in mp.live_deletes(obs).items()
                if v.get("content") == 1 and not k.endswith(".puffin")  # RL-0120
                and ((v.get("partition") or {}).get("p") in ("m", m)
                     or "p" not in (v.get("partition") or {}))}

    def validate(self, state, args, obs, prepared) -> dict:
        out = super().validate(state, args, obs, prepared)
        others = len(mp.live_deletes(obs)) - len(self.targeted(obs))
        out["deletes_outside_the_filter"] = mp.check(others >= 1, ">= 1", others)
        return out


def _dangling(obs: dict) -> dict:
    """Delete files that apply to no live data file, by the rule in
    RemoveDanglingDeletesSparkAction (1.10.1 lines 52-57, 184-193): position deletes
    with sequence < the partition's min data sequence, equality deletes with sequence
    <= it, DVs whose referenced data file is not live. Computed from the decoded
    manifests (all fixtures here are single-partition per delete)."""
    data = mp.live_data(obs)
    out = {}
    for key, d in mp.live_deletes(obs).items():
        part = json.dumps(d.get("partition") or {}, sort_keys=True)
        seqs = [v.get("sequence_number") for v in data.values()
                if json.dumps(v.get("partition") or {}, sort_keys=True) == part]
        min_seq = min(seqs) if seqs else None
        seq = d.get("sequence_number")
        is_dv = d.get("file_format") == "PUFFIN"
        if is_dv:
            if mp.key_of(d.get("referenced_data_file")) not in data:
                out[key] = d
        elif min_seq is None:
            out[key] = d
        elif d.get("content") == 1 and seq is not None and seq < min_seq:
            out[key] = d
        elif d.get("content") == 2 and seq is not None and seq <= min_seq:
            out[key] = d
    return out


class RemoveDanglingDeletes(_Rewrite):
    """Fixture ``dangling_deleted``: a position delete that no longer applies to any
    live data file. ``remove-dangling-deletes`` (rewrite_data_files option; there is
    no standalone procedure) must remove exactly the dangling deletes and nothing
    that still applies."""

    operation_id = "MAINT.remove_dangling"
    minimum_format = 2
    recipe = "dangling_deleted"
    min_live_data_files = 1
    min_input_files = 1  # rewrite-all

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.rewrite_data_files(table => '{_fq(state)}', "
                f"options => map('rewrite-all','true','remove-dangling-deletes','true'))"]

    def validate(self, state, args, obs, prepared) -> dict:
        found = sorted(_dangling(obs))
        return {"a_dangling_delete_exists": mp.check(bool(found), ">= 1", found)}

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        dangling = set(_dangling(before))
        applying = set(mp.live_deletes(before)) - dangling
        deletes_after = set(mp.live_deletes(after))
        return {
            "dangling_deletes_removed": mp.check(
                not (dangling & deletes_after), [], sorted(dangling & deletes_after)),
            "applying_deletes_kept_or_materialised": mp.check(
                _record_sum(mp.live_data(after)) >= len(success_state.table.rows)
                and (not (applying - deletes_after)
                     or _record_sum(mp.live_data(after)) == len(success_state.table.rows)),
                "kept, or rewritten into the data", sorted(applying - deletes_after)),
            "new_snapshot": mp.check(bool(_new_snapshot(before, after)), ">= 1",
                                     len(_new_snapshot(before, after))),
            "current_snapshot_readable": _current_readable(after),
        }


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------

def _distinct(rows: list[dict], column: str) -> int:
    return len({r.get(column) for r in rows if r.get(column) is not None})


class ComputeTableStats(_Maint):
    """A Puffin statistics file for the current snapshot, registered in metadata.json,
    whose theta-sketch NDV per column equals the exact distinct count of the modelled
    rows (exact at this size)."""

    operation_id = "MAINT.stats_table"
    procedure = "compute_table_stats"

    def precondition(self, state, args) -> Decision:
        if not len(state.table.rows):
            return Decision(Applicability.NOT_APPLICABLE, "no rows to summarise")
        current = state.table.current_snapshot
        if current is not None and marked(state, "table_statistics", current.token):
            return Decision(Applicability.NOT_APPLICABLE,
                            "the current snapshot already has table statistics")
        return Decision(Applicability.APPLICABLE)

    def effect(self, state, args):
        return mark(state, "table_statistics", state.table.current_snapshot.token)

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.compute_table_stats(table => '{_fq(state)}')"]

    def physical_observe(self, ctx, state, args) -> dict:
        obs = super().physical_observe(ctx, state, args)
        footers = {}
        for stats in (obs.get("metadata") or {}).get("statistics") or []:
            key = mp.key_of(stats.get("statistics-path"))
            try:
                footers[key] = mp.read_puffin_footer(mp.fetch_bytes(ctx, key))
            except Exception as exc:  # noqa: BLE001 - recorded, then fails the oracle
                footers[key] = {"error": str(exc)[:200]}
        obs["puffin_footers"] = footers
        return obs

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        current = mp.current_id(after)
        entries = [s for s in after["metadata"]["statistics"] if s.get("snapshot-id") == current]
        entry = entries[0] if entries else {}
        key = mp.key_of(entry.get("statistics-path"))
        footer = (after.get("puffin_footers") or {}).get(key) or {}
        field_ids = {f.name: f.field_id for f in success_state.table.schema.fields}
        rows = success_state.table.rows.as_dicts()
        expected = {str(field_ids[c]): _distinct(rows, c) for c in field_ids}
        observed = {str(b["fields"][0]): int((b.get("properties") or {}).get("ndv", -1))
                    for b in footer.get("blobs") or []
                    if b.get("type") == "apache-datasketches-theta-v1" and b.get("fields")}
        size = ((after.get("objects") or {}).get(key) or {}).get("size")
        return {
            "no_new_snapshot": mp.check(mp.snapshot_ids(after) == mp.snapshot_ids(before),
                                        mp.snapshot_ids(before), mp.snapshot_ids(after)),
            "statistics_registered_for_current_snapshot": mp.check(
                len(entries) == 1, 1, len(entries)),
            "statistics_file_exists_with_recorded_size": mp.check(
                size is not None and size == entry.get("file-size-in-bytes"),
                entry.get("file-size-in-bytes"), size),
            "puffin_blobs_bound_to_current_snapshot": mp.check(
                bool(footer.get("blobs"))
                and all(b.get("snapshot-id") == current for b in footer.get("blobs") or []),
                current, [b.get("snapshot-id") for b in footer.get("blobs") or []]),
            "ndv_per_column_equals_exact_distinct_count": mp.check(
                observed == expected, expected, observed,
                "theta sketch NDV vs the distinct non-null values of the modelled rows"),
        }


class ComputePartitionStats(_Maint):
    """Fixture ``partitioned`` (MEASURED: the procedure refuses an unpartitioned table,
    "Table must be partitioned"). A partition statistics file for the current snapshot
    is registered and present with its recorded size."""

    operation_id = "MAINT.stats_partition"
    procedure = "compute_partition_stats"
    recipe = "partitioned"

    def effect(self, state, args):
        return mark(state, "partition_statistics", state.table.current_snapshot.token)

    def sql(self, state, args, actor) -> list[str]:
        return [f"CALL system.compute_partition_stats(table => '{_fq(state)}')"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        current = mp.current_id(after)
        entries = [s for s in after["metadata"]["partition_statistics"]
                   if s.get("snapshot-id") == current]
        entry = entries[0] if entries else {}
        key = mp.key_of(entry.get("statistics-path"))
        size = ((after.get("objects") or {}).get(key) or {}).get("size")
        return {
            "no_new_snapshot": mp.check(mp.snapshot_ids(after) == mp.snapshot_ids(before),
                                        mp.snapshot_ids(before), mp.snapshot_ids(after)),
            "partition_statistics_registered_for_current_snapshot": mp.check(
                len(entries) == 1, 1, len(entries)),
            "partition_statistics_file_exists_with_recorded_size": mp.check(
                size is not None and size == entry.get("file-size-in-bytes"),
                entry.get("file-size-in-bytes"), size),
            "file_is_new": mp.check(key in _added(before, after), "added by this call", key),
        }


# ---------------------------------------------------------------------------
# Metadata file retention
# ---------------------------------------------------------------------------

class MetadataRetention(_Maint):
    """``write.metadata.delete-after-commit.enabled`` with ``previous-versions-max=1``:
    the property commit itself prunes the metadata log to one entry and deletes exactly
    the metadata files that fell out of it; nothing a snapshot reads is touched."""

    operation_id = "MAINT.metadata_cleanup"
    procedure = "(table properties; no procedure)"

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            "write.metadata.delete-after-commit.enabled / previous-versions-max are "
            "documented table properties",
            evidence="https://iceberg.apache.org/docs/latest/maintenance/#remove-old-metadata-files")

    def precondition(self, state, args) -> Decision:
        if marked(state, "metadata_retention"):
            return Decision(Applicability.NOT_APPLICABLE, "metadata retention already set")
        return Decision(Applicability.APPLICABLE)

    def effect(self, state, args):
        return mark(state, "metadata_retention", "previous-versions-max=1")

    def validate(self, state, args, obs, prepared) -> dict:
        count = len(obs["metadata"]["metadata_log"])
        return {"metadata_log_longer_than_retention": mp.check(count >= 2, ">= 2", count)}

    def sql(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES ("
                f"'write.metadata.delete-after-commit.enabled'='true', "
                f"'write.metadata.previous-versions-max'='1')"]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        before = prepared["observation"]
        tracked_before = {mp.key_of(m) for m in before["metadata"]["metadata_log"]} | {
            mp.key_of(before["pointer"])}
        tracked_after = {mp.key_of(m) for m in after["metadata"]["metadata_log"]} | {
            mp.key_of(after["pointer"])}
        expected_removed = (tracked_before - tracked_after) & set(before["objects"])
        removed = _removed(before, after)
        snapshot_files: set[str] = set()
        for sid in mp.snapshot_ids(before):
            snapshot_files |= mp.reachable_from(before, sid)
        return {
            "metadata_log_pruned_to_retention": mp.check(
                len(after["metadata"]["metadata_log"]) <= 1, "<= 1",
                len(after["metadata"]["metadata_log"])),
            "removed_exactly_the_untracked_metadata_files": mp.check(
                removed == expected_removed and bool(expected_removed),
                sorted(expected_removed), sorted(removed)),
            "current_and_logged_metadata_present": mp.check(
                not (tracked_after - set(after["objects"])), [],
                sorted(tracked_after - set(after["objects"]))),
            "no_snapshot_file_removed": mp.check(
                not (snapshot_files & removed), [], sorted(snapshot_files & removed)),
            "snapshots_unchanged": mp.check(
                mp.snapshot_ids(after) == mp.snapshot_ids(before), mp.snapshot_ids(before),
                mp.snapshot_ids(after), "a property change commits no snapshot"),
        }


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    RewriteDataFiles(),
    ExpireByTime(),
    ExpireRetainLast(),
    ExpireIds(),
    ExpireProtectedByTag(),
    ExpireWithBranchRetention(),
    ExpireCurrentRejected(),
    OrphanDryRun(),
    OrphanDelete(),
    OrphanRecentRetained(),
    OrphanSchemeMismatch(),
    RewriteSort(),
    RewriteZOrder(),
    RewriteHilbertRejected(),
    RewriteFiltered(),
    RewritePartialProgress(),
    RewriteMergeOnRead(),
    RewriteManifests(),
    RewriteDeleteManifests(),
    RewritePositionDeletes(),
    RewritePositionDeletesFiltered(),
    RemoveDanglingDeletes(),
    ComputeTableStats(),
    ComputePartitionStats(),
    MetadataRetention(),
)
