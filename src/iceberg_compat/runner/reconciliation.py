"""Commit-state reconciliation and the no-forbidden-mutation check.

Moved verbatim out of ``v4_slice`` (Phase 4, open item O1) so that every executor
grades a rejection from the same independent evidence: the gate-level
``runner/execute.py`` and the V4 slice now share one implementation. The only
change is that the namespace is a parameter instead of the V4 slice's constant;
``v4_slice`` keeps thin wrappers bound to its own namespace, so its behaviour is
unchanged.

Rules (decision D9, ADR-0007): the authoritative pointer is the JDBC catalog row in
Postgres, never the REST server under test; an unknown commit is decided from the
catalog DB, metadata.json and an object listing; unreferenced new files may remain
after a rejection (``GLOBAL.NO_COMMIT_ON_REJECTION``) and are listed as orphans.
"""

from __future__ import annotations

import subprocess

from . import timing

from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..services.state import StackContext

# Same vocabulary as gate 9's `reconcile_commit` and `v4_verdicts`.
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"
UNKNOWN = "UNKNOWN"


def _is_leaf_manifest(name: str) -> bool:
    """A leaf manifest is named ``<uuid>-m<N>.<ext>``."""
    stem = name.rsplit(".", 1)[0]
    tail = stem.rsplit("-", 1)[-1]
    return tail.startswith("m") and tail[1:].isdigit()



# --------------------------------------------------------------------------------
# Commit-state evidence: reconciliation and the no-forbidden-mutation check
# --------------------------------------------------------------------------------

def _catalog_db_pointer(
    ctx: StackContext, table: str, namespace: str
) -> tuple[bool, str | None]:
    """The AUTHORITATIVE pointer: the JDBC catalog's own row in Postgres.

    Read directly from the database, not through the REST server under test -- a
    server that mis-reports a commit must not also be the witness to it.
    Returns ``(readable, metadata_location_or_None)``.
    """
    sql = (
        "select metadata_location from iceberg_tables "
        f"where table_namespace='{namespace}' and table_name='{table}'"
    )
    completed = subprocess.run(
        ["docker", "exec", ctx.db_container,
         "psql", "-U", "iceberg", "-d", "iceberg_catalog", "-At", "-c", sql],
        capture_output=True, text=True, timeout=60,
    )
    if completed.returncode != 0:
        return False, None
    value = completed.stdout.strip()
    return True, (value or None)


def _object_kind(key: str) -> str:
    name = key.rsplit("/", 1)[-1]
    if "/data/" in key:
        if name.endswith(".puffin"):
            return "deletion_vector_file"
        if "delete" in name:
            return "delete_file"
        return "data_file"
    if name.endswith(".metadata.json"):
        return "table_metadata_json"
    if name.startswith("root-"):
        return "root_manifest"
    if name.startswith("snap-"):
        return "manifest_list"
    if _is_leaf_manifest(name):
        return "leaf_manifest"
    return "other"


@timing.timed("oracle")
def capture_commit_state(ctx: StackContext, table: str, namespace: str) -> dict:
    """Everything reconciliation needs, from three sources the client cannot touch.

    * catalog DB row (authoritative pointer) and, separately, the REST view of it;
    * the metadata.json the pointer names, parsed from object storage -- snapshot
      list, current snapshot, latest snapshot summary;
    * a full listing of the table's prefix in object storage, so files written by an
      attempt that never committed (orphans) are visible.
    """
    state: dict = {"table": table, "errors": []}
    readable, pointer = _catalog_db_pointer(ctx, table, namespace)
    if not readable:
        state["errors"].append("catalog database unreadable")
    state["catalog_db_pointer"] = pointer
    state["table_exists"] = pointer is not None
    try:
        state["rest_pointer"] = catalog_oracle.load_table(
            ctx.rest_url, namespace, table
        ).get("metadata_location")
    except catalog_oracle.CatalogError as exc:
        state["rest_pointer"] = None
        state["rest_error"] = str(exc)[:300]
    state["snapshot_ids"] = []
    if pointer:
        try:
            raw = storage_oracle.read_table_metadata(
                ctx.object_store_container, pointer,
                access_key=ctx.access_key, secret_key=ctx.secret_key,
            )
            snapshots = raw.get("snapshots") or []
            # RL-0109: the format the table is really at (A-03).
            state["format_version"] = raw.get("format-version")
            state["snapshot_ids"] = [s.get("snapshot-id") for s in snapshots]
            state["current_snapshot_id"] = raw.get("current-snapshot-id")
            state["latest_snapshot_summary"] = (snapshots[-1].get("summary") if snapshots
                                                else None)
            state["snapshot_files"] = storage_oracle.summarise_metadata(raw).get(
                "snapshot_files") or []
        except storage_oracle.StorageError as exc:
            state["errors"].append(f"metadata.json unreadable: {exc}"[:300])
    try:
        state["objects"] = sorted(storage_oracle.list_objects(
            ctx.object_store_container, ctx.bucket,
            prefix=f"{namespace}/{table}/",
            access_key=ctx.access_key, secret_key=ctx.secret_key,
        ))
    except storage_oracle.StorageError as exc:
        state["objects"] = None
        state["errors"].append(f"object listing failed: {exc}"[:300])
    return state


def _by_kind(keys) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for key in sorted(keys):
        out.setdefault(_object_kind(key), []).append(key.rsplit("/", 1)[-1])
    return out


_DATA_WRITES = ("INSERT", "MERGE", "UPDATE", "DELETE")


def _kind(statement: str) -> str:
    head = statement.lstrip().upper()
    if head.startswith("INSERT INTO") and " VALUES " in head:
        return "insert_values"  # always exactly one snapshot when it commits
    return "data_write" if head.startswith(_DATA_WRITES) else "other"


def failing_statement_index(statements: list[str], stderr: str) -> int | None:
    """Which statement of a multi-statement step failed (RL-0101), from spark-sql's own
    ``Failed in [<statement>]`` line; None when it cannot be told."""
    import re as _re

    failed = [m.group(1) for m in _re.finditer(r"Failed in \[(.*?)\]", stderr or "",
                                               _re.S)]
    if not failed:
        return None
    norm = lambda t: " ".join(t.split())  # noqa: E731
    target = norm(failed[-1])
    hits = [i for i, st in enumerate(statements) if norm(st).startswith(target[:120])
            or target.startswith(norm(st)[:120])]
    return hits[-1] if len(hits) == 1 else None


def reconcile(before: dict, after: dict, *, statements: list[str] | None = None,
              failing_index: int | None = None) -> dict:
    """Decide COMMITTED / ABORTED / UNKNOWN for one attempted operation.

    Same rule as gate 9's ``failures.Harness.reconcile_commit`` -- never consult the
    client's report, which is exactly what is missing -- applied to evidence a v4
    table supports. Gate 9 looks for a marker row by reading the table back through
    the client; here the client under test may be unable to read its own table, so
    the marker is structural: each case owns a uniquely named table written by one
    actor, so the attempt's identity is "a snapshot not in the pre-attempt set".

    * ABORTED   authoritative pointer unchanged AND snapshot set unchanged AND REST
                agrees with the database. New objects are listed as orphans.
    * COMMITTED pointer moved AND no prior snapshot lost: a data commit when a new
                snapshot exists, a metadata-only commit otherwise (RL-0101: before
                Step 9 a metadata-only commit was "inconsistent", so a rejected DDL
                that nevertheless changed the table was INCONCLUSIVE_COMMIT instead of
                a forbidden mutation).
    * UNKNOWN   anything else, any source unreadable, or the REST server unable to
                confirm a table the database holds. Reported, never guessed.

    Per statement (RL-0101, S8-F7): Spark runs a step's statements one by one, each its
    own commit, and stops at the first failure. When the failing statement is known
    (``failing_index``) and is a data write, the earlier statements' commits are
    accounted for: each earlier ``INSERT ... VALUES`` adds exactly one snapshot, DDL
    adds none (but may move the pointer). The failing write COMMITTED iff exactly one
    snapshot beyond those exists, ABORTED iff none; anything else stays UNKNOWN.
    """
    result: dict = {
        "method": (
            "independent: catalog DB row (authoritative pointer) + REST load + "
            "metadata.json parsed from object storage + object listing; the client's "
            "own report is not consulted"
        ),
        "pointer_before": before.get("catalog_db_pointer"),
        "pointer_after": after.get("catalog_db_pointer"),
        "rest_pointer_after": after.get("rest_pointer"),
        "snapshot_ids_before": before.get("snapshot_ids"),
        "snapshot_ids_after": after.get("snapshot_ids"),
    }
    errors = list(before.get("errors") or []) + list(after.get("errors") or [])
    if errors:
        result.update(outcome=UNKNOWN, reason="; ".join(errors))
        return result
    before_objects = set(before.get("objects") or [])
    after_objects = set(after.get("objects") or [])
    new_objects = after_objects - before_objects
    removed = before_objects - after_objects
    result["new_objects_by_kind"] = _by_kind(new_objects)
    result["removed_objects"] = sorted(removed)

    new_snapshots = [s for s in after.get("snapshot_ids") or []
                     if s not in (before.get("snapshot_ids") or [])]
    lost_snapshots = [s for s in before.get("snapshot_ids") or []
                      if s not in (after.get("snapshot_ids") or [])]
    result["new_snapshot_ids"] = new_snapshots
    result["lost_snapshot_ids"] = lost_snapshots
    moved = before.get("catalog_db_pointer") != after.get("catalog_db_pointer")
    rest_after = after.get("rest_pointer")
    if rest_after is not None and rest_after != after.get("catalog_db_pointer"):
        result.update(outcome=UNKNOWN, reason=(
            "the REST server and the catalog database disagree about the pointer"))
        return result
    if after.get("rest_error") and after.get("catalog_db_pointer"):
        # C-12: the database holds the table but the REST server could not load it.
        result.update(outcome=UNKNOWN, reason=(
            "the REST server could not confirm the table the catalog database holds: "
            + str(after.get("rest_error"))[:200]))
        return result
    if statements and failing_index is not None and len(statements) > 1:
        earlier = statements[:failing_index]
        failing = statements[failing_index]
        result["statement_level"] = {
            "failing_index": failing_index, "failing_statement": failing[:300],
            "earlier_statements": [e[:200] for e in earlier],
        }
        if _kind(failing) != "other" and not lost_snapshots and all(
                _kind(e) in ("insert_values", "other") for e in earlier):
            expected_earlier = sum(_kind(e) == "insert_values" for e in earlier)
            extra = len(new_snapshots) - expected_earlier
            result["statement_level"].update(
                earlier_snapshots_expected=expected_earlier,
                earlier_statements_moved_pointer=moved and bool(earlier))
            if extra == 0:
                result.update(outcome=ABORTED, reason=(
                    "per statement: the failing data write added no snapshot beyond "
                    f"the {expected_earlier} its earlier statements account for; "
                    "pointer movement, if any, is the earlier statements' commits"))
                result["orphans_by_kind"] = _by_kind(new_objects)
                result["orphan_count"] = len(new_objects)
                return result
            if extra == 1:
                result.update(outcome=COMMITTED, commit_kind="data", reason=(
                    "per statement: exactly one snapshot beyond the earlier "
                    "statements' commits: the failing data write committed"))
                return result
        if moved or new_snapshots or lost_snapshots:
            result.update(outcome=UNKNOWN, reason=(
                "per statement: the earlier statements' commits cannot be separated from "
                "the failing one's"))
            return result
        # Phase 4.5 (RL-0125): nothing moved at all, so no statement committed,
        # whatever kind the failing one is (a CALL or a read); fall through to ABORTED.
        # Before, a failing non-write statement in a multi-statement step was UNKNOWN
        # even with the table untouched, and its rejection INCONCLUSIVE_COMMIT.
    if not moved and not new_snapshots and not lost_snapshots:
        result.update(outcome=ABORTED, reason=(
            "authoritative pointer and snapshot set unchanged: nothing committed"))
        # Unreferenced by construction: no new metadata references them.
        result["orphans_by_kind"] = _by_kind(new_objects)
        result["orphan_count"] = len(new_objects)
        return result
    if moved and new_snapshots and not lost_snapshots:
        result.update(outcome=COMMITTED, commit_kind="data", reason=(
            "pointer moved to metadata containing a snapshot absent before the attempt"))
        return result
    if moved and not new_snapshots and not lost_snapshots and not (
            statements and len(statements) > 1):
        # A single statement moved the pointer without a snapshot: metadata-only.
        result.update(outcome=COMMITTED, commit_kind="metadata", reason=(
            "pointer moved to new metadata without a new snapshot: a metadata-only "
            "commit"))
        return result
    result.update(outcome=UNKNOWN, reason=(
        f"inconsistent evidence: pointer_moved={moved}, new={new_snapshots}, "
        f"lost={lost_snapshots}"))
    return result


def mutation_from(reconciliation: dict, *, rows_changed: bool | None = None) -> dict:
    """GLOBAL.NO_COMMIT_ON_REJECTION, derived from a reconciliation.

    Unreferenced new files may remain (the spec allows it); a moved pointer, a new or
    lost snapshot, a deleted pre-existing object, or changed visible rows may not.
    """
    outcome = reconciliation.get("outcome")
    removed = reconciliation.get("removed_objects") or []
    if outcome == UNKNOWN:
        mutated: bool | None = None
    else:
        mutated = outcome == COMMITTED or bool(removed) or bool(rows_changed)
    orphans = reconciliation.get("orphans_by_kind") or {}
    record = {
        "mutated": mutated,
        "source": "reconciliation (catalog DB + metadata.json + object listing)",
        "pointer_unchanged": reconciliation.get("pointer_before")
        == reconciliation.get("pointer_after"),
        "new_snapshots": reconciliation.get("new_snapshot_ids"),
        "removed_preexisting_objects": removed,
        "rows_changed": rows_changed,
        "orphans_left": reconciliation.get("orphan_count"),
        "orphans_by_kind": orphans,
    }
    if mutated is False and orphans:
        record["why_orphans_are_not_a_forbidden_mutation"] = (
            "GLOBAL.NO_COMMIT_ON_REJECTION (SCENARIO_SPECIFICATION.md section 3): 'no "
            "visible partial table state, no extra committed rows, relevant catalog "
            "pointer/refs unchanged; unreferenced files may remain.' The authoritative "
            "pointer and the snapshot set are unchanged and no pre-existing object was "
            "removed, so no metadata references these files: they are orphans written "
            "before the commit was refused, reclaimable by orphan-file cleanup, and "
            "invisible to every reader"
        )
    return record
