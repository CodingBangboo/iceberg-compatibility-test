"""The V4 experimental vertical slice (V4-R03/R04/R05).

This is the only module that executes against the **unadopted** V4 draft format, and
everything it produces lands in a ledger kept apart from the adopted V1-V3 results.
`format/spec.md` line 29 says in terms that "Version 4 is under active development and
has not been formally adopted", so nothing here may be counted toward, or averaged
into, an adopted-format verdict.

What makes the slice worth running is narrow and comes straight from the V4-R01 audit
(``v4/V4-R01-feature-audit.json``). Of fourteen catalogued draft features, only two are
reachable through plain Spark SQL on pinned main without a Java fixture helper:

* **V4-F05** -- ``RootManifestProducer``. On main, every Spark write to a
  ``format-version=4`` table routes through it; it is absent from all four stable
  tags, where the legacy manifest-list producer handles v4 instead.
* **V4-F14** -- Parquet-encoded manifests.

V4-F14 is the useful one, because it is **physically observable from outside Iceberg**.
Our storage oracle reads object storage directly, so the manifest encoding can be
checked without asking the client what it thinks it wrote. That is the same shape as
the V2 ``.parquet`` versus V3 ``.puffin`` delete-representation evidence, and it is why
this slice asserts on bytes in the warehouse rather than on client self-reports.

**And it already paid for itself by contradicting the audit.** V4-R01 concluded from
source that nothing in 1.12.0 ever writes a Parquet manifest. MEASURED, the manifest
layer has two levels and the releases differ on them independently::

    client 1.10.1, format 4:  snap-*.avro     + *-m0.avro
    client 1.12.0, format 4:  snap-*.avro     + *-m0.parquet   <- leaf IS Parquet
    pinned main,   format 4:  root-*.parquet  (leaves folded into the root tree)

So ``MIN_FORMAT_VERSION_PARQUET_MANIFESTS`` is live at 1.12.0 for the leaf layer; what
is genuinely absent there is the root-manifest tree. The audit's own caveat says it is
a static source read and not execution evidence, so execution wins and the audit record
is corrected rather than defended.

Three disciplines are load-bearing here:

**A difference is not automatically a failure.** Two releases writing different physical
representations for the same declared *draft, unadopted* format version is the expected
condition of a format under active development. Recording it as FAIL_COMPATIBILITY would
manufacture a finding out of Iceberg working as intended. The probe therefore records
the measured per-layer shape and how it compares to the audit, and reduces to no verdict
at all.

**A rejection is not silently wrong data -- and not automatically "blocked" either.** A
command that reports success and returns the wrong rows has no message and is
``FAIL_CORRECTNESS``. A command that errors out is classified by ``v4_verdicts``:
``PASS_EXPECTED_REJECTION`` only when a registered, pre-declared expectation matches
precisely and no forbidden mutation occurred; ``FAIL_UNSAFE_REJECTION`` when the
rejection nevertheless changed committed state; ``INCONCLUSIVE_COMMIT`` when the commit
state is unknown and not yet reconciled from catalog and storage; ``FAIL_COMPATIBILITY``
when an adopted contract (the REST OpenAPI) was violated; and only otherwise
``BLOCKED_CAPABILITY_UNKNOWN``. An earlier version mapped every rejection to BLOCKED,
which let a draft format excuse a violated adopted contract and left unknown commits
unreconciled. An even earlier one compared only rows, so an errored command produced
``actual=[]`` and was misreported as a compatibility failure.

**A missing capability is not a pass.** When a cell cannot run at all, the record
carries the canonical blocked or inconclusive verdict with the captured error, never a
quiet skip.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..services import compose, jars as jars_service, state as state_service
from ..services.attest import compare_rows
from ..services.state import StackContext
from . import rest_contract_probe, transitions
from . import v4_verdicts as verdicts

NAMESPACE = "v4slice"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
#: The base fixture rows, written in two commits like every other lane.
BASE_A = ((1, "a", 10, "x"), (2, "a", 20, None))
BASE_B = ((3, "b", 30, "z"), (4, "b", 40, "w"))
TABLE_FORMAT = 4

#: Resolved from the lockfile at run time; this is only the fallback label.
MAIN_RELEASE = "main-3c9c63e64aea"


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(v) for v in row) + ")" for row in rows)


def _dicts(rows) -> list[dict]:
    return [{"id": i, "p": p, "v": v, "note": n} for (i, p, v, n) in rows]


def _check(
    passed: bool, expected, actual, note: str = "", *,
    derived_from: str | None = None, fixture_validity: bool = False,
) -> dict:
    """One assertion.

    ``derived_from`` names the step whose output the assertion inspects: when that
    step was rejected, the assertion is not evaluable and the step's own graded
    verdict speaks instead -- otherwise a rejection would be double-counted as a
    correctness failure. ``fixture_validity`` marks an assertion about whether the
    case tested what it claims to (e.g. the forced file layout); failing it is
    BLOCKED_FIXTURE, not a statement about Iceberg.
    """
    check = {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}
    if derived_from:
        check["derived_from"] = derived_from
    if fixture_validity:
        check["fixture_validity"] = True
    return check


@dataclass
class Cell:
    """One client x server combination in the experimental lane."""

    client: str
    server: str

    @property
    def is_main_client(self) -> bool:
        return self.client.startswith("main-")

    @property
    def is_main_server(self) -> bool:
        return self.server.startswith("main-")

    @property
    def kind(self) -> str:
        if self.is_main_client and self.is_main_server:
            return "main/main"
        if self.is_main_client:
            return "main-client/stable-server"
        if self.is_main_server:
            return "stable-client/main-server"
        return "stable/stable"

    @property
    def label(self) -> str:
        return f"c{self.client}__s{self.server}"


@dataclass
class SliceRecord:
    """One executed experimental case."""

    case_id: str
    mode: str
    cell: str
    cell_kind: str
    table_format: int = TABLE_FORMAT
    lane: str = "experimental_v4"
    transitions: int = 0
    verdict: str = "NOT_RUN"
    assertions: dict = field(default_factory=dict)
    #: Graded operations, each classified by `v4_verdicts.classify_step`, plus
    #: ungraded bookkeeping steps (status only). A rejected step lives here with its
    #: rejection class, reconciliation and forbidden-mutation evidence.
    steps: dict = field(default_factory=dict)
    observations: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def settle(self) -> "SliceRecord":
        """Derive the verdict from graded steps and assertions, never the reverse.

        * Every rejected operation was already graded by ``v4_verdicts.classify_step``
          (expected rejection / unsafe rejection / unknown commit / contract violation
          / blocked). Assertions that inspect a rejected step's output are not
          evaluable and are excluded, so a rejection is not double-counted as wrong
          data.
        * A remaining failed assertion means a command that *succeeded* produced the
          wrong result: ``FAIL_CORRECTNESS`` -- unless it is a fixture-validity
          assertion, which makes the case ``BLOCKED_FIXTURE`` instead.
        * The case verdict is the most severe of all of these (``v4_verdicts.fold``).
        """
        if self.verdict != verdicts.NOT_RUN:
            return self
        graded = [s["verdict"] for s in self.steps.values() if "verdict" in s]
        rejected = {name for name, s in self.steps.items() if s.get("succeeded") is False}
        evaluable = {
            k: v for k, v in self.assertions.items()
            if v.get("derived_from") not in rejected
        }
        if not graded and not evaluable:
            self.verdict = verdicts.INCONCLUSIVE_INFRA
            return self
        failed = [k for k, v in evaluable.items() if not v["passed"]]
        fixture_failed = [k for k in failed if evaluable[k].get("fixture_validity")]
        data_failed = [k for k in failed if k not in fixture_failed]
        if evaluable:
            if data_failed:
                graded.append(verdicts.FAIL_CORRECTNESS)
                self.notes.append(
                    "an operation reported success yet an independent oracle disagrees: "
                    + ", ".join(data_failed)
                )
            elif fixture_failed:
                graded.append(verdicts.BLOCKED_FIXTURE)
                self.notes.append(
                    "the case did not exercise what it claims to; no conclusion about "
                    "Iceberg: " + ", ".join(fixture_failed)
                )
            else:
                graded.append(verdicts.PASS_SUPPORTED)
        self.verdict = verdicts.fold(graded)
        for name, step in self.steps.items():
            if step.get("succeeded") is False and step.get("reason"):
                self.notes.append(f"`{name}`: {step['verdict']} -- {step['reason']}")
        return self

    def as_dict(self) -> dict:
        return {
            "case_id": self.case_id,
            "mode": self.mode,
            "cell": self.cell,
            "cell_kind": self.cell_kind,
            "table_format": self.table_format,
            "lane": self.lane,
            "transitions": self.transitions,
            "verdict": self.verdict,
            "assertions": self.assertions,
            "steps": self.steps,
            "observations": self.observations,
            "evidence": self.evidence,
            "notes": self.notes,
        }


# --------------------------------------------------------------------------------
# Commit-state evidence: reconciliation and the no-forbidden-mutation check
# --------------------------------------------------------------------------------

def _catalog_db_pointer(ctx: StackContext, table: str) -> tuple[bool, str | None]:
    """The AUTHORITATIVE pointer: the JDBC catalog's own row in Postgres.

    Read directly from the database, not through the REST server under test -- a
    server that mis-reports a commit must not also be the witness to it.
    Returns ``(readable, metadata_location_or_None)``.
    """
    sql = (
        "select metadata_location from iceberg_tables "
        f"where table_namespace='{NAMESPACE}' and table_name='{table}'"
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


def capture_commit_state(ctx: StackContext, table: str) -> dict:
    """Everything reconciliation needs, from three sources the client cannot touch.

    * catalog DB row (authoritative pointer) and, separately, the REST view of it;
    * the metadata.json the pointer names, parsed from object storage -- snapshot
      list, current snapshot, latest snapshot summary;
    * a full listing of the table's prefix in object storage, so files written by an
      attempt that never committed (orphans) are visible.
    """
    state: dict = {"table": table, "errors": []}
    readable, pointer = _catalog_db_pointer(ctx, table)
    if not readable:
        state["errors"].append("catalog database unreadable")
    state["catalog_db_pointer"] = pointer
    state["table_exists"] = pointer is not None
    try:
        state["rest_pointer"] = catalog_oracle.load_table(
            ctx.rest_url, NAMESPACE, table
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
            prefix=f"{NAMESPACE}/{table}/",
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


def reconcile(before: dict, after: dict) -> dict:
    """Decide COMMITTED / ABORTED / UNKNOWN for one attempted operation.

    Same rule as gate 9's ``failures.Harness.reconcile_commit`` -- never consult the
    client's report, which is exactly what is missing -- applied to evidence a v4
    table supports. Gate 9 looks for a marker row by reading the table back through
    the client; here the client under test may be unable to read its own table, so
    the marker is structural: each case owns a uniquely named table written by one
    actor, so the attempt's identity is "a snapshot not in the pre-attempt set".

    * ABORTED   authoritative pointer unchanged AND snapshot set unchanged AND REST
                agrees with the database. New objects are listed as orphans.
    * COMMITTED pointer moved AND a new snapshot exists AND no prior snapshot lost.
    * UNKNOWN   anything else, or any source unreadable. Reported, never guessed.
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
        result.update(outcome=verdicts.UNKNOWN, reason="; ".join(errors))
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
        result.update(outcome=verdicts.UNKNOWN, reason=(
            "the REST server and the catalog database disagree about the pointer"))
        return result
    if not moved and not new_snapshots and not lost_snapshots:
        result.update(outcome=verdicts.ABORTED, reason=(
            "authoritative pointer and snapshot set unchanged: nothing committed"))
        # Unreferenced by construction: no new metadata references them.
        result["orphans_by_kind"] = _by_kind(new_objects)
        result["orphan_count"] = len(new_objects)
        return result
    if moved and new_snapshots and not lost_snapshots:
        result.update(outcome=verdicts.COMMITTED, reason=(
            "pointer moved to metadata containing a snapshot absent before the attempt"))
        return result
    result.update(outcome=verdicts.UNKNOWN, reason=(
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
    if outcome == verdicts.UNKNOWN:
        mutated: bool | None = None
    else:
        mutated = outcome == verdicts.COMMITTED or bool(removed) or bool(rows_changed)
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


def _grade_rejection(
    record: SliceRecord, ctx: StackContext, table: str, before: dict | None, *,
    step: str, operation: str, client: str, server: str, result,
    registry: verdicts.Registry, rows_changed: bool | None = None,
) -> dict:
    """Classify one rejected operation from independent evidence."""
    messages = _exception_summary(getattr(result, "stderr", "") or "")
    after = capture_commit_state(ctx, table)
    if before is None:
        # A rejected CREATE: the only forbidden mutation is a table that exists.
        reconciliation = None
        mutation = {
            "mutated": None if after["errors"] else after["table_exists"],
            "source": "catalog DB: a rejected create must leave no table behind",
        }
    else:
        reconciliation = reconcile(before, after)
        mutation = mutation_from(reconciliation, rows_changed=rows_changed)
    graded = verdicts.classify_step(
        operation=operation, client=client, server=server, succeeded=False,
        messages=messages, registry=registry, mutation=mutation,
        reconciliation=reconciliation,
    )
    graded.update(
        succeeded=False,
        returncode=getattr(result, "returncode", None),
        exception_summary=messages,
    )
    if reconciliation is not None and "reconciliation" not in graded:
        graded["reconciliation"] = reconciliation
    record.steps[step] = graded
    return graded


def _grade_success(
    record: SliceRecord, *, step: str, operation: str, client: str, server: str,
    data_correct: bool, registry: verdicts.Registry,
) -> dict:
    graded = verdicts.classify_step(
        operation=operation, client=client, server=server, succeeded=True,
        messages=[], registry=registry, data_correct=data_correct,
    )
    graded["succeeded"] = True
    record.steps[step] = graded
    return graded


# --------------------------------------------------------------------------------
# Physical probe: what did the writer actually put in object storage?
# --------------------------------------------------------------------------------

def probe_physical(ctx: StackContext, table: str) -> dict:
    """Read the v4 table's physical shape straight from object storage.

    Deliberately independent of the Iceberg client: the question is what bytes exist,
    not what the writer reports. V4-F14 predicts the manifest encoding changes from
    Avro to Parquet at format 4 on main, and that is only trustworthy if measured
    outside the library under test.
    """
    probe: dict = {"table": table}
    try:
        entry = catalog_oracle.load_table(ctx.rest_url, NAMESPACE, table)
    except catalog_oracle.CatalogError as exc:
        return {"table": table, "error": f"catalog load: {exc}"}

    probe["metadata_location"] = entry.get("metadata_location")
    probe["format_version_from_catalog"] = entry.get("format_version")

    location = entry.get("metadata_location")
    if not isinstance(location, str):
        probe["error"] = "no metadata location"
        return probe

    try:
        raw = storage_oracle.read_table_metadata(
            ctx.object_store_container,
            location,
            access_key=ctx.access_key,
            secret_key=ctx.secret_key,
        )
    except storage_oracle.StorageError as exc:
        probe["error"] = f"metadata read: {exc}"
        return probe

    summary = storage_oracle.summarise_metadata(raw)
    probe["format_version_from_metadata_json"] = summary.get("format_version")
    probe["snapshot_count"] = summary.get("snapshot_count")
    probe["next_row_id"] = summary.get("next_row_id")
    probe["last_sequence_number"] = summary.get("last_sequence_number")

    # MEASURED on pinned main: a v4 snapshot has no `manifest-list` field at all. It
    # carries `root-manifest` instead, pointing at the Parquet root manifest of the
    # adaptive metadata tree. Reading only `manifest-list` therefore yields an empty
    # list on every v4 table, which would make any assertion built on it vacuous.
    manifest_lists = [m for m in (summary.get("manifest_lists") or []) if isinstance(m, str)]
    root_manifests = [m for m in (summary.get("root_manifests") or []) if isinstance(m, str)]
    probe["manifest_list_pointers"] = manifest_lists
    probe["root_manifest_pointers"] = root_manifests
    probe["snapshot_file_pointers"] = list(summary.get("snapshot_files") or [])
    probe["snapshots_without_a_file_pointer"] = summary.get(
        "snapshots_without_a_file_pointer"
    )
    probe["snapshot_pointer_field"] = (
        "root-manifest" if root_manifests and not manifest_lists
        else "manifest-list" if manifest_lists and not root_manifests
        else "both" if manifest_lists and root_manifests
        else "none"
    )
    probe["manifest_list_extensions"] = sorted(
        {_extension(m) for m in probe["snapshot_file_pointers"]}
    )

    # Everything actually present under metadata/, classified by extension. A root
    # manifest written by main would show up here even if we guessed its name wrong.
    try:
        keys = storage_oracle.list_objects(
            ctx.object_store_container,
            ctx.bucket,
            prefix=f"{NAMESPACE}/{table}/metadata/",
            access_key=ctx.access_key,
            secret_key=ctx.secret_key,
        )
    except storage_oracle.StorageError as exc:
        probe["error"] = f"metadata listing: {exc}"
        return probe

    by_extension: dict[str, list[str]] = {}
    for key in keys:
        by_extension.setdefault(_extension(key), []).append(key.rsplit("/", 1)[-1])
    probe["metadata_objects_by_extension"] = {
        ext: sorted(names) for ext, names in sorted(by_extension.items())
    }
    # `.json` is the table metadata itself; the manifest layer is everything else.
    probe["manifest_layer_extensions"] = sorted(
        ext for ext in by_extension if ext not in (".json",)
    )

    # MEASURED, and it is why a single extension set is not enough to describe this:
    # the manifest layer has TWO levels and the releases differ on them independently.
    #
    #   client 1.10.1, format 4: snap-*.avro    + *-m0.avro
    #   client 1.12.0, format 4: snap-*.avro    + *-m0.parquet   <-- leaf is Parquet
    #   pinned main,   format 4: root-*.parquet (leaves folded into the root tree)
    #
    # Collapsing those into one set made 1.12.0 look like it "contradicted" the audit
    # when in fact it only contradicted the audit's claim about ONE of the two levels.
    names = [key.rsplit("/", 1)[-1] for key in keys]
    pointer_layer = [n for n in names if n.startswith(("snap-", "root-"))]
    leaf_layer = [n for n in names if _is_leaf_manifest(n)]
    probe["pointer_layer_files"] = sorted(pointer_layer)
    probe["leaf_manifest_files"] = sorted(leaf_layer)
    probe["pointer_layer_extensions"] = sorted({_extension(n) for n in pointer_layer})
    probe["leaf_manifest_extensions"] = sorted({_extension(n) for n in leaf_layer})
    # Anything under metadata/ that is neither table metadata, a pointer, nor a leaf.
    probe["unclassified_metadata_objects"] = sorted(
        n for n in names
        if _extension(n) != ".json"
        and not n.startswith(("snap-", "root-"))
        and not _is_leaf_manifest(n)
    )
    return probe


def _is_leaf_manifest(name: str) -> bool:
    """A leaf manifest is named ``<uuid>-m<N>.<ext>``."""
    stem = name.rsplit(".", 1)[0]
    tail = stem.rsplit("-", 1)[-1]
    return tail.startswith("m") and tail[1:].isdigit()


def _extension(key: str) -> str:
    name = key.rsplit("/", 1)[-1]
    if "." not in name:
        return ""
    # `snap-123-1-uuid.avro` -> `.avro`; `*.metadata.json` -> `.json`.
    return "." + name.rsplit(".", 1)[-1]


def classify_manifest_encoding(
    probe: dict, *, is_main_writer: bool, client: str = ""
) -> dict:
    """Record the observed per-layer manifest encoding for a format-4 table.

    This deliberately does **not** reduce to pass/fail. The manifest layer has two
    levels and the releases differ on them independently, so the useful output is the
    measured shape of each level plus how it compares to what V4-R01 predicted
    statically.

    V4-R01 predicted, from source alone, that nothing in 1.12.0 ever writes a Parquet
    manifest. **Execution shows that is wrong**: at 1.12.0 the leaf manifests are
    already Parquet while the manifest-list layer stays Avro. The audit's own caveat
    says it is a static source read and not execution evidence, so execution wins and
    the audit record is corrected rather than defended.

    None of this is a compatibility failure. Two releases writing different physical
    representations for the same declared *draft, unadopted* format version is the
    expected condition of a format under active development. It is recorded because it
    is exactly the kind of physically observable difference this framework exists to
    detect -- not because it is a defect.
    """
    pointer = probe.get("pointer_layer_extensions")
    leaf = probe.get("leaf_manifest_extensions")
    if pointer is None or leaf is None:
        return {
            "classification": "INCONCLUSIVE",
            "reason": "manifest layer could not be listed",
            "observed": None,
        }

    observed = {"pointer_layer": pointer, "leaf_manifest_layer": leaf}
    if is_main_writer:
        expected = {"pointer_layer": [".parquet"], "leaf_manifest_layer": []}
        shape = "root-manifest tree, Parquet throughout (V4-F05 + V4-F14)"
    else:
        # Not asserted as a prediction: this is the measured stable shape, and the two
        # stable releases differ from each other.
        expected = None
        shape = "legacy manifest-list, Avro pointer; leaf encoding varies by release"

    record = {
        "feature": "V4-F05 / V4-F14",
        "writer": "pinned main" if is_main_writer else f"stable {client}",
        "writer_is_main": is_main_writer,
        "snapshot_pointer_field": probe.get("snapshot_pointer_field"),
        "observed": observed,
        "pointer_layer_files": probe.get("pointer_layer_files"),
        "leaf_manifest_files": probe.get("leaf_manifest_files"),
        "expected_shape": shape,
        "is_compatibility_failure": False,
        "unclassified_objects": probe.get("unclassified_metadata_objects"),
    }

    if is_main_writer and set(pointer) == set(expected["pointer_layer"]):
        record["classification"] = "MATCHES_AUDIT_PREDICTION"
        record["reason"] = (
            "pinned main writes a Parquet root-manifest tree, exactly as V4-R01 "
            "predicted for V4-F05 and V4-F14"
        )
    elif is_main_writer:
        record["classification"] = "DIFFERS_FROM_PREDICTION"
        record["requires_investigation"] = True
        record["reason"] = (
            "pinned main did not write the predicted Parquet root-manifest tree; "
            "execution supersedes the static audit, so the audit record needs revising"
        )
    elif leaf == [".parquet"]:
        record["classification"] = "CORRECTS_AUDIT"
        record["requires_audit_correction"] = True
        record["reason"] = (
            "V4-R01 claimed from source that nothing in 1.12.0 writes a Parquet "
            "manifest. MEASURED: at format 4 this stable release writes Parquet LEAF "
            "manifests (*-m0.parquet) while the manifest-list layer stays Avro "
            "(snap-*.avro). MIN_FORMAT_VERSION_PARQUET_MANIFESTS is therefore live at "
            "1.12.0 for the leaf layer; what is genuinely missing there is the root "
            "manifest tree, which needs RootManifestProducer. Execution corrects the "
            "audit. NOT a compatibility failure"
        )
    else:
        record["classification"] = "STABLE_LEGACY_SHAPE"
        record["reason"] = (
            "this stable release writes the legacy Avro manifest-list and Avro leaf "
            "manifests at format 4, which is the v1-v3 physical shape carrying a v4 "
            "version number"
        )
    return record


# --------------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------------

def _create_table_sql(table: str, properties: dict[str, str] | None = None) -> str:
    """Namespace + drop + create, as its own invocation.

    Split from the seed on purpose: reconciling an unknown commit needs a precise
    pre-attempt state, and "before the CREATE" is not the state an INSERT commits
    against.
    """
    fq = f"{NAMESPACE}.{table}"
    props = {"format-version": str(TABLE_FORMAT), **(properties or {})}
    rendered = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
    return "; ".join([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg TBLPROPERTIES ({rendered})",
    ]) + ";"


def _seed_sql(table: str, *, select: bool = True) -> str:
    fq = f"{NAMESPACE}.{table}"
    statements = [
        f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}",
    ]
    if select:
        statements.append(f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}")
    return "; ".join(statements) + ";"


def _create_and_seed_steps(
    record: SliceRecord, ctx: StackContext, table: str, *, client: str, server: str,
    classpath: str, registry: verdicts.Registry, seed_rows=BASE_A, select: bool = False,
    step_prefix: str = "",
):
    """Create the v4 table, capture the pre-state, then seed it.

    Returns ``(seed_result, pre_seed_state)``, or ``(None, None)`` when a step was
    rejected -- in which case the rejection has already been graded on ``record``.
    """
    fq = f"{NAMESPACE}.{table}"
    create = spark.run_sql(ctx.spark_container, _create_table_sql(table), classpath)
    record.steps[f"{step_prefix}create_v4_table"] = {
        "status": "OK" if create.ok else "REJECTED", "client": client,
    }
    if not create.ok:
        _grade_rejection(
            record, ctx, table, None, step=f"{step_prefix}create_v4_table",
            operation="create_v4_table", client=client, server=server, result=create,
            registry=registry,
        )
        return None, None
    before = capture_commit_state(ctx, table)
    statements = [f"INSERT INTO {fq} VALUES {_values(seed_rows)}"]
    if select:
        statements.append(f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}")
    seed = spark.run_sql(ctx.spark_container, "; ".join(statements) + ";", classpath)
    if not seed.ok:
        _grade_rejection(
            record, ctx, table, before, step=f"{step_prefix}seed_append",
            operation="append", client=client, server=server, result=seed,
            registry=registry,
        )
        return None, None
    record.steps[f"{step_prefix}seed_append"] = {"status": "OK", "client": client}
    return seed, before


def run_atomic(
    ctx: StackContext, cell: Cell, *, jars_dir: Path,
    registry: verdicts.Registry | None = None,
) -> SliceRecord:
    """Atomic mode: one client, one server, no transition. The V4 baseline."""
    registry = registry or verdicts.Registry()
    table = f"atomic_{cell.label}".replace(".", "_").replace("-", "_")
    record = SliceRecord(
        case_id=f"V4.ATOMIC.{cell.label}",
        mode="atomic",
        cell=f"{cell.client} x {cell.server}",
        cell_kind=cell.kind,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)
    create = spark.run_sql(ctx.spark_container, _create_table_sql(table), classpath)
    if not create.ok:
        _grade_rejection(
            record, ctx, table, None, step="create_v4_table",
            operation="create_v4_table", client=cell.client, server=cell.server,
            result=create, registry=registry,
        )
        return record.settle()
    record.steps["create_v4_table"] = {"status": "OK"}
    before = capture_commit_state(ctx, table)
    result = spark.run_sql(ctx.spark_container, _seed_sql(table), classpath)
    record.evidence["returncode"] = result.returncode
    if result.returncode != 0:
        # Not a pass and not a silent skip: graded from catalog + storage evidence,
        # including reconciliation if the commit state came back unknown.
        _grade_rejection(
            record, ctx, table, before, step="seed_two_appends", operation="append",
            client=cell.client, server=cell.server, result=result, registry=registry,
        )
        return record.settle()
    record.steps["seed_two_appends"] = {"status": "OK"}

    probe = probe_physical(ctx, table)
    record.observations["physical"] = probe
    record.observations["manifest_encoding"] = classify_manifest_encoding(
        probe, is_main_writer=cell.is_main_client, client=cell.client
    )
    effective = spark.effective_iceberg_version(ctx.spark_container, classpath)
    record.observations["effective_client_runtime"] = effective

    expected = _dicts(BASE_A + BASE_B)
    comparison = compare_rows(expected, result.rows)
    record.assertions = {
        "rows_match_the_base_oracle": _check(
            comparison["match"], expected, result.rows,
            "typed multiset including the NULL, compared outside Spark"),
        "format_is_four_in_the_catalog": _check(
            probe.get("format_version_from_catalog") == TABLE_FORMAT,
            TABLE_FORMAT, probe.get("format_version_from_catalog")),
        "format_is_four_in_the_metadata_json": _check(
            probe.get("format_version_from_metadata_json") == TABLE_FORMAT,
            TABLE_FORMAT, probe.get("format_version_from_metadata_json"),
            "parsed from object storage independently of Iceberg"),
        "two_commits_recorded": _check(
            probe.get("snapshot_count") == 2, 2, probe.get("snapshot_count")),
        "row_lineage_is_active": _check(
            probe.get("next_row_id") is not None,
            "next-row-id present", probe.get("next_row_id"),
            "row lineage is mandatory from v3 onward"),
        "client_runtime_is_the_requested_pin": _check(
            bool(effective), "an attested runtime", effective,
            "a cell proves nothing if the jars on the classpath are not the pin"),
        # V4-F05: the adaptive metadata tree. A stable writer emits a `manifest-list`
        # pointer; main's RootManifestProducer emits `root-manifest` instead. Asserted
        # per writer so neither outcome can pass by default.
        "snapshot_pointer_matches_the_writer": _check(
            probe.get("snapshot_pointer_field")
            == ("root-manifest" if cell.is_main_client else "manifest-list"),
            "root-manifest" if cell.is_main_client else "manifest-list",
            probe.get("snapshot_pointer_field"),
            "V4-F05: RootManifestProducer exists only on main; stable releases route "
            "v4 commits through the legacy manifest-list producer"),
        "every_snapshot_has_a_reachable_file_pointer": _check(
            not probe.get("snapshots_without_a_file_pointer")
            and len(probe.get("snapshot_file_pointers") or []) >= 2,
            "a pointer for each of the 2 snapshots",
            {
                "pointers": probe.get("snapshot_file_pointers"),
                "orphans": probe.get("snapshots_without_a_file_pointer"),
            },
            "guards against reachability checks that pass by having nothing to check"),
    }
    return record.settle()


def run_stateful(
    ctx: StackContext, cell: Cell, *, jars_dir: Path,
    registry: verdicts.Registry | None = None,
) -> SliceRecord:
    """Stateful mode: a sequence of v4 writes, each step run and graded on its own.

    Targets V4-F05. Every statement after the create is a write, so on pinned main each
    one routes through ``RootManifestProducer``; schema evolution, an update and a
    delete are included because they reach that writer by different commit paths.

    **Steps declare what they depend on.** The first per-step version still chained
    every step after the previous one, so when ``UPDATE`` was rejected on main the
    ``DELETE`` was recorded ``NOT_RUN`` -- although deleting ``id = 4`` depends only on
    the rows existing, not on the update. Each step now runs when *its own*
    prerequisites succeeded, and the expected final rows are computed from which steps
    actually took effect, by an independent model rather than by re-reading Iceberg.

    ``write.update.mode`` is pinned to copy-on-write so the UPDATE's path, and hence
    its registered expectation (V4-X01), is not left to a default. ``DELETE`` keeps the
    default mode on purpose: on this layout it may become a whole-file metadata delete
    (finding F-03), so it is NOT graded against an expectation -- the dedicated DELETE
    probes force each path instead.
    """
    registry = registry or verdicts.Registry()
    table = f"stateful_{cell.label}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
    record = SliceRecord(
        case_id=f"V4.STATEFUL.{cell.label}",
        mode="stateful",
        cell=f"{cell.client} x {cell.server}",
        cell_kind=cell.kind,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)

    # (name, sql, depends_on, operation-for-grading or None for bookkeeping)
    steps = [
        ("create_v4", _create_table_sql(table, {"write.update.mode": "copy-on-write"}),
         [], "create_v4_table"),
        ("insert_1", f"INSERT INTO {fq} VALUES {_values(BASE_A)};", ["create_v4"], "append"),
        ("insert_2", f"INSERT INTO {fq} VALUES {_values(BASE_B)};", ["insert_1"], "append"),
        ("add_column", f"ALTER TABLE {fq} ADD COLUMN extra STRING;", ["insert_2"],
         "add_column"),
        ("update_rows", f"UPDATE {fq} SET extra = 'e' WHERE p = 'a';", ["add_column"],
         "update_copy_on_write"),
        # Independent of the update: it needs only the rows to exist.
        ("delete_rows", f"DELETE FROM {fq} WHERE id = 4;", ["insert_2"],
         "delete_layout_dependent"),
    ]

    executed: dict[str, dict] = {}
    for name, sql, depends_on, operation in steps:
        unmet = [d for d in depends_on if executed.get(d, {}).get("status") != "OK"]
        if unmet:
            executed[name] = {
                "status": "NOT_RUN",
                "depends_on": depends_on,
                "reason": f"depends on {', '.join(unmet)}, which did not succeed",
            }
            record.steps[name] = dict(executed[name], verdict=verdicts.NOT_RUN)
            continue
        before = capture_commit_state(ctx, table) if name != "create_v4" else None
        result = spark.run_sql(ctx.spark_container, sql, classpath, timeout=600)
        entry: dict = {
            "status": "OK" if result.returncode == 0 else "REJECTED",
            "returncode": result.returncode,
            "depends_on": depends_on,
            "operation": operation,
        }
        executed[name] = entry
        if result.returncode != 0:
            entry["exception_summary"] = _exception_summary(result.stderr or "")
            _grade_rejection(
                record, ctx, table, before, step=name, operation=operation,
                client=cell.client, server=cell.server, result=result,
                registry=registry,
            )
        else:
            # Graded once the final read gives the data oracle something to compare.
            record.steps[name] = {"status": "OK", "succeeded": True,
                                  "operation": operation, "depends_on": depends_on}

    record.evidence["steps"] = executed
    record.observations["v4_write_capabilities"] = {
        name: entry["status"] for name, entry in executed.items()
    }

    probe = probe_physical(ctx, table)
    record.observations["physical"] = probe
    if probe.get("format_version_from_metadata_json") is not None:
        record.observations["manifest_encoding"] = classify_manifest_encoding(
            probe, is_main_writer=cell.is_main_client, client=cell.client
        )

    ok = {name for name, entry in executed.items() if entry["status"] == "OK"}
    if "create_v4" not in ok:
        return record.settle()

    # Independent expected model: start from what was inserted and apply only the
    # steps that took effect. No Iceberg code path is involved in computing it.
    model = []
    if "insert_1" in ok:
        model += _dicts(BASE_A)
    if "insert_2" in ok:
        model += _dicts(BASE_B)
    has_extra = "add_column" in ok
    for row in model:
        if has_extra:
            row["extra"] = "e" if ("update_rows" in ok and row["p"] == "a") else None
    if "delete_rows" in ok:
        model = [row for row in model if row["id"] != 4]
    columns = ("id", "p", "v", "note", "extra") if has_extra else ("id", "p", "v", "note")

    final = spark.run_sql(
        ctx.spark_container, f"SELECT {spark.json_row(*columns)} FROM {fq};", classpath,
    )
    outcome = _sql_outcome(final)
    record.evidence["final_read"] = outcome
    if not final.ok:
        _grade_rejection(
            record, ctx, table, capture_commit_state(ctx, table), step="final_read",
            operation="read", client=cell.client, server=cell.server, result=final,
            registry=registry,
        )
    else:
        record.steps["final_read"] = {"status": "OK", "succeeded": True}
    rows_match = final.ok and compare_rows(model, final.rows)["match"]
    # Every successful write step is graded against the one shared oracle: a wrong
    # intermediate state shows up as wrong final rows.
    for name in ("insert_1", "insert_2", "add_column", "update_rows", "delete_rows"):
        if name in ok and final.ok:
            operation = next(op for n, _, _, op in steps if n == name)
            _grade_success(
                record, step=name, operation=operation, client=cell.client,
                server=cell.server, data_correct=rows_match, registry=registry,
            )
            record.steps[name]["depends_on"] = next(d for n, _, d, _ in steps if n == name)

    committing = sum(1 for n in ("insert_1", "insert_2", "update_rows", "delete_rows")
                     if n in ok)
    record.assertions = {
        "final_read_did_not_error": _check(
            outcome["succeeded"], "exit 0", outcome, derived_from="final_read"),
        "result_matches_the_independent_model": _check(
            rows_match, model, final.rows,
            "expected rows computed from the steps that took effect, outside Iceberg",
            derived_from="final_read"),
        "history_has_one_snapshot_per_committed_write": _check(
            (probe.get("snapshot_count") or 0) >= committing,
            f">= {committing} snapshots", probe.get("snapshot_count"),
            "a sequence that collapsed into one commit would not have exercised the "
            "per-commit writer path"),
        "format_stayed_four_throughout": _check(
            probe.get("format_version_from_metadata_json") == TABLE_FORMAT,
            TABLE_FORMAT, probe.get("format_version_from_metadata_json")),
        "row_lineage_is_active": _check(
            probe.get("next_row_id") is not None,
            "next-row-id present", probe.get("next_row_id")),
    }
    if has_extra:
        record.assertions["schema_evolution_took_effect"] = _check(
            bool(final.rows) and all("extra" in row for row in final.rows),
            "extra column present on every row",
            sorted({k for row in final.rows for k in row}), derived_from="final_read")
    if "delete_rows" in ok:
        record.assertions["delete_was_applied"] = _check(
            final.ok and all(row.get("id") != 4 for row in final.rows),
            "id 4 absent", [row.get("id") for row in final.rows],
            derived_from="final_read")
    return record.settle()


def _read_then_write(
    record: SliceRecord, ctx: StackContext, table: str, *, classpath: str,
    client: str, server: str, registry: verdicts.Registry,
    verifier_classpath: str | None = None, verifier: str | None = None,
    extra_readers: list[tuple[str, str]] | None = None,
):
    """After a transition: verify BEFORE mutating, then mutate -- each step graded.

    The write and the read-back are SEPARATE invocations. The first version of this
    ran ``INSERT ...; SELECT ...`` as one step, and when client 1.10.1's INSERT
    committed but its SELECT was refused, the step was graded as a rejection that
    mutated state -- FAIL_UNSAFE_REJECTION for a write that had in fact succeeded.

    When the writing client cannot read its own result back, the write is a
    data-safety question, not a footnote: the committed table is read back by
    ``verifier`` -- the client that CREATED the table, already shown able to read
    it -- and must return ALL rows, old and new, exactly. If it cannot, the write
    damaged data or made it unreadable to its creator: FAIL_CORRECTNESS, draft or not.
    ``extra_readers`` (e.g. pinned main) read it too, as recorded observations, and
    the metadata is checked well formed: every snapshot's pointer file exists.
    Returns ``(read_back, append_rows_result)``.
    """
    fq = f"{NAMESPACE}.{table}"
    select = f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};"
    before_read = capture_commit_state(ctx, table)
    read_back = spark.run_sql(ctx.spark_container, select, classpath)
    if read_back.ok:
        _grade_success(
            record, step="read_after_transition", operation="read", client=client,
            server=server, registry=registry,
            data_correct=compare_rows(_dicts(BASE_A), read_back.rows)["match"],
        )
    else:
        _grade_rejection(
            record, ctx, table, before_read, step="read_after_transition",
            operation="read", client=client, server=server, result=read_back,
            registry=registry,
        )
    before_write = capture_commit_state(ctx, table)
    insert = spark.run_sql(
        ctx.spark_container, f"INSERT INTO {fq} VALUES {_values(BASE_B)};", classpath,
    )
    if not insert.ok:
        _grade_rejection(
            record, ctx, table, before_write, step="write_after_transition",
            operation="append", client=client, server=server, result=insert,
            registry=registry,
        )
        return read_back, insert
    after_write = capture_commit_state(ctx, table)
    committed = reconcile(before_write, after_write)
    expected = _dicts(BASE_A + BASE_B)
    rows = spark.run_sql(ctx.spark_container, select, classpath)
    verified_by = client
    if not rows.ok and verifier_classpath:
        rows = spark.run_sql(ctx.spark_container, select, verifier_classpath)
        verified_by = verifier
    objects = set(after_write.get("objects") or [])
    pointers = after_write.get("snapshot_files") or []
    missing = [p for p in pointers
               if p.split("://", 1)[-1].split("/", 1)[-1] not in objects]
    well_formed = bool(pointers) and not missing
    graded = _grade_success(
        record, step="write_after_transition", operation="append", client=client,
        server=server, registry=registry,
        data_correct=rows.ok
        and committed.get("outcome") == verdicts.COMMITTED
        and well_formed
        and compare_rows(expected, rows.rows)["match"],
    )
    graded["committed_rows_verified_by"] = verified_by if rows.ok else None
    graded["reconciliation"] = committed
    graded["metadata_well_formed"] = {
        "every_snapshot_pointer_file_exists": well_formed,
        "snapshot_pointer_files": [p.rsplit("/", 1)[-1] for p in pointers],
        "missing": missing,
        "new_objects_by_kind": committed.get("new_objects_by_kind"),
    }
    if verified_by != client:
        graded["writer_could_not_read_back"] = True
        cross: dict = {}
        for label, reader_cp in extra_readers or []:
            result = spark.run_sql(ctx.spark_container, select, reader_cp)
            cross[label] = {
                "read_ok": result.ok,
                "all_rows_exact": result.ok and compare_rows(expected, result.rows)["match"],
                "exception_summary": [] if result.ok
                else _exception_summary(result.stderr or "")[:4],
            }
        cross[f"{verifier} (creator, graded)"] = {
            "read_ok": rows.ok,
            "all_rows_exact": rows.ok and compare_rows(expected, rows.rows)["match"],
        }
        graded["cross_reader_verification"] = cross
    return read_back, rows


def _setup_failed(record: SliceRecord, what: str) -> SliceRecord:
    """The transition under test was never reached.

    SCENARIO_SPECIFICATION.md: "If setup itself exposes compatibility issue, identify
    it as a separately named setup operation and compare its same-version control."
    The setup step carries its own graded verdict; the transition is NOT_RUN and the
    record says so, so a setup failure is never read as a verdict on the transition.
    """
    record.observations["transition_exercised"] = False
    record.steps["transition"] = {
        "status": "NOT_RUN", "verdict": verdicts.NOT_RUN,
        "reason": f"setup did not complete ({what}); the transition was not exercised",
    }
    record.notes.append(
        f"setup failed ({what}): the case verdict is the SETUP operation's verdict; "
        "the transition itself was NOT exercised"
    )
    return record.settle()


def run_dynamic(
    ctx: StackContext, cell: Cell, to_server: str, *, jars_dir: Path, repo: Path,
    registry: verdicts.Registry | None = None,
) -> SliceRecord:
    """Dynamic mode: the server is replaced while a v4 workload is in flight.

    The client session is held open across the replacement, so this distinguishes
    "state survived" from "a new client re-read it from scratch" -- the point the
    same-pin restart controls establish the baseline for.
    """
    registry = registry or verdicts.Registry()
    table = f"dynamic_{cell.label}".replace(".", "_").replace("-", "_")
    record = SliceRecord(
        case_id=f"V4.DYNAMIC.{cell.label}__to_{to_server}",
        mode="dynamic",
        cell=f"{cell.client} x {cell.server} -> {to_server}",
        cell_kind=cell.kind,
        transitions=1,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)

    seed, _ = _create_and_seed_steps(
        record, ctx, table, client=cell.client, server=cell.server,
        classpath=classpath, registry=registry, step_prefix="setup_",
    )
    if seed is None:
        return _setup_failed(record, "v4 fixture on the source server")

    before_state = state_service.capture(ctx, NAMESPACE, table)
    before_probe = probe_physical(ctx, table)

    evidence = transitions.replace_server(
        ctx, to_server, repo, from_release=cell.server
    )
    record.evidence["transition"] = evidence.as_dict()
    if evidence.errors or not evidence.readiness:
        record.verdict = verdicts.INCONCLUSIVE_INFRA
        record.notes.append("the server replacement did not come back healthy")
        return record

    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)
    read_back, append = _read_then_write(
        record, ctx, table, classpath=classpath, client=cell.client,
        server=to_server, registry=registry,
    )
    after_probe = probe_physical(ctx, table)
    record.observations["physical_before"] = before_probe
    record.observations["physical_after"] = after_probe
    record.observations["durability"] = durability
    record.assertions = _transition_assertions(
        read_back, append, durability, before_probe, after_probe, evidence
    )
    record.assertions["client_process_was_not_restarted"] = _check(
        evidence.client_process_unchanged, True, evidence.client_process_unchanged,
        "if the client restarted this is a restart control, not a server-only "
        "transition", fixture_validity=True)
    return record.settle()


# --------------------------------------------------------------------------------
# The four binary transition directions, at format 4
# --------------------------------------------------------------------------------

def _ordered(a: str, b: str) -> bool:
    """Is `a` older than `b`? `main-*` sorts newest."""
    if a.startswith("main-"):
        return False
    if b.startswith("main-"):
        return True
    return tuple(int(p) for p in a.split(".")) < tuple(int(p) for p in b.split("."))


def run_server_transition(
    ctx: StackContext, *, client: str, from_server: str, to_server: str,
    jars_dir: Path, repo: Path, registry: verdicts.Registry | None = None,
) -> SliceRecord:
    """A server-only upgrade or rollback with a v4 table in place."""
    registry = registry or verdicts.Registry()
    direction = "server_upgrade" if _ordered(from_server, to_server) else "server_rollback"
    table = f"{direction}_{from_server}_{to_server}".replace(".", "_").replace("-", "_")
    record = SliceRecord(
        case_id=f"V4.{direction.upper()}.c{client}.{from_server}_to_{to_server}",
        mode="dynamic",
        cell=f"client {client}; server {from_server} -> {to_server}",
        cell_kind="main-involved" if "main-" in f"{from_server}{to_server}" else "stable/stable",
        transitions=1,
    )
    record.observations["direction"] = direction
    record.observations["component"] = "iceberg_catalog_server_release"
    classpath = jars_service.classpath(jars_dir, client)

    # Make sure we start from `from_server`.
    start = transitions.replace_server(ctx, from_server, repo)
    if start.errors or not start.readiness:
        record.verdict = verdicts.INCONCLUSIVE_INFRA
        record.notes.append(f"could not bring the stack to server {from_server}")
        return record

    seed, _ = _create_and_seed_steps(
        record, ctx, table, client=client, server=from_server,
        classpath=classpath, registry=registry, step_prefix="setup_",
    )
    if seed is None:
        return _setup_failed(record, f"v4 fixture on server {from_server}")

    before_state = state_service.capture(ctx, NAMESPACE, table)
    before_probe = probe_physical(ctx, table)

    evidence = transitions.replace_server(ctx, to_server, repo, from_release=from_server)
    record.evidence["transition"] = evidence.as_dict()
    if evidence.errors or not evidence.readiness:
        record.verdict = verdicts.INCONCLUSIVE_INFRA
        return record

    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)
    read_back, append = _read_then_write(
        record, ctx, table, classpath=classpath, client=client, server=to_server,
        registry=registry,
    )
    after_probe = probe_physical(ctx, table)

    record.observations["physical_before"] = before_probe
    record.observations["physical_after"] = after_probe
    record.observations["durability"] = durability
    record.assertions = _transition_assertions(
        read_back, append, durability, before_probe, after_probe, evidence
    )
    return record.settle()


def run_client_transition(
    ctx: StackContext, *, server: str, from_client: str, to_client: str,
    jars_dir: Path, repo: Path, registry: verdicts.Registry | None = None,
    extra_readers: list[str] | None = None,
) -> SliceRecord:
    """A client-only upgrade or rollback with a v4 table in place.

    The client axis moves by swapping the attested jar set, which is what makes this a
    genuine binary replacement rather than a configuration change. The server process
    is explicitly asserted to be untouched.
    """
    registry = registry or verdicts.Registry()
    direction = "client_upgrade" if _ordered(from_client, to_client) else "client_rollback"
    table = f"{direction}_{from_client}_{to_client}".replace(".", "_").replace("-", "_")
    record = SliceRecord(
        case_id=f"V4.{direction.upper()}.s{server}.{from_client}_to_{to_client}",
        mode="dynamic",
        cell=f"server {server}; client {from_client} -> {to_client}",
        cell_kind="main-involved" if "main-" in f"{from_client}{to_client}" else "stable/stable",
        transitions=1,
    )
    record.observations["direction"] = direction
    record.observations["component"] = "iceberg_client_release"

    from_cp = jars_service.classpath(jars_dir, from_client)
    to_cp = jars_service.classpath(jars_dir, to_client)

    seed, _ = _create_and_seed_steps(
        record, ctx, table, client=from_client, server=server,
        classpath=from_cp, registry=registry, step_prefix="setup_",
    )
    if seed is None:
        return _setup_failed(record, f"client {from_client} could not create the v4 fixture")

    before_state = state_service.capture(ctx, NAMESPACE, table)
    before_probe = probe_physical(ctx, table)
    server_before = compose.container_id(ctx.rest_container)

    # The transition itself: the next statement runs on a different jar set.
    from_effective = spark.effective_iceberg_version(ctx.spark_container, from_cp)
    to_effective = spark.effective_iceberg_version(ctx.spark_container, to_cp)
    record.evidence["transition"] = {
        "component": "iceberg_client_release",
        "from_pin": from_client,
        "to_pin": to_client,
        "from_effective_runtime": from_effective,
        "to_effective_runtime": to_effective,
        "server_container_before": server_before,
        "server_container_after": compose.container_id(ctx.rest_container),
    }

    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)
    read_back, append = _read_then_write(
        record, ctx, table, classpath=to_cp, client=to_client, server=server,
        registry=registry, verifier_classpath=from_cp, verifier=from_client,
        extra_readers=[(r, jars_service.classpath(jars_dir, r)) for r in extra_readers or []
                       if r not in (from_client, to_client)],
    )
    after_probe = probe_physical(ctx, table)

    record.observations["physical_before"] = before_probe
    record.observations["physical_after"] = after_probe
    record.observations["durability"] = durability
    assertions = _transition_assertions(
        read_back, append, durability, before_probe, after_probe, None
    )
    assertions["server_was_not_touched"] = _check(
        server_before is not None
        and server_before == compose.container_id(ctx.rest_container),
        server_before, compose.container_id(ctx.rest_container),
        "a client-only transition must leave the server process alone",
        fixture_validity=True)
    assertions["the_runtime_actually_changed"] = _check(
        bool(from_effective) and bool(to_effective) and from_effective != to_effective,
        "two different attested runtimes", [from_effective, to_effective],
        "without this the 'transition' could be the same jars under a new label",
        fixture_validity=True)
    record.assertions = assertions
    return record.settle()


# --------------------------------------------------------------------------------
# DELETE, tested on its own (finding F-V4-04)
# --------------------------------------------------------------------------------

#: Each variant forces ONE physical delete path. Finding F-03: a delete matching every
#: row of a file becomes a whole-file metadata delete whatever the mode says, so the
#: row-level variants write all four rows into ONE shared file (`COALESCE(1)`, the
#: same technique gate 8 uses) and delete one row of it.
DELETE_VARIANTS: dict[str, dict] = {
    "copy_on_write": {
        "operation": "delete_copy_on_write",
        "properties": {"write.delete.mode": "copy-on-write"},
        "files": [BASE_A + BASE_B],
        "predicate": "id = 4",
        "intended_path": "copy_on_write_rewrite",
    },
    "merge_on_read": {
        "operation": "delete_merge_on_read",
        "properties": {"write.delete.mode": "merge-on-read"},
        "files": [BASE_A + BASE_B],
        "predicate": "id = 4",
        "intended_path": "merge_on_read_deletion_vector",
    },
    "metadata_only": {
        "operation": "delete_metadata_only",
        "properties": {"write.delete.mode": "copy-on-write"},
        # Two files; the predicate matches every row of the second and none of the
        # first, so the delete can be answered from file stats alone.
        "files": [BASE_A, BASE_B],
        "predicate": "p = 'b'",
        "intended_path": "metadata_delete",
    },
}


def _summary_int(summary: dict | None, key: str) -> int:
    try:
        return int((summary or {}).get(key) or 0)
    except (TypeError, ValueError):
        return 0


def classify_delete_path(reconciliation: dict, summary: dict | None) -> dict:
    """Which physical delete path was taken, from storage and metadata.json only.

    Not from the SQL return code and not from the client: new objects come from the
    object listing, removed-file counts from the committed snapshot summary.
    """
    new = reconciliation.get("new_objects_by_kind") or {}
    added_data = len(new.get("data_file") or [])
    added_dv = len(new.get("deletion_vector_file") or [])
    added_pos = len(new.get("delete_file") or [])
    deleted_data = _summary_int(summary, "deleted-data-files")
    if added_dv and not deleted_data and not added_data:
        path = "merge_on_read_deletion_vector"
    elif added_pos and not deleted_data and not added_data:
        path = "merge_on_read_position_delete"
    elif deleted_data and added_data and not (added_dv or added_pos):
        path = "copy_on_write_rewrite"
    elif deleted_data and not (added_data or added_dv or added_pos):
        path = "metadata_delete"
    else:
        path = "unrecognised"
    return {
        "path": path,
        "new_data_files": new.get("data_file") or [],
        "new_deletion_vector_files": new.get("deletion_vector_file") or [],
        "new_position_delete_files": new.get("delete_file") or [],
        "snapshot_summary": {
            k: (summary or {}).get(k) for k in (
                "operation", "added-data-files", "deleted-data-files",
                "added-delete-files", "added-dvs", "added-position-delete-files",
                "deleted-records", "total-data-files", "total-delete-files",
            )
        },
    }


def seeded_data_files(before_seed: dict, after_seed: dict) -> list[str]:
    """Data files the seed wrote: a storage DIFF, not a listing of the prefix.

    ``DROP TABLE`` without PURGE leaves a previous run's files under the same
    location, so counting every data file in the prefix made the layout check fail
    on the second run of the slice against the same warehouse -- all six DELETE
    probes came back BLOCKED_FIXTURE for a reason unrelated to Iceberg.
    """
    old = set(before_seed.get("objects") or [])
    return sorted(k for k in after_seed.get("objects") or []
                  if k not in old and _object_kind(k) == "data_file")


def run_delete_probe(
    ctx: StackContext, cell: Cell, variant: str, *, jars_dir: Path,
    registry: verdicts.Registry | None = None,
) -> SliceRecord:
    """One DELETE path on a fresh format-4 table, verified from object storage.

    Exists because the stateful sequence used to chain DELETE behind UPDATE, so on
    pinned main DELETE was never executed at all.
    """
    registry = registry or verdicts.Registry()
    spec = DELETE_VARIANTS[variant]
    table = f"delete_{variant}_{cell.label}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
    record = SliceRecord(
        case_id=f"V4.DELETE_{variant.upper()}.{cell.label}",
        mode="atomic",
        cell=f"{cell.client} x {cell.server}",
        cell_kind=cell.kind,
    )
    record.observations["variant"] = variant
    record.observations["intended_path"] = spec["intended_path"]
    record.observations["table_properties"] = spec["properties"]
    classpath = jars_service.classpath(jars_dir, cell.client)

    create = spark.run_sql(
        ctx.spark_container, _create_table_sql(table, spec["properties"]), classpath,
    )
    if not create.ok:
        _grade_rejection(
            record, ctx, table, None, step="create_v4_table",
            operation="create_v4_table", client=cell.client, server=cell.server,
            result=create, registry=registry,
        )
        return record.settle()
    seed_sql = "; ".join(
        f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {_values(rows)} "
        f"AS v(id, p, v, note)"
        for rows in spec["files"]
    ) + ";"
    before_seed = capture_commit_state(ctx, table)
    seed = spark.run_sql(ctx.spark_container, seed_sql, classpath)
    if not seed.ok:
        record.steps["seed"] = {"status": "REJECTED",
                                "exception_summary": _exception_summary(seed.stderr or "")}
        record.verdict = verdicts.BLOCKED_FIXTURE
        record.notes.append("the shared-file fixture could not be written")
        return record
    before = capture_commit_state(ctx, table)
    data_files_before = seeded_data_files(before_seed, before)
    seeded = _dicts(tuple(r for rows in spec["files"] for r in rows))
    record.assertions["fixture_layout_is_forced"] = _check(
        len(data_files_before) == len(spec["files"]),
        f"exactly {len(spec['files'])} data file(s)",
        [k.rsplit("/", 1)[-1] for k in data_files_before],
        "F-03: without a forced layout the delete silently takes a different path",
        fixture_validity=True)

    delete = spark.run_sql(
        ctx.spark_container, f"DELETE FROM {fq} WHERE {spec['predicate']};", classpath,
        timeout=600,
    )
    read = spark.run_sql(
        ctx.spark_container, f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};",
        classpath,
    )
    after = capture_commit_state(ctx, table)
    reconciliation = reconcile(before, after)
    record.evidence["read_after_delete"] = _sql_outcome(read)
    record.evidence["reconciliation"] = reconciliation

    if not delete.ok:
        rows_changed = None if not read.ok else not compare_rows(seeded, read.rows)["match"]
        graded = _grade_rejection(
            record, ctx, table, before, step="delete", operation=spec["operation"],
            client=cell.client, server=cell.server, result=delete, registry=registry,
            rows_changed=rows_changed,
        )
        graded["rows_unchanged_after_rejection"] = (
            None if rows_changed is None else not rows_changed)
        record.observations["physical_path"] = {
            "path": "none (rejected)",
            "orphans_by_kind": reconciliation.get("orphans_by_kind"),
        }
        return record.settle()

    keep = {"id = 4": lambda r: r["id"] != 4, "p = 'b'": lambda r: r["p"] != "b"}
    expected = [r for r in seeded if keep[spec["predicate"]](r)]
    data_correct = read.ok and compare_rows(expected, read.rows)["match"]
    _grade_success(
        record, step="delete", operation=spec["operation"], client=cell.client,
        server=cell.server, data_correct=data_correct, registry=registry,
    )
    physical = classify_delete_path(reconciliation, after.get("latest_snapshot_summary"))
    record.observations["physical_path"] = physical
    record.assertions.update({
        "rows_after_delete_match_the_model": _check(
            data_correct, expected, read.rows,
            "independent model: the seeded rows minus the predicate"),
        "delete_committed_a_snapshot": _check(
            reconciliation.get("outcome") == verdicts.COMMITTED,
            "COMMITTED", reconciliation.get("outcome")),
        "intended_physical_path_exercised": _check(
            physical["path"] == spec["intended_path"], spec["intended_path"],
            physical["path"],
            "read from the object listing and the committed snapshot summary, not "
            "from the SQL return code", fixture_validity=True),
    })
    return record.settle()


def _exception_summary(stderr: str) -> list[str]:
    """The exception MESSAGE lines, not the last N characters.

    A Java stack trace is mostly `\tat ...` frames, and the cause is at the TOP. Taking
    `stderr[-1500:]` therefore captured twenty frames of SparkSubmit plumbing and threw
    away the one line that said what went wrong -- which is exactly what happened to the
    first stateful-on-main failure.
    """
    keep = [
        line.strip()
        for line in stderr.splitlines()
        if line.strip()
        and not line.lstrip().startswith("at ")
        and any(
            marker in line
            for marker in (
                "Exception", "Caused by", "ERROR", "Unsupported", "Cannot ",
                "not supported", "Failed in", "message", "Error",
            )
        )
    ]
    # Deduplicate while preserving order; Spark repeats the same cause several times.
    seen, out = set(), []
    for line in keep:
        if line not in seen:
            seen.add(line)
            out.append(line[:400])
    return out[:12]


def _sql_outcome(result) -> dict:
    """Separate 'the command failed' from 'the command returned wrong data'.

    These are different findings and must never be merged. A non-zero exit with an
    exception is a capability or compatibility *rejection*, carrying a message that
    says why. Silently wrong rows from a successful command is a *correctness* failure,
    which is far more serious and has no message at all.

    An earlier version of this module recorded only the compared rows, so a command
    that errored out produced ``actual=[]`` -- indistinguishable from a read that
    genuinely returned nothing. Two cases were misreported as FAIL_COMPATIBILITY on
    that basis.
    """
    stderr = getattr(result, "stderr", "") or ""
    exception_lines = [
        line.strip()
        for line in stderr.splitlines()
        if any(
            marker in line
            for marker in ("Exception", "Caused by", "Unsupported", "Cannot ", "ERROR")
        )
    ]
    return {
        "returncode": result.returncode,
        "succeeded": result.returncode == 0,
        "rows": result.rows,
        "exception_lines": exception_lines[-8:],
    }


def _transition_assertions(
    read_back, append, durability: dict, before_probe: dict, after_probe: dict,
    evidence,
) -> dict:
    expected_before = _dicts(BASE_A)
    expected_after = _dicts(BASE_A + BASE_B)
    read_outcome = _sql_outcome(read_back)
    append_outcome = _sql_outcome(append)
    assertions = {
        "read_after_transition_did_not_error": _check(
            read_outcome["succeeded"], "exit 0", read_outcome,
            "a command that errored is a rejection with a reason, NOT a silent wrong "
            "answer; the step's graded verdict speaks for it",
            derived_from="read_after_transition"),
        "v4_table_readable_after_the_transition": _check(
            read_outcome["succeeded"]
            and compare_rows(expected_before, read_back.rows)["match"],
            expected_before,
            {"rows": read_back.rows, "outcome": read_outcome},
            "read is verified BEFORE any new mutation",
            derived_from="read_after_transition"),
        "state_preserved_across_the_transition": _check(
            bool(durability["passed"]), "all durability checks",
            durability["failed_checks"]),
        "format_version_unchanged": _check(
            before_probe.get("format_version_from_metadata_json")
            == after_probe.get("format_version_from_metadata_json") == TABLE_FORMAT,
            TABLE_FORMAT,
            [before_probe.get("format_version_from_metadata_json"),
             after_probe.get("format_version_from_metadata_json")]),
        "write_after_transition_did_not_error": _check(
            append_outcome["succeeded"], "exit 0", append_outcome,
            derived_from="write_after_transition"),
        "writes_work_after_the_transition": _check(
            append_outcome["succeeded"]
            and compare_rows(expected_after, append.rows)["match"],
            expected_after,
            {"rows": append.rows, "outcome": append_outcome},
            derived_from="write_after_transition"),
        # Uses `snapshot_file_pointers`, the union of `manifest-list` (v1-v3) and
        # `root-manifest` (v4). An earlier version compared `manifest_list_pointers`,
        # which is ALWAYS empty on a v4 table -- so the check was `set() <= set()` and
        # passed without examining anything.
        "history_was_not_rewritten": _check(
            bool(before_probe.get("snapshot_file_pointers"))
            and set(before_probe.get("snapshot_file_pointers") or [])
            <= set(after_probe.get("snapshot_file_pointers") or []),
            "every pre-transition snapshot file still referenced, and at least one "
            "pointer actually compared",
            {
                "before": before_probe.get("snapshot_file_pointers"),
                "after": after_probe.get("snapshot_file_pointers"),
                "pointer_field": after_probe.get("snapshot_pointer_field"),
            }),
    }
    if evidence is not None:
        assertions["volumes_preserved"] = _check(
            all(v == "preserved" for v in evidence.preserved_volumes.values()),
            "all preserved", evidence.preserved_volumes)
    return assertions


# --------------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------------

def main_release(repo: Path) -> str | None:
    """The pinned-main release id, read from the lockfile rather than hard-coded."""
    lock = json.loads((repo / "resolved-lock.json").read_text())
    v4 = lock.get("experimental_v4") or {}
    artifacts = v4.get("pinned_main_artifacts") or {}
    if (
        isinstance(artifacts.get("client"), dict)
        and artifacts["client"].get("status") == "RESOLVED"
        and isinstance(artifacts.get("server"), dict)
        and artifacts["server"].get("status") == "RESOLVED"
    ):
        return artifacts.get("release_id")
    return None


def registry_provenance(repo: Path) -> dict:
    """Was the expectation registry committed BEFORE this run started?

    A registry edited in the working tree during or just before a run could encode a
    prediction written after seeing the result. So a registry that differs from HEAD
    is not used at all: every rejection is graded as if nothing were expected. That
    can only make a verdict less favourable, never more.
    """
    def git(*args: str) -> str | None:
        completed = subprocess.run(
            ["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30,
        )
        return completed.stdout.strip() if completed.returncode == 0 else None

    head = git("rev-parse", "HEAD")
    dirty = git("status", "--porcelain", "--", verdicts.REGISTRY_RELATIVE_PATH)
    tracked = git("ls-files", "--", verdicts.REGISTRY_RELATIVE_PATH)
    committed = bool(head) and bool(tracked) and dirty == ""
    return {
        "git_head_at_run_start": head,
        "registry_path": verdicts.REGISTRY_RELATIVE_PATH,
        "registry_committed_at_head": committed,
    }


def run(
    ctx: StackContext, *, jars_dir: Path, repo: Path,
    oldest: str = "1.10.1", newest: str = "1.12.0",
    only: set[str] | None = None,
) -> dict:
    """Execute the V4 vertical slice and return the experimental ledger.

    ``only`` restricts execution to a subset of sections (atomic, stateful, delete,
    dynamic, server_transitions, client_transitions, rest_probe) for targeted reruns;
    the ledger records which sections ran, so a partial run is never mistaken for
    the full slice.
    """
    main = main_release(repo)
    records: list[SliceRecord] = []
    provenance = registry_provenance(repo)
    registry = (
        verdicts.load_registry(repo) if provenance["registry_committed_at_head"]
        else verdicts.Registry()
    )
    provenance["registry_sha256"] = registry.sha256
    provenance["expectations_loaded"] = [e.id for e in registry.expectations]
    sections = only or {
        "atomic", "stateful", "delete", "dynamic", "server_transitions",
        "client_transitions", "rest_probe",
    }
    probes: list[dict] = []

    def at_server(release: str) -> bool:
        if release != _current_server(ctx, repo):
            start = transitions.replace_server(ctx, release, repo)
            return not (start.errors or not start.readiness)
        return True

    def rest_probe(release: str) -> None:
        if "rest_probe" in sections and release not in {p["server"] for p in probes}:
            probes.append(rest_contract_probe.probe(ctx.rest_url, label=release))

    cells = [
        Cell(client=newest, server=newest),
        Cell(client=oldest, server=newest),
    ]
    if main:
        cells += [
            Cell(client=main, server=main),
            Cell(client=main, server=newest),
            Cell(client=newest, server=main),
        ]

    # --- atomic across every cell ------------------------------------------------
    for cell in cells if "atomic" in sections else []:
        if not at_server(cell.server):
            records.append(
                SliceRecord(
                    case_id=f"V4.ATOMIC.{cell.label}", mode="atomic",
                    cell=f"{cell.client} x {cell.server}", cell_kind=cell.kind,
                    verdict=verdicts.INCONCLUSIVE_INFRA,
                    notes=[f"could not start server {cell.server}"],
                )
            )
            continue
        rest_probe(cell.server)
        records.append(run_atomic(ctx, cell, jars_dir=jars_dir, registry=registry))

    # --- stateful and DELETE: the newest stable pair, and main/main -------------
    pair_cells = [Cell(client=newest, server=newest)]
    if main:
        pair_cells.append(Cell(client=main, server=main))
    for cell in pair_cells:
        if not ({"stateful", "delete"} & sections) or not at_server(cell.server):
            continue
        rest_probe(cell.server)
        if "stateful" in sections:
            records.append(run_stateful(ctx, cell, jars_dir=jars_dir, registry=registry))
        if "delete" in sections:
            for variant in DELETE_VARIANTS:
                records.append(run_delete_probe(
                    ctx, cell, variant, jars_dir=jars_dir, registry=registry))

    # --- dynamic: server replaced mid-workload ----------------------------------
    if "dynamic" in sections and at_server(oldest):
        rest_probe(oldest)
        records.append(
            run_dynamic(ctx, Cell(client=newest, server=oldest), newest,
                        jars_dir=jars_dir, repo=repo, registry=registry)
        )

    # --- all four binary transition directions ----------------------------------
    directions = [
        dict(client=newest, from_server=oldest, to_server=newest),
        dict(client=newest, from_server=newest, to_server=oldest),
    ]
    if main:
        directions += [
            dict(client=newest, from_server=newest, to_server=main),
            dict(client=newest, from_server=main, to_server=newest),
        ]
    for kwargs in directions if "server_transitions" in sections else []:
        records.append(
            run_server_transition(ctx, jars_dir=jars_dir, repo=repo,
                                  registry=registry, **kwargs)
        )

    client_directions = [
        dict(server=newest, from_client=oldest, to_client=newest),
        dict(server=newest, from_client=newest, to_client=oldest),
    ]
    if main:
        client_directions += [
            dict(server=newest, from_client=newest, to_client=main),
            dict(server=newest, from_client=main, to_client=newest),
        ]
    if "client_transitions" in sections and at_server(newest):
        for kwargs in client_directions:
            records.append(
                run_client_transition(ctx, jars_dir=jars_dir, repo=repo,
                                      registry=registry,
                                      extra_readers=[main] if main else None, **kwargs)
            )

    ledger = build_ledger(records, main=main, repo=repo)
    ledger["sections_run"] = sorted(sections)
    ledger["expectation_registry"] = provenance
    ledger["rest_contract_probes"] = probes
    ledger["verdict_policy"] = (
        "v4_verdicts.py; decision D9 / ADR-0007. PASS_EXPECTED_REJECTION only from a "
        "registry committed before the run; unreconciled unknown commits are "
        "INCONCLUSIVE_COMMIT; a violated adopted contract is FAIL_* even at format 4."
    )
    return ledger


def _current_server(ctx: StackContext, repo: Path) -> str | None:
    env_path = repo / "infra" / "compose" / ".env"
    if not env_path.exists():
        return None
    for line in env_path.read_text().splitlines():
        if line.startswith("ICEBERG_SERVER_IMAGE="):
            return line.split("=", 1)[1].rsplit(":", 1)[-1]
    return None


def build_ledger(records: list[SliceRecord], *, main: str | None, repo: Path) -> dict:
    """Assemble the separate V4 experimental ledger (V4-R05).

    Kept structurally apart from the adopted results: a reader cannot accidentally
    total these into a V1-V3 figure, because they are never in the same collection.
    """
    rows = [record.as_dict() for record in records]
    by_verdict: dict[str, int] = {}
    for row in rows:
        by_verdict[row["verdict"]] = by_verdict.get(row["verdict"], 0) + 1

    by_direction: dict[str, int] = {}
    for row in rows:
        direction = (row["observations"] or {}).get("direction")
        if direction:
            by_direction[direction] = by_direction.get(direction, 0) + 1

    encodings = [
        {
            "case_id": row["case_id"],
            "cell_kind": row["cell_kind"],
            **(row["observations"] or {}).get("manifest_encoding", {}),
        }
        for row in rows
        if (row["observations"] or {}).get("manifest_encoding")
    ]
    needs_investigation = [
        e for e in encodings if e.get("requires_investigation")
    ]
    # Every step whose commit state came back unknown, and how it was reconciled.
    # Listed at top level so an unreconciled commit cannot hide inside a case.
    commit_reconciliations = []
    contract_violations = []
    orphans_after_rejection: list[dict] = []
    rejection_classes: dict[str, int] = {}
    for row in rows:
        for name, step in (row.get("steps") or {}).items():
            if step.get("rejection_class"):
                key = step.get("observed") or step["rejection_class"]
                rejection_classes[key] = rejection_classes.get(key, 0) + 1
            if step.get("rejection_class") == verdicts.REJECTION_COMMIT_STATE_UNKNOWN:
                rec = step.get("reconciliation") or {}
                commit_reconciliations.append({
                    "case_id": row["case_id"], "step": name,
                    "outcome": rec.get("outcome", verdicts.UNKNOWN),
                    "reason": rec.get("reason"),
                    "orphans_by_kind": rec.get("orphans_by_kind"),
                    "step_verdict": step.get("verdict"),
                })
            mutation = step.get("mutation") or {}
            if mutation.get("mutated") is False and mutation.get("orphans_by_kind"):
                orphans_after_rejection.append({
                    "case_id": row["case_id"], "step": name,
                    "step_verdict": step.get("verdict"),
                    "orphans_by_kind": mutation["orphans_by_kind"],
                    "why_not_a_forbidden_mutation":
                        mutation.get("why_orphans_are_not_a_forbidden_mutation"),
                })
            for violation in step.get("contract_violations") or []:
                contract_violations.append({
                    "case_id": row["case_id"], "step": name,
                    "contract": violation["contract"],
                    "observed": violation.get("observed"),
                })

    return {
        "ledger": "experimental_v4",
        "requirement": "V4-R05",
        "separate_from_adopted_results": True,
        "table_format": TABLE_FORMAT,
        "specification_status": (
            "format/spec.md line 29: 'Version 4 is under active development and has "
            "not been formally adopted.' Nothing in this ledger may be counted toward "
            "an adopted-format verdict or averaged into V1-V3 figures."
        ),
        "pinned_main_release": main,
        "pinned_main_available": bool(main),
        "modes_covered": sorted({row["mode"] for row in rows}),
        "transition_directions_covered": by_direction,
        "cells_covered": sorted({row["cell"] for row in rows}),
        "cell_kinds_covered": sorted({row["cell_kind"] for row in rows}),
        "verdicts": by_verdict,
        "total_cases": len(rows),
        "cases": rows,
        "manifest_encoding_observations": encodings,
        "commit_reconciliations": commit_reconciliations,
        "contract_violations": contract_violations,
        "orphans_after_rejection": orphans_after_rejection,
        "rejection_classes": rejection_classes,
        "observations_requiring_investigation": needs_investigation,
        "is_pass": False,
        "is_pass_note": (
            "This ledger has no aggregate pass. Individual cases carry canonical "
            "verdicts; the lane as a whole is experimental and is never a pass."
        ),
        "feature_audit": "v4/V4-R01-feature-audit.json",
    }
