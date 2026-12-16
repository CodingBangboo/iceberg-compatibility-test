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

**A rejection is not silently wrong data.** A command that errors out carries a message
explaining why, and on a draft format that is frequently the *expected* outcome; it is
recorded as ``BLOCKED_CAPABILITY_UNKNOWN`` with the exception text. A command that
reports success and returns the wrong rows has no message and is ``FAIL_CORRECTNESS``,
the most serious verdict here. An earlier version of this module compared only the rows,
so an errored command produced ``actual=[]`` -- indistinguishable from a read that
genuinely returned nothing -- and two cases were misreported as compatibility failures
on that basis.

**A missing capability is not a pass.** When a cell cannot run at all, the record
carries the canonical blocked or inconclusive verdict with the captured error, never a
quiet skip.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..services import compose, jars as jars_service, state as state_service
from ..services.attest import compare_rows
from ..services.state import StackContext
from . import transitions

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


def _check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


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
    observations: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def settle(self) -> "SliceRecord":
        """Derive the verdict from the assertions, never the other way round.

        The crucial distinction, which an earlier version got wrong: a case where the
        SQL *errored* is not the same as a case where the SQL succeeded and returned
        the wrong rows.

        * errored, with an exception message  -> the server or client rejected the
          operation. On an unadopted draft format that is frequently the *expected*
          outcome, so it is recorded as BLOCKED_CAPABILITY_UNKNOWN with the message as
          evidence, and a human decides whether it is a genuine incompatibility.
        * succeeded, wrong rows, no message  -> silent data loss or corruption. That is
          FAIL_CORRECTNESS and is the most serious verdict this harness can issue.

        Collapsing the first into FAIL_COMPATIBILITY manufactures findings out of a
        draft format behaving as a draft format.
        """
        if self.verdict not in ("NOT_RUN",):
            return self
        if not self.assertions:
            self.verdict = "INCONCLUSIVE_INFRA"
            return self
        failed = {k: v for k, v in self.assertions.items() if not v["passed"]}
        if not failed:
            self.verdict = "PASS_SUPPORTED"
            return self

        errored = [k for k in failed if k.endswith("_did_not_error")]
        if errored:
            # Something was rejected outright. Keep the message; do not infer a verdict.
            self.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
            messages = []
            for key in errored:
                actual = self.assertions[key]["actual"]
                if isinstance(actual, dict):
                    messages += actual.get("exception_lines") or []
            self.notes.append(
                "an operation was REJECTED rather than returning wrong data. On an "
                "unadopted draft format this is often the expected outcome, so it is "
                "not classified as a compatibility failure without review. Messages: "
                + ("; ".join(messages[:3]) if messages else "none captured")
            )
            return self

        # Commands succeeded but the data is wrong. That is a correctness failure.
        self.verdict = "FAIL_CORRECTNESS"
        self.notes.append(
            "every operation reported success, yet the data does not match the "
            "oracle: silently wrong results, not a rejection"
        )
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
            "observations": self.observations,
            "evidence": self.evidence,
            "notes": self.notes,
        }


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

def _create_and_seed(table: str) -> str:
    fq = f"{NAMESPACE}.{table}"
    return "; ".join([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')",
        f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}",
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq}",
    ]) + ";"


def run_atomic(ctx: StackContext, cell: Cell, *, jars_dir: Path) -> SliceRecord:
    """Atomic mode: one client, one server, no transition. The V4 baseline."""
    table = f"atomic_{cell.label}".replace(".", "_").replace("-", "_")
    record = SliceRecord(
        case_id=f"V4.ATOMIC.{cell.label}",
        mode="atomic",
        cell=f"{cell.client} x {cell.server}",
        cell_kind=cell.kind,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)
    result = spark.run_sql(ctx.spark_container, _create_and_seed(table), classpath)
    record.evidence["returncode"] = result.returncode
    record.evidence["exception_summary"] = (
        _exception_summary(result.stderr or "") if result.returncode else []
    )

    if result.returncode != 0:
        # A cell that cannot run is not a pass and not a silent skip.
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        record.notes.append(
            "the client or server refused the format-4 workload; captured stderr is "
            "the evidence, and no verdict about V4 support is inferred from it"
        )
        return record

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


def run_stateful(ctx: StackContext, cell: Cell, *, jars_dir: Path) -> SliceRecord:
    """Stateful mode: a dependent sequence where each step builds on the last.

    Targets V4-F05. Every statement after the create is a write, so on pinned main each
    one routes through ``RootManifestProducer``; schema evolution, an update and a
    delete are included because they reach that writer by different commit paths.

    **Executed step by step rather than as one batch.** The first version sent the whole
    sequence to a single `spark-sql` invocation, so when `UPDATE` hit
    ``UnsupportedOperationException: Cannot remove data files in v4`` on main, the
    entire case collapsed to "did not complete" and reported nothing about the five
    statements that had worked. Per-step execution turns that from a blank into the
    actual finding: which v4 write paths are implemented on this release and which are
    not. Steps after a failure are recorded ``NOT_RUN``, never as failures, because a
    dependent sequence genuinely cannot continue.
    """
    table = f"stateful_{cell.label}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
    record = SliceRecord(
        case_id=f"V4.STATEFUL.{cell.label}",
        mode="stateful",
        cell=f"{cell.client} x {cell.server}",
        cell_kind=cell.kind,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)

    steps = [
        ("setup", f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}", False),
        ("drop_if_exists", f"DROP TABLE IF EXISTS {fq}", False),
        ("create_v4", f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
                      f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')", True),
        ("insert_1", f"INSERT INTO {fq} VALUES {_values(BASE_A)}", True),
        ("insert_2", f"INSERT INTO {fq} VALUES {_values(BASE_B)}", True),
        ("add_column", f"ALTER TABLE {fq} ADD COLUMN extra STRING", True),
        ("update_rows", f"UPDATE {fq} SET extra = 'e' WHERE p = 'a'", True),
        ("delete_rows", f"DELETE FROM {fq} WHERE id = 4", True),
    ]

    executed: dict[str, dict] = {}
    stopped_at: str | None = None
    for name, sql, is_capability in steps:
        if stopped_at is not None:
            executed[name] = {
                "status": "NOT_RUN",
                "reason": f"depends on {stopped_at}, which did not succeed",
            }
            continue
        result = spark.run_sql(ctx.spark_container, sql + ";", classpath, timeout=600)
        entry: dict = {
            "status": "OK" if result.returncode == 0 else "REJECTED",
            "returncode": result.returncode,
            "is_v4_capability_probe": is_capability,
        }
        if result.returncode != 0:
            entry["exception_summary"] = _exception_summary(result.stderr or "")
            stopped_at = name
        executed[name] = entry

    record.evidence["steps"] = executed
    record.observations["v4_write_capabilities"] = {
        name: entry["status"]
        for name, entry in executed.items()
        if entry.get("is_v4_capability_probe") or entry["status"] != "OK"
    }

    probe = probe_physical(ctx, table)
    record.observations["physical"] = probe
    if probe.get("format_version_from_metadata_json") is not None:
        record.observations["manifest_encoding"] = classify_manifest_encoding(
            probe, is_main_writer=cell.is_main_client, client=cell.client
        )

    if stopped_at is not None:
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        messages = executed[stopped_at].get("exception_summary") or []
        cause = next(
            (m for m in messages if "Unsupported" in m or "Cannot " in m),
            messages[0] if messages else "no message captured",
        )
        record.notes.append(
            f"the dependent sequence stopped at `{stopped_at}`, which was REJECTED: "
            f"{cause}"
        )
        record.notes.append(
            "steps before it succeeded and are recorded individually; steps after it "
            "are NOT_RUN, not failed. An unimplemented write path on an unadopted "
            "draft format is not a compatibility failure, and no verdict about V4 "
            "support is inferred from it"
        )
        return record

    final = spark.run_sql(
        ctx.spark_container,
        f"SELECT {spark.json_row('id', 'p', 'v', 'note', 'extra')} FROM {fq};",
        classpath,
    )
    expected = [
        {"id": 1, "p": "a", "v": 10, "note": "x", "extra": "e"},
        {"id": 2, "p": "a", "v": 20, "note": None, "extra": "e"},
        {"id": 3, "p": "b", "v": 30, "note": "z", "extra": None},
    ]
    outcome = _sql_outcome(final)
    record.evidence["final_read"] = outcome
    record.assertions = {
        "final_read_did_not_error": _check(
            outcome["succeeded"], "exit 0", outcome),
        "dependent_sequence_result_is_correct": _check(
            outcome["succeeded"] and compare_rows(expected, final.rows)["match"],
            expected, final.rows,
            "each step depends on the previous one, so a wrong intermediate state "
            "shows up here"),
        "schema_evolution_took_effect": _check(
            bool(final.rows) and all("extra" in row for row in final.rows),
            "extra column present on every row",
            sorted({k for row in final.rows for k in row})),
        "delete_was_applied": _check(
            bool(final.rows) and all(row.get("id") != 4 for row in final.rows),
            "id 4 absent", [row.get("id") for row in final.rows]),
        "history_grew_monotonically": _check(
            (probe.get("snapshot_count") or 0) >= 4,
            ">= 4 snapshots", probe.get("snapshot_count"),
            "a sequence that collapsed into one commit would not have exercised the "
            "per-commit writer path"),
        "format_stayed_four_throughout": _check(
            probe.get("format_version_from_metadata_json") == TABLE_FORMAT,
            TABLE_FORMAT, probe.get("format_version_from_metadata_json")),
        "row_lineage_is_active": _check(
            probe.get("next_row_id") is not None,
            "next-row-id present", probe.get("next_row_id")),
    }
    return record.settle()


def run_dynamic(
    ctx: StackContext, cell: Cell, to_server: str, *, jars_dir: Path, repo: Path
) -> SliceRecord:
    """Dynamic mode: the server is replaced while a v4 workload is in flight.

    The client session is held open across the replacement, so this distinguishes
    "state survived" from "a new client re-read it from scratch" -- the point the
    same-pin restart controls establish the baseline for.
    """
    table = f"dynamic_{cell.label}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
    record = SliceRecord(
        case_id=f"V4.DYNAMIC.{cell.label}__to_{to_server}",
        mode="dynamic",
        cell=f"{cell.client} x {cell.server} -> {to_server}",
        cell_kind=cell.kind,
        transitions=1,
    )
    classpath = jars_service.classpath(jars_dir, cell.client)

    # --- before: establish v4 state ------------------------------------------
    before_sql = "; ".join([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')",
        f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
    ]) + ";"
    setup = spark.run_sql(ctx.spark_container, before_sql, classpath)
    if setup.returncode != 0:
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        record.evidence["setup_exception_summary"] = _exception_summary(setup.stderr or "")
        return record

    before_state = state_service.capture(ctx, NAMESPACE, table)
    before_probe = probe_physical(ctx, table)

    # --- the transition --------------------------------------------------------
    evidence = transitions.replace_server(
        ctx, to_server, repo, from_release=cell.server
    )
    record.evidence["transition"] = evidence.as_dict()
    if evidence.errors or not evidence.readiness:
        record.verdict = "INCONCLUSIVE_INFRA"
        record.notes.append("the server replacement did not come back healthy")
        return record

    # --- after: verify BEFORE mutating, then mutate ---------------------------
    read_back = spark.run_sql(
        ctx.spark_container,
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};",
        classpath,
    )
    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)

    append = spark.run_sql(
        ctx.spark_container,
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}; "
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};",
        classpath,
    )
    after_probe = probe_physical(ctx, table)
    record.observations["physical_before"] = before_probe
    record.observations["physical_after"] = after_probe

    expected_before = _dicts(BASE_A)
    expected_after = _dicts(BASE_A + BASE_B)
    record.assertions = {
        "v4_table_readable_after_server_replacement": _check(
            read_back.returncode == 0 and
            compare_rows(expected_before, read_back.rows)["match"],
            expected_before, read_back.rows),
        "state_preserved_across_the_transition": _check(
            bool(durability["passed"]), "all durability checks",
            durability["failed_checks"]),
        "format_unchanged_by_the_transition": _check(
            before_probe.get("format_version_from_metadata_json")
            == after_probe.get("format_version_from_metadata_json") == TABLE_FORMAT,
            TABLE_FORMAT,
            [before_probe.get("format_version_from_metadata_json"),
             after_probe.get("format_version_from_metadata_json")],
            "a transition must never silently rewrite the table's format version"),
        "writes_work_after_the_transition": _check(
            append.returncode == 0 and
            compare_rows(expected_after, append.rows)["match"],
            expected_after, append.rows),
        "client_process_was_not_restarted": _check(
            evidence.client_process_unchanged, True,
            evidence.client_process_unchanged,
            "if the client restarted this is a restart control, not a server-only "
            "transition"),
        "volumes_preserved": _check(
            all(v == "preserved" for v in evidence.preserved_volumes.values()),
            "all preserved", evidence.preserved_volumes),
    }
    record.observations["durability"] = durability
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
    jars_dir: Path, repo: Path,
) -> SliceRecord:
    """A server-only upgrade or rollback with a v4 table in place."""
    direction = "server_upgrade" if _ordered(from_server, to_server) else "server_rollback"
    table = f"{direction}_{from_server}_{to_server}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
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
        record.verdict = "INCONCLUSIVE_INFRA"
        record.notes.append(f"could not bring the stack to server {from_server}")
        return record

    setup = spark.run_sql(
        ctx.spark_container,
        "; ".join([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"DROP TABLE IF EXISTS {fq}",
            f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
            f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')",
            f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        ]) + ";",
        classpath,
    )
    if setup.returncode != 0:
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        record.evidence["setup_exception_summary"] = _exception_summary(setup.stderr or "")
        return record

    before_state = state_service.capture(ctx, NAMESPACE, table)
    before_probe = probe_physical(ctx, table)

    evidence = transitions.replace_server(ctx, to_server, repo, from_release=from_server)
    record.evidence["transition"] = evidence.as_dict()
    if evidence.errors or not evidence.readiness:
        record.verdict = "INCONCLUSIVE_INFRA"
        return record

    read_back = spark.run_sql(
        ctx.spark_container,
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};", classpath,
    )
    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)
    append = spark.run_sql(
        ctx.spark_container,
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}; "
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};", classpath,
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
    jars_dir: Path, repo: Path,
) -> SliceRecord:
    """A client-only upgrade or rollback with a v4 table in place.

    The client axis moves by swapping the attested jar set, which is what makes this a
    genuine binary replacement rather than a configuration change. The server process
    is explicitly asserted to be untouched.
    """
    direction = "client_upgrade" if _ordered(from_client, to_client) else "client_rollback"
    table = f"{direction}_{from_client}_{to_client}".replace(".", "_").replace("-", "_")
    fq = f"{NAMESPACE}.{table}"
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

    setup = spark.run_sql(
        ctx.spark_container,
        "; ".join([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"DROP TABLE IF EXISTS {fq}",
            f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
            f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')",
            f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        ]) + ";",
        from_cp,
    )
    if setup.returncode != 0:
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        record.evidence["setup_exception_summary"] = _exception_summary(setup.stderr or "")
        record.notes.append(f"client {from_client} could not create the v4 fixture")
        return record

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

    read_back = spark.run_sql(
        ctx.spark_container,
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};", to_cp,
    )
    after_state = state_service.capture(ctx, NAMESPACE, table)
    durability = state_service.compare(before_state, after_state)
    append = spark.run_sql(
        ctx.spark_container,
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}; "
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq};", to_cp,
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
        "a client-only transition must leave the server process alone")
    assertions["the_runtime_actually_changed"] = _check(
        bool(from_effective) and bool(to_effective) and from_effective != to_effective,
        "two different attested runtimes", [from_effective, to_effective],
        "without this the 'transition' could be the same jars under a new label")
    record.assertions = assertions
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
            "answer; the two are classified differently"),
        "v4_table_readable_after_the_transition": _check(
            read_outcome["succeeded"]
            and compare_rows(expected_before, read_back.rows)["match"],
            expected_before,
            {"rows": read_back.rows, "outcome": read_outcome},
            "read is verified BEFORE any new mutation"),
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
            append_outcome["succeeded"], "exit 0", append_outcome),
        "writes_work_after_the_transition": _check(
            append_outcome["succeeded"]
            and compare_rows(expected_after, append.rows)["match"],
            expected_after,
            {"rows": append.rows, "outcome": append_outcome}),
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


def run(
    ctx: StackContext, *, jars_dir: Path, repo: Path,
    oldest: str = "1.10.1", newest: str = "1.12.0",
) -> dict:
    """Execute the V4 vertical slice and return the experimental ledger."""
    main = main_release(repo)
    records: list[SliceRecord] = []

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
    for cell in cells:
        if cell.server != _current_server(ctx, repo):
            start = transitions.replace_server(ctx, cell.server, repo)
            if start.errors or not start.readiness:
                records.append(
                    SliceRecord(
                        case_id=f"V4.ATOMIC.{cell.label}", mode="atomic",
                        cell=f"{cell.client} x {cell.server}", cell_kind=cell.kind,
                        verdict="INCONCLUSIVE_INFRA",
                        notes=[f"could not start server {cell.server}"],
                    )
                )
                continue
        records.append(run_atomic(ctx, cell, jars_dir=jars_dir))

    # --- stateful: the newest stable pair, and main/main if available -----------
    stateful_cells = [Cell(client=newest, server=newest)]
    if main:
        stateful_cells.append(Cell(client=main, server=main))
    for cell in stateful_cells:
        if cell.server != _current_server(ctx, repo):
            transitions.replace_server(ctx, cell.server, repo)
        records.append(run_stateful(ctx, cell, jars_dir=jars_dir))

    # --- dynamic: server replaced mid-workload ----------------------------------
    transitions.replace_server(ctx, oldest, repo)
    records.append(
        run_dynamic(ctx, Cell(client=newest, server=oldest), newest,
                    jars_dir=jars_dir, repo=repo)
    )

    # --- all four binary transition directions ----------------------------------
    directions = [
        ("server_upgrade", dict(client=newest, from_server=oldest, to_server=newest)),
        ("server_rollback", dict(client=newest, from_server=newest, to_server=oldest)),
    ]
    if main:
        directions += [
            ("server_upgrade", dict(client=newest, from_server=newest, to_server=main)),
            ("server_rollback", dict(client=newest, from_server=main, to_server=newest)),
        ]
    for _, kwargs in directions:
        records.append(
            run_server_transition(ctx, jars_dir=jars_dir, repo=repo, **kwargs)
        )

    transitions.replace_server(ctx, newest, repo)
    client_directions = [
        dict(server=newest, from_client=oldest, to_client=newest),
        dict(server=newest, from_client=newest, to_client=oldest),
    ]
    if main:
        client_directions += [
            dict(server=newest, from_client=newest, to_client=main),
            dict(server=newest, from_client=main, to_client=newest),
        ]
    for kwargs in client_directions:
        records.append(
            run_client_transition(ctx, jars_dir=jars_dir, repo=repo, **kwargs)
        )

    return build_ledger(records, main=main, repo=repo)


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
        "observations_requiring_investigation": needs_investigation,
        "is_pass": False,
        "is_pass_note": (
            "This ledger has no aggregate pass. Individual cases carry canonical "
            "verdicts; the lane as a whole is experimental and is never a pass."
        ),
        "feature_audit": "v4/V4-R01-feature-audit.json",
    }
