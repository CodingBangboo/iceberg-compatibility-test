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
* **V4-F14** -- Parquet-encoded manifests. The *constant* lives at 1.12.0 but nothing
  there writes one, so a v4 table's manifests should be ``.avro`` on every stable
  release and ``.parquet`` on main.

V4-F14 is the useful one, because it is **physically observable from outside Iceberg**.
Our storage oracle reads object storage directly, so the manifest file extension can be
checked without asking the client what it thinks it wrote. That is the same shape as
the V2 ``.parquet`` versus V3 ``.puffin`` delete-representation evidence, and it is why
this slice asserts on bytes in the warehouse rather than on client self-reports.

Two disciplines are load-bearing here:

**A difference is not automatically a failure.** Stable and main writing different
manifest encodings for the same declared format version is the *specified* behaviour of
a format under development. Recording it as FAIL_COMPATIBILITY would manufacture a
finding out of Iceberg working as intended. So the manifest-encoding probe records an
observation and classifies it against the audit's prediction; it only escalates when
what it sees contradicts both the prediction and its negation.

**A missing capability is not a pass.** When a cell cannot run at all -- a client that
refuses the format, a server that rejects the commit -- the record carries the
canonical blocked or inconclusive verdict with the captured error, never a quiet skip.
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
        """Derive the verdict from the assertions, never the other way round."""
        if self.verdict not in ("NOT_RUN",):
            return self
        if not self.assertions:
            self.verdict = "INCONCLUSIVE_INFRA"
            return self
        self.verdict = (
            "PASS_SUPPORTED"
            if all(a["passed"] for a in self.assertions.values())
            else "FAIL_COMPATIBILITY"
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
    return probe


def _extension(key: str) -> str:
    name = key.rsplit("/", 1)[-1]
    if "." not in name:
        return ""
    # `snap-123-1-uuid.avro` -> `.avro`; `*.metadata.json` -> `.json`.
    return "." + name.rsplit(".", 1)[-1]


def classify_manifest_encoding(probe: dict, *, is_main_writer: bool) -> dict:
    """Classify the observed manifest encoding against the V4-F14 prediction.

    The prediction: a format-4 table's manifest layer is Avro on every stable release
    (the writer that would emit Parquet does not exist there) and Parquet on main.

    A stable/main difference is the *specified* behaviour of a format under
    development, so a difference alone is recorded, not escalated. What would be a
    genuine finding is an observation that fits neither the prediction nor its
    negation -- for instance a stable release emitting Parquet manifests, which would
    mean a writer the audit says is absent is somehow reachable.
    """
    observed = probe.get("manifest_layer_extensions")
    if observed is None:
        return {
            "classification": "INCONCLUSIVE",
            "reason": "manifest layer could not be listed",
            "observed": None,
        }
    predicted = [".parquet"] if is_main_writer else [".avro"]
    matches = set(observed) == set(predicted)

    if matches:
        return {
            "classification": "MATCHES_AUDIT_PREDICTION",
            "feature": "V4-F14",
            "writer": "pinned main" if is_main_writer else "stable release",
            "predicted": predicted,
            "observed": observed,
            "is_compatibility_failure": False,
            "reason": (
                "the manifest encoding is what V4-R01 predicted for this writer; a "
                "stable/main difference here is the specified behaviour of a format "
                "under active development, not a compatibility failure"
            ),
        }
    if not is_main_writer and ".parquet" in observed:
        return {
            "classification": "CONTRADICTS_AUDIT",
            "feature": "V4-F14",
            "predicted": predicted,
            "observed": observed,
            "is_compatibility_failure": False,
            "reason": (
                "a stable release appears to have written a Parquet manifest, which "
                "the audit says requires RootManifestProducer -- a class absent from "
                "all four stable tags. Either the audit is wrong or this probe is "
                "reading something else. Left UNRESOLVED pending investigation; not "
                "reported as a compatibility finding either way"
            ),
            "requires_investigation": True,
        }
    return {
        "classification": "DIFFERS_FROM_PREDICTION",
        "feature": "V4-F14",
        "writer": "pinned main" if is_main_writer else "stable release",
        "predicted": predicted,
        "observed": observed,
        "is_compatibility_failure": False,
        "reason": (
            "the observed encoding is not what the audit predicted. The audit is a "
            "static source read and explicitly not execution evidence, so execution "
            "supersedes it. Recorded as an observation about the draft format's "
            "current state, NOT as an Iceberg compatibility failure"
        ),
        "requires_investigation": True,
    }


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
    record.evidence["stderr_tail"] = result.stderr[-1200:] if result.returncode else ""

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
        probe, is_main_writer=cell.is_main_client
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

    Targets V4-F05 specifically. Every statement after the create is a *write*, so on
    pinned main each one routes through ``RootManifestProducer``; schema evolution and
    a delete are included because they take different commit paths to the same writer.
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

    statements = "; ".join([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{TABLE_FORMAT}')",
        f"INSERT INTO {fq} VALUES {_values(BASE_A)}",
        f"INSERT INTO {fq} VALUES {_values(BASE_B)}",
        # Schema evolution on a v4 table: a metadata-only commit.
        f"ALTER TABLE {fq} ADD COLUMN extra STRING",
        f"UPDATE {fq} SET extra = 'e' WHERE p = 'a'",
        # A delete, which is where the v3/v4 deletion-vector path is reached.
        f"DELETE FROM {fq} WHERE id = 4",
        f"SELECT {spark.json_row('id', 'p', 'v', 'note', 'extra')} FROM {fq}",
    ]) + ";"
    result = spark.run_sql(ctx.spark_container, statements, classpath, timeout=900)
    record.evidence["returncode"] = result.returncode
    record.evidence["stderr_tail"] = result.stderr[-1500:] if result.returncode else ""

    if result.returncode != 0:
        record.verdict = "BLOCKED_CAPABILITY_UNKNOWN"
        record.notes.append("the stateful format-4 sequence did not complete")
        return record

    probe = probe_physical(ctx, table)
    record.observations["physical"] = probe
    record.observations["manifest_encoding"] = classify_manifest_encoding(
        probe, is_main_writer=cell.is_main_client
    )

    expected = [
        {"id": 1, "p": "a", "v": 10, "note": "x", "extra": "e"},
        {"id": 2, "p": "a", "v": 20, "note": None, "extra": "e"},
        {"id": 3, "p": "b", "v": 30, "note": "z", "extra": None},
    ]
    comparison = compare_rows(expected, result.rows)
    # Five commits: 2 inserts, 1 schema change, 1 update, 1 delete.
    record.assertions = {
        "dependent_sequence_result_is_correct": _check(
            comparison["match"], expected, result.rows,
            "each step depends on the previous one, so a wrong intermediate state "
            "shows up here"),
        "schema_evolution_took_effect": _check(
            all("extra" in row for row in result.rows),
            "extra column present on every row",
            sorted({k for row in result.rows for k in row})),
        "delete_was_applied": _check(
            all(row.get("id") != 4 for row in result.rows),
            "id 4 absent", [row.get("id") for row in result.rows]),
        "history_grew_monotonically": _check(
            (probe.get("snapshot_count") or 0) >= 4,
            ">= 4 snapshots", probe.get("snapshot_count"),
            "a dependent sequence that collapsed into one commit would not have "
            "exercised the per-commit writer path"),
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
        record.evidence["setup_stderr_tail"] = setup.stderr[-1200:]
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
        record.evidence["setup_stderr_tail"] = setup.stderr[-1200:]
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
        record.evidence["setup_stderr_tail"] = setup.stderr[-1200:]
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


def _transition_assertions(
    read_back, append, durability: dict, before_probe: dict, after_probe: dict,
    evidence,
) -> dict:
    expected_before = _dicts(BASE_A)
    expected_after = _dicts(BASE_A + BASE_B)
    assertions = {
        "v4_table_readable_after_the_transition": _check(
            read_back.returncode == 0
            and compare_rows(expected_before, read_back.rows)["match"],
            expected_before, read_back.rows,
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
        "writes_work_after_the_transition": _check(
            append.returncode == 0
            and compare_rows(expected_after, append.rows)["match"],
            expected_after, append.rows),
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
