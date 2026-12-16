"""Phase 3 acceptance gate 8 -- physical state coverage.

The gate, from handover section 7:

    Where admitted, prove actual position/equality delete or DV representation using
    Spark and, if necessary, a pinned Java fixture helper. Block unresolved fixture
    capabilities, not the entire core prototype.

"Prove actual representation" is the point: a successful `DELETE` says nothing about
*how* the delete was recorded. Three representations are distinguished here, and the
primary evidence is read from **object storage**, which no client can misreport:

* **position delete (V2)** -> a ``-deletes.parquet`` delete file
* **deletion vector (V3)** -> a ``-deletes.puffin`` file. V3 prohibits new position
  delete files, so the Puffin extension is the representation changing, not just a
  rename (feature_evolution.csv CAP-V3-POSITION).
* **equality delete** -> Spark SQL cannot produce one. The handover is explicit: "Do
  not equate an engine's success with producer ability to write equality deletes."
  This is recorded as ``BLOCKED_FIXTURE`` with evidence, which the gate permits -- an
  unresolved fixture capability blocks itself, not the prototype.

Storage-level evidence is deliberately primary rather than metadata tables, because
metadata-table access is itself version-dependent (DECISIONS.md D2: client
1.10.1 against server 1.12.0 has metadata-table reads rejected by the server).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..services import fixture_helper
from ..services import jars as jars_service
from ..services.attest import compare_rows
from ..services.state import StackContext

NAMESPACE = "gate8"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
ROWS = ((1, "a", 10, "x"), (2, "a", 20, None), (3, "b", 30, "z"), (4, "b", 40, "w"))

#: Extension -> representation. The file extension is the client-independent signal.
POSITION_DELETE_SUFFIX = "-deletes.parquet"
DELETION_VECTOR_SUFFIX = "-deletes.puffin"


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


@dataclass
class Case:
    key: str
    operation_id: str
    representation: str
    description: str
    verdict: str = "NOT_RUN"
    assertions: dict = field(default_factory=dict)
    artifacts: dict = field(default_factory=dict)
    reason: str = ""
    sql: list = field(default_factory=list)
    #: Evidence from the pinned Java fixture helper, when a case needed one.
    helper: dict | None = None

    @property
    def passed(self) -> bool:
        return bool(self.assertions) and all(a.get("passed") for a in self.assertions.values())

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def _check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


class Harness:
    def __init__(self, ctx: StackContext, jars_dir: Path, repo: Path) -> None:
        self.ctx = ctx
        self.jars = jars_service.classpath(jars_dir, ctx.client_release or "")
        self.repo = repo

    def sql(self, statements: list[str]):
        return spark.run_sql(self.ctx.spark_container, ";\n".join(statements) + ";", self.jars)

    def single_file_fixture(self, table: str, table_format: int, mode: str) -> bool:
        """One data file, so a row-level delete must write a delete artifact.

        Without this the delete becomes a metadata delete -- Iceberg drops the whole
        file -- and no delete artifact is produced at all. Measured in gate 7.
        """
        fq = f"{NAMESPACE}.{table}"
        #: Why the last fixture attempt failed. "fixture failed" with no evidence is
        #: an evidence gap: it cannot be distinguished from an unsupported format, a
        #: resource problem or a harness bug without re-running by hand.
        self.last_fixture_error = []
        # PURGE, not a plain DROP. MEASURED: a plain DROP leaves the old data and
        # delete objects in the warehouse, and the recreated table reuses the same
        # prefix -- so this gate's storage assertions picked up orphans from the
        # PREVIOUS run and a gate that had passed failed on a re-run. A test whose
        # result depends on whether it has been run before is not a test.
        # PURGE is attempted first but must not be able to wedge the fixture. MEASURED:
        # if a table's metadata object is missing, PURGE cannot enumerate the files to
        # delete and fails with NotFoundException, leaving the catalog entry in place
        # so every later rebuild fails too. The plain DROP still clears the entry, so
        # it is the fallback: a stale fixture must always be removable.
        self.sql([f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"])
        if not self.sql([f"DROP TABLE IF EXISTS {fq} PURGE"]).ok:
            self.sql([f"DROP TABLE IF EXISTS {fq}"])
        result = self.sql([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg TBLPROPERTIES "
            f"('format-version'='{table_format}','write.delete.mode'='{mode}')",
            f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {_values(ROWS)} "
            f"AS v(id, p, v, note)",
        ])
        if not result.ok:
            seen, lines = set(), []
            for line in (result.stderr or "").splitlines():
                s = line.strip()
                if s and not s.startswith("at ") and s not in seen and any(
                    m in s for m in
                    ("Exception", "Caused by", "ERROR", "Error", "Unsupported", "Cannot ")
                ):
                    seen.add(s)
                    lines.append(s[:300])
            self.last_fixture_error = lines[:8] or [
                f"exit {result.returncode} with no recognisable exception line"
            ]
        return result.ok

    def rows(self, table: str) -> list[dict]:
        return self.sql([
            f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {NAMESPACE}.{table}"
        ]).rows

    def helper_equality_delete(self, table: str, *, columns: str, values: str):
        """Write an equality delete through the pinned Java fixture helper.

        Returns the helper's own report, which this harness then verifies against
        object storage rather than trusting. A build or run failure comes back as
        evidence, never as an exception that would abort the gate.
        """
        release = self.ctx.client_release or ""
        source = self.repo / "infra" / "fixture-helper" / "FixtureHelper.java"
        if not source.exists():
            return None
        try:
            built = fixture_helper.build(self.ctx.spark_container, source, release)
            if not built.get("compiled"):
                return {"status": "COMPILE_FAILED", "ok": False, "build": built}
            result = fixture_helper.run(
                self.ctx.spark_container, release, "equality-delete",
                namespace=NAMESPACE, table=table,
                equality_columns=columns, values=values,
                rest_uri="http://rest:8181",
                s3_endpoint="http://object-store:9000",
                access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
            )
            return {**result.as_dict(), "build": built}
        except fixture_helper.HelperError as exc:
            return {"status": "HELPER_ERROR", "ok": False, "error": str(exc)}

    def artifacts(self, table: str) -> dict:
        keys = storage_oracle.list_objects(
            self.ctx.object_store_container, self.ctx.bucket,
            prefix=f"{NAMESPACE}/{table}/",
            access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
        )
        data = [k for k in keys if "/data/" in k]
        position = [k for k in data if k.endswith(POSITION_DELETE_SUFFIX)]
        vectors = [k for k in data if k.endswith(DELETION_VECTOR_SUFFIX)]
        equality = [k for k in data if "eq-deletes" in k or "equality" in k]
        # MEASURED: an equality delete file is a .parquet living under data/, so the
        # original rule -- ".parquet and not a position delete" -- counted it as a data
        # file AS WELL AS a delete file. `data_file_not_rewritten` then failed on a
        # table where no data file had been touched. The buckets must be disjoint.
        delete_files = set(position) | set(vectors) | set(equality)
        plain = [k for k in data if k.endswith(".parquet") and k not in delete_files]
        return {
            "all_keys": keys,
            "data_files": plain,
            "position_delete_files": position,
            "deletion_vector_files": vectors,
            "equality_delete_files": equality,
            # Guards the classification itself. If a future representation lands in
            # two buckets, this says so instead of corrupting an assertion elsewhere.
            "buckets_are_disjoint": not (set(plain) & delete_files)
            and len(position) + len(vectors) + len(equality) == len(delete_files),
            "unclassified_data_objects": [
                k for k in data if not k.endswith(".parquet") and k not in delete_files
            ],
        }

    def snapshot_summary(self, table: str) -> dict:
        loaded = catalog_oracle.load_table(self.ctx.rest_url, NAMESPACE, table)
        metadata = storage_oracle.read_table_metadata(
            self.ctx.object_store_container, loaded["metadata_location"],
            access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
        )
        snapshots = metadata.get("snapshots") or []
        return (snapshots[-1].get("summary") or {}) if snapshots else {}


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------

def case_position_delete(h: Harness) -> Case:
    c = Case("position_delete_v2", "DELETE.row_mor", "position_delete",
             "V2 merge-on-read delete writes an actual position delete file")
    if not h.single_file_fixture("pos_v2", 2, "merge-on-read"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        c.artifacts = {"fixture_error": h.last_fixture_error}
        return c
    c.sql = [f"DELETE FROM {NAMESPACE}.pos_v2 WHERE id = 1"]
    result = h.sql(c.sql)
    artifacts = h.artifacts("pos_v2")
    summary = h.snapshot_summary("pos_v2")
    c.artifacts = artifacts
    expected = _dicts(tuple(r for r in ROWS if r[0] != 1))
    c.assertions = {
        "statement_succeeded": _check(result.ok, True, result.ok),
        "exact_rows_remain": _check(
            compare_rows(expected, h.rows("pos_v2"))["match"], expected, h.rows("pos_v2")),
        "position_delete_file_on_storage": _check(
            len(artifacts["position_delete_files"]) == 1, 1,
            artifacts["position_delete_files"],
            "read from object storage; no client can misreport this"),
        "no_deletion_vector": _check(
            not artifacts["deletion_vector_files"], [], artifacts["deletion_vector_files"],
            "V2 must not use Puffin deletion vectors"),
        "data_file_not_rewritten": _check(
            int(summary.get("deleted-data-files", 0) or 0) == 0, 0,
            summary.get("deleted-data-files"),
            "merge-on-read must not drop the data file"),
        "summary_counts_position_deletes": _check(
            int(summary.get("total-position-deletes", 0) or 0) > 0, ">0",
            summary.get("total-position-deletes")),
    }
    c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_deletion_vector(h: Harness) -> Case:
    c = Case("deletion_vector_v3", "FORMAT.v3_dv", "deletion_vector",
             "V3 merge-on-read delete writes a Puffin deletion vector, not a position delete")
    if not h.single_file_fixture("dv_v3", 3, "merge-on-read"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed (V3 may be unsupported)"
        c.artifacts = {"fixture_error": h.last_fixture_error}
        return c
    c.sql = [f"DELETE FROM {NAMESPACE}.dv_v3 WHERE id = 1"]
    result = h.sql(c.sql)
    artifacts = h.artifacts("dv_v3")
    summary = h.snapshot_summary("dv_v3")
    c.artifacts = artifacts
    expected = _dicts(tuple(r for r in ROWS if r[0] != 1))
    c.assertions = {
        "statement_succeeded": _check(result.ok, True, result.ok),
        "exact_rows_remain": _check(
            compare_rows(expected, h.rows("dv_v3"))["match"], expected, h.rows("dv_v3")),
        "deletion_vector_file_on_storage": _check(
            len(artifacts["deletion_vector_files"]) == 1, 1,
            artifacts["deletion_vector_files"],
            "Puffin file, read from object storage"),
        "no_new_position_delete_parquet": _check(
            not artifacts["position_delete_files"], [],
            artifacts["position_delete_files"],
            "V3 prohibits NEW position delete files (CAP-V3-POSITION)"),
        "data_file_not_rewritten": _check(
            int(summary.get("deleted-data-files", 0) or 0) == 0, 0,
            summary.get("deleted-data-files")),
    }
    c.verdict = "PASS_SUPPORTED" if c.passed else "FAIL_CORRECTNESS"
    return c


def case_equality_delete(h: Harness) -> Case:
    """Equality deletes, written by the pinned Java fixture helper.

    This case used to be designed to be BLOCKED. Spark SQL will not write an equality
    delete -- given ``DELETE FROM t WHERE id = 1`` it plans a position delete -- so the
    representation was unreachable from the client axis and G07 stayed open.

    The gate's own criterion names the way out: "prove actual position/equality delete
    or DV representation using Spark **and, if necessary, a pinned Java fixture
    helper**". The helper now exists (`services/fixture_helper`), so the capability is
    proven rather than blocked.

    Two things are deliberately kept:

    * **Spark's inability is still measured**, as a control. It is a real property of
      the client axis and the reason the helper is needed; deleting the observation
      would hide why this case exists.
    * **The helper does not grade itself.** It writes the file and reports what the
      Iceberg API did. Every assertion below is made by this harness against object
      storage and a Spark read -- including that Spark, which cannot *write* an
      equality delete, nevertheless *applies* one correctly.
    """
    c = Case("equality_delete", "DELETE.equality_read", "equality_delete",
             "equality delete file written by the pinned Java fixture helper")
    if not h.single_file_fixture("eq_t", 2, "merge-on-read"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        c.artifacts = {"fixture_error": h.last_fixture_error}
        return c

    rows_before = h.rows("eq_t")
    before = h.artifacts("eq_t")

    # --- control: confirm Spark still cannot produce one ----------------------
    # Done on a SEPARATE table so it cannot contaminate the helper's fixture.
    spark_control = {"attempted": False}
    if h.single_file_fixture("eq_spark_t", 2, "merge-on-read"):
        h.sql([f"DELETE FROM {NAMESPACE}.eq_spark_t WHERE id = 1"])
        control_artifacts = h.artifacts("eq_spark_t")
        spark_control = {
            "attempted": True,
            "equality_delete_files": control_artifacts["equality_delete_files"],
            "position_delete_files": control_artifacts["position_delete_files"],
        }

    # --- the helper writes a genuine equality delete --------------------------
    helper = h.helper_equality_delete("eq_t", columns="id", values="id=1")
    c.helper = helper
    if helper is None:
        c.verdict = "BLOCKED_FIXTURE"
        c.reason = "the pinned Java fixture helper was not available for this release"
        return c
    if helper.get("status") == "COMPILE_FAILED":
        c.verdict = "BLOCKED_FIXTURE"
        c.reason = (
            "the fixture helper does not compile against this release's API; that is "
            "a finding about the release, recorded rather than worked around"
        )
        return c
    if not helper.get("ok"):
        c.verdict = "BLOCKED_FIXTURE"
        c.reason = f"helper did not write an equality delete: {helper.get('status')}"
        return c

    payload = helper.get("payload") or {}
    after = h.artifacts("eq_t")
    c.artifacts = after
    rows_after = h.rows("eq_t")
    deleted_ids = {r.get("id") for r in rows_before} - {r.get("id") for r in rows_after}

    c.assertions = {
        # The representation itself, proven from object storage.
        "equality_delete_file_exists_in_storage": _check(
            bool(after["equality_delete_files"]), ">0 equality delete files",
            after["equality_delete_files"],
            "read from object storage, which no client can misreport"),
        "iceberg_recorded_it_as_equality_deletes": _check(
            payload.get("delete_file_content") == "EQUALITY_DELETES",
            "EQUALITY_DELETES", payload.get("delete_file_content"),
            "the manifest content type, not the filename"),
        "delete_file_is_parquet": _check(
            payload.get("delete_file_format") == "PARQUET",
            "PARQUET", payload.get("delete_file_format")),
        "keyed_on_a_real_field_id": _check(
            bool(payload.get("equality_field_ids")),
            "non-empty equality field ids", payload.get("equality_field_ids"),
            "an equality delete is defined by field id, not column name"),
        # The distinguishing property: the data file is NOT rewritten and NO position
        # delete is produced. This is what separates equality from the other two.
        "no_position_delete_was_written": _check(
            not after["position_delete_files"], [],
            after["position_delete_files"],
            "an equality delete must not also emit a position delete"),
        "data_files_unchanged": _check(
            before["data_files"] == after["data_files"],
            before["data_files"], after["data_files"],
            "merge-on-read: the original data file must survive untouched"),
        "artifact_buckets_are_disjoint": _check(
            after["buckets_are_disjoint"], True, after["buckets_are_disjoint"],
            "a delete file must not also be counted as a data file; it silently "
            "broke data_file_not_rewritten when it did"),
        # Independently verified effect, via a reader that cannot write these.
        "spark_applies_the_equality_delete": _check(
            deleted_ids == {1}, {1}, deleted_ids,
            "Spark cannot WRITE an equality delete but must correctly APPLY one"),
        "no_other_rows_were_affected": _check(
            len(rows_after) == len(rows_before) - 1,
            len(rows_before) - 1, len(rows_after)),
        "a_new_snapshot_was_committed": _check(
            payload.get("snapshot_after") != payload.get("snapshot_before"),
            "a new snapshot id",
            [payload.get("snapshot_before"), payload.get("snapshot_after")]),
        # The control, kept because it is the reason this helper exists.
        "spark_alone_still_cannot_write_equality_deletes": _check(
            spark_control.get("attempted")
            and not spark_control.get("equality_delete_files")
            and bool(spark_control.get("position_delete_files")),
            "Spark writes position deletes instead", spark_control,
            "measured on a separate table so it cannot contaminate the fixture"),
    }
    c.verdict = (
        "PASS_SUPPORTED"
        if all(a["passed"] for a in c.assertions.values())
        else "FAIL_COMPATIBILITY"
    )
    c.reason = (
        "Equality delete written by the pinned Java fixture helper against the same "
        "checksum-attested jars as the client axis, then verified independently from "
        "object storage and by a Spark read. G07 is closed for this representation."
    )
    return c


CASES = (case_position_delete, case_deletion_vector, case_equality_delete)


def run(ctx: StackContext, *, jars_dir: Path, repo: Path) -> dict:
    h = Harness(ctx, jars_dir, repo)
    results = [make(h) for make in CASES]

    inventory = {
        o["operation_id"]: o
        for o in json.loads((repo / "spec" / "phase1" / "operations.json").read_text())
    }
    mapping = [
        {
            "key": c.key,
            "operation_id": c.operation_id,
            "in_inventory": c.operation_id in inventory,
            "representation": c.representation,
        }
        for c in results
    ]

    admitted = [c for c in results if c.verdict != "BLOCKED_FIXTURE"]
    blocked = [c for c in results if c.verdict == "BLOCKED_FIXTURE"]
    representations_proven = sorted(
        c.representation for c in admitted if str(c.verdict).startswith("PASS")
    )
    return {
        "gate": "8-physical-state-coverage",
        "client": ctx.client_release,
        "server": ctx.server_release,
        "cases": [c.as_dict() for c in results],
        "reserved_id_mapping": mapping,
        "all_ids_in_inventory": all(m["in_inventory"] for m in mapping),
        "representations_proven": representations_proven,
        "blocked_capabilities": [
            {"key": c.key, "reason": c.reason} for c in blocked
        ],
        "evidence_source": "object storage file extensions (client-independent), "
                           "corroborated by snapshot summary counters",
        # The gate passes when every ADMITTED case proves its representation and the
        # unresolved capability is blocked individually with evidence.
        "passed": bool(admitted)
        and all(c.passed and str(c.verdict).startswith("PASS") for c in admitted)
        and all(c.reason for c in blocked)
        and all(m["in_inventory"] for m in mapping),
        "note": (
            "A successful DELETE does not prove which representation was written, so "
            "representation is asserted from the physical artifacts."
        ),
    }
