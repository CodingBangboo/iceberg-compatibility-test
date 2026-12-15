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
metadata-table access is itself version-dependent (DECISIONS_NEEDED.md Q2: client
1.10.1 against server 1.12.0 has metadata-table reads rejected by the server).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from ..adapters import spark
from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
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

    @property
    def passed(self) -> bool:
        return bool(self.assertions) and all(a.get("passed") for a in self.assertions.values())

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def _check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


class Harness:
    def __init__(self, ctx: StackContext, jars_dir: Path, ) -> None:
        self.ctx = ctx
        self.jars = jars_service.classpath(jars_dir, ctx.client_release or "")

    def sql(self, statements: list[str]):
        return spark.run_sql(self.ctx.spark_container, ";\n".join(statements) + ";", self.jars)

    def single_file_fixture(self, table: str, table_format: int, mode: str) -> bool:
        """One data file, so a row-level delete must write a delete artifact.

        Without this the delete becomes a metadata delete -- Iceberg drops the whole
        file -- and no delete artifact is produced at all. Measured in gate 7.
        """
        fq = f"{NAMESPACE}.{table}"
        return self.sql([
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"DROP TABLE IF EXISTS {fq}",
            f"CREATE TABLE {fq} ({SCHEMA}) USING iceberg TBLPROPERTIES "
            f"('format-version'='{table_format}','write.delete.mode'='{mode}')",
            f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {_values(ROWS)} "
            f"AS v(id, p, v, note)",
        ]).ok

    def rows(self, table: str) -> list[dict]:
        return self.sql([
            f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {NAMESPACE}.{table}"
        ]).rows

    def artifacts(self, table: str) -> dict:
        keys = storage_oracle.list_objects(
            self.ctx.object_store_container, self.ctx.bucket,
            prefix=f"{NAMESPACE}/{table}/",
            access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
        )
        data = [k for k in keys if "/data/" in k]
        return {
            "all_keys": keys,
            "data_files": [k for k in data if k.endswith(".parquet")
                           and POSITION_DELETE_SUFFIX not in k],
            "position_delete_files": [k for k in data if k.endswith(POSITION_DELETE_SUFFIX)],
            "deletion_vector_files": [k for k in data if k.endswith(DELETION_VECTOR_SUFFIX)],
            "equality_delete_files": [
                k for k in data if "eq-deletes" in k or "equality" in k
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
    """Equality deletes: attempt via Spark, expect to be unable, record the blocker.

    This case is designed to be BLOCKED rather than to pass. The gate explicitly
    allows an unresolved fixture capability to block itself; what it forbids is
    pretending the capability exists or letting it block the whole prototype.
    """
    c = Case("equality_delete", "DELETE.equality_read", "equality_delete",
             "Spark SQL cannot produce equality delete files; a pinned Java fixture "
             "helper would be required")
    if not h.single_file_fixture("eq_t", 2, "merge-on-read"):
        c.verdict, c.reason = "BLOCKED_FIXTURE", "fixture failed"
        return c
    # A row-level delete through Spark produces POSITION deletes, never equality
    # deletes. Running it documents what Spark actually does.
    c.sql = [f"DELETE FROM {NAMESPACE}.eq_t WHERE id = 1"]
    h.sql(c.sql)
    artifacts = h.artifacts("eq_t")
    c.artifacts = artifacts
    produced_equality = bool(artifacts["equality_delete_files"])
    c.assertions = {
        "spark_did_not_produce_equality_deletes": _check(
            not produced_equality, [], artifacts["equality_delete_files"],
            "expected: Spark writes position deletes, not equality deletes"),
        "position_deletes_produced_instead": _check(
            bool(artifacts["position_delete_files"]), ">0",
            artifacts["position_delete_files"],
            "confirms the representation Spark actually writes"),
    }
    # Correctly observing that Spark cannot do this is not a pass for the capability.
    c.verdict = "BLOCKED_FIXTURE"
    c.reason = (
        "Equality delete artifacts cannot be produced by Spark SQL. Proving the "
        "equality-delete read path needs a producer that can write them -- the "
        "handover permits a narrowly scoped pinned Java fixture helper, which is not "
        "built. This capability is blocked individually; it does not block the gate."
    )
    return c


CASES = (case_position_delete, case_deletion_vector, case_equality_delete)


def run(ctx: StackContext, *, jars_dir: Path, repo: Path) -> dict:
    h = Harness(ctx, jars_dir)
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
