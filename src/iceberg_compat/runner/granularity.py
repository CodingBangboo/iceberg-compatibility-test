"""Phase 3 acceptance gate 7 -- operation granularity.

The gate, from handover section 7:

    Separate tests for append, conditional overwrite, MERGE duplicate-match
    rejection, nested schema rename, partition evolution, branch/tag time travel,
    delete semantics and maintenance. Each has targeted assertions and reserved ID
    mapping. A deliberately wrong expected row or mutated field-ID expectation
    causes failure.

"Targeted" is the operative word. A generic row-count check would pass all eight and
prove none of them, so each behaviour asserts the thing that is specific to it:

* append -> exactly one new snapshot, of kind append
* conditional overwrite -> only the predicate-matching rows replaced
* MERGE duplicate-match -> rejection with NO new snapshot and unchanged rows
* nested schema rename -> the nested field **id** survives, read from storage
* partition evolution -> a new spec id, the old spec retained, rows untouched
* branch/tag time travel -> the tagged state is stable across later writes
* delete semantics -> rows gone AND the right physical representation per format
* maintenance -> the exact row multiset preserved across a rewrite

Each case records the inventory ``operation_id`` and the reserved ``test_id`` it maps
to, so coverage traces back to the research package rather than to ad-hoc names.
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

NAMESPACE = "gate7"
SCHEMA = "id INT NOT NULL, p STRING, v INT, note STRING"
NESTED_SCHEMA = "id INT NOT NULL, p STRING, s STRUCT<a: INT, b: STRING>"
BASE_ROWS = (
    (1, "a", 10, "x"),
    (2, "a", 20, None),
    (3, "b", 30, "z"),
    (4, "b", 40, "w"),
)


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
class Behaviour:
    key: str
    operation_id: str
    test_id: str
    description: str
    verdict: str = "NOT_RUN"
    assertions: dict = field(default_factory=dict)
    reason: str = ""
    sql: list = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return bool(self.assertions) and all(
            a.get("passed") for a in self.assertions.values()
        )

    def as_dict(self) -> dict:
        return {
            "key": self.key,
            "operation_id": self.operation_id,
            "reserved_test_id": self.test_id,
            "description": self.description,
            "verdict": self.verdict,
            "assertions": self.assertions,
            "reason": self.reason,
            "sql": self.sql,
        }


class Harness:
    """Shared plumbing: fixture setup, SQL, and the independent oracles."""

    def __init__(self, ctx: StackContext, jars_dir: Path, table_format: int) -> None:
        self.ctx = ctx
        self.jars = jars_service.classpath(jars_dir, ctx.client_release or "")
        self.table_format = table_format

    def sql(self, statements: list[str]):
        return spark.run_sql(self.ctx.spark_container, ";\n".join(statements) + ";", self.jars)

    def fixture(self, table: str, *, schema: str = SCHEMA, rows=BASE_ROWS,
                partitioned_by: str | None = None, commits: int = 2,
                single_file: bool = False) -> bool:
        """Create a table and populate it.

        ``single_file`` forces all rows into ONE data file. This matters more than it
        looks: MEASURED, a plain `INSERT ... VALUES` with four rows writes four data
        files (one per row), so a predicate matching one row matches a whole file and
        Iceberg satisfies the delete by dropping that file -- a metadata delete, not a
        merge-on-read delete, whatever write.delete.mode says. Forcing one file is the
        only way to make a row-level delete exercise delete artifacts.
        """
        fq = f"{NAMESPACE}.{table}"
        clause = f" PARTITIONED BY ({partitioned_by})" if partitioned_by else ""
        statements = [
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
            f"DROP TABLE IF EXISTS {fq}",
            f"CREATE TABLE {fq} ({schema}) USING iceberg{clause} "
            f"TBLPROPERTIES ('format-version'='{self.table_format}')",
        ]
        if rows and single_file:
            columns = "id, p, v, note"
            statements.append(
                f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                f"{_values(rows)} AS v({columns})"
            )
        elif rows:
            half = max(1, len(rows) // commits)
            for index in range(0, len(rows), half):
                statements.append(f"INSERT INTO {fq} VALUES {_values(rows[index:index + half])}")
        return self.sql(statements).ok

    def read_rows(self, table: str, columns=("id", "p", "v", "note")) -> list[dict]:
        fq = f"{NAMESPACE}.{table}"
        return self.sql([f"SELECT {spark.json_row(*columns)} FROM {fq}"]).rows

    def load(self, table: str) -> dict:
        return catalog_oracle.load_table(self.ctx.rest_url, NAMESPACE, table)

    def metadata(self, table: str) -> dict:
        loaded = self.load(table)
        return storage_oracle.read_table_metadata(
            self.ctx.object_store_container, loaded["metadata_location"],
            access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
        )

    def warehouse_keys(self, table: str) -> list[str]:
        return storage_oracle.list_objects(
            self.ctx.object_store_container, self.ctx.bucket,
            prefix=f"{NAMESPACE}/{table}/",
            access_key=self.ctx.access_key, secret_key=self.ctx.secret_key,
        )


def _check(name: str, passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


# ---------------------------------------------------------------------------
# The eight behaviours
# ---------------------------------------------------------------------------

def behaviour_append(h: Harness, *, mutate_rows: bool = False) -> Behaviour:
    b = Behaviour("append", "WRITE.insert_values", "test::WRITE.insert_values",
                  "append adds exactly the given rows and exactly one append snapshot")
    if not h.fixture("append_t"):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    before = h.load("append_t")
    new_row = (5, "b", 50, "appended")
    b.sql = [f"INSERT INTO {NAMESPACE}.append_t VALUES {_values([new_row])}"]
    result = h.sql(b.sql)
    after = h.load("append_t")
    expected = _dicts(BASE_ROWS + (new_row,))
    if mutate_rows:
        expected = [dict(expected[0], v=expected[0]["v"] + 1)] + expected[1:]
    actual = h.read_rows("append_t")
    meta = h.metadata("append_t")
    snapshots = meta.get("snapshots") or []
    new_snapshots = [
        s for s in snapshots if s.get("snapshot-id") not in before["snapshot_ids"]
    ]
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "exact_rows": _check("exact_rows", compare_rows(expected, actual)["match"],
                             expected, actual),
        "exactly_one_new_snapshot": _check(
            "exactly_one_new_snapshot", len(new_snapshots) == 1, 1, len(new_snapshots)),
        "snapshot_operation_is_append": _check(
            "snapshot_operation_is_append",
            all((s.get("summary") or {}).get("operation") == "append" for s in new_snapshots),
            "append", [(s.get("summary") or {}).get("operation") for s in new_snapshots]),
        "parent_is_previous_current": _check(
            "parent_is_previous_current",
            all(s.get("parent-snapshot-id") == before["current_snapshot_id"]
                for s in new_snapshots),
            before["current_snapshot_id"],
            [s.get("parent-snapshot-id") for s in new_snapshots]),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_conditional_overwrite(h: Harness) -> Behaviour:
    b = Behaviour("conditional_overwrite", "WRITE.conditional_overwrite",
                  "test::WRITE.conditional_overwrite",
                  "only predicate-matching rows are replaced; others are untouched")
    if not h.fixture("overwrite_t"):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    replacement = (90, "b", 900, "overwritten")
    fq = f"{NAMESPACE}.overwrite_t"
    b.sql = [
        f"DELETE FROM {fq} WHERE p = 'b'",
        f"INSERT INTO {fq} VALUES {_values([replacement])}",
    ]
    result = h.sql(b.sql)
    kept = [r for r in BASE_ROWS if r[1] != "b"]
    expected = _dicts(tuple(kept) + (replacement,))
    actual = h.read_rows("overwrite_t")
    untouched_present = all(
        any(row["id"] == k[0] and row["v"] == k[2] for row in actual) for k in kept
    )
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "exact_rows": _check("exact_rows", compare_rows(expected, actual)["match"],
                             expected, actual),
        "non_matching_rows_untouched": _check(
            "non_matching_rows_untouched", untouched_present,
            [k[0] for k in kept], [r["id"] for r in actual],
            "rows outside the predicate must survive byte-for-byte"),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_merge_duplicate(h: Harness) -> Behaviour:
    b = Behaviour("merge_duplicate_rejection", "MERGE.duplicate_source",
                  "test::MERGE.duplicate_source",
                  "ambiguous duplicate source match is rejected with no commit")
    if not h.fixture("merge_t"):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    before = h.load("merge_t")
    before_rows = h.read_rows("merge_t")
    fq = f"{NAMESPACE}.merge_t"
    b.sql = [
        f"MERGE INTO {fq} t USING "
        f"(SELECT 1 AS id, 'p1' AS note UNION ALL SELECT 1 AS id, 'p2' AS note) s "
        f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.note = s.note"
    ]
    result = h.sql(b.sql)
    after = h.load("merge_t")
    after_rows = h.read_rows("merge_t")
    b.assertions = {
        "statement_rejected": _check(
            "statement_rejected", not result.ok, "rejection", result.returncode,
            "a successful duplicate-match MERGE would be the failure"),
        "no_new_snapshot": _check(
            "no_new_snapshot", after["snapshot_count"] == before["snapshot_count"],
            before["snapshot_count"], after["snapshot_count"]),
        "metadata_pointer_unchanged": _check(
            "metadata_pointer_unchanged",
            after["metadata_location"] == before["metadata_location"],
            before["metadata_location"], after["metadata_location"]),
        "rows_unchanged": _check(
            "rows_unchanged", compare_rows(before_rows, after_rows)["match"],
            before_rows, after_rows),
    }
    b.verdict = "PASS_EXPECTED_REJECTION" if b.passed else "FAIL_UNSAFE_REJECTION"
    return b


def behaviour_nested_rename(h: Harness, *, mutate_field_id: bool = False) -> Behaviour:
    b = Behaviour("nested_schema_rename", "SCHEMA.rename_nested",
                  "test::SCHEMA.rename_nested",
                  "renaming a nested field preserves its field id and its data")
    fq = f"{NAMESPACE}.nested_t"
    ok = h.sql([
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} ({NESTED_SCHEMA}) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{h.table_format}')",
        f"INSERT INTO {fq} VALUES (1, 'a', named_struct('a', 10, 'b', 'inner-one'))",
        f"INSERT INTO {fq} VALUES (2, 'b', named_struct('a', 20, 'b', 'inner-two'))",
    ]).ok
    if not ok:
        b.verdict, b.reason = "BLOCKED_FIXTURE", "nested fixture failed"
        return b

    ids_before = storage_oracle.flatten_field_ids(h.metadata("nested_t"))
    expected_id = ids_before.get("s.b")
    if mutate_field_id and expected_id is not None:
        # The mutation the gate asks for: a wrong field-id expectation must fail.
        expected_id = expected_id + 1

    # MEASURED: the target must be the bare new name. `RENAME COLUMN s.b TO s.label`
    # is a PARSE_SYNTAX_ERROR; `TO label` renames the nested field in place.
    b.sql = [f"ALTER TABLE {fq} RENAME COLUMN s.b TO label"]
    result = h.sql(b.sql)
    ids_after = storage_oracle.flatten_field_ids(h.metadata("nested_t"))
    rows_after = h.sql([
        f"SELECT {spark.json_row('id', 's.a AS sa', 's.label AS slabel')} FROM {fq}"
    ]).rows
    expected_rows = [
        {"id": 1, "sa": 10, "slabel": "inner-one"},
        {"id": 2, "sa": 20, "slabel": "inner-two"},
    ]
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "old_nested_name_gone": _check(
            "old_nested_name_gone", "s.b" not in ids_after, "absent",
            sorted(ids_after)),
        "nested_field_id_preserved": _check(
            "nested_field_id_preserved", ids_after.get("s.label") == expected_id,
            expected_id, ids_after.get("s.label"),
            "field id, not name, governs historical projection"),
        "nested_data_survived_rename": _check(
            "nested_data_survived_rename",
            compare_rows(expected_rows, rows_after)["match"],
            expected_rows, rows_after),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_partition_evolution(h: Harness) -> Behaviour:
    b = Behaviour("partition_evolution", "PART.add_identity", "test::PART.add_identity",
                  "adding a partition field keeps the old spec readable and rows intact")
    if not h.fixture("part_t"):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    before_meta = h.metadata("part_t")
    before_specs = {s.get("spec-id") for s in before_meta.get("partition-specs") or []}
    before_rows = h.read_rows("part_t")
    fq = f"{NAMESPACE}.part_t"
    b.sql = [
        f"ALTER TABLE {fq} ADD PARTITION FIELD p",
        f"INSERT INTO {fq} VALUES {_values([(7, 'c', 70, 'new-spec')])}",
    ]
    result = h.sql(b.sql)
    after_meta = h.metadata("part_t")
    after_specs = {s.get("spec-id") for s in after_meta.get("partition-specs") or []}
    expected = _dicts(BASE_ROWS + ((7, "c", 70, "new-spec"),))
    actual = h.read_rows("part_t")
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "new_spec_registered": _check(
            "new_spec_registered", len(after_specs) > len(before_specs),
            f">{len(before_specs)}", len(after_specs)),
        "old_spec_retained": _check(
            "old_spec_retained", before_specs <= after_specs,
            sorted(before_specs), sorted(after_specs),
            "files under the old spec must stay readable"),
        "rows_span_both_specs": _check(
            "rows_span_both_specs", compare_rows(expected, actual)["match"],
            expected, actual),
        "partition_transform_is_not_a_column": _check(
            "partition_transform_is_not_a_column",
            set(actual[0]) == {"id", "p", "v", "note"} if actual else False,
            ["id", "p", "v", "note"], sorted(actual[0]) if actual else None),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_time_travel(h: Harness) -> Behaviour:
    b = Behaviour("branch_tag_time_travel", "REF.tag_create", "test::REF.tag_create",
                  "a tagged snapshot keeps its content despite later writes")
    if not h.fixture("tag_t"):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    fq = f"{NAMESPACE}.tag_t"
    b.sql = [
        f"ALTER TABLE {fq} CREATE TAG `snap1`",
        f"INSERT INTO {fq} VALUES {_values([(8, 'd', 80, 'after-tag')])}",
    ]
    result = h.sql(b.sql)
    tagged = h.sql([
        f"SELECT {spark.json_row('id', 'p', 'v', 'note')} FROM {fq} VERSION AS OF 'snap1'"
    ]).rows
    current = h.read_rows("tag_t")
    loaded = h.load("tag_t")
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "tag_registered": _check("tag_registered", "snap1" in (loaded["refs"] or {}),
                                 "snap1", sorted((loaded["refs"] or {}).keys())),
        "tagged_state_unchanged_by_later_write": _check(
            "tagged_state_unchanged_by_later_write",
            compare_rows(_dicts(BASE_ROWS), tagged)["match"],
            _dicts(BASE_ROWS), tagged,
            "the whole point of a tag: later writes must not alter it"),
        "current_state_advanced": _check(
            "current_state_advanced", len(current) == len(BASE_ROWS) + 1,
            len(BASE_ROWS) + 1, len(current)),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_delete_semantics(h: Harness) -> Behaviour:
    mode = "merge-on-read" if h.table_format >= 2 else "copy-on-write"
    b = Behaviour("delete_semantics", "DELETE.row_mor" if h.table_format >= 2 else "DELETE.row_cow",
                  "test::DELETE.row_mor" if h.table_format >= 2 else "test::DELETE.row_cow",
                  f"{mode} delete removes exactly the matching rows with the right "
                  "physical representation")
    # One data file, so deleting a single row must write a delete artifact rather
    # than removing the file. See Harness.fixture for the measurement behind this.
    if not h.fixture("delete_t", single_file=True):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    fq = f"{NAMESPACE}.delete_t"
    # MEASURED: a predicate matching ALL rows of a data file is satisfied by dropping
    # the file (a metadata delete, summary shows deleted-data-files), regardless of
    # write.delete.mode. To exercise merge-on-read the predicate must match a SUBSET
    # of a file, so `id = 1` is used rather than `p = 'b'`, which aligned exactly with
    # one file. Whole-partition deletes are their own operation (DELETE.metadata_partition).
    b.sql = [
        f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='{mode}')",
        f"DELETE FROM {fq} WHERE id = 1",
    ]
    result = h.sql(b.sql)
    expected = _dicts(tuple(r for r in BASE_ROWS if r[0] != 1))
    actual = h.read_rows("delete_t")
    keys = h.warehouse_keys("delete_t")
    meta = h.metadata("delete_t")
    snapshots = meta.get("snapshots") or []
    latest = snapshots[-1] if snapshots else {}
    summary = latest.get("summary") or {}
    # For merge-on-read the delete must be recorded as delete artifacts, not by
    # rewriting data files. V3 replaces position deletes with deletion vectors.
    delete_files = int(summary.get("total-position-deletes", 0) or 0) + int(
        summary.get("total-equality-deletes", 0) or 0
    )
    # A metadata delete removes whole files instead of writing delete artifacts. It is
    # correct behaviour, but it is NOT a merge-on-read delete, so the two are recorded
    # separately rather than conflated.
    metadata_delete = int(summary.get("deleted-data-files", 0) or 0) > 0 and delete_files == 0
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "exact_rows_remain": _check(
            "exact_rows_remain", compare_rows(expected, actual)["match"], expected, actual),
        "delete_snapshot_recorded": _check(
            "delete_snapshot_recorded",
            summary.get("operation") in {"delete", "overwrite"},
            "delete or overwrite", summary.get("operation")),
        "physical_representation": _check(
            "physical_representation",
            delete_files > 0 if mode == "merge-on-read" else True,
            ">0 delete artifacts" if mode == "merge-on-read" else "n/a (copy-on-write)",
            {"total_position_deletes": summary.get("total-position-deletes"),
             "total_equality_deletes": summary.get("total-equality-deletes"),
             "deleted_data_files": summary.get("deleted-data-files"),
             "classified_as_metadata_delete": metadata_delete},
            "a successful SQL DELETE does not prove which representation was written"),
        "not_a_metadata_delete": _check(
            "not_a_metadata_delete", not metadata_delete, False, metadata_delete,
            "this case must exercise merge-on-read, not whole-file removal"),
        "warehouse_objects_present": _check(
            "warehouse_objects_present", len(keys) > 0, ">0", len(keys)),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


def behaviour_maintenance(h: Harness) -> Behaviour:
    b = Behaviour("maintenance", "MAINT.rewrite_binpack", "test::MAINT.rewrite_binpack",
                  "compaction preserves the exact row multiset while changing layout")
    if not h.fixture("maint_t", commits=4):
        b.verdict, b.reason = "BLOCKED_FIXTURE", "fixture failed"
        return b
    before_rows = h.read_rows("maint_t")
    before_meta = h.metadata("maint_t")
    before_snapshots = len(before_meta.get("snapshots") or [])
    fq = f"{NAMESPACE}.maint_t"
    b.sql = [
        f"CALL system.rewrite_data_files(table => '{fq}', "
        f"options => map('min-input-files','2'))"
    ]
    result = h.sql(b.sql)
    after_rows = h.read_rows("maint_t")
    after_meta = h.metadata("maint_t")
    b.assertions = {
        "statement_succeeded": _check("statement_succeeded", result.ok, True, result.ok),
        "exact_row_multiset_preserved": _check(
            "exact_row_multiset_preserved",
            compare_rows(before_rows, after_rows)["match"], before_rows, after_rows,
            "logical result must be identical across a rewrite"),
        "table_identity_preserved": _check(
            "table_identity_preserved",
            after_meta.get("table-uuid") == before_meta.get("table-uuid"),
            before_meta.get("table-uuid"), after_meta.get("table-uuid")),
        "prior_snapshots_retained": _check(
            "prior_snapshots_retained",
            len(after_meta.get("snapshots") or []) >= before_snapshots,
            f">={before_snapshots}", len(after_meta.get("snapshots") or [])),
    }
    b.verdict = "PASS_SUPPORTED" if b.passed else "FAIL_CORRECTNESS"
    return b


BEHAVIOURS = (
    behaviour_append,
    behaviour_conditional_overwrite,
    behaviour_merge_duplicate,
    behaviour_nested_rename,
    behaviour_partition_evolution,
    behaviour_time_travel,
    behaviour_delete_semantics,
    behaviour_maintenance,
)


def run(
    ctx: StackContext, *, jars_dir: Path, repo: Path, table_format: int = 2,
    only: str | None = None,
) -> dict:
    """Gate 7: the eight behaviours, plus both required mutation tests."""
    harness = Harness(ctx, jars_dir, table_format)
    results: list[Behaviour] = []
    for make in BEHAVIOURS:
        behaviour = make(harness)
        if only and behaviour.key != only:
            continue
        results.append(behaviour)

    # Reserved-ID mapping must point at real inventory entries.
    inventory = {
        o["operation_id"]: o
        for o in json.loads((repo / "spec" / "phase1" / "operations.json").read_text())
    }
    mapping = []
    for behaviour in results:
        entry = inventory.get(behaviour.operation_id)
        mapping.append({
            "key": behaviour.key,
            "operation_id": behaviour.operation_id,
            "in_inventory": entry is not None,
            "reserved_test_id": behaviour.test_id,
            "test_id_matches_inventory": bool(entry) and entry.get("test_id") == behaviour.test_id,
        })

    # Mutation tests. The gate requires BOTH, and a pass here means the harness
    # correctly FAILED on a deliberately wrong expectation.
    mutations = []
    def _mutation(label: str, behaviour: Behaviour, required_assertion: str) -> dict:
        """A mutation counts as detected only if the RIGHT assertion caught it.

        An earlier version counted any failure, which gave a false positive: the
        field-ID mutation "passed" merely because the rename statement itself was
        broken by a separate bug. The specific assertion must be the one that fails,
        and the unrelated ones must still pass.
        """
        failing = [n for n, a in behaviour.assertions.items() if not a.get("passed")]
        return {
            "mutation": label,
            "behaviour": behaviour.key,
            "detected": behaviour.verdict.startswith("FAIL")
            and failing == [required_assertion],
            "required_assertion": required_assertion,
            "verdict_observed": behaviour.verdict,
            "failing_assertions": failing,
            "note": "detected only when exactly the targeted assertion fails",
        }

    mutations.append(_mutation(
        "wrong expected row value",
        behaviour_append(harness, mutate_rows=True),
        "exact_rows",
    ))
    mutations.append(_mutation(
        "mutated field-ID expectation",
        behaviour_nested_rename(harness, mutate_field_id=True),
        "nested_field_id_preserved",
    ))

    behaviours_passed = all(b.passed for b in results)
    mutations_detected = all(m["detected"] for m in mutations)
    return {
        "gate": "7-operation-granularity",
        "table_format": table_format,
        "behaviours": [b.as_dict() for b in results],
        "reserved_id_mapping": mapping,
        "all_ids_in_inventory": all(m["in_inventory"] for m in mapping),
        "all_test_ids_match": all(m["test_id_matches_inventory"] for m in mapping),
        "mutation_tests": mutations,
        "mutations_detected": mutations_detected,
        "behaviours_passed": behaviours_passed,
        "passed": behaviours_passed and mutations_detected
        and all(m["in_inventory"] for m in mapping),
        "note": (
            "Eight representative behaviours, as handover section 7 specifies. This is "
            "NOT the 342-operation inventory, which is Phase 4."
        ),
    }
