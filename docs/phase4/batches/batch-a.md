# Phase 4 Step 4, Batch A: core data plane (TABLE, NS, WRITE, READ, DELETE, UPDATE, MERGE)

Branch `phase4/batch-a`. Ledger: `spec/reconciliation/batches/batch-a-ledger.json`
(RL-A-001…013). Scope: D14 (user, 2026-12-16; it supersedes D12, which replaced A-P4-3). Step 4 means
adapters, oracles, fixtures and tests, plus a small live smoke test on 1.12.0 × 1.12.0
at V2 and a 7-adapter cross-version smoke on 1.10.1 × 1.12.0. Suites belong to Steps
5–7, and running them belongs to Phase 5.

## Inventory accounting (P4-02): 140 operations

| Category | Ops | Adapters before → after | Dispositions |
|---|---|---|---|
| TABLE | 25 | 1 → 25 | — |
| NS | 14 | 1 → 14 | — |
| WRITE | 30 | 2 → 30 | — |
| READ | 30 | 2 → 29 | READ.path_df NOT_APPLICABLE |
| DELETE | 14 | 2 → 14 | — |
| UPDATE | 8 | 0 → 8 | — |
| MERGE | 19 | 1 → 18 | MERGE.df NOT_APPLICABLE |
| **Total** | **140** | **9 → 138** | **2** (NO_ADAPTER 131 → 0) |

Dispositions live in each family module (`DISPOSITIONS`) and are pinned by
`tests/unit/test_batch_a.py::test_every_batch_a_operation_has_an_adapter_or_a_disposition`.

- **MERGE.df, NOT_APPLICABLE, MEASURED.** `javap -p org.apache.spark.sql.Dataset` on the
  pinned `spark-sql_2.12-3.5.10.jar` (sha256 `f4f79699…`) lists 482 members and no
  `mergeInto`. The inventory scopes the operation "where available", and `mergeInto` is a
  Spark 4.0 API.
- **READ.path_df, NOT_APPLICABLE.** A direct-path read bypasses the catalog, and the
  inventory's own assertion says the bypass is "not counted as catalog coverage". The
  axis here is client × REST catalog. Not executed.

Capability notes. Every adapter's documentation claim covers V1–V3 only; V4 defers to
recorded evidence, so it is UNKNOWN by default.
- `NS.unset` is KNOWN_UNSUPPORTED for the Spark actor (`spec/capability/ns.json`). The
  Spark 3.5.10 grammar has no `ALTER NAMESPACE … UNSET`: `SqlBaseParser.g4` lines 83–86,
  checked with curl against tag v3.5.10. The form first appears in 4.0.0, at lines
  197–198.
- `DELETE.position_read` and `DELETE.position_sequence` are BLOCKED_FIXTURE at V3
  (spec text, CAP-V3-POSITION). No producer here can write a new position delete on a
  table created at V3.

## Design: one parameterised adapter

`adapters/families/_dataplane.py`: `OpSpec`, which holds the SQL or DataFrame program,
the fixture, the abstract effect, oracles, rejection checks and the format floor, plus
one `DataPlaneAdapter` class.

**Fixtures.** The fixtures are:
- the namespace reset;
- `single_file`, the F-03 layout control;
- partitioned, evolved partition, evolved schema, branched, tagged, history, expired;
- the typed, nested, two-table and unregistered auxiliary tables;
- avro, orc and parquet data files;
- merge-on-read position-delete and DV producers;
- an equality delete written by the pinned Java helper.

Each fixture is built on the plan's root and **validated from the catalog DB,
metadata.json and the object listing before use**. A fixture that fails validation
makes the step BLOCKED_FIXTURE.

**Oracles.** The oracles are:
- a fresh client's read of the rows;
- the operation's own output, for reads;
- facts from metadata.json: format, UUID, location, schema field ids, partition spec
  and field ids, sort order, refs, properties, snapshots and summaries;
- the physical representation from object storage: cow, mor (V2 position delete or V3
  DV), metadata delete, append, overwrite, and data-file format;
- the catalog DB: namespaces, namespace properties, table entries and pointers;
- for listings, the REST namespace listing seen by a non-Spark client.

Oracles compare rows, never an exit code.

**Spec-derived expectations.** `READ.system_functions` is checked against an
implementation of the Iceberg transforms written from the spec: murmur3 bucket and
truncate. That implementation is itself checked against the spec's test vectors:
hash(34) = 2017239379 and hash('iceberg') = 1210000089.

**DataFrame API.** It runs through a PySpark driver on the same pinned Spark runtime,
jars and catalog configuration.

## Framework changes (shared files, flagged)

1. **`runner/execute.py` `ADAPTER_HOOKS`** (RL-A-001):
   - `prepare_fixture`
   - `bind_statements`
   - `run_statements`
   - `observe_success`
   - `observe_rejection`

   An adapter without the hooks runs exactly as in Phase 3, and its step record has no
   new keys. A hook can only add a precondition or evidence; it cannot turn a failure
   into a pass. Regression tests: `tests/unit/test_batch_a.py` §1.
2. **`execute --operation`** (`planner/plan.representative_plans(operations=…)`,
   `cli.py`): runs one atomic probe per binding, from the adapter's `atomic_root`
   (`base` or `namespace`). The CLI reports `[NO PLAN]` for an operation with no
   admitted binding.
3. **Request-boundary counter** (RL-A-002). MEASURED: the 400-line log tail saturated at
   691 lines. This is superseded by the coordinator's shared fix (RL-0025), and Batch A
   dropped its copy on rebase.

**Edits to existing shared tests.** None weakens an assertion.
- `test_adapter_families.py`:
  - The readiness test used to assert exactly 14 READY. It now asserts that the 14
    Phase 3 adapters are still READY **and** that READY equals the discovered set,
    which is stronger than a count.
  - The family test asserted exactly 11 families. It now requires those 11 plus only
    real inventory categories, because each batch adds modules.
- `test_curated_fidelity.py`: the compiled list gains `INT.purge_new_server`. Its audit
  entry lists NO_ADAPTER as its only blocker and judges the declared fixture and
  target faithful.
- `test_capability_wiring.py`: the recorder test assumed every capability file was
  empty. It now asserts that the recorder adds exactly one WRITE entry and changes
  nothing else.
- `test_capability_wiring.py` `repo` fixture: the sandbox copy now starts with
  `write.json`'s entries cleared. The recorder tests use WRITE as their synthetic family
  and were written when every file was empty. Batch A now records a real WRITE entry.
  Every assertion is unchanged, including the one that other families' real entries
  stay untouched.
- `spec/reconciliation/curated_interactions_audit.json` was regenerated by
  `scripts/curated_audit.py`.

## Measurements

### RL-0014: merge-on-read DELETE on V1

MEASURED in probes with clients 1.12.0 and 1.10.1 against server 1.12.0, on a scratch
table:
- With the single-file layout, Spark takes the **position-delta path**. It writes a
  `-deletes.parquet` orphan and is refused with
  `java.lang.IllegalArgumentException: Deletes are supported in V2 and above`. The
  snapshot set is unchanged. There is no copy-on-write fallback.
- With a layout where every row of a file matches, the same SQL succeeds as a metadata
  delete (F-03).

ER-DELETE-001 is registered with the guard
`core/src/main/java/org/apache/iceberg/MergingSnapshotProducer.java` at
apache-iceberg-1.10.1:284 and apache-iceberg-1.12.0:298, confirmed against both tags
and by `javap` on the pinned jars. ER-UPDATE-001 and ER-MERGE-002 are registered
pre-observation on the same guard. Running them through `execute.py` on V1 is Phase 5
under D12.

### Rejection messages (Batch A probes)

Probes on clients 1.12.0 and 1.10.1 against server 1.12.0, scratch namespace `rp`, not
graded:
- **Registered** with ref, path and line: ER-NS-001 (server-side JdbcCatalog
  `NamespaceNotEmptyException`; this is server evidence), ER-READ-001/002, ER-WRITE-001,
  ER-UPDATE-002, ER-TABLE-001/002 and ER-MERGE-003.
- **Not registered** (RL-A-006): `spark-sql` prints Spark analysis and parse errors with
  no exception class (`[SCHEMA_ALREADY_EXISTS]`, `[TABLE_OR_VIEW_ALREADY_EXISTS]`,
  `[SCHEMA_NOT_FOUND]`, `[PARSE_SYNTAX_ERROR]`, `[INCOMPATIBLE_DATA_FOR_TABLE…]`), so
  the D9 type-and-message rule cannot be met. NS.create_duplicate, NS.drop_missing,
  NS.unset, TABLE.create_duplicate, TABLE.rename_conflict, TABLE.register_conflict and
  WRITE.append_bad_type therefore grade BLOCKED even when the rejection is safe. This
  needs a framework decision.
- **Spark quirk**: a NULL inserted into a required column surfaces as `[INTERNAL_ERROR]
  … You hit a bug in Spark`, caused by AssertNotNull (RL-A-007).
- **WRITE.conditional_outside**: `REPLACE WHERE`, the overwrite-by-filter path, accepted
  rows outside the predicate (RL-A-009).

### Live smoke (D12, then D14)

Every case below is client 1.12.0 × server 1.12.0 at V2. HEADs:
- `dbg-a1`: 9f3cea5, with the expected-rejection registry not yet committed. That makes
  it a smoke run only; it cannot be recorded.
- `s1120-c1120-v2`: fe3c407. This is the sweep stopped under D14.
- `smoke`: d24045b. It was stopped at 11 of 19 cases to meet the deadline; the
  unexecuted 8 are listed below as unit-tested only.

| Adapter | Live verdict(s) |
|---|---|
| DELETE.all | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.branch | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.deletion_vector | s1120-c1120-v2: BLOCKED_FIXTURE |
| DELETE.equality_null | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.equality_read | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.equality_sequence | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.metadata_partition | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.mixed_delete | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.no_match | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.null_predicate | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.position_read | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.position_sequence | s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.row_cow | dbg-a1: PASS_SUPPORTED; s1120-c1120-v2: PASS_SUPPORTED |
| DELETE.row_mor | dbg-a1: PASS_SUPPORTED; s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.branch | s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.clause_order | s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.combined | s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.conditional | s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.conditional_insert | s1120-c1120-v2: PASS_SUPPORTED |
| MERGE.insert | dbg-a1: PASS_SUPPORTED |
| NS.create | dbg-a1: PASS_SUPPORTED |
| NS.drop_nonempty | smoke: PASS_EXPECTED_REJECTION |
| NS.list | dbg-a1: PASS_SUPPORTED |
| NS.set | smoke: PASS_SUPPORTED |
| READ.projection | dbg-a1: PASS_SUPPORTED |
| READ.snapshot_id_sql | dbg-a1: PASS_SUPPORTED |
| READ.snapshot_time_df | smoke: PASS_SUPPORTED |
| TABLE.create_empty | dbg-a1: PASS_SUPPORTED |
| TABLE.ctas | dbg-a1: PASS_SUPPORTED |
| TABLE.ctas_failure | smoke: PASS_EXPECTED_REJECTION |
| TABLE.load | smoke: PASS_SUPPORTED |
| TABLE.purge | smoke: FAIL_CORRECTNESS |
| TABLE.rename | smoke: PASS_SUPPORTED |
| UPDATE.cow | dbg-a1: PASS_SUPPORTED |
| WRITE.append_df | dbg-a1: PASS_SUPPORTED |
| WRITE.append_invalid_required | smoke: PASS_EXPECTED_REJECTION |
| WRITE.branch_insert | smoke: PASS_SUPPORTED |
| WRITE.dynamic_overwrite | smoke: PASS_SUPPORTED |
| WRITE.file_orc | smoke: PASS_SUPPORTED |
| WRITE.insert_select | dbg-a1: PASS_SUPPORTED |

**Live: 40 adapters. Unit-tested only (positive, negative and mutation
controls through fakes, no live run): 98.**

- MERGE: cow, delete, duplicate_source, existing_deletes, fail_expression, mor, not_matched_by_source, null_keys, partition_evolved, partition_move, schema_evolved, update
- NS: create_duplicate, create_if_exists, create_properties, drop_empty, drop_missing, exists, list_nested, load, nested, unset
- READ: branch_df, branch_sql, case_sensitive, catalog_df, expired_snapshot, filter, format_avro, format_orc, format_parquet, incremental_bounded, incremental_nonappend, incremental_open, metadata_cache, metadata_projection, multi_spec_filter, nested_projection, null_filter, partition_filter, scan, snapshot_id_df, snapshot_time_sql, system_functions, tag_df, tag_sql, unknown_snapshot, vectorized
- TABLE: create_duplicate, create_if_not_exists, create_location, create_or_replace_existing, create_or_replace_missing, create_partitioned, create_properties, drop, drop_missing_guard, list, location, register, register_conflict, rename_conflict, rename_cross_namespace, rtas, rtas_failure, set_property, unset_property
- UPDATE: branch, mor, nested, no_match, null, partition_move, required_null
- WRITE: append_bad_type, append_duplicate, append_empty, append_null, append_reordered, branch_df, branch_wap, conditional_outside, conditional_overwrite, df_create, df_create_or_replace, df_replace, distribution_hash, distribution_none, distribution_range, dynamic_empty, file_avro, file_parquet, file_size, insert_values, multi_spec_overwrite, snapshot_summary, static_overwrite_all, static_overwrite_partition

**The one failure: TABLE.purge FAIL_CORRECTNESS (smoke).** It was Batch A's own oracle
defect (RL-A-014), not Iceberg. The oracle demanded that every data file under the
`wg/t/` prefix be gone. But `execute.prepare_root` rebuilds the root under the same
prefix after a plain DROP, so the prefix also holds orphans from earlier cases that the
purged table never referenced. The fix and its regression test are in bf0a6e0. The
defective record is kept. Rerun: `run-p4a-purge-rerun` (HEAD bdad889) gave **PASS_SUPPORTED**. Every data file the table referenced was removed by the server-side purge, and it was recorded.

**DELETE.deletion_vector BLOCKED_FIXTURE at V2.** This is correct. A DV fixture cannot be
produced on V2: Spark writes a position delete there, and the strict fixture refused it.

**capability-record.**
- 18 SUPPORTED entries from `run-p4a-s1120-c1120-v2` (DELETE 13, MERGE 5) and 1 from
  `run-p4a-smoke` (NS.set).
- The other 10 smoke cases were correctly refused as "capability evidence not committed
  at HEAD" (RL-A-015). Batch A had written `spec/capability/` (the first record) while
  that run was executing. That is an operator error, and the guard worked.
- Cross-version: 6 entries recorded at client 1.10.1 × server 1.12.0 V2. One case was
  not recorded: NS.set added no line to the REST server log on that run, so the
  log-derived request boundary cannot show that the catalog saw the request, and the
  recorder correctly skipped it. Its oracle still verified the result in the catalog
  DB.
- **Total: 26 measured SUPPORTED entries.**

### Cross-version smoke (user request): client 1.10.1 × server 1.12.0, V2

This is one invocation (`run-p4a-xv-c1101-s1120`, HEAD bdad889) with one adapter per
family. Each adapter had already passed on 1.12.0 × 1.12.0.

| Family | Adapter | Verdict |
|---|---|---|
| NS | NS.set | PASS_SUPPORTED (not recorded: no server log line observed) |
| TABLE | TABLE.rename | PASS_SUPPORTED |
| WRITE | WRITE.insert_select | PASS_SUPPORTED |
| READ | READ.projection | PASS_SUPPORTED |
| DELETE | DELETE.row_mor (merge-on-read, a position delete asserted in storage) | PASS_SUPPORTED |
| UPDATE | UPDATE.cow (data file rewrite asserted) | PASS_SUPPORTED |
| MERGE | MERGE.insert | PASS_SUPPORTED |

7 of 7 pass. None of these 7 adapters touches the multi-level namespace path (`%1F`) that
F-01 attributes to this cell's Jetty, so no F-01 reproduction was expected and none was
seen. Nested-namespace and branch-identifier adapters (NS.nested, WRITE.branch_insert)
were not part of this smoke.


**Interruption, external.** The first driver process for this run was ended by SIGTERM
after 9 completed cases (exit -15 at 724 s). Another batch ran a host-wide
`pkill -f "iceberg-compat execute"` at about that time. The 9 records written before it
are complete (each one parses). The case in flight left no record and is not counted as
a verdict. The run was restarted on the same run id for the remaining operations.

## Not done, stated as such

- **WRITE.conditional_overwrite** keeps the Phase 3 class verbatim: a two-commit DELETE
  then INSERT emulation. The D13 probe tests use it as their UNKNOWN vehicle. It was not
  probed, because a probe would record SUPPORTED for the emulation and not for the
  DataFrame `overwrite(condition)` the inventory names. The DataFrame spec is kept in
  write.py, unregistered (RL-A-004, OPEN).
- **Base.** The branch is based on ai_main 77b5b84. It was not rebased onto 471e8e4
  (Batch C), per the coordinator. Batch A's `ADAPTER_HOOKS` and `--operation` coexist
  with C's `prepare_runtime`, `verify_runtime` and `--operation`, and the coordinator
  reconciles them at merge. Two things C's hooks cannot carry today:
  - replacing the default read-back, which READ, rename and drop oracles need;
  - rejection-side checks (`observe_rejection`).
- **New adapters are excluded from the bounded DFS** (RL-A-010). This is a Step 6
  decision.
- **V1/V3 executions and the corner pairs** are Phase 5 (D12).
