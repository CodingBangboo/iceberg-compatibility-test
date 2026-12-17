# Phase 4 Step 4, Batch B: evolution (SCHEMA, TYPE, PART, SORT, FORMAT)

Branch `phase4/batch-b`. Scope: 81 inventory operations. Scope decisions applied in order:
the brief (A-P4-3 corner pairs), then **D12**, then **D14** (Step 4 = adapters, oracles,
fixtures, tests and a small live smoke test; the user's extension adds one cross-version
case per family). Machine-readable records: `spec/reconciliation/batches/batch-b-ledger.json`
(RL-B-001..010) and `spec/reconciliation/batches/batch-b-dispositions.json`.

## Accounting (81 operations)

| | before (cb2bcab) | after |
|---|---|---|
| ADAPTER | 3 | **60** (SCHEMA 22, TYPE 6, PART 16, SORT 7, FORMAT 9) |
| NO_ADAPTER | 78 | 3 (SCHEMA.schema_merge_*: need a DataFrame route in the executor) |
| BLOCKED_FIXTURE | 0 | 11 (nested x6, identifier_composite/float, TYPE.uuid, FORMAT.v3_unknown, FORMAT.v3_encryption) |
| KNOWN_UNSUPPORTED | 0 | 3 (FORMAT.v3_timestamp_ns, v3_geo, v3_variant: not expressible by the pinned Spark 3.5.10 client, source-cited) |
| UNKNOWN | 0 | 4 (FORMAT.v3_default_read/write, v3_row_lineage, v3_multi_transform) |

Pinned by `tests/unit/test_batch_b_families.py::test_every_batch_b_operation_is_an_adapter_or_has_one_disposition`.

## What was built

* Adapters with typed parameters, preconditions (fixtures `typed`, `identifier`, `partitioned`,
  `evolved_partition`, `sorted`, `format_upgraded`, `v3` are reached from the base fixture through
  these adapters, as modelled states) and effect models over `EvoTableState` (a frozen subclass of
  `TableState` in `adapters/families/_evolution.py`; `planner/state.py` is not edited). Iceberg rules are
  source-cited: spec-id reuse, partition field-id recycling (V2+), V1 `void` on drop, sort-order reuse,
  `WRITE ... ORDERED/LOCALLY/DISTRIBUTED/UNORDERED` property effects, create vs add partition names.
* Independent oracle `oracles/metadata_facts.py`: metadata.json located by the JDBC catalog row,
  read from object storage, parsed without Iceberg. It checks fields (id, name, type, required, doc), last-column-id,
  identifier ids, spec ids and fields, sort orders, properties, format, table uuid, snapshot and
  schema deltas, and partition directories of new data files (Murmur3/truncate/time transforms computed
  here, checked against Iceberg spec Appendix B vectors). The **before** facts validate the fixture before use.
* **Framework change (shared, flagged):** opt-in `metadata_expectation` hook in `runner/execute.py`;
  a mismatch makes the data oracle false. Kept as is (coordinator instruction); it overlaps Batch C's
  `prepare_runtime`/`verify_runtime` (it would fit them: the before check as `prepare_runtime` ->
  BLOCKED_FIXTURE, the after check as `verify_runtime`; only loss: `verify_runtime` does not see
  `--mutate`).
* Expected rejections (registered pre-observation from source): ER-SCHEMA-001..005,
  ER-PART-001, ER-FORMAT-001/002, ER-TYPE-001. Spark analyzer guards print `[ERROR_CLASS] message`, never
  the AnalysisException class name, so `exception` holds the error class (RL-B-005).
  `SCHEMA.tighten_required` is deliberately not registered (legacy error class, no observable type).
* Driver `scripts/batch_b_execute.py`: wraps `cli.cmd_execute` unchanged, swapping only plan selection
  and fixture preparation. Own runner. On merge the coordinator standardises on
  `iceberg-compat execute --operation`; what this driver adds beyond it is fixture roots built by setup
  adapters (base + setup ops, validated by the metadata oracle before use).

## Live evidence, MEASURED (stack `icebergcompat-p4b`, REST 8511, `down -v` at the end)

| run | cell | cases | verdicts |
|---|---|---|---|
| run-p4b-dev1 | 1.12.0 x 1.12.0 V2 | 3 | 2 PASS_SUPPORTED, 1 PASS_EXPECTED_REJECTION (ER-SCHEMA-001); exposed RL-B-002 (request boundary saturated), kept as defect evidence |
| run-p4b-c1120-s1120-v2 | 1.12.0 x 1.12.0 V2 | 30 (stopped under D12/D14, own PID) | 25 PASS_SUPPORTED, 5 PASS_EXPECTED_REJECTION (ER-FORMAT-001, ER-PART-001, ER-SCHEMA-001, -004, -005) |
| run-p4b-smoke-c1120-s1120-v2 | 1.12.0 x 1.12.0 V2 | 5 | TYPE.utc_timestamp, SORT.global, SORT.replace PASS_SUPPORTED; TYPE.case_collision PASS_EXPECTED_REJECTION (ER-TYPE-001); **TYPE.decimal FAIL_CORRECTNESS = oracle defect RL-B-010** (Iceberg writes `decimal(9, 2)`), rows matched; record kept |
| run-p4b-smoke2-c1120-s1120-v2 | 1.12.0 x 1.12.0 V2 | 1 | TYPE.decimal PASS_SUPPORTED after the fix |
| run-p4b-xver-c1101-s1120-v2 | **1.10.1 x 1.12.0 V2** (cross-version smoke) | 5 | SCHEMA.drop_readd, TYPE.utc_timestamp, PART.add_identity, SORT.global, FORMAT.upgrade_2_3: all PASS_SUPPORTED |

Cross-version smoke verdict per family (client 1.10.1 x server 1.12.0, V2): SCHEMA PASS, TYPE PASS,
PART PASS, SORT PASS, FORMAT PASS (each with exact rows plus metadata.json facts).

Not run (D12/D14): other corner pairs, V1/V3 cells (FORMAT.create_v1/v3, upgrade_1_2,
v2_delete_after_upgrade, v3_dv, older_reader and the dynamic older-reader case), live `--mutate` runs.
No external interruption hit Batch B (C's `pkill -f "iceberg-compat execute"` cannot match this driver).

**Adapters with a live run (35):** FORMAT create_v2, format_downgrade, upgrade_2_3; all 16 PART;
SCHEMA add_after, add_duplicate, add_first, add_multiple, add_optional, change_decimal_scale, comment,
drop_readd, drop_top, identifier_drop, identifier_optional; SORT global, replace; TYPE decimal,
utc_timestamp, case_collision.
**Unit-tested only (25):** FORMAT create_v1, create_v3, upgrade_1_2, v2_delete_after_upgrade, v3_dv,
older_reader; SCHEMA identifier_single, narrow_int, promote_decimal, promote_float, promote_int,
relax_required, rename_conflict, rename_top (live in Phase 3), reorder_after, reorder_first,
tighten_required; SORT clear, combined, local, null_order, partition_distribution; TYPE binary,
float_special, local_timestamp.

## Capability evidence

`capability-record` wrote 34 measured SUPPORTED entries: format 3, part 16, schema 9, sort 3,
type 3. That is 29 at 1.12.0 x 1.12.0 V2 and 5 at 1.10.1 x 1.12.0 V2. Expected rejections and the
FAIL record are skipped by design; run-p4b-dev1 is skipped (requests not observed, RL-B-002).

## Mutation tests

One per family, at unit level against the metadata oracle
(`test_metadata_oracle_passes_truth_and_catches_a_mutation[SCHEMA|TYPE|PART|SORT|FORMAT]`), plus
a test that executor `--mutate` perturbs the metadata expectation. The live `--mutate` run was dropped under D12/D14.

## Findings and open items (ledger)

RL-B-001 Phase 3 `FORMAT.upgrade_2_3` bound 1->2 on V1 tables (fixed). RL-B-002 request boundary
saturation, superseded by RL-0025. RL-B-003 metadata hook. RL-B-004 curated audit is stale:
INT.int_promotion and INT.schema_drop_readd now compile, and the rename parameters are bound.
`spec/reconciliation/*` is not edited, so a regeneration is proposed in
`batches/batch-b-curated-audit.proposed.json`; `test_curated_audit_is_current_and_drops_nothing` fails
until the coordinator regenerates. RL-B-005 error-class convention. RL-B-006 planner growth (depth 4:
10,766 -> 708,258 workloads). RL-B-007 the row oracle cannot compare nested values. RL-B-008 `execute`
could not target an operation. RL-B-009 source-only: `TypeToSparkType` handles UNKNOWN differently at
1.10.1 (throws) and 1.11+ (NullType). RL-B-010 decimal spelling.

## Rebase and checks

Rebased onto ai_main 471e8e4 (RL-0025 and Batch C merged). Conflicts resolved:
* `runner/execute.py`: ai_main's code kept (REQUEST_LOG_TAIL, `prepare_runtime` / `run_statements` /
  `verify_runtime`, probe tier). Batch B's `metadata_expectation` capture and check were re-inserted next to
  C's hooks, unchanged. Batch B's own log fix and its regression test were dropped in favour of RL-0025;
  the run-p4b-dev1 evidence is kept.
* `tests/unit/test_adapter_families.py`: ai_main's batch-agnostic version taken.

Expected check.sh failures on this branch (both need coordinator action at merge, not batch edits):
1. `test_spec_matches_the_frozen_revision`: spec/capability/{format,part,schema,sort,type}.json gained
   measured entries. Files new since the freeze: spec/expected_rejections/{schema,part,format,type}.json
   and spec/reconciliation/batches/batch-b-*.json.
2. `test_curated_audit_is_current_and_drops_nothing`: the curated audit is stale (RL-B-004); the
   regenerated proposal at 471e8e4 is in `spec/reconciliation/batches/batch-b-curated-audit.proposed.json`
   (4 compiled / 40 retained).
