# Phase 4 Step 4, Batch E: VIEW, STREAM, MIG, CAT (special surfaces)

Branch `phase4/batch-e`, rebased onto `ai_main` 471e8e4. Scope: A-P4-2. The user
narrowed Step 4 with D12 and then D14: adapters, oracles, fixtures and tests, plus a
small live smoke test. Ledger: `spec/reconciliation/batches/batch-e-ledger.json`
(RL-E-001..012, plus a row for each of the 45 operations).

## Operations: 45, before → after

| | before | after |
|---|---|---|
| adapter | 0 | **41** (VIEW 13, STREAM 12, MIG 8, CAT 8) |
| NO_ADAPTER | 45 | 0 |
| NOT_APPLICABLE (no adapter) | 0 | 3: MIG.migrate, MIG.migrate_backup, CAT.multi_commit |
| BLOCKED_FIXTURE (no adapter) | 0 | 1: CAT.credential_expiry |

Two adapters are blocked by measured evidence rather than by a missing
implementation:

- **MIG.add_files_filter**: BLOCKED_ARTIFACT. A partitioned import writes staging
  manifests through the Hadoop FileSystem API, and the pinned Spark image has no s3
  Hadoop filesystem. MEASURED: `No FileSystem for scheme "s3"`.
- **CAT.credentials**: BLOCKED_FIXTURE. The fixture-validation step shows that the Apache
  fixture returns no `config` and no `storage-credentials` for a load sent with
  `X-Iceberg-Access-Delegation: vended-credentials`. It also does not advertise the
  credentials endpoint, which answers 400.

The evidence behind each disposition is in the ledger rows:

- **MIG.migrate, MIG.migrate_backup.** javap on both pinned runtimes shows that
  `MigrateTableSparkAction` uses the source catalog as its destination, and that catalog
  must be an Iceberg `SparkSessionCatalog`. The assertions would then be about the
  session catalog, which A-P4-2 forbids as a tested system.
- **CAT.multi_commit.** No Spark class in either runtime references
  `commitTransaction`.
- **CAT.credential_expiry.** Nothing is vended, so nothing can expire (see
  CAT.credentials above).

## MIG under A-P4-2

The Spark session catalog is used only as a **fixture producer**. It writes an
in-memory parquet table under `file:/tmp/p4e/mig/...` in the client container. It is
labelled as a fixture producer in the adapter, in the expected-rejection file and in
the ledger. It never appears on an axis or in a census. A guard test checks that
(`TestSessionCatalogIsAFixtureProducer`: 16/64/96/384, no axis or capability key
mentions it).

The REST server under test still registers the tables and writes their metadata to S3.
Because the imported files sit on the client container's local disk, MIG runs with
`ResolvingFileIO`, a client-only configuration change (RL-E-005).

## Oracles, fixtures, controls

- **Oracles.** Every adapter is graded from independent sources: the JDBC catalog row
  in Postgres, metadata.json parsed from object storage (gzip-aware for views), and
  object listings. STREAM is graded on committed epochs from the snapshot summaries:
  `0..n-1`, no gap, no duplicate, one query id, `added-records` per epoch. Exact rows
  are compared with the model, never with a second Spark read.
- **Fixtures.** Each fixture is produced in its own client invocation and validated
  before the operation runs. An invalid fixture makes the case BLOCKED_FIXTURE and the
  operation is not attempted.
- **Controls and mutation tests** are in `tests/unit/test_batch_e.py` (45 tests). Each
  family has positive and negative controls and a mutation test: `mutate=True` corrupts
  the family oracle's own expectation and must flip the result. Per D14 there are no
  live mutation runs.
- **Expected rejections.** All four are client-local, so they say nothing about the
  server:
  - ER-VIEW-001: VIEW.invalid_replace, registered before it was observed.
  - ER-STREAM-001 and ER-STREAM-002: the overwrite and delete stream rejections.
  - ER-MIG-001: MIG.add_files_duplicate.

  ER-STREAM-001/002 and ER-MIG-001 were registered after first being observed. Their
  basis is the source code at both pinned ends: file, line and javap.

## Framework changes (FLAGGED)

- **RL-E-001 (`execute.py`).** The surface adapters now use Batch C's hooks:
  `prepare_runtime` runs before the commit-state capture, then `run_statements` and
  `verify_runtime` (which can only make a verdict stricter). One opt-in hook is added,
  `verify_rejection`, the rejection-side twin: it can only add a mutation or make "no
  mutation" unestablished. It has regression tests.
- **RL-E-002 → RL-0025.** My request-boundary fix duplicated `ai_main`'s RL-0025, so it
  was dropped on rebase.
- **RL-E-003.** Batch E adapters stay out of the bounded DFS: their parameter domain is
  empty. The state model has no view, stream or import state, and with 41 extra
  always-applicable edges the search grows roughly 41× per level. This is a labelled,
  reversible assumption, deferred to Step 6. For the same reason
  `iceberg-compat execute --operation` creates no probes for them: it builds probes from
  `parameter_domain`. `scripts/execute_operation.py` is therefore kept. It runs the same
  `prepare_root` and `execute_plan` and writes the same artifact schema.
- **RL-E-004 (`v4_verdicts.exception_summary`).** spark-sql prints an analysis-time
  SparkThrowable as one bare `[ERROR_CLASS] message` line, and the summary used to drop
  it. Such lines are now appended after the unchanged marker lines. All 9 committed V4
  steps that recorded a rejection summary re-grade identically. Raw stderr is not
  retained, so this check runs on the recorded summaries.

## Defects found in my own code (evidence kept, not relabelled)

- **RL-E-009, stream driver nullability.** The file source reads every column as
  nullable, so `STREAM.write_append` was refused and graded FAIL_COMPATIBILITY in
  `run-p4e-dev-stream1`. Fixed with `coalesce(id, -1)`. In the same driver, the
  complete-mode aggregate columns came out in the wrong order; that is fixed too.
- **RL-E-012, MIG fixture validation.** Validation read `parquet.\`path\`` with the REST
  catalog as the default catalog, so the server received the path as a namespace. The
  validation correctly blocked the fixture: MIG.snapshot was BLOCKED_FIXTURE in
  `run-p4e-smoke-c112`. Fixed with `USE spark_catalog`.

## Live evidence (MEASURED), V2, project `icebergcompat-p4e`, server 1.12.0

Development runs (client 1.12.0, before D14; copied to `artifacts/run-p4e-dev-*`):

- PASS_SUPPORTED: VIEW.create and VIEW.replace.
- 10 STREAM operations passed: read_start, read_rate, read_skip_overwrite,
  read_skip_delete, write_partitioned, restart_checkpoint, upgrade_checkpoint (a
  checkpoint written by 1.10.1, resumed by 1.12.0), maintenance (compaction while the
  query runs), and write_append once fixed.
- The two stream rejections ran before their expectations were registered. They are
  BLOCKED_CAPABILITY_UNKNOWN / EXPLICIT_UNSUPPORTED_NOT_PREDECLARED, and they stay that
  way.

### Smoke tests under D14 (`scripts/execute_operation.py`, committed HEADs 14438c7 / e32ac83)

| run | client × server | operation | verdict | notes |
|---|---|---|---|---|
| run-p4e-smoke-c112 | 1.12.0 × 1.12.0 | CAT.purge_owner | **PASS_SUPPORTED** | target objects deleted; the neighbour table (whose name extends the target's) has its objects and catalog row untouched |
| run-p4e-smoke-c112 | 1.12.0 × 1.12.0 | MIG.snapshot | BLOCKED_FIXTURE | my defect, RL-E-012; the operation was not attempted |
| run-p4e-smoke-mig | 1.12.0 × 1.12.0 | MIG.snapshot | **PASS_SUPPORTED** | re-run after e32ac83: 2 files imported in place, nothing copied under the target's prefix, `gc.enabled=false`, producer files unchanged, exact rows |
| run-p4e-smoke-c1101 | **1.10.1 × 1.12.0** | VIEW.create | **PASS_SUPPORTED** | catalog row type VIEW, stored SQL and dialect, schema and rows all checked |
| run-p4e-smoke-c1101 | **1.10.1 × 1.12.0** | STREAM.write_append | **PASS_SUPPORTED** | epochs 0,1 exactly once, one query id, `added-records` per epoch, exact rows in the base table |
| run-p4e-smoke-c1101 | **1.10.1 × 1.12.0** | MIG.snapshot | **PASS_SUPPORTED** | same oracle as above (this invocation started after e32ac83) |
| run-p4e-smoke-c1101 | **1.10.1 × 1.12.0** | CAT.config_defaults | **FAIL_COMPATIBILITY** | `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}` on the nested namespace; no forbidden mutation |
| run-p4e-smoke-blocked | 1.12.0 × 1.12.0 | CAT.credentials | BLOCKED_FIXTURE | the fixture validation proves no credentials are vended: the load with the delegation header returns only `metadata` and `metadata-location`. `services/redact` masks the evidence keys that contain "credentials" |
| run-p4e-smoke-blocked | 1.12.0 × 1.12.0 | MIG.add_files_filter | FAIL_UNSAFE_REJECTION | defective (RL-E-013) and also a real pointer move; see the re-run below |
| run-p4e-smoke-blocked2 | 1.12.0 × 1.12.0 | MIG.add_files_filter | **FAIL_UNSAFE_REJECTION** | RL-E-014: the import failed (no s3 Hadoop FS) after `AddFilesProcedure` had already committed `schema.name-mapping.default` (pointer 00000 → 00001, no snapshot) |

**CAT.config_defaults on 1.10.1 × 1.12.0: verdict and attribution, recorded separately (adr/0006).**

- **Verdict.** FAIL_COMPATIBILITY. The cell genuinely fails.
- **Mechanism.** The same as F-01. Client 1.10.1 has no `namespace-separator` property
  (javap: the string is absent from its `RESTSessionCatalog`), so it sends the spec
  default `%1F`. The 1.12.0 fixture overrides the separator to `%2E`, and its Jetty
  rejects `%1F` in a path.
- **Attribution: the Apache fixture's HTTP layer, not the REST protocol.** Lakekeeper
  advertises no separator override. It was given the identical statements and client
  property, from the same client 1.10.1, on the same Postgres server and object store.
  It created the nested namespace and the table, and returned the exact rows. Evidence:
  `artifacts/run-p4e-smoke-control/cat_config_defaults_lakekeeper_control.json`.
- **Not explained, and no claim made.** In the same control run, client 1.12.0 against
  Lakekeeper exited 1 with `UncheckedIOException ... No content to map due to
  end-of-input`. The control is used here only for the 1.10.1 request shape.

**MIG.add_files_filter (RL-E-014, FLAGGED, proposed observation).** A refused
`add_files` is not atomic with respect to table metadata. `AddFilesProcedure` (1.10.1
and 1.12.0, line 159 → lines 176-181) commits `schema.name-mapping.default` *before*
it imports. When the import then fails, the catalog pointer has moved and no snapshot
was added.

- **Verdict.** FAIL_UNSAFE_REJECTION, by the adopted rule that the pointer must be
  unchanged on a rejection. Measured twice on 1.12.0 × 1.12.0.
- **Attribution.** Client-side Iceberg ordering, present at both pinned ends. It is not
  version skew and not the server.
- **What triggered it here.** An environment gap: no s3 Hadoop filesystem in the pinned
  Spark image, recorded BLOCKED_ARTIFACT.
- **Open for review.** Whether an additive property commit before a failed import is a
  *forbidden* mutation.

**Proposed finding text (attributed; for `findings/README.md` at merge).** F-01's
mechanism is not limited to `META.*`. On client 1.10.1 × server 1.12.0, any Spark
operation in a **nested namespace** is rejected with `Suspicious Path Character`. That
was MEASURED here for CREATE NAMESPACE / CREATE TABLE / INSERT under
`p4e_cfg.n1` (CAT.config_defaults). Attribution is the same as F-01: the Apache
fixture's Jetty, established by the Lakekeeper control. Verdict FAIL_COMPATIBILITY,
scoped to this cell and to nested namespaces. The other three corner cells were not run
(D14), so the scope claimed is exactly this one measurement.

Hand-reviewed entries, with the run file and its sha256 as evidence:

- `CAT.credentials` and `CAT.credential_expiry`: BLOCKED_FIXTURE (server 1.12.0).
- `MIG.add_files_filter`: BLOCKED_ARTIFACT (1.12.0 × 1.12.0, V2).

Capability evidence recorded with `capability-record` (SUPPORTED, `basis: measured`,
key: client × server × V2):

- CAT.purge_owner (1.12.0 × 1.12.0)
- MIG.snapshot (1.12.0 × 1.12.0 and 1.10.1 × 1.12.0)
- VIEW.create (1.10.1 × 1.12.0)
- STREAM.write_append (1.10.1 × 1.12.0)

The development runs are not recorded: they predate the committed expectation registry
or the fixes.

## Open for the merge step

- `scripts/curated_audit.py` must be regenerated (RL-E-010). Six interactions lose
  their NO_ADAPTER blocker; the totals stay at 2 compiled and 42 retained.
  `test_curated_audit_is_current_and_drops_nothing` fails on this branch by
  construction until then.
- The spec must be re-frozen to take in `spec/expected_rejections/{view,stream,mig}.json`,
  `spec/capability/{view,stream,mig,cat}.json` and the batch ledger.
- The Step 3 count-test edit (RL-E-011) needs reconciling with the other batches'.
- RL-0019 stays FLAGGED for the user. RL-E-006 narrows it.
