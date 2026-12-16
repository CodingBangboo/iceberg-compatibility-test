# Phase 4 Step 4, Batch D: maintenance & changelog (MAINT 25, CDC 5)

Branch `phase4/batch-d`, rebased onto `ai_main` @ 471e8e4 (Batch C merged). Ledger:
`spec/reconciliation/batches/batch-d-ledger.json` (RL-D-001..013). Not merged, spec
not re-frozen. Scope per D14: adapters, oracles, fixtures and tests, plus a small live
smoke test. Style: MEASURED where a run is cited, otherwise stated as design.

## Counts, 30 operations

| | before (cb2bcab) | after |
|---|---|---|
| adapter (READY) | 1 (`MAINT.rewrite_binpack`) | **30** |
| NO_ADAPTER | 29 | 0 |
| other disposition | 0 | 0 |

Two of the 30 are safe negatives with a registered expected rejection, not
dispositions: `MAINT.expire_current` (EXPECTED_NEGATIVE, ER-MAINT-001) and
`MAINT.rewrite_hilbert` (adapter claims KNOWN_UNSUPPORTED from the source guard,
ER-MAINT-002). Both entries were committed (541ef52) before any execution.

## Design

* `adapters/families/maint.py` (25) and `cdc.py` (5, one parameterised `Changelog`
  adapter over a `VARIANTS` table). Every procedure runs through Spark `CALL system.*`;
  `MAINT.metadata_cleanup` is the table-property route (no procedure exists).
* **Two oracles, both required.** Rows (executor, against the state model, which also
  models each fixture's own rows) and a **physical** oracle from sources the client
  cannot misreport: the JDBC catalog row (pointer), `metadata.json`, the manifest
  lists and manifests (Avro, decoded by a standard-library reader in
  `_maint_physical.py`), the object listing with LastModified, and Puffin footers.
  Expected sets are computed from the pre-operation observation, e.g. expiry must
  remove exactly the objects reachable from expired snapshots and from no retained
  one; orphan cleanup exactly the unreferenced objects older than the cutoff;
  statistics NDV must equal the exact distinct count of the modelled rows.
* **Fixtures** (`_maint_fixtures.py`): recipes for the inventory's declared fixtures
  (retain3, tagged, branched, position_deleted[_twice], mixed_deleted via the pinned
  Java fixture helper's equality delete, dangling_deleted, partitioned[_position_deleted],
  overwrite_history, orphan[_old_and_recent]), each modelled in the state and
  **validated from object storage before use** (BLOCKED_FIXTURE otherwise).
* **Executor integration**: Batch C's standard hooks (`prepare_runtime`,
  `args["_runtime"]` for runtime snapshot ids and commit timestamps, `verify_runtime`).
  Batch D's own executor hook and `execute --operation` were dropped on rebase; no
  shared file is modified by this branch.
* **Search bound** (RL-D-002): at most one maintenance step per generated history.
  MEASURED at 77b5b84: without it the depth-4 seeded search grew 7,017 -> 534,187
  histories; with it, 86,218.
* `MAINT.rewrite_binpack` keeps its evidence-only capability (WG-10); it runs as a D13
  atomic probe.

## Measured while building (1.12.0 x 1.12.0, V2)

* `remove_orphan_files` refuses `older_than` within 24 h; its Hadoop listing fails
  ("No FileSystem for scheme s3"); `prefix_listing => true` works; an `s3a://`
  location is matched to `s3://` metadata by the default `equal_schemes` (RL-D-003).
* `compute_partition_stats` refuses an unpartitioned table (RL-D-005).
* A changelog scan over a table with delete files is refused (RL-D-006).
* Defect found by the smoke run and fixed with a regression test: orphan planting used
  chunked `curl -T -`, which MinIO answers 411; the step was correctly
  BLOCKED_FIXTURE, not run (RL-D-004; evidence `artifacts/run-p4d-smoke-1120`, an
  earlier HEAD, kept).

## Tests

`tests/unit/test_batch_d_maint_cdc.py`: table-driven positive and negative controls
over all 28 positive adapters (the negative control is a no-op, which keeps rows equal
and must fail the physical oracle), structural checks of the 2 safe negatives against
the committed registry, one mutation test per family (MAINT: orphan cleanup that also
deletes a referenced manifest; CDC: one wrong change type), the Avro and Puffin
decoders, runtime binding, V1 format floors, the search bound, and the executor hooks
(BLOCKED_FIXTURE / FAIL_CORRECTNESS / PASS_SUPPORTED) through the real `execute_plan`.

## Live smoke (D14)

MEASURED on HEAD a2a629d, stack `icebergcompat-p4d` (server 1.12.0), V2, one
`execute --operation ...` invocation per client. Registries committed at HEAD.

| run | client x server | operation | verdict | physical oracle |
|---|---|---|---|---|
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | MAINT.orphan_delete | PASS_SUPPORTED | 5/5 (old orphan removed, exactly the eligible set) |
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | MAINT.expire_time | PASS_SUPPORTED | 6/6 (removed exactly s1's exclusive files) |
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | MAINT.expire_current | PASS_EXPECTED_REJECTION (ER-MAINT-001) | - |
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | MAINT.rewrite_binpack (D13 probe) | PASS_SUPPORTED | 7/7 |
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | MAINT.rewrite_filter | PASS_SUPPORTED | 7/7 (only p='a' files rewritten) |
| run-p4d-smoke2-1120 | 1.12.0 x 1.12.0 | CDC.changelog | PASS_SUPPORTED | 2/2 (exact change multiset) |
| run-p4d-smoke2-1101 | 1.10.1 x 1.12.0 | MAINT.expire_time | PASS_SUPPORTED | 6/6 |
| run-p4d-smoke2-1101 | 1.10.1 x 1.12.0 | CDC.changelog | **FAIL_COMPATIBILITY** | - (rejected) |

The cross-version CDC failure: `BadRequestException: Malformed request:
{"message":"Suspicious Path Character"}`, no forbidden mutation; the same adapter
passes on 1.12.0 x 1.12.0 and MAINT passes on the failing cell. Same signature as F-01
(old client, new server); attributed by signature only (RL-D-012). The executor's
"client-local" note on that step is wrong (the 400 came from the server's Jetty layer,
which the log heuristic cannot see; RL-D-013). `iceberg-compat execute --operation`
(Batch C's) also ran the standard representative stateful plans (WRITE/READ), which
passed and are not Batch D evidence.

`capability-record`: 6 SUPPORTED entries (5 on 1.12.0 x 1.12.0: expire_time,
orphan_delete, rewrite_binpack, rewrite_filter, CDC.changelog; 1 on 1.10.1 x 1.12.0:
expire_time). Run copies are under the shared `artifacts/`. The earlier run
`run-p4d-smoke-1120` (pre-port HEAD, evidence of RL-D-004) is kept and not recorded.

## Open

* RL-D-012: the cross-version CDC failure (F-01 signature).
* RL-D-010: 24 of 30 adapters were not executed live; several recipes (helper equality
  delete, dangling, partitioned position deletes, branch retention) are unit-tested
  only. A recipe that fails live shows as BLOCKED_FIXTURE, never as a pass.
* RL-D-011: `test_curated_audit_is_current_and_drops_nothing` fails until the
  coordinator regenerates the curated audit; `spec/capability/maint.json` and
  `cdc.json` changed, so the spec freeze reports them until the next re-freeze.
