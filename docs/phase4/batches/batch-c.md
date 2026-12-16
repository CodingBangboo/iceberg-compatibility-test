# Phase 4 Step 4, Batch C: history & metadata (SNAP 12, REF 18, META 16)

Branch `phase4/batch-c`, from `ai_main` @ cb2bcab. Ledger:
`spec/reconciliation/batches/batch-c-ledger.json` (RL-C-001..011). Not merged, spec not
re-frozen. Style: MEASURED where a run is cited, otherwise stated as design.

## Counts, 46 operations

| | before (cb2bcab) | after |
|---|---|---|
| adapter (READY) | 1 (`REF.tag_create`) | **46** |
| NO_ADAPTER | 45 | 0 |
| KNOWN_UNSUPPORTED / BLOCKED_FIXTURE / BLOCKED_ARTIFACT / NOT_APPLICABLE / UNKNOWN as an operation disposition | 0 | 0 |

No operation needed a disposition instead of an adapter. Partial obligations that stay
open are listed per variant, not hidden in the count:

- `META.files`, `META.all_delete_files`: inventory fixture `mixed_deleted` needs an
  equality delete as well; only the position-delete half is produced (RL-C-005).
- `REF.tag_write`: the `<table>.tag_<name>` write surface is not exercised;
  `spark.wap.branch=<tag>` is (RL-C-006).
- `SNAP.cherry_overwrite`: the fast-forward variant only; the non-fast-forward dynamic
  overwrite pick needs a partitioned fixture (RL-C-007).
- `META.files_v1` is format 1 only; `META.files`, `META.position_deletes`,
  `META.all_delete_files` are format 2+ (inventory floor). No binding is offered
  outside those formats.

## Design (verified against the code and the Iceberg source)

**One base class, three families.** `adapters/families/_history.py` (not discovered:
leading underscore) holds `HistoryAdapter`; `ref.py`, `snap.py`, `meta.py` are the
family modules. Each operation has one typed binding (scalar parameters plus
`fixture`), a structural precondition, an effect model, SQL, and operation-specific
checks.

**Fixtures, produced and validated before use.** Each binding names its
`spec/phase1/fixtures.json` fixture. `prepare_runtime` reads metadata.json through the
catalog database's pointer (never through the client under test, never from a
metadata table), checks the root against the model, runs each fixture step, and
validates what it produced (new snapshots, parents, operations, summary fields, refs).
A fixture that does not validate is never used: the step is `BLOCKED_FIXTURE` and the
suffix `NOT_RUN`. Fixture-bound bindings apply only at the seeded base root, the only
state where rows per snapshot are known (`TableState` keeps current rows only).
Deviations from the recipes are labelled (RL-C-004/005).

**Runtime identities.** Snapshot ids are bound at run time from metadata.json. Model
tokens map to ids through `snapshot-log` (main's pointer log: an append adds a token;
a rollback, set-current or fast-forward re-uses one, as `TableMetadata.Builder.setRef`
appends a log entry when main moves), branch-only snapshots through refs, staged WAP
snapshots through `wap.id`. The mapping must be consistent both ways.

**Oracle (`verify_runtime`), from metadata.json in object storage:** tokens align with
the snapshot log; pre-existing tokens keep their ids; the current snapshot is the
predicted one; refs (names and ids) equal the prediction; no snapshot lost; the number
of new snapshots and their parents; table UUID unchanged; then per-operation checks
(ref type and retention values, `source-snapshot-id` of a cherry-pick, `wap.id` of a
published snapshot, procedure output vs metadata.json, ancestry vs parent links; for
META, each metadata table's rows against metadata.json, snapshot summaries and the
object listing). The executor still reads the table back and compares exact rows.
Exit code 0 is never the evidence.

**META reuses `runner/metadata_tables.OPERATIONS`** (the F-01 table): same Iceberg
table per inventory operation, same access forms (`suffix`, `suffix_v1`,
`time_travel` with an id read from object storage, `dataframe` in both forms through
spark-submit). Rows are printed with a marker so the executor's own row oracle is not
fed metadata rows.

**Semantics encoded, from source at apache-iceberg-1.10.1 and 1.12.0:** a cherry-pick of
an append whose parent is not current is a new snapshot with `source-snapshot-id`; a
pick (or `publish_changes`) whose parent is current is a fast-forward with no new
snapshot (`CherryPickOperation.apply`); `rollbackToTime` picks the latest ancestor
strictly older (`<`); `spark.wap.branch` applies only with `write.wap.enabled`.

## Expected rejections (committed before any Batch C run, origin `pre_observation`)

`spec/expected_rejections/ref.json`, `snap.json`: 7 entries, basis
`explicit_guard_in_source` at both corner tags; each format string was found in all
four stable client jars. All guards are client-local (Iceberg core in the Spark
client); none is evidence about the server.

| id | operation | exception: message |
|---|---|---|
| ER-REF-001 | REF.branch_missing | IllegalArgumentException: `Branch does not exist: fx_missing` |
| ER-REF-002 | REF.branch_duplicate | IllegalArgumentException: `Ref fx_branch already exists` |
| ER-REF-003 | REF.main_drop | IllegalArgumentException: `Cannot remove main branch` |
| ER-REF-004 | REF.tag_write | IllegalArgumentException: `fx_tag is a tag, not a branch. Tags cannot be targets for producing snapshots` |
| ER-SNAP-001 | SNAP.rollback_nonancestor | ValidationException: `Cannot roll back to snapshot, not an ancestor of the current state:` |
| ER-SNAP-002 | SNAP.cherry_duplicate | CherrypickAncestorCommitException: `already picked to create ancestor` |
| ER-SNAP-003 | SNAP.fast_forward_diverged | IllegalArgumentException: `Cannot fast-forward: main is not an ancestor of fx_audit` |

**No META entry.** F-01 is `FAIL_COMPATIBILITY`, never an expected rejection; a unit
test asserts no `META.*` expectation exists and that the classifier grades the
`Suspicious Path Character` rejection `FAIL_COMPATIBILITY` for all 16.

## Framework changes (flagged; all opt-in or a defect fix, each with a regression test)

| id | file | change |
|---|---|---|
| RL-C-001 | `runner/execute.py` | optional adapter hooks `prepare_runtime`, `verify_runtime`, `run_statements`; `BLOCKED_FIXTURE` |
| RL-C-002 | `planner/plan.py`, `cli.py` | `representative_plans(operations=)`, `execute --operation` |
| RL-C-003 | `planner/workloads.py` | `read_only` adapters count as reads for `max_consecutive_reads` |
| RL-C-011 | (none on this branch) | request-boundary saturation; fixed in ai_main as RL-0025, our copy dropped at rebase |

Tests updated (RL-C-009): the Step 3 pure-move readiness test now pins the 14 Phase 3
operations as READY and READY = discovered adapters; the no-adapter executor test
builds its registry without `SNAP.rollback_id`.

## Defects in our own code, found by the oracle (evidence kept)

- **RL-C-010, `position_deleted` fixture.** MEASURED in `run-p4c-v2-c1101-s1120` and
  `run-p4c-v2-c1120-s1120`: the merge-on-read DELETE of base row 1 was committed as a
  metadata delete (`deleted-data-files=1`, `total-position-deletes=0`; finding F-03's
  layout effect). The fixture validation refused it, so `META.files`,
  `META.position_deletes`, `META.all_delete_files` were `BLOCKED_FIXTURE` on both
  cells. Fixed: a two-row pair is appended as one file, then one row is deleted.
- **RL-C-011, request boundary (shared executor, pre-existing).** Every step of those two
  runs recorded `request_observed_at_server: false` (REST log 12239 lines, a 400-line
  tail on both sides), so `capability-record` refused all 90 probes. A, B and C found
  this independently; the coordinator merged one fix into ai_main as **RL-0025**
  (`REQUEST_LOG_TAIL = "all"`). This branch was rebased onto 77b5b84 and dropped its own
  copy. The two runs are kept and not relabelled: their probes **predate RL-0025**.

## Incident: a pattern kill on the shared host (2026-12-16)

When the coordinator narrowed the scope (D12) I stopped my background reruns with
`pkill -f "scratchpad/cells.sh"`, then `pkill -f "iceberg-compat execute"` on the
**host**, then `pkill -f spark-sql` / `pkill -f SparkSubmit` inside my own container
(`icebergcompat-p4c-spark` only). The second command matches every process on the
machine whose command line contains `iceberg-compat execute`, including other batches'
runs in their own worktrees. It could have killed an in-flight Batch A or B execute
case. That case would leave a partial `artifacts/<run>/execution/` directory and must
be rerun. Batch C's own interrupted run, `run-p4c-v2-c1101-s1120-r2` (5 probes written),
is kept as is. I reported it to the coordinator at once, and the coordinator asked A
and B to check. Rule since: stop only my own processes, by PID or task id, never by
pattern.


## Live smoke test (D12 then D14: one execution per adapter on 1.12.0 x 1.12.0, plus controls)

All runs: Compose project `icebergcompat-p4c` (REST 8521), `iceberg-compat execute
--kind atomic --operation ...`, HEAD committed at run start. Evidence lives in
`artifacts/<run>/execution/`, copied into the primary checkout's `artifacts/`.

**MEASURED, client 1.12.0 x server 1.12.0, V2** (`run-p4c-v2-c1120-s1120`, HEAD 7f75ede,
before RL-0025 and RL-C-010):

| | count | operations |
|---|---|---|
| PASS_SUPPORTED, history oracle + rows agree | 35 | all positive REF (14) and SNAP (9), and 12 META |
| PASS_EXPECTED_REJECTION (exact type + message, no mutation) | 7 | ER-REF-001..004, ER-SNAP-001..003 |
| BLOCKED_FIXTURE (our fixture defect, RL-C-010) | 3 | META.files, META.position_deletes, META.all_delete_files |

After the fixture fix (HEAD dc1e81d / 05fe6bd, request boundary observed):

- `run-p4c-v2-c1120-s1120-missing`: **META.files PASS_SUPPORTED** (position-delete
  fixture validated: two-row file, one row-level delete). **META.position_deletes:
  no result.** Its metadata read hit spark-sql's 420 s timeout under three-batch VM
  load. The uncaught `subprocess.TimeoutExpired` aborted the execute command, so
  **META.all_delete_files did not run**. Both are reported as not live-smoked after the
  fix; their oracles are covered only by unit tests. An infra event, not an Iceberg
  result. Not re-run, under D14.
- `run-p4c-v1-c1120-s1120-files_v1` (V1, the only format it applies to): **META.files_v1
  PASS_SUPPORTED**.

So **44 of 46** adapters have a passing live execution on 1.12.0 x 1.12.0 (37 positive,
7 expected rejections). The 2 without one are META.position_deletes and
META.all_delete_files.

**Positive and negative controls per adapter.** Live: every positive adapter's
execution is its positive control. Each of the 7 negatives is a live negative control
(PASS_EXPECTED_REJECTION, no forbidden mutation). For every family the unit tests
(`tests/unit/test_batch_c_history.py`, 37 tests) feed the same oracle a correct
metadata.json (positive) and a wrong one (negative or mutation: wrong ref type or id,
main not moved, extra snapshot, missing `source-snapshot-id`, a non-fast-forward
publish, wrong procedure output, wrong metadata-table rows, a missing object, a
metadata delete passed off as a position delete).

**Mutation, MEASURED** (`run-p4c-v2-c1120-s1120-mutate`, `--mutate`): REF.branch_create,
SNAP.rollback_id, META.snapshots: **3/3 FAIL_CORRECTNESS**, so the wrong expected row was
detected in each family. These runs are never recorded as capability.

**F-01 reproduced as a control, MEASURED, client 1.10.1 x server 1.12.0, V2**
(`run-p4c-v2-c1101-s1120`, HEAD 7f75ede, before RL-0025):

- every REF and SNAP probe passed: 23 PASS_SUPPORTED, 7 PASS_EXPECTED_REJECTION. Plain
  identifiers and procedures are unaffected on the failing cell;
- **12 META reads FAIL_COMPATIBILITY**, each rejected with
  `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}`
  (history, metadata_log, snapshots, entries, manifests, partitions, all_data_files,
  all_entries, all_manifests, refs, metadata_df, metadata_time_travel);
- 3 META BLOCKED_FIXTURE (RL-C-010, before the fix); META.files_v1 has no V2 binding.

The same reads all pass on 1.12.0 x 1.12.0 (control above). None is an expected
rejection. Attribution is a separate axis and is not re-measured here: the existing
controls attribute F-01 to the Apache fixture's Jetty (`findings/Q2-metadata-table-rejection.json`:
Lakekeeper serves the identical `%1F` request; ADR-0006). This run re-establishes the
cell's verdict with the new adapters, not the attribution. Caveat: these steps carry
the pre-RL-0025 note "client-local rejection: no catalog request observed". That
note came from the saturated log count, not from the rejection. The Jetty 400 is
server-side, as F-01's client-free curl probe showed.

Partial run `run-p4c-v2-c1101-s1120-r2` (after the fix, stopped when D12 narrowed the
scope): 5 REF probes, all PASS_SUPPORTED with the request observed.

**Capability entries recorded** (`capability-record`, basis `measured`):
`spec/capability/ref.json` 5 (REF.branch_create, branch_at, branch_if,
branch_replace_create, branch_retention @ 1.10.1 x 1.12.0 V2, from the `-r2` run);
`spec/capability/meta.json` 2 (META.files @ 1.12.0 x 1.12.0 V2, META.files_v1 @
1.12.0 x 1.12.0 V1). Every earlier probe is unrecordable (it predates RL-0025), and
stays so. Under D14, measured evidence for the rest comes from Step 5.

## check.sh

On the rebased branch (ai_main 77b5b84): 466 passed, 9 skipped, 1 failed:
`test_curated_audit_is_current_and_drops_nothing` (RL-C-008: the shared audit is stale
because two NO_ADAPTER blockers are gone). The coordinator regenerates the audit and
re-freezes at merge. Spec files this branch changes, for the freeze:
`spec/expected_rejections/ref.json`, `spec/expected_rejections/snap.json` (new),
`spec/capability/ref.json`, `spec/capability/meta.json`, and
`spec/reconciliation/batches/batch-c-ledger.json` (new).

## Not done

- Corner-pair and V1/V3 sweeps: cancelled by D12/D14 (Phase 5).
- Live smoke for META.position_deletes and META.all_delete_files after the fixture fix
  (timeout above).
- The non-fast-forward cherry-pick of an overwrite, the `.tag_<name>` write surface, and
  the equality-delete half of `mixed_deleted` (RL-C-005..007).
- Curated INT.branch_fast_forward / INT.rollback_snapshot: their NO_ADAPTER blocker is
  gone, FIXTURE_NOT_MODELLED remains (Step 6, RL-C-008).
- Finding proposals: none new. F-01's verdict is reproduced on the new adapters; F-03's
  layout effect reappeared as our fixture defect (RL-C-010), not as a new finding.

## Cross-version smoke, client 1.10.1 x server 1.12.0, V2 (user request extending D14)

One adapter per family, request boundary observed (after RL-0025):

| family | run | verdict |
|---|---|---|
| SNAP | `run-p4c-v2-c1101-s1120-xsmoke` (HEAD 3c73557): SNAP.rollback_id | **PASS_SUPPORTED**: 8/8 history checks, rows match, request observed; recorded as measured |
| REF | `run-p4c-v2-c1101-s1120-r2`: REF.branch_create (+4 more REF) | **PASS_SUPPORTED**, request observed; recorded as measured |
| META | `run-p4c-v2-c1101-s1120` (before RL-0025): 12 META reads | **FAIL_COMPATIBILITY**: F-01 reproduced (`Suspicious Path Character`), attributed to the fixture by the existing controls |

Capability entries after this run: REF 5, SNAP 1, META 2 (8 in total, all `basis: measured`).
