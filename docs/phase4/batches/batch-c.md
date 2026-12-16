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
| RL-C-011 | `runner/execute.py` | request-boundary log count used a 400-line tail that saturates; now the whole log |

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
  tail on both sides). `capability-record` therefore refused all 90 probes. Fixed; the
  two runs are kept and not relabelled, and were re-executed as `-r2`.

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
