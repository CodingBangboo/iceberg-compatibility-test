# Phase 4.5 overnight report (2026-12-17 22:20 to 2026-12-22 11:00, 7,500 tier closed)

Branch `phase45/p01-baseline` (development worktree `scratchpad/p45`; runs from the
detached run worktree `scratchpad/p45run`); merged into ai_main and main at your request.
Every decision taken without you is in
`PHASE45_AUTONOMOUS_DECISIONS.md` (A-45-1 to A-45-40); the ones that need your review
are listed in section 5.

## 1. Where things stand

| Item | State |
|---|---|
| 1,000 tier | **Done.** 925 of 1,000 attempts spent; 887 cases with a valid verdict (section 2) |
| 3,000 tier, stage 1 | **Done 10:57.** 1,061 new atomic probes: 895 PASS_SUPPORTED, 57 PASS_EXPECTED_REJECTION, 51 BLOCKED_CAPABILITY_UNKNOWN, 58 BLOCKED_FIXTURE, **0 FAIL, 0 INCONCLUSIVE**. 873 SUPPORTED capability entries recorded; suites regenerated; spec `phase4-r24` |
| 3,000 tier, stage 2 | **Done 19:25** (430 picks covering every coverable T1 (732) and T2 (1,827) goal); reruns 5 and 6 closed it at 20:20 |
| **3,000 tier total** | **2,438 of 3,000 attempts; 2,378 cases with a valid verdict** (section 2b) |
| 5,000 tier, stage 1 | **Done 12-19 03:08.** 982 new atomic probes: 856 PASS_SUPPORTED, 50 PASS_EXPECTED_REJECTION, 43 BLOCKED_CAPABILITY_UNKNOWN, 33 BLOCKED_FIXTURE, **0 FAIL, 0 INCONCLUSIVE**. 829 capability entries recorded; spec `phase4-r26` |
| 5,000 tier, stage 2 | **Done 12-20 01:08** (660 picks covering every coverable T1 (754) and T2 (1,890) goal); rerun 7 (15 cases, RL-0145/RL-0146) passed 15/15 at 01:50 |
| **5,000 tier total** | **4,095 of 5,000 attempts; 4,020 cases with a valid verdict** (section 2c). 905 attempts unspent: the 15% reserve for reruns (750) plus what stage 2's cover did not need |
| 7,500 tier, stage 1 | **Done 12-21 06:01** (`p45-b7500-stage1b`, re-planned after RL-0147/RL-0148): 1,130 new atomic probes: 969 PASS_SUPPORTED, 64 PASS_EXPECTED_REJECTION, 47 BCU, 43 BLOCKED_FIXTURE, 4 FAIL_CORRECTNESS, 3 INCONCLUSIVE_INFRA. All 7 non-passes explained: 1 RL-0124; 5 caused by harness defects (RL-0151 ×3, RL-0153 ×2), fixed, invalidated and rerun on fixed code (5/5 PASS_SUPPORTED); 1 more transient listing failure re-run beside them (PASS_SUPPORTED). Spec `phase4-r36`, frozen-r7 |
| 7,500 tier, stage 2 | **Done 12-22 10:46.** 930 picks (T1 760/760, T2 1,931/1,931, T3 8,526/8,526 coverable goals), run as stage 2a/2a2/2a3, 2b, 2c and 2d (split on harness fixes RL-0154, RL-0155, RL-0156) |
| 7,500 tier, RL-0149 and operation floor | RL-0149 **fixed and RESOLVED** (A-45-36): rl149a 75/75 PASS_SUPPORTED, rl149b 146 PASS_SUPPORTED + 4 BLOCKED_FIXTURE. Operation floor for 24 namespace/catalog/table/view operations (A-45-36/37/38, your option B): 360 tests run (floor stage 1 244, stage 2 116), **0 FAIL**; 27 planned tests not run (their prerequisites came back BCU/BF) |
| **7,500 tier total** | **2,957 new attempts; 2,769 cases with a valid verdict** (section 2f). Cumulative: **7,047 of 7,500 attempts, 6,789 cases with a valid verdict**. No new Iceberg incompatibility in this tier beyond RL-0137's V3+ variant (section 2d) |
| Pool (P04) | Admitted after 3 defects were fixed: 24/24 semantically identical cases against fresh JVMs |
| Harness defects | 31 found and fixed (RL-0123, RL-0125 to RL-0133, RL-0135, RL-0136, RL-0138 to RL-0141, RL-0143 to RL-0156; section 3), RL-0149 included (A-45-36) |
| Evidence loss | 156 evidence files of `p45-b1000-stage1` deleted by an automatic `/private/tmp` cleanup on 12-22 00:00 (A-45-39); verdicts and recorded capability unaffected. The run artifacts are backed up to `~/Workspace/p45-scratch-backup-20261222` |

## 2. The 1,000 tier: results

Valid verdict per case. A later run supersedes an earlier one. Invalidated results
(`spec/reconciliation/invalidated_results.json`, matched by each defect's exact
signature, never by verdict alone) do not count; their cases were rerun on fixed code.

| Suite | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|
| Atomic (527) | 451 | 23 | 39 | 13 | 1 FAIL_CORRECTNESS | 0 |
| Stateful (38) | 28 | 3 | 4 | 2 | 1 FAIL_COMPATIBILITY | 0 |
| Dynamic (322) | 166 | 75 | 29 | 38 | 7 FAIL_COMPATIBILITY | 7 |

Coverage at selection time: T1 734/734 coverable goals for Stateful/Dynamic and
782/782 overall; T2 1,146/1,734. The FAIL results, each investigated:

- **FAIL_CORRECTNESS ×1**: STREAM.read_rate, 1.10.1 x 1.10.2. This is the 1.10.x client
  gap RL-0124 describes: SparkMicroBatchStream lacks SupportsTriggerAvailableNow, so the
  rate limit is ignored. It is now KNOWN_UNSUPPORTED (A-45-3, awaiting your review).
- **FAIL_COMPATIBILITY ×8**: every one is RL-0137, all same-version. A DataFrame
  `mergeSchema` append leaves `write.spark.accept-any-schema=true`; after that, a
  positional `INSERT ... VALUES` is matched by name and fails ("Field col1 not found in
  source schema"). This is real Iceberg/Spark behaviour. It is graded FAIL_COMPATIBILITY
  only because capability evidence ignores table state. **Needs your decision**
  (RL-0137).
- **INCONCLUSIVE_INFRA ×7**: an older client (1.10.x/1.11.0) cannot read a V4 table
  ("Custom types are not yet supported", "Missing required field: partition"). Iceberg
  throws a `java.lang` exception, so RL-0093 does not count it as Iceberg's answer.
  **Needs your decision** (RL-0142).

## 2b. The 3,000 tier (cumulative, includes the 1,000 tier)

| Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|---|
| Atomic | 1,588 | 1,346 | 80 | 90 | 71 | 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Stateful | 139 | 103 | 15 | 8 | 11 | 2 FAIL_COMPATIBILITY (RL-0137) | 0 |
| Dynamic | 651 | 378 | 103 | 63 | 77 | 14 FAIL_COMPATIBILITY | 16 |

Every FAIL and INCONCLUSIVE in stage 2 was traced:
- the FAIL_COMPATIBILITY results are RL-0137 (accept-any-schema plus positional
  `VALUES`) or an older client failing to read a V4 table written by a newer one,
  after a client rollback (RL-0142);
- the 16 INCONCLUSIVE_INFRA are the same old-client-reads-V4 pattern (RL-0142);
- no same-version failure remains unexplained.

## 2c. The 5,000 tier (cumulative, includes the 1,000 and 3,000 tiers)

`bench plan-continue --budget 5000` over every executed run (A-45-22): 1,812 new cases
within the cap (5,000 minus the 750 reserve minus 2,438 spent), nothing repeated. Stage 1:
982 new atomic probes. Stage 2 (planned after stage 1 was recorded, D11): 660 admitted
Stateful/Dynamic picks.

| Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|---|
| Atomic | 2,570 | 2,202 | 130 | 133 | 104 | 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Stateful | 277 | 191 | 29 | 22 | 30 | 3 FAIL_COMPATIBILITY, 2 FAIL_CORRECTNESS | 0 |
| Dynamic | 1,173 | 700 | 147 | 120 | 157 | 17 FAIL_COMPATIBILITY, 7 FAIL_CORRECTNESS | 25 |
| **Total** | **4,020** | **3,093** | **306** | **275** | **291** | **30** | **25** |

Every FAIL and INCONCLUSIVE was traced to an open ledger row; none is unexplained:
- **FAIL_CORRECTNESS (1 atomic, 9 in this tier's histories): RL-0124.** A 1.10.x client
  (from the start, or after a client rollback to 1.10.1) ignores
  `streaming-max-files-per-micro-batch`: every row once, in one micro-batch. Recorded
  KNOWN_UNSUPPORTED (A-45-3), so the step expected a rejection; accepting and ignoring
  the limit is silently wrong. Checked case by case: the actor at the failing step is
  1.10.x in all 9.
- **FAIL_COMPATIBILITY: RL-0137** (accept-any-schema plus a positional `VALUES`) **and
  RL-0142** (an older client failing to read what a newer one wrote, after a rollback).
- **INCONCLUSIVE_INFRA: RL-0142**, plus one new variant in this tier: after a client
  rollback, 1.10.1 cannot read a column of the V3 `unknown` type written by 1.11.0
  ("Cannot convert unknown type to Spark", a `java.lang` exception, so not graded), and
  the recorded behaviour where an older server keeps retrying main's V4 metadata until a
  load times out.

Blocked results in this tier's stage 2 are honest; most are fixtures the planner's
state model cannot know are unbuildable: 37 data-file rewrites that reached a table with
fewer than two live files, 13 V3-only operations (`FORMAT.v3_unknown`) on V1/V2 tables,
8 V1 merge-on-read fixtures (RL-0134), the rest fixture checks that failed for stated
reasons. They spend budget without coverage (section 5).

Kernel OOM kills: 4 in this tier (01:13, 05:23, 07:34, 07:55). Each overlapping case was
checked: every one finished with all oracles checked after its pooled application was
relaunched, or (one BLOCKED_FIXTURE) was blocked by its observed table state, not the
kill. No verdict was affected.

## 2d. The 7,500 tier (in progress; snapshot 2026-12-21 16:10)

`bench plan-continue --budget 7500` over every executed run (A-45-24). The first plan was
stopped after 20 results (A-45-25): it counted measured-but-not-admitting prerequisites as
met (RL-0148), and 63 recordable passes from stage-2 and rerun runs had never been recorded
(RL-0147). After the fixes and a re-plan (A-45-26): 1,130 atomic probes (stage 1b), then
stage 2, planned after stage 1 was recorded (D11): 930 Stateful/Dynamic picks covering
every coverable T1 (760), T2 (1,931) and T3 (8,526) goal.

| Run | Cases | State |
|---|---|---|
| `p45-b7500-stage1` | 20 | stopped (RL-0148 plan); its 20 results stand |
| `p45-b7500-stage1b` | 1,130 | done 12-21 06:01 |
| `p45-b7500-stage2a` / `stage2a2` / `stage2a3` | 142 already-admitted picks | done 09:06 (2a stopped on RL-0150 with no verdicts; 2a2 and 2a3 on fixed code) |
| `p45-b7500-rerun8` / `rerun9` | 3 + 3 | invalidated results rerun at once on fixed code: 6/6 graded as designed |
| `p45-b7500-stage2` | 19 | stopped after its commits for RL-0154 (A-45-33) |
| `p45-b7500-stage2b` | 912 | **running** on 2 workers; 141 done at 16:07 |

Valid verdicts from this tier's runs so far (invalidated results excluded):

| Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|---|
| Atomic | 1,150 | 991 | 65 | 49 | 44 | 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Stateful | 63 | 29 | 14 | 8 | 9 | 3 FAIL_COMPATIBILITY (RL-0137) | 0 |
| Dynamic | 238 | 108 | 44 | 29 | 43 | 11 FAIL_COMPATIBILITY (9 RL-0137, 2 RL-0142) | 3 (RL-0142) |
| **Total** | **1,451** | **1,128** | **123** | **86** | **96** | **15** | **3** |

Cumulative over all four tiers: 5,471 cases with a valid verdict (atomic 3,720, stateful
340, dynamic 1,411): 4,221 PASS_SUPPORTED, 429 PASS_EXPECTED_REJECTION, 361 BCU, 387
BLOCKED_FIXTURE, 45 FAIL (RL-0124, RL-0137, RL-0142), 28 INCONCLUSIVE_INFRA (RL-0142).

Every FAIL and INCONCLUSIVE in this tier was traced to an open ledger row; none is
unexplained. New in this tier:
- **RL-0137 (V3+ variant).** After a schema-merge write leaves
  `write.spark.accept-any-schema=true`, an `INSERT ... VALUES` with NULL literals is
  refused at V3+ ("unknown cannot be promoted to string"): the NULLs reach the writer as
  Iceberg's `unknown` type. Deterministic Iceberg/Spark behaviour, same-version included.
  **Your decision 12-21: leave it as it is** (recorded FAIL_COMPATIBILITY, ledger row
  open).
- Harness defects found and fixed during the run, each with a regression test,
  invalidated by signature and rerun at once (A-45-28): RL-0150, RL-0151, RL-0152,
  RL-0153, RL-0154 (section 3).

**Timing.** Stage 2 is slower per test than earlier tiers: the cost-aware cover takes the
cheapest picks first, so the later tiers hold the longer histories (mean 5.9 steps
against 3.2 at 1,000), and each step is slower (58 s against 39 s), mostly because
listings of 18,000-35,000 leftover objects under `wg/t/` take about 37 s (RL-0153). Since
the 03:26 object-store kill the run is capped at 2 workers (A-45-31). Stage 2b runs about
21 tests an hour. Next steps (your go-ahead 12-21): purge leftover objects of finished
runs and raise the Docker VM to 11 GB for a third worker.

Kernel OOM kills in this tier: 16 between 12-20 22:42 and 12-21 16:05 (Spark
applications, plus p45a's object store at 03:26). Each overlapping case was checked: no
verdict was affected.

## 2e. The 7,500 tier (in progress; snapshot 2026-12-21 23:40)

Since the 16:10 snapshot (section 2d):

- **Speed-up (A-45-34).** 74,965 leftover objects of finished runs purged from `wg/t/`
  (listings from 9-22 s to 0.1 s; transition tests from about 343 s to about 180 s); the
  Docker VM raised from 7.65 GB to 10.69 GB; a third worker (p45c).
- **RL-0155 (harness defect, fixed, A-45-35).** At 16:05 the kernel OOM-killed p45b's
  object store and the p45b worker graded the outage for 12 minutes: 107 BLOCKED_FIXTURE,
  6 INCONCLUSIVE_COMMIT, 1 INCONCLUSIVE_INFRA. The bench loop now checks the stack's
  services before each claim and after each case and stops the worker if one is down; an
  environment failure in root/fixture preparation grades INCONCLUSIVE_INFRA, not
  BLOCKED_FIXTURE. All 114 results invalidated and rerun in stage 2c. A scan of every run
  finds no other outage-caused result. No OOM kill since 16:05.
- **RL-0149 fixed (A-45-36).** Namespace and listing operations write no REST log line,
  so "the request reached the server" could not be observed. The catalog database now
  logs each statement with its application name, a second request channel (verified live:
  a NS.create_if_exists added 0 REST lines and 10 catalog-db statements). rl149a
  (NS.exists, NS.create_if_exists, CAT.pagination): 75/75 PASS_SUPPORTED. rl149b (NS.set,
  NS.list, TABLE.list): 146 PASS_SUPPORTED, 4 BLOCKED_FIXTURE (main client, V4, older
  servers). One rl149b attempt overlapped a 10-second worktree switch of mine and was
  invalidated (A-45-37); it reruns in floor stage 2.
- **Operation floor (A-45-36/37/38, your option B).** The stateful generator kept 50
  histories per format, so 56 operations had no multi-step test. A floor that only
  appends histories now covers 24 namespace, catalog, table and view operations (no
  existing case changes). Plan with a cap of 400: 810 of 888 floor goals. Floor stage 1
  (`p45-b7500-floor1`, 244, done 21:37): 183 PASS_SUPPORTED, 19 PASS_EXPECTED_REJECTION,
  23 BCU, 17 BLOCKED_FIXTURE, 2 INCONCLUSIVE_INFRA (RL-0142), **0 FAIL**. Its passing
  prerequisites recorded (37), suites regenerated, spec `phase4-r41`, frozen-r9. Of the
  142 picks that waited for those prerequisites, 115 are admitted and run in floor stage
  2 (`p45-b7500-floor2`, with the one rerun); the other 27 stay not admitted (their
  prerequisites came back BCU/BF) and are **not executed** (`floor_plan_b_dropped.json`).
  The other 35 operations without a multi-step test (META, REF, SNAP, READ, SCHEMA, WRITE,
  STREAM, PART, MAINT) follow after the tier.
- All runs were paused 22:00-22:32 at your request; the 3 cases in flight were re-queued
  as fresh attempts.

| Run | Cases | State at 23:40 |
|---|---|---|
| `p45-b7500-stage2b` | 912 | stopped 16:30 for the speed-up: 258 done (114 of them invalidated, RL-0155) |
| `p45-b7500-stage2c` | 768 | 164 done; paused for floor stage 2, resumes automatically after it |
| `p45-b7500-rl149a` / `rl149b` | 75 + 150 | done |
| `p45-b7500-floor1` | 244 | done 21:37 |
| `p45-b7500-floor2` | 116 | **running** on 3 workers; 42 done |

Valid verdicts from this tier's runs so far (invalidated results excluded):

| Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|---|
| Atomic | 1,402 | 1,228 | 65 | 53 | 55 | 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Stateful | 176 | 108 | 26 | 20 | 17 | 5 FAIL_COMPATIBILITY (RL-0137) | 0 |
| Dynamic | 529 | 309 | 68 | 56 | 74 | 14 FAIL_COMPATIBILITY (11 RL-0137, 3 RL-0142), 1 FAIL_CORRECTNESS (RL-0124) | 7 (RL-0142) |
| **Total** | **2,107** | **1,645** | **159** | **129** | **146** | **21** | **7** |

Cumulative over all four tiers: 6,127 cases with a valid verdict (atomic 3,972, stateful
453, dynamic 1,702): 4,738 PASS_SUPPORTED, 465 PASS_EXPECTED_REJECTION, 404 BCU, 437
BLOCKED_FIXTURE, 51 FAIL (RL-0124, RL-0137, RL-0142), 32 INCONCLUSIVE_INFRA (RL-0142).

**No new Iceberg incompatibility since the 16:10 snapshot.** The 6 new FAILs and 4 new
INCONCLUSIVE_INFRA are repeats of open rows: 4 RL-0137 (schema-merge write, then a write
refused; your decision: left as it is), 1 RL-0124 (1.10.x ignores the stream rate
limit), and RL-0142 (an older client, after a client rollback, cannot read V4 metadata
a newer one wrote: "Missing required field: partition"; graded FAIL_COMPATIBILITY when
measured capability said SUPPORTED, otherwise INCONCLUSIVE_INFRA).

**Still to run:** floor stage 2 (74 cases, until about 00:30) then stage 2c (604, on 3
workers, until about 10:00-10:30 on 12-22). The tier then spends about 7,000 of its 7,500
attempts. Close-out (capability, invalidations, reruns, RL-0149 ledger row, final
section, unit suite, push) follows.

## 2f. The 7,500 tier: final (closed 2026-12-22 10:46)

Runs from 12-20 17:22 to 12-22 10:46, with your pause 12-21 22:00-22:32. After the
23:40 snapshot (section 2e): floor stage 2 finished at 00:12 (116: 115 PASS_SUPPORTED, 1
BLOCKED_FIXTURE, including the A-45-37 rerun, PASS_SUPPORTED); stage 2c ran from 00:20
until **RL-0156** (harness defect, fixed): UPDATE.cow/UPDATE.mor's model hard-coded
`v = 21` for `SET v = v + 1`, right only for the seeded fixture; in a Stateful history in
which MERGE.insert had set the row to 200, Iceberg's correct 201 was graded
FAIL_CORRECTNESS. The only matching result in every Phase 4.5 run was invalidated; stage
2c stopped after its workers' commits at 04:27 and its 316 unfinished cases plus the rerun
ran as `p45-b7500-stage2d` on fixed code (A-45-40; the rerun now passes the UPDATE and
ends PASS_EXPECTED_REJECTION). The 00:00 `/tmp` cleanup (A-45-39) also cost a refused
relaunch at 00:12; no test ran on a damaged worktree.

| Run | Cases | State |
|---|---|---|
| `p45-b7500-stage1` / `stage1b` | 20 / 1,130 | done |
| `p45-b7500-stage2a` / `2a2` / `2a3` | 142 | done |
| `p45-b7500-rerun8` / `rerun9` | 3 + 3 | done |
| `p45-b7500-stage2` / `2b` / `2c` / `2d` | 930 picks | done; split at RL-0154 (A-45-33), RL-0155 (A-45-35) and RL-0156 (A-45-40), each split rerunning the invalidated results |
| `p45-b7500-rl149a` / `rl149b` | 75 + 150 | done |
| `p45-b7500-floor1` / `floor2` | 244 + 116 | done |

Every result invalidated in this tier (127: RL-0155 114, RL-0151 7, RL-0153 2, RL-0152 1,
RL-0154 1, RL-0156 1, A-45-37 1) has a valid rerun. A final sweep of every run for every
fixed defect's signature finds nothing more, and a scan for outage-caused results finds
only the 114 already invalidated.

Valid verdicts from this tier's runs (invalidated results excluded):

| Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | BLOCKED_CAPABILITY_UNKNOWN | BLOCKED_FIXTURE | FAIL_* | INCONCLUSIVE_INFRA |
|---|---|---|---|---|---|---|---|
| Atomic | 1,402 | 1,228 | 65 | 53 | 55 | 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Stateful | 298 | 184 | 41 | 33 | 31 | 8 FAIL_COMPATIBILITY (RL-0137), 1 FAIL_CORRECTNESS (RL-0124) | 0 |
| Dynamic | 1,069 | 618 | 130 | 108 | 173 | 26 FAIL_COMPATIBILITY (20 RL-0137, 6 RL-0142), 5 FAIL_CORRECTNESS (RL-0124) | 9 (RL-0142) |
| **Total** | **2,769** | **2,030** | **236** | **194** | **259** | **41** | **9** |

Cumulative over all four tiers: **6,789 cases with a valid verdict** from 7,047 attempts
(atomic 3,972, stateful 575, dynamic 2,242): 5,123 PASS_SUPPORTED, 542
PASS_EXPECTED_REJECTION, 469 BCU, 550 BLOCKED_FIXTURE, 71 FAIL (RL-0124, RL-0137,
RL-0142), 34 INCONCLUSIVE_INFRA (RL-0142). 453 attempts of the 7,500 budget are unspent.

**Every FAIL and INCONCLUSIVE is attributed to an open ledger row; none is unexplained.**
The tier's only new Iceberg-side finding is RL-0137's V3+ variant (section 2d; your
decision: left as it is). In the operation floor's 360 tests no FAIL occurred. Not
executed is not passed: 27 floor tests whose prerequisites came back BCU/BF were not run
(`reports/phase45/floor_plan_b_dropped.json`), and 35 more operations still have no
multi-step test (META, REF, SNAP, READ, SCHEMA, WRITE, STREAM, PART, MAINT; next step).

Fixture blocks in the tier's multi-step cases: 204 of 1,367. The largest groups: data-file
rewrites whose fixture holds too few small files (MAINT.rewrite_sort 38,
MAINT.rewrite_partial 14, MAINT.rewrite_filter 8: a physical precondition the state model
cannot see; section 5, item 4); MAINT fixtures whose setup commands failed or whose
snapshots did not match the model before use (MAINT.rewrite_mor 26, MAINT.stats_partition
25, MAINT.rewrite_position_filter 13, MAINT.remove_dangling 7); and main-client V4 roots
on older servers, which cannot parse them ("Cannot parse missing list: manifests", REST
500; 26; section 5, item 5). None was caused by an outage.

## 3. Harness defects found and fixed (all with regression tests)

| Row | What was wrong | Effect before the fix |
|---|---|---|
| RL-0123 | add_files_filter oracle expected every source row | false FAIL |
| RL-0125 | per-statement reconciliation UNKNOWN on an untouched table | INCONCLUSIVE_COMMIT ×8 |
| RL-0126 | rewrite_path_incremental start_version off by versions | false FAIL ×2 |
| RL-0127 | pool stripped `/*+ ... */` optimizer hints | pooled fixtures differed |
| RL-0128 | stream driver ignored an awaitTermination timeout | false FAIL |
| RL-0129 | pool dropped every non-JSON row (marker and text rows) | false FAIL (pool) |
| RL-0130 | a catalog read timeout crashed a case | case with no evidence |
| RL-0131 | pool reset failed on every call | the pool was one JVM per call: slower than spark-sql |
| RL-0132 | pool stderr lacked spark-sql's `Failed in [statement]` | per-statement reconciliation lost |
| RL-0143 | filtered position-delete rewrite: unprunable pre-partitioning delete files expected untouched | false FAIL ×10 |
| RL-0144 | READ.case_sensitive expected base rows instead of current rows | false FAIL ×10 (found once RL-0143 let the suffix run) |
| RL-0145 | a partitioning MAINT fixture recipe left the model's default spec at 0 (the D19 defect, in the MAINT recipes) | false FAIL ×8 |
| RL-0146 | data-file rewrite oracle expected every live file rewritten; Iceberg rewrites only partition groups reaching `min-input-files`. A replay over all 116 recorded rewrite steps agrees with the fix | false FAIL ×7 |
| RL-0147 | capability recorded only from stage-1 runs: 63 recordable atomic passes in stage-2 and rerun runs never recorded | dependent picks left unadmitted (procedure fixed: record from every run) |
| RL-0148 | continuation plan counted measured-but-not-admitting prerequisites as met | 351 stage-1 probes served picks that could never run (plan stopped after 20) |
| RL-0150 | V3 row-lineage oracle crashed on V2 tables | crashed cases, no verdict ×4 |
| RL-0151 | orphan-file check raced Iceberg's 3-day default cutoff against 3-day-old leftover files | false FAIL ×7 |
| RL-0152 | tag-read oracle dropped the root's own row 5 | false FAIL |
| RL-0153 | one transient curl failure in a 35-page object listing ended a case | INCONCLUSIVE_INFRA ×2 (reads now retry) |
| RL-0154 | repeated drop_readd expected 2 new schemas; Iceberg correctly reuses the identical earlier schema | false FAIL |
| RL-0155 | the worker kept grading while its stack's object store was down (OOM-killed); a preparation that failed on the outage graded BLOCKED_FIXTURE | 107 false BLOCKED_FIXTURE, 6 INCONCLUSIVE_COMMIT, 1 INCONCLUSIVE_INFRA (all invalidated and rerun) |
| RL-0156 | UPDATE.cow/mor model hard-coded `v = 21` for `SET v = v + 1`; wrong after an earlier step changed the row | false FAIL (1, invalidated and rerun) |
| RL-0149 | namespace and listing operations write no REST log line, so the request could not be observed at the server | those operations' cases not graded (catalog-db statement log added as a second channel) |
| RL-0133 | rejected statement charged with its step's earlier commits | false FAIL_UNSAFE_REJECTION |
| RL-0135 | empty table failed the vacuous-reachability guard | false FAIL across transitions |
| RL-0136 | expiry oracle counted DELETED tombstones as dependencies | false FAIL (looked like data loss; it was not) |
| RL-0138 | JVM-side query failures in the pool reported as render failures | INCONCLUSIVE_INFRA |
| RL-0139 | table absent on both sides of a transition | INCONCLUSIVE_INFRA |
| RL-0140 | schema_merge_add model row lacked earlier optional columns | false FAIL |
| RL-0141 | the `sorted` fixture was not modelled | false FAIL |

Before any result was attributed to Iceberg, every same-version failure was treated as
a suspected harness defect first (Step 9 policy). Every fix was reproduced before it and
verified live after it.

## 4. Optimisation (P01/P02/P04/P07/P09/P11) measured tonight

- **Pool (P04), admitted (A-45-11).** Differential (P11, `bench diff`) with real
  application reuse: 24/24 semantically identical. Atomic cases took a median 65 s fresh
  and 14 s pooled. The 24-case diverse set took 2,122 s fresh and 1,236 s pooled (-42%).
- **Memory is the limit.** Pooled applications use 0.5-1.4 GB each. Up to 3 per worker
  on the 7.65 GB Docker VM caused 9 kernel OOM kills (A-45-16), so the policy is now
  3 workers with 1 app each. In stage 2, about 31% of time goes to application starts,
  because client-switching cases relaunch the single app. A larger Docker VM
  (D-P45-1), or a smaller per-app heap validated by a differential, would roughly halve
  that.
- **Checkpoint/resume (P07)** was used in anger: stage runs were stopped after a commit
  and continued on fixed code as new runs. One run means one code version and one
  policy. Abandoned attempts are counted against the budget, never as results.
- **P10 estimate for the complete suites:**

  | Suite | Admitted | Measured pooled mean | Worker-hours | Wall time, 2 workers |
  |---|---|---|---|---|
  | Atomic | 32,214 | about 28 s | about 250 | about 125 h |
  | Stateful | 1,676 | 77 s | about 36 | about 18 h |
  | Dynamic | 16,577 | 129 s | about 594 | about 300 h |
  | **Total** | | | **about 880** | **about 18 days** |

  The ceiling is the 7.65 GB Docker VM: 2 pooled workers is the most it holds without
  OOM kills. Two things would change this materially: native arm64 images in place of
  amd64 emulation (D-P45-1), and a larger VM. That is why budgeted selection is the
  practical route on this machine.
- **P01 baseline (99 fixed cases) not run yet** (A-45-15: no memory headroom beside the
  tiers). Its snapshot worktree `scratchpad/p45bench` is ready.

## 5. Needs your review

1. **A-45-3 / RL-0124**: STREAM.read_rate KNOWN_UNSUPPORTED on clients 1.10.1/1.10.2
   (bytecode basis).
2. **RL-0137**: a state-dependent rejection graded FAIL_COMPATIBILITY. **Decided 12-21:
   leave it as it is** (stays recorded, ledger row open).
3. **RL-0142**: an older client's refusal to read a V4 table: grade it, or keep it not
   graded. The 5,000 tier added a non-V4 variant: 1.10.1 cannot read the V3 `unknown`
   type written by a newer client.
4. **RL-0134**: V1 merge-on-read fixtures cannot be built. About 12% of stage-2 cases
   spent budget on these BLOCKED_FIXTURE results. Making them NOT_APPLICABLE would change
   the generated suites' obligations, so I did not do it. The 5,000 tier shows two more
   patterns of the same kind: V3-only operations on V1/V2 tables (13) and data-file
   rewrites on a table with fewer than two live files (37); a physical precondition the
   state model cannot see. Together about 9% of the tier's stage 2.
5. **Behavioural observations to report** (not graded as failures):
   - after a rollback, older servers (1.11.0, 1.12.0) retry main's V4 metadata with
     backoff instead of failing ("Cannot parse missing list: manifests"), so loads hang;
   - main's V4 commits against 1.11.0/1.12.0 servers get REST 500 bodies the main client
     cannot parse ("Cannot parse missing field: error").
6. **A-45-12/A-45-19**: stage runs were split on code fixes. Whether you want that
   pattern kept.
7. **A-45-39: where run artifacts live.** The Phase 4.5 worktrees and artifacts are under
   `/private/tmp`, which an automatic cleanup prunes (156 evidence files of the 1,000
   tier's stage 1 were lost on 12-22). A backup is at `~/Workspace/p45-scratch-backup-20261222`;
   I recommend moving the artifacts to a durable location (or an archive) before the
   next phase.

## 6. Where to look

- Results: `p45run/artifacts/p45-b1000-*`, `p45-b3000-*`, `p45-b5000-*`, `p45-b7500-*` (checkpointed
  `run.db` and per-attempt evidence); consolidated with `scratchpad/sweep/tier_summary.py`.
- Ledger: `spec/reconciliation/correction_ledger.json` (RL-0122 to RL-0156).
  Invalidations: `spec/reconciliation/invalidated_results.json`.
- Selections: `reports/phase45/selection_b1000_*.json`,
  `reports/phase45/selection_b3000*.json`, `reports/phase45/selection_b5000*.json`,
  `reports/phase45/selection_b7500*.json`. Differentials:
  `reports/phase45/differential_*.json`.
