# Phase 4.5 overnight report (2026-12-17 22:20 to 2026-12-18 20:20)

Branch `phase45/p01-baseline` (development worktree `scratchpad/p45`; runs from the
detached run worktree `scratchpad/p45run`); merged into ai_main and main at your request.
Every decision taken without you is in
`PHASE45_AUTONOMOUS_DECISIONS.md` (A-45-1 to A-45-21); the ones that need your review
are listed in section 5.

## 1. Where things stand

| Item | State |
|---|---|
| 1,000 tier | **Done.** 925 of 1,000 attempts spent; 887 cases with a valid verdict (section 2) |
| 3,000 tier, stage 1 | **Done 10:57.** 1,061 new atomic probes: 895 PASS_SUPPORTED, 57 PASS_EXPECTED_REJECTION, 51 BLOCKED_CAPABILITY_UNKNOWN, 58 BLOCKED_FIXTURE, **0 FAIL, 0 INCONCLUSIVE**. 873 SUPPORTED capability entries recorded; suites regenerated; spec `phase4-r24` |
| 3,000 tier, stage 2 | **Done 19:25** (430 picks covering every coverable T1 (732) and T2 (1,827) goal); reruns 5 and 6 closed it at 20:20 |
| **3,000 tier total** | **2,438 of 3,000 attempts; 2,378 cases with a valid verdict** (section 2b) |
| Pool (P04) | Admitted after 3 defects were fixed: 24/24 semantically identical cases against fresh JVMs |
| Harness defects | 18 found and fixed (RL-0123, RL-0125 to RL-0133, RL-0135, RL-0136, RL-0138 to RL-0141, RL-0143, RL-0144; section 3) |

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
2. **RL-0137**: a state-dependent rejection graded FAIL_COMPATIBILITY. Options are in
   the ledger row.
3. **RL-0142**: an older client's refusal to read a V4 table: grade it, or keep it not
   graded.
4. **RL-0134**: V1 merge-on-read fixtures cannot be built. About 12% of stage-2 cases
   spent budget on these BLOCKED_FIXTURE results. Making them NOT_APPLICABLE would change
   the generated suites' obligations, so I did not do it.
5. **Behavioural observations to report** (not graded as failures):
   - after a rollback, older servers (1.11.0, 1.12.0) retry main's V4 metadata with
     backoff instead of failing ("Cannot parse missing list: manifests"), so loads hang;
   - main's V4 commits against 1.11.0/1.12.0 servers get REST 500 bodies the main client
     cannot parse ("Cannot parse missing field: error").
6. **A-45-12/A-45-19**: stage runs were split on code fixes. Whether you want that
   pattern kept.

## 6. Where to look

- Results: `p45run/artifacts/p45-b1000-*` (checkpointed `run.db` and per-attempt
  evidence); consolidated with `scratchpad/sweep/tier_summary.py`.
- Ledger: `spec/reconciliation/correction_ledger.json` (RL-0122 to RL-0142).
  Invalidations: `spec/reconciliation/invalidated_results.json`.
- Selections: `reports/phase45/selection_b1000_*.json`,
  `reports/phase45/selection_b3000*.json`. Differentials:
  `reports/phase45/differential_*.json`.
