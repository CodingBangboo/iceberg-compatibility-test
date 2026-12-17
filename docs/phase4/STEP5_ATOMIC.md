# Phase 4 Step 5: the Atomic suite (gate P4-03)

**Branch:** `phase4/step5` (own worktree, own Compose project `icebergcompat-s5`).
**Spec revision:** `phase4-r15`. **Ledger:** RL-0051 to RL-0057.
**Assumptions:** A-P4-7 to A-P4-10 (DECISIONS.md).

## What Step 5 had to produce

PLAN.md Step 5: generate every atomic obligation *before* admission, over 16 pairs ×
V1–V4 × variants × fixtures × meaningful bindings, with non-table operations marked
format-independent rather than multiplied by format; produce a deterministic
streaming manifest with counts, IDs and a checksum; validate it with a representative
run.

## How to use it

```
iceberg-compat atomic-suite generate [--write-summary]   # manifest JSONL + summary
iceberg-compat atomic-suite verify                       # regenerate, compare SHA-256
iceberg-compat atomic-suite select --manifest M          # the representative selection
iceberg-compat atomic-suite run --manifest M (--representative | --case-id ID ...) \
    --server 1.12.0 --project P --rest-url URL [--mutate]
```

The default policy is `measured` (D11). Atomic cases are capability probes under
either policy (D13).

## The generator (`src/iceberg_compat/planner/atomic_suite.py`)

Order, which is fixed: pair, then format, then operation, then binding.

- **Pairs.** The 16 stable pairs come from `version_manifest.json` and the lock. They
  are followed by the 9 frozen-main pairs (`main-3c9c63e64aea`): stable/main,
  main/stable and main/main.
- **Formats.** V1–V4 for table operations. A format-independent operation gets one
  `N/A` cell (A-P4-8).
- **Operations.** All 342 inventory operations:
  - An operation with an adapter is admitted by the same `validate_stepwise` the other
    suites use.
  - An operation without an adapter keeps its Step 4 disposition from
    `step4_accounting.json`: one obligation per cell, never admitted.
- **Fixtures.** Each obligation uses its adapter's `atomic_root`, or the recipe in
  `planner/atomic_recipes.py` (root plus setup). The recipes were copied from Batch B's
  driver, and a test guards that the two copies stay the same. Setup steps are fixture
  production. They are recorded on the line and never counted as coverage. A cell
  below its inventory fixture's format floor (`spec/phase1/fixtures.json`) is
  NOT_APPLICABLE (RL-0052).
- **Bindings.** The adapter's `atomic_bindings`, else its `parameter_domain`, evaluated
  in the fixture state.
- **Lanes.** Each line carries one of three lanes:
  - `adopted`: stable × V1–V3, plus N/A cells on stable pairs;
  - `experimental_v4`: stable × V4;
  - `experimental_main`: any pair with main on one side.
  Experimental lines never enter the adopted counts.
- **Identity.**
  - `candidate_id` (`AT.…`) is fixed before admission. It covers the mode, the pins,
    the format, the exact workload (operation, arguments, fixture name) and the
    policy version.
  - `case_id` is set only for an admitted line whose pins resolve to exact artifact
    digests.
- **Determinism.** The output has no timestamps, paths or host names. `checksum()` is
  the SHA-256 of the exact JSONL bytes. Generating the full manifest takes about
  2.5 s.
- **Replay.** `materialize(line)` rebuilds the plan from the spec and the adapters. It
  refuses if the rebuilt candidate ID, case ID, status or workload differs from the
  line (`ReplayMismatch`).

## Counts (`reports/atomic_suite.json`, sha256 `983d8df6…f782d`, 32,100 lines)

**Census, recomputed from the lock:**

- 16 stable pairs: 4 diagonal, 6 with the client older than the server, 6 with the
  client newer.
- 64 pair × format cells, of which 48 are adopted.
- 9 main pairs.

| lane | obligations | admitted | ADMITTED | AS_PROBE | EXPECTED_NEGATIVE | NOT_APPLICABLE | BLOCKED_FIXTURE | BLOCKED_UNKNOWN | KNOWN_UNSUPPORTED | BLOCKED_ARTIFACT |
|---|---|---|---|---|---|---|---|---|---|---|
| adopted | 15,520 | 13,703 | 11,880 | 95 | 1,728 | 1,148 | 556 | 64 | 48 | 1 |
| experimental_v4 | 5,024 | 2,488 | 2,104 | 16 | 368 | 308 | 196 | 1,984 | 48 | 0 |
| experimental_main | 11,556 | 9,098 | 7,856 | 63 | 1,179 | 834 | 418 | 1,152 | 54 | 0 |

- **Per format:** V1–V4 have 7,850 lines each, and N/A has 700. The 28
  format-independent operations × 25 pairs give the 700 N/A lines.
- **Operations:** all 342 are registered in every cell of their scope. All 318
  adapters are admitted somewhere in the adopted lane. The 24 operations without an
  adapter keep their dispositions.
- **Before Step 5:** `plan --full-atomic` covered 2 × 2 pairs × 4 formats with one
  binding each. Every line was REGISTERED, with no admission, fixture or disposition,
  and NS operations were multiplied by format (RL-0053).
- **ADMITTED vs AS_PROBE:** ADMITTED means an adapter's documented claim admitted the
  case in the atomic probe tier. AS_PROBE means the capability is UNKNOWN and the case
  runs with no prior claim (D13). Neither is a compatibility result.

**Binding axis (superseded by D20).** At first every adapter declared exactly one
atomic binding. D20 resolved the parameter map against the specification: every
parameter key is classified, and ten operations are expanded along spec-grounded
domains (partition source types, downgrade targets, sort direction x null order).
See `docs/phase4/STEP5_D20_COMPLETION.md` and `spec/reconciliation/parameter_map.json`.

## Representative validation (A-P4-9)

**Stack and selection.** All runs used the isolated stack `icebergcompat-s5`
(server 1.12.0, REST port 8611). The selection is
`atomic-suite select --manifest ... --seed phase4-step5`: one admitted case per family,
spread across client 1.12.0 and client 1.10.1 and across V1, V2, V3 and N/A, preferring
operations with no measured evidence. Every case went through `execute_plan`, with the
one verdict classifier and the expected-rejection registry bound to HEAD. Evidence is
under `artifacts/<run>/execution/` in the worktree.

**Not executed.** The other 32,000+ obligations are not executed: that is Phase 5
(D14). Planning is not a result, and an admitted case is not a pass.

**`run-s5-representative`: 21 cases, first manifest (sha `92396ce7…`).**

| verdict | n | cases |
|---|---|---|
| PASS_SUPPORTED | 10 | MERGE.schema_evolved (1.10.1, V3), META.refs (V1), NS.create (N/A), READ.incremental_open (V3), SCHEMA.reorder_first (V1), SNAP.rollback_time (1.10.1, V1), SORT.local (V2), TYPE.local_timestamp (1.10.1, V3, recipe fixture), VIEW.describe (1.10.1, N/A), WRITE.insert_values (V2) |
| PASS_EXPECTED_REJECTION | 6 | FORMAT.format_downgrade (1.10.1, V2), MAINT.rewrite_hilbert (V3), PART.invalid_transform (1.10.1, V2, recipe), REF.tag_write (1.10.1, V3), TABLE.rtas_failure (V3), UPDATE.mor (V1, format-floor negative) |
| FAIL_CORRECTNESS | 1 | CAT.pagination (N/A). **Harness defect RL-0051:** the oracle could not read spark-sql's bare-name `SHOW TABLES` output |
| FAIL_COMPATIBILITY | 2 | CDC.net_changes (1.10.1, V1): the F-P4-03 `Suspicious Path Character` signature, added to that finding. STREAM.read_start (1.10.1, V2): client-local, candidate F-P4-04, attribution open (RL-0055) |
| BLOCKED_FIXTURE | 2 | DELETE.deletion_vector (V2): **RL-0052**, a cell below its fixture's format floor, now NOT_APPLICABLE in the manifest. MIG.rewrite_path_full (1.10.1, V1): **RL-0054**, a fixture without layout control |

**`run-s5-postfix`: 4 cases from the regenerated manifest (sha `983d8df6…`).**

- CAT.pagination: PASS_SUPPORTED.
- DELETE.no_match: PASS_SUPPORTED. It is the DELETE family's case in the regenerated
  selection.
- TABLE.list (1.10.1, V2): FAIL_CORRECTNESS. Its parse was fixed, but its expectation
  counted a view (**RL-0057**).
- MIG.rewrite_path_full: BLOCKED_FIXTURE. Its layout was fixed: 2 new files. The
  listing also held an earlier run's objects (**RL-0056**).

**`run-s5-postfix2`: 2 cases after RL-0056 and RL-0057.** MIG.rewrite_path_full (1.10.1, V1) and TABLE.list (1.10.1, V2): both PASS_SUPPORTED. The stack still held the earlier run's objects and the leftover view, which is exactly the situation the fixes address.

**`run-s5-mutation`: 2 cases with `--mutate`.** WRITE.insert_values (V2) and
TYPE.decimal (1.10.1, V3, recipe fixture). Both returned FAIL_CORRECTNESS, so 2/2
wrong expectations were detected.

**What the validation established.**

- The manifest drives the real executor. Each case was rebuilt from the spec, and its
  identity was checked before it ran.
- Recipe fixtures are produced and validated before use.
- Both clients of one server, all three adopted formats, and N/A cells run.
- Expected negatives are graded only through registered expectations.
- The oracles catch wrong expectations.

**What it found.** Five harness defects, all fixed with regression tests and their
failing records kept: RL-0051, RL-0052, RL-0054, RL-0056, RL-0057. It also found one
new signature for an existing finding (F-P4-03) and one candidate finding (F-P4-04).
Five defects in 21 + 6 cases is evidence that the roughly 174 adapters with no live
run yet will need Phase 5's first pass to be read as adapter validation as much as
compatibility measurement.

## Not done here

- Running the suite: that is Phase 5 (D14).
- Other server releases in the representative run: that is Phase 5.
- Generated-history and dynamic suites: those are Steps 6–7.
- Widening the bindings: see the limitation above.
