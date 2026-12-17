# Phase 4 Step 5: the Atomic suite (gate P4-03)

**Branch:** `phase4/step5` (own worktree, own Compose project `icebergcompat-s5`).
**Spec revision:** `phase4-r15`. **Ledger:** RL-0051, RL-0052, RL-0053.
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

**Limitation: the binding axis has width 1.** Every adapter declares exactly one
meaningful atomic binding. Parameter variation therefore lives in the inventory's
variant IDs (e.g. `PART.create_year` / `create_bucket` / …), not in bindings. Widening
it is the Step 4 open item "a declared-parameter map for more adapters". The generator
already enumerates every binding an adapter returns.

## Representative validation (A-P4-9)

VALIDATION_SECTION

## Not done here

- Running the suite: that is Phase 5 (D14).
- Other server releases in the representative run: that is Phase 5.
- Generated-history and dynamic suites: those are Steps 6–7.
- Widening the bindings: see the limitation above.
