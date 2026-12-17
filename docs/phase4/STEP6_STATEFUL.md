# Step 6: the complete Stateful suite (P4-04, P4-05)

Branch `phase4/step6`. Decisions: D19 (search), D20 (generation vs admission), A-P4-11.
Ledger: RL-0068–RL-0072. Records: `reports/stateful_suite.json`,
`reports/stateful_completeness.json`, `spec/reconciliation/curated_interactions_audit.json`.

## What the suite is

For every release pair and initial table format, `planner/stateful_suite.py` generates
two kinds of test:

- **Pairs:** the 16 stable pairs and the 9 pairs that include the frozen main build.
- **Formats:** V1–V4, with V4 in its own experimental lane.
- **Curated tests:** every one of the 44 curated interactions, compiled faithfully, or
  registered with its blockers and a category. None is dropped.
- **Generated tests:** coverage-guided histories (D19) from three search roots, `empty`,
  `base` and `typed`. 50 are selected per format, under the budget calibrated in
  `STEP6_SEARCH.md`.

Each test is a concrete, executor-consumable plan, exported as `plan-export/1`:
- the client and server releases and their pins;
- the initial format;
- the root and its SQL;
- the fixture-production steps;
- the ordered steps, with concrete parameters and compiled SQL (runtime identities as
  placeholders);
- the expected outcome and the expected modelled state after every step;
- every assertion the executor applies;
- a stable candidate ID and provenance (curated or search, and the patterns it satisfies).

Admission follows D11 (stateful = measured tier) and D20:
- A test blocked only by missing measured evidence is `BLOCKED_PENDING_ATOMIC_EVIDENCE`.
  It lists the exact Atomic-suite candidates that would unblock it.
- Revalidation (`stateful-suite revalidate`, `revalidate_record`) re-decides admission
  under current evidence and never changes a candidate ID.

## Completeness audit (offline: `scripts/stateful_completeness.py`)

| | obligations |
|---|---:|
| total obligations | 9,400 |
| **materializable, fully specified tests** | **7,260** |
| · admitted for execution | 1,036 |
| · pending atomic evidence | 4,437 |
| · blocked otherwise (genuine unknowns, mostly V4/main cells outside evidenced formats) | 1,787 |
| inapplicable (a fixture that cannot exist at that format, or a step inapplicable to the pair) | 340 |
| needs another lane (concurrency, fault injection, retained session: Step 7 and later) | 800 |
| technically blocked (`imported`: no S3 filesystem in the client image) | 100 |
| **implementation gaps** (9 curated interactions × 25 pairs × 4 formats) | **900** |

Every exported test passes the completeness check: pins, root SQL, step SQL or a stated
run-time computation, an expected outcome, an expected state for a success, and a
specific assertion.

The 4,437 pending tests need 15,166 distinct atomic candidates.

**The remaining gaps (RL-0072, OPEN)** are feasible but not done.

Four need model work:

| interaction | what is missing |
|---|---|
| `schema_rename_read`, `partition_rename` | field-id re-binding after a rename |
| `tag_schema` | rows and schema per snapshot |
| `partition_overwrite` | per-fixture row tracking for the multi-spec overwrite |

Five need a target that addresses the object the history created, instead of building
its own:

| interaction | object |
|---|---|
| `nested_rename` | the nested table |
| `branch_schema` | the branch |
| `view_source` | the view |
| `registered` | the registered table |
| `namespace_properties` | the namespace |

## Coverage

| per format | V1 | V2 | V3 | V4 |
|---|---|---|---|---|
| curated compiled / retained | 23 / 21 | 24 / 20 | 23 / 21 | 22 / 22 |
| selected search histories | 50 | 50 | 50 | 50 |
| eligible adapters explored | 330/331 | 329/331 | 329/331 | 329/331 |
| operations in the selected histories | 211 | 213 | 212 | 212 |
| six patterns in the selection | all | all | all | all |

The selected histories also cover:
- 119–126 family interactions, with 3–5 mixed-pattern histories per format;
- 201–212 adjacent operation pairs.

Bounds are the D19 policy: 130 histories per selected workload, a 1.4M-evaluation
backstop, saturation patience 60, and a 900 s hard timeout. The timeout was not hit.

Generation took 289 s on the reference machine, with a peak RSS of 1.7 GB. Most of the
time is the base and typed searches, about 67–85 s per format. The D19 search record
(`spec/reconciliation/search_coverage.json`) was regenerated in 243 s.

## What changed to get here

| change | effect | ledger |
|---|---|---|
| **Root recipes** (`planner/roots.py`): a physical root plus modelled fixture-production steps, never counted as coverage. Curated fixtures compile through them (history, partitioned, position_deleted at V2 only, tagged, v3, typed). A target that produces the declared fixture itself compiles alone when nothing precedes it. A data-plane target may use the fixture the history built (`fixture: inherited`) only where it declares that its statements, model and oracles hold. | curated interactions compiled at V2: 5 → 24 | RL-0068 |
| **Typed search root** | the 7 operations no search reached before (RL-0050) are explored | RL-0068 |
| **Evidence keyed by the format at the operation** | creates and post-upgrade steps could never be admitted before, and format-independent operations were recorded at V2 only | RL-0069 |
| **A-P4-11** | safe-negative steps are outside D11's support rule, so they are not falsely "pending" | RL-0071 |
| **Probe-able unknowns are pending** (D20) | within an adapter's evidenced formats, a no-claim probe is exactly what an atomic run would measure | |
| **Ref reads after a schema change are not predicted** | found by the representative run | RL-0070 |
| **Maintenance recipe fixtures and the disabled schema merge are bound to the base columns** | found by the representative run | RL-0073 |

## Representative runtime validation

**Stack:** `icebergcompat-s6`, server 1.12.0, client 1.12.0.

**Selection:** `stateful-suite select`, deterministic and stratified. It covers the six
patterns, the typed root, nested values, metadata history, the curated recipe,
inherited-fixture and in-step-fixture interactions, and negative controls (histories
that end in a registered safe rejection). Only tests whose rejections sit at the last
step are eligible. Operations whose atomic probe was observed not to pass are avoided.

**Unblocking through D20.** The selected tests were pending atomic evidence. Their exact
linked atomic candidates were run:
- `run-s6-atomic-unblock`: 59 cases, 57 PASS_SUPPORTED.
  - `FORMAT.v3_default_write` is the client's known DEFAULT rejection.
  - `MAINT.remove_dangling` at V3 was BLOCKED_FIXTURE. A rewrite drops the deletion vector
    with its data file, so no dangling delete exists at V3.
- `-unblock2`: 11 cases, 11 PASS_SUPPORTED.
- `-unblock3`: 17 cases, 17 PASS_SUPPORTED.

84 measured SUPPORTED entries were recorded with `capability-record`. Revalidation then
admitted every selected test with an unchanged candidate ID, which exercises the D20 path
end to end.

**Results.**

`run-s6-stateful` (first selection) ran 9 of 10 tests: 7 PASS_SUPPORTED,
1 PASS_EXPECTED_REJECTION (negative control) and 1 FAIL_COMPATIBILITY. The failure is a
**harness defect**, RL-0070, and that verdict is invalid. The tenth test was stopped:
after the fix it was no longer in the suite.

`run-s6-stateful2` (re-selected from the regenerated suite) ran 6 tests: 3 PASS_SUPPORTED
and 3 non-passes, all **harness defects** (RL-0073):

| test | outcome | cause |
|---|---|---|
| `MAINT.rewrite_mor` after ADD COLUMN | BLOCKED_FIXTURE | recipe SQL inserts base rows by position |
| `MAINT.expire_branch` on a table created with another schema | BLOCKED_FIXTURE | recipe SQL inserts base rows by position |
| `SCHEMA.schema_merge_disabled` on the typed table | rejection differs from ER-SCHEMA-006 | Spark raises CANNOT_FIND_DATA instead of TOO_MANY_DATA_COLUMNS |

In every case the harness's own checks refused to grade a bad test as a pass:
fixture validation, and the precise expected-rejection match.

**Harness defects found and fixed,** each with a regression test in
`tests/unit/test_step6_stateful.py`:

| defect | how it was found |
|---|---|
| RL-0069: evidence keying | unblocking the selection |
| RL-0070: time travel after a schema change | `run-s6-stateful` |
| RL-0073: base-column binding of recipe fixtures and of the disabled merge | `run-s6-stateful2` |

Each fix tightens a model contract or a key, so affected histories are no longer
generated. The suite was regenerated after each fix.

**Mutation** (`run-s6-mutation`, a deliberately wrong expectation): 6 of 6 detected (FAIL_CORRECTNESS). One case first came back INCONCLUSIVE_INFRA, a 420 s client timeout while the host was also regenerating the suite; it was graded inconclusive, not as a result, and detected on rerun (`run-s6-mutation-rerun`).
Limitation: the mutation reaches only the first step's oracle of a history, because
that step fails and the rest are NOT_RUN. Per-step mutation is left to the final audit
(Agent C).

**Not done:** full-suite execution (Phase 5), cross-version stateful runs, and V4/main
stateful runs. Cross-version runs are Step 7's and the final audit's.
