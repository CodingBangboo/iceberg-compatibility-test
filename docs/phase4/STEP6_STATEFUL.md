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
| **materializable, fully specified tests** | **7,250** |
| · admitted for execution | 1,031 |
| · pending atomic evidence | 4,533 |
| · blocked otherwise (genuine unknowns, mostly V4/main cells outside evidenced formats) | 1,686 |
| inapplicable (a fixture that cannot exist at that format, or a step inapplicable to the pair) | 350 |
| needs another lane (concurrency, fault injection, retained session: Step 7 and later) | 800 |
| technically blocked (`imported`: no S3 filesystem in the client image) | 100 |
| **implementation gaps** (9 curated interactions × 25 pairs × 4 formats) | **900** |

Every exported test passes the completeness check: pins, root SQL, step SQL or a stated
run-time computation, an expected outcome, an expected state for a success, and a
specific assertion.

The 4,533 pending tests need 15,014 distinct atomic candidates.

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
| operations in the selected histories | 213 | 216 | 214 | 214 |
| six patterns in the selection | all | all | all | all |

The selected histories also cover:
- 129–134 family interactions, with 2–3 mixed-pattern histories per format;
- 204–208 adjacent operation pairs.

Bounds are the D19 policy: 130 histories per selected workload, a 1.4M-evaluation
backstop, saturation patience 60, and a 900 s hard timeout. The timeout was not hit.

Generation took 391 s on the reference machine, with a peak RSS of 1.7 GB. Most of the
time is the base and typed searches, about 95 s per format.

## What changed to get here

| change | effect | ledger |
|---|---|---|
| **Root recipes** (`planner/roots.py`): a physical root plus modelled fixture-production steps, never counted as coverage. Curated fixtures compile through them (history, partitioned, position_deleted at V2 only, tagged, v3, typed). A target that produces the declared fixture itself compiles alone when nothing precedes it. A data-plane target may use the fixture the history built (`fixture: inherited`) only where it declares that its statements, model and oracles hold. | curated interactions compiled at V2: 5 → 24 | RL-0068 |
| **Typed search root** | the 7 operations no search reached before (RL-0050) are explored | RL-0068 |
| **Evidence keyed by the format at the operation** | creates and post-upgrade steps could never be admitted before, and format-independent operations were recorded at V2 only | RL-0069 |
| **A-P4-11** | safe-negative steps are outside D11's support rule, so they are not falsely "pending" | RL-0071 |
| **Probe-able unknowns are pending** (D20) | within an adapter's evidenced formats, a no-claim probe is exactly what an atomic run would measure | |
| **Ref reads after a schema change are not predicted** | found by the representative run | RL-0070 |

## Representative runtime validation

To be completed with the final runs: selection, unblocking atomic runs, results,
mutation tests, defects and regression evidence.
