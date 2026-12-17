# Step 6 search: every adapter eligible, bounded by budget (D19)

**Decision:** D19 (user, 2026-12-16), superseding D17/D18. **Branch:**
`phase4/stateful-coverage`. **Ledger:** RL-0044 to RL-0050. **Record:**
`spec/reconciliation/search_coverage.json` (`scripts/search_coverage.py`).

## What changed

| | before (D17/D18) | after (D19) |
|---|---|---|
| adapters in the generated-history search | 144 of 318 (171 + 3 excluded by a flag) | **318 of 318** |
| how growth was bounded | blanket exclusion; MAINT/CDC one step per history; exhaustive DFS | per-state model contracts; a deterministic budget; coverage-guided choice |
| which histories the plan keeps | the first `max_workloads` by identity hash | the `max_workloads` that cover the most goals |
| what is reported | the excluded list | explored and selected coverage, every pruned step by class, every unmet goal |

## Review of the 171 excluded adapters

A model audit replayed each excluded adapter against the states reachable in two
steps from both roots (6,458 states, V1–V3).

- **Batch A (130).** One parameterised adapter whose SQL, DataFrame schema and model
  name the base columns by position and name, and whose fixtures assume a shape:
  an unpartitioned table, a free branch name, the base root's two commits, live rows.
  24 models raised (`KeyError 'p'` after a rename). The rest would have mispredicted
  silently. Four models were wrong outside the base root and are fixed:
  - MERGE NOT MATCHED (RL-0046);
  - the multi-spec overwrite (RL-0047);
  - partition fixtures bypassing Batch B's evolution state (RL-0048);
  - the Phase 3 ref read (RL-0049).
- **Batch E (41).** Most act on their own objects (tables, views, namespaces,
  streams), which every fixture drops and recreates, and their oracles read the
  catalog DB rather than the model. They are valid in any state that has the table.
  VIEW and `STREAM.write_append` name the base columns and carry that contract.
- **Since Step 4 (3).** `SCHEMA.schema_merge_*`: the DataFrame uses base types, so
  they take a prefix base-column contract.

None of these was made "equivalent" to another operation. Identity is still the
exact sequence, and nothing is merged by final state or by family.

## Model contracts (justified pruning)

`BaseAdapter.model_contract(state, args)` returns why the adapter's model does not
hold in a state, as `"<CLASS>: detail"`. The search records each pruned step by
class and operation. These are limitations of this harness, never Iceberg results.

| class | cause |
|---|---|
| SCHEMA_BINDING | SQL/model bound to `id, p, v, note` by name and arity; field-id re-binding not implemented |
| PARTITION_LAYOUT | a partition or one-file fixture needs an unpartitioned table |
| NAME_IN_USE | the fixture's fixed ref, table or namespace name is taken in this state |
| BASE_ROOT_ONLY | binds the base root's snapshot ids; rows per snapshot are known only there |
| ROWS_AT_SNAPSHOT | a ref read is predicted only while the ref is main's current snapshot |
| NEEDS_ROWS | the fixture validates a layout that needs live rows |
| NO_PHYSICAL_CHANGE | the physical oracle asserts a rewrite the model predicts will not happen |
| MODEL_ERROR | a model raised: a harness defect, reported (zero in every run below) |

Successor limitations end a history; they are not pruned:

| class | operations |
|---|---|
| STORAGE_PREFIX | `TABLE.rename`, `TABLE.rename_cross_namespace`, `TABLE.location` |
| REPLACE_RESETS | `TABLE.rtas`, `TABLE.create_or_replace_existing`, `WRITE.df_replace`, `WRITE.df_create_or_replace` |

No contract prunes any adapter at its atomic root (formats 1–4), so atomic probes
and `execute --operation` are unchanged. The curated loader applies the same
contracts. As a result, `INT.schema_rename_read` is no longer compiled: its target's
fixture repeats the history's rename, a defect WORKLOG had already recorded.

## The search

`planner/coverage_search.py`. The search is deterministic: no randomness, and no
wall clock in any decision. At each state it chooses the viable step that, in this
order:

1. advances a pattern predicate still under its target (`pattern_target` = 3);
2. adds a new operation (diversity);
3. adds a new meaningful family interaction (the first step changed state);
4. adds a new operation-level interaction (spends leftover budget only; not a
   completion criterion);

with ties broken by the least-used operation and binding, then by canonical order.

The six patterns are predicates over **model-derived step classes**
(`planner/patterns.py`), not adapter tags. A safe negative, or a step with a
successor limitation, ends the history. The consecutive-read bound is unchanged.

**Budget per root × initial format** (`Policy`):
- `histories_per_selected` × `max_workloads` histories (130 ×), so the search is
  proportionate to the selection;
- `max_evaluations` (1.4M) as a backstop;
- `saturation_patience` (60);
- `hard_timeout_s` (900) for the whole plan, which the ledger reports if hit.

`search_mode="exhaustive"` keeps the bounded DFS for small explicit bounds.

**Selection:** greedy set cover, by patterns, then operations, then family
interactions, then operation interactions, with ties to the earlier history.

## Calibration (measured on the reference machine)

1. **One root × format first (base, V2), run to saturation:** about 19k
   evaluations/s. 25,212 histories in 195 s, because every operation pair counted
   as a goal.
2. **Operation pairs as a tie-breaker only:** saturates in about 5 s with about
   200 histories. Those histories cover 302/318 operations and all 6 patterns.
3. **Final tiers:** mixed patterns and operation interactions are added, and table
   and namespace creation counts as a state change. The base root then covers 308
   operations and 318 of 328 observed family interactions at 1.1M evaluations, in
   44 s. The empty root saturates in 6 s.
4. **Budget set:** 130 histories per selected workload, so 6,500 at 50 selected,
   which takes about 48 s per base root. A 1.4M-evaluation backstop sits above it.

**Full run** (`scripts/search_coverage.py`, 50 selected per format):

| search | time | stop | histories | operations | patterns | family interactions (covered / observed feasible) | pattern mixes |
|---|---|---|---|---|---|---|---|
| empty (V1–V4, shared) | 5.7 s | saturated | 1,411 | 251 | 6/6 | 227 / 269 | 2 |
| base V1 | 48.8 s | history budget | 6,500 | 309 | 6/6 | 317 / 327 | 9 |
| base V2 | 47.8 s | history budget | 6,500 | 308 | 6/6 | 321 / 328 | 9 |
| base V3 / V4 | 47.2 / 49.8 s | history budget | 6,500 | 308 | 6/6 | 312 / 325 | 8 |
| **total** | **204 s** | hard timeout not hit | | | | | |

Explored vs selected, per format, with 50 selected:

| | explored | selected |
|---|---|---|
| histories | 7,911 | 50 |
| operations | 309–310 / 318 | 209–212 / 318 |
| patterns satisfied | 6 / 6 | 6 / 6 |
| family interactions | 326–331 | 127–132 |

The total is under the 4–8 minute estimate for one reason. The empty root is the
same abstract state for every format, so it is searched once. It also saturates:
every goal reachable from it is met in about 6 s. Running it four times, or
spending more budget on it, would add nothing. With `iceberg-compat plan`'s
default `--max-workloads 4`, the history budget is 520 per root and generation
takes seconds.

## Unexplored coverage (RL-0050, OPEN)

Recorded per format and root in `search_coverage.json`:

- **Operations never in any explored history (8):**
  - `TYPE.binary`, `TYPE.decimal`, `TYPE.float_special`, `TYPE.local_timestamp`,
    `SCHEMA.promote_decimal`, `SCHEMA.promote_float` and
    `SCHEMA.change_decimal_scale` have no binding in any state either root
    reaches (they need column types neither root has);
  - `MAINT.rewrite_hilbert` is structurally UNKNOWN ("no Hilbert rewrite success
    model") and is never fabricated into a successful path.
- **Contract-pruned steps** by class and operation (SCHEMA_BINDING dominates: after
  any schema evolution the data-plane, VIEW and stream-into-table operations are
  not explored).
- **Unmet family interactions** that were observed feasible but not covered within
  budget: 7–13 from the base root, 42 from the empty root (where the search
  saturated, so more budget would not reach them; they need a longer prefix).
- **Lifting the limits is model work for Step 6:** field-id re-binding, rows per
  snapshot, location tracking, replace semantics, typed roots.

## Reproduce

```
.venv/bin/python scripts/search_coverage.py           # regenerate (about 3.5 min)
.venv/bin/python scripts/search_coverage.py --check   # must reproduce exactly
.venv/bin/python -m pytest tests -q -n auto --run-slow
```
