# Phase 4 Step 3 — the adapter split is a pure move

**What moved.** `planner/operations.py` held the adapter vocabulary, the 14 Phase 3
adapters and one hand-maintained `PHASE3_ADAPTERS` tuple. Now:

| From `planner/operations.py` | To |
|---|---|
| `Applicability`, `Capability`, `Decision`, `CapabilityDecision`, `Effect`, `BoundAction`, `bind`, `OperationAdapter`, `_fq`, `_literal`, `BaseAdapter`, `CapabilityKey`, `CapabilityEvidence` | `adapters/base.py` (verbatim) |
| the 14 adapter classes | `adapters/families/<family>.py`, one module per inventory category (11 modules), each with `FAMILY` and `ADAPTERS` (verbatim; the only edit is the relative import of `adapters.spark`) |
| `PHASE3_ADAPTERS = (...)` | `PHASE3_ADAPTERS = discover()` (`adapters/registry.py` finds family modules) |
| `Registry` | stays in `planner/operations.py`, verbatim |

`planner/operations.py` re-exports every moved name, so no caller changed. New:
`adapters/capability.py`, which loads `spec/capability/<family>.json` (21 files,
`entries: []`) keyed by `CapabilityKey`. Nothing loads it by default yet, so admission
is unchanged.

**Method.** `scripts/step3_snapshot.py` captures everything the split must not change:
the 342-entry readiness report; the full `iceberg-compat plan` ledger and obligations at
the CLI defaults, with and without `--full-atomic`; representative plans for every mode
at two configurations × V1–V3; curated compilation; the collected test ids. It was run
twice on the pre-split commit `8e7f3bc` (byte-identical, so the snapshot is
deterministic), then on the split tree before any new test existed (*after*), and on the
final tree (*final*).

**Result.**

| Snapshot file | before (`8e7f3bc`) sha256 | after | final |
|---|---|---|---|
| `readiness.json` | `0a1da7c2f68ede76` | identical | identical |
| `ledger_default.json` | `d9ca1a0c17c99c75` | identical | identical |
| `obligations_default.jsonl` | `5fc988a87cff03cd` | identical | identical |
| `ledger_full_atomic.json` | `017ed37214d836ad` | identical | identical |
| `obligations_full_atomic.jsonl` | `60c136fc89985234` | identical | identical |
| `representative.json` | `cd017a7ac2d44a4b` | identical | identical |
| `curated.json` | `f7151a4fd70dbcd3` | identical | identical |
| `test_ids.txt` | `250304f643056118` | identical | `1fd41ca36cf82f45` |
| `adapters.json` | `7f127b31f89bb115` | `16c27652268de485` | `16c27652268de485` |

- **Readiness report:** identical: 342 operations, 14 READY, 328 NO_ADAPTER.
- **Plans:** both ledgers and both obligation sets are byte-identical (about 85 MB in all).
- **Tests:** after the split, all 348 existing tests pass with no test edited, and the
  collected ids are identical. The final tree adds 21 tests in
  `tests/unit/test_adapter_families.py` and removes none.
- **`adapters.json` differs only in order.** `PHASE3_ADAPTERS` is now in canonical
  `operation_id` order instead of the old hand-written order. Its set and every
  adapter's class, `minimum_format`, `evidenced_formats` and `tags` are identical. No
  output depends on the order: every derived file above is identical, and WG-14 plans
  with a shuffled adapter list. A canonical order is deliberate. A discovered tuple whose
  order depended on module names would reorder every time a family was added.

Reproduce: check out `8e7f3bc`, run `.venv/bin/python scripts/step3_snapshot.py /tmp/before`;
check out the Step 3 commit, run it to `/tmp/after`; `diff -r /tmp/before /tmp/after`.
(Copy the script out first, since it was added in the Step 3 commit.)
