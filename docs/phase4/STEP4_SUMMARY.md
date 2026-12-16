# Phase 4 Step 4 — adapter families: summary

**State:** complete under D14, with open items listed below. `ai_main` at the end of Step 4:
`8b65d47` plus this summary's commit. Spec revision `phase4-r12`.
Machine-readable accounting: `spec/reconciliation/step4_accounting.json`
(`scripts/step4_accounting.py`; a test keeps it current and complete).

**Scope as finally decided (D14, user).** Step 4 writes adapters: code, typed parameters,
preconditions and effects, independent oracles, fixture validation, unit tests with
positive and negative controls, one mutation test per family, and a **small live smoke
test**. The smoke test is one or two adapters per family pattern on 1.12.0 × 1.12.0 at
V2, plus one cross-version case per family on client 1.10.1 × server 1.12.0. Generating
and validating the suites is Steps 5–7. Running them is Phase 5. An earlier brief asked
for corner-pair sweeps (A-P4-3, then D12); that was my briefing error and cost hours of
runs. The results it produced are kept as evidence.

## Gate P4-02 — inventory accounting

Every one of the 342 inventory operations has exactly one of an adapter or an
evidence-backed disposition. No original ID was added, split or retired.

| | before (end of Step 3) | after |
|---|---|---|
| ADAPTER | 14 | **315** |
| NO_ADAPTER | 328 | **3** |
| BLOCKED_FIXTURE | — | 12 |
| NOT_APPLICABLE | — | 5 |
| UNKNOWN | — | 4 |
| KNOWN_UNSUPPORTED | — | 3 |

| batch | families | adapters | dispositions |
|---|---|---|---|
| A | TABLE, NS, WRITE, READ, DELETE, UPDATE, MERGE (140) | 138 | 2 NOT_APPLICABLE (`MERGE.df`: Spark 3.5 has no `mergeInto`; `READ.path_df`: bypasses the catalog) |
| B | SCHEMA, TYPE, PART, SORT, FORMAT (81) | 60 | 11 BLOCKED_FIXTURE, 3 KNOWN_UNSUPPORTED, 4 UNKNOWN, 3 NO_ADAPTER |
| C | SNAP, REF, META (46) | 46 | — |
| D | MAINT, CDC (30) | 30 | — |
| E | VIEW, STREAM, MIG, CAT (45) | 41 | 3 NOT_APPLICABLE, 1 BLOCKED_FIXTURE |

**Status: met for traceability; partial for implementation.** The 3 NO_ADAPTER
(`SCHEMA.schema_merge_*`) are unfinished work: they needed a DataFrame write route, which
Batch A has since added. The 12 BLOCKED_FIXTURE dispositions are harness work, not
Iceberg results: nested-type fixtures plus a row comparison that cannot compare nested
values, typed-required tables, files written by a non-Spark writer, KMS, and vended
credentials. A READY adapter is implemented and unit-tested. It is **not** a compatibility
result.

## Gate P4-08 — adapter and oracle quality

- **Oracles are operation-specific and independent of the client under test.** They
  read rows from a fresh client, metadata.json read through the authoritative JDBC
  catalog row (field ids, specs, sort orders, refs, snapshots, format), object-storage
  listings and manifests (Avro, Puffin), and the catalog DB. A generic exit code is never
  evidence.
- **Fixtures are validated before use.** An invalid fixture makes the step
  BLOCKED_FIXTURE.
- **Controls and mutation:** unit-level positive and negative controls per adapter, and
  at least one mutation test per family. All five batches showed that a deliberately
  wrong expectation is caught.
- **Live smoke** (server 1.12.0, V2):

| batch | adapters run live on 1.12.0 × 1.12.0 | cross-version, client 1.10.1 × server 1.12.0 |
|---|---|---|
| A | 40 | 7/7 pass |
| B | 35 | 5/5 pass |
| C | 44 | SNAP and REF pass; META fails as F-01 predicts (control) |
| D | 6 (incl. `rewrite_binpack` as a D13 probe) | MAINT passes; `CDC.changelog` fails (F-P4-03) |
| E | 4 + dev runs of VIEW (2) and STREAM (10) | VIEW, STREAM, MIG pass; `CAT.config_defaults` fails (F-P4-03) |

Roughly 141 of 315 adapters have run live at least once. The rest are unit-tested only;
the batch write-ups (`docs/phase4/batches/`) list which. Measured capability evidence:
79 SUPPORTED cells over 71 operations. Registered expected rejections: 34 entries, each
committed before its run with a source basis.

**Status: met as scoped by D14**, with the live coverage above and Phase 5 for the rest.

## Findings (findings/README.md)

- **F-P4-01:** the Apache REST fixture answers invalid requests with 500 HTML, not 400,
  on V1–V3 (36/36 cases, Step 1).
- **F-P4-02:** `add_files` commits a name-mapping property before a failed import, which
  is `FAIL_UNSAFE_REJECTION`. User decision: the verdict stands.
- **F-P4-03:** F-01's Jetty path rejection reaches beyond `META.*`:
  - `CAT.config_defaults`: controlled through Lakekeeper.
  - `CDC.changelog`: signature only, not controlled.
- **Phase 3 adapter defects found and fixed:**
  - `FORMAT.upgrade_2_3` upgraded V1 tables (RL-B-001).
  - The DELETE adapters were whole-file metadata deletes that nothing checked
    (RL-A-003).
  - `READ.snapshot_id_sql` read by ref name (RL-A-005).

## Decisions made during Step 4 (DECISIONS.md)

| decision | summary |
|---|---|
| D11 | measured-only admission starts at Step 5 |
| D12 → D14 | Step 4 writes adapters plus a small smoke test; suites are Steps 5–7 and Phase 5 |
| D13 | UNKNOWN operations run as atomic capability probes |
| D15 | a Spark error class may be an expected rejection's type |
| D16 | the real DataFrame `conditional_overwrite` replaces the emulation |
| D17 | stopgap search exclusion now, coverage-guided search in Step 6 |
| RL-E-014 | `add_files` verdict stands |

## Harness defects found and fixed in Step 4 (correction ledger)

| entry | defect |
|---|---|
| RL-0025 | the request-boundary count saturated at 400 log lines |
| RL-0029 | a client timeout aborted the whole run |
| RL-0034 | a search budget was disguised as an applicability rule |
| RL-0036 | a Jetty 400 was mislabelled client-local |
| RL-0037 | Python 3.12-only syntax under a 3.11 project |
| RL-0041 | the D17 flag was too broad and dropped Phase 3 operations from the search |
| RL-0042 | the test suite took more than 20 minutes |

Merges unified four executor hook mechanisms into one vocabulary (`execute.ADAPTER_HOOKS`,
RL-0038) and two `execute --operation` implementations into one.

## Open items carried into Step 5

1. ~~**Search budget (D17 → Step 6), a decision for the user.** 171 adapters are excluded
   from the generated-history search, and maintenance is capped at one step per
   generated history. Both are declared bounds, not full coverage.~~ Decided by D19
   (user, 2026-12-16): all 318 adapters eligible, per-state model contracts, a
   coverage-guided search under a calibrated budget (`docs/phase4/STEP6_SEARCH.md`).
2. **Measured-tier admission (D11).** Only 71 operations have measured evidence, so
   Stateful/Dynamic plans admitted under `--capability-policy measured` will be few
   until Step 5's representative atomic validation and Phase 5 measure more.
3. **Unfinished adapters and fixtures:**
   - ~~`schema_merge_*` (3 NO_ADAPTER)~~ done after Step 4 (branch
     `phase4/harness-gaps`): DataFrame route, ER-SCHEMA-006; NO_ADAPTER is now 0;
   - fixture recipes (nested, partitioned, position_deleted, tagged, imported, …);
     29 curated interactions wait on them. **Deferred to Step 6 (user, 2026-12-16).**
     Design notes for Step 6 are in WORKLOG ("Harness gaps after Step 4");
   - ~~nested-value comparison in the row oracle~~ done after Step 4 (RL-B-007);
   - a declared-parameter map for more adapters.
4. **Slow generate-based tests** (extensibility, capability_wiring, batch A/C/E probe
   selection). They need a planner API to choose the adapter set; a separate agent is
   profiling them. `check.sh` now runs tests in parallel, about 5 minutes.
5. **Deferred to Phase 5 by D14:** live runs of the about 174 unit-only adapters (315 minus about 141 run live), the
   other corner pairs, and the V1/V3 format sweeps.
6. **F-P4-03 `CDC.changelog`:** attribution by signature only; it needs a Lakekeeper
   control run.
