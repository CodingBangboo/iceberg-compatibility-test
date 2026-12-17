# Phase 4 — Full Test Suite Implementation Guide

**Audience:** coding agent implementing the Iceberg compatibility framework.  
**Status:** implementation addendum to the approved v0.6 deck and audited research package.  
**Predecessor:** Phase 3 framework acceptance. **Successor:** Phase 4.5 performance optimization and evaluation readiness, then Phase 5 formal evaluation.

## 1. Mission, authority and entry conditions

Phase 4 expands the validated Phase 3 machinery into the complete in-scope test suites. It is not a second framework design phase and is not the formal evaluation phase.

The v0.6 executive deck governs scope. Preserve its two missions: (1) cross-release compatibility between Spark Iceberg clients and REST catalog servers for supported operations; (2) stateful compatibility across catalog server upgrades. Preserve all seven approved scenario classifications, including client transitions, rollback, mixed ordering and multiple Spark clients. Do not introduce another engine, catalog product or storage backend as a coverage axis. Reference controls and fixture producers remain controls, not additional systems under test.

Before implementation, inspect the current repository, authoritative deck, audited research package, Phase 3 workload-generation addendum, current machine-readable specs, ADRs, decision register, status, findings, execution artifacts and acceptance tests. Do not assume that this guide or an old STATUS.md describes the latest implementation. Verify Phase 3 exit evidence, including its existing V4 and synthetic extensibility gates. If a mandatory Phase 3 item remains unresolved, record it and finish or explicitly disposition it under the existing acceptance rules before claiming Phase 4 entry. An Iceberg compatibility failure is not itself a framework failure.

### Authority and conflict resolution

- The deck determines mission, mandatory coverage and scope. A package detail, ADR or implementation convenience cannot silently narrow it.
- Explicit subsequent user decisions govern implementation details consistent with the deck, including latest-main resolution and freezing, and Phase 4.5. Record them durably; do not reopen approved decisions just because technical investigation remains open.
- Actual reproducible, version-specific execution evidence can correct factual claims about capability, fixture validity or behavior in the research package. Code inspection is useful but not sufficient to claim runtime success.
- Where the evidence and a normative requirement disagree, retain the requirement and record the actual outcome. Do not modify the requirement merely to make a test pass.
- For genuine ambiguity, choose the most defensible reversible assumption, label it prominently with rationale and affected IDs, and proceed. An assumption may choose what to build or run but cannot justify `PASS_SUPPORTED` without version-specific evidence. Keep unknown obligations visible using canonical verdicts.

## 2. Mandatory preflight reconciliation (P4-01)

Perform this audit before expanding the adapters. Build a machine-readable crosswalk from deck requirements to current spec records, code, tests and evidence. Inspect the actual files; do not simply copy the old package over working code. At minimum audit:

| Area | Check |
|---|---|
| Scope and roadmap | Two missions, seven classifications, three modes, Spark/REST only, Docker Compose deliverable; Phase 4.5 recorded before formal evaluation |
| Release manifest and lock | Independent client/server release axes, floor 1.10.1 inclusive, selected stable census, exact frozen official main commit and artifact digests, runtime attestation |
| Formats | V1–V3 adopted; V4 draft separately reported; initial and current format distinguished |
| Operation inventory | Original 342 candidates, IDs, variants, source provenance, actual semantics, adapter readiness, preconditions, effects, oracles |
| Fixtures | Fixture applicability and readiness for the expanded operation inventory |
| Scenario specs | Original 1,412 unbound seeds, 17 templates, 44 curated interactions (historical baseline counts, not limits); full mandatory transition rules and restart controls |
| Planner | Atomic enumeration, curated loader, bounded state-aware search, version paths, transition placement, ledger and deterministic IDs |
| Verdicts | Use the finalized Phase 3 verdict contract without reopening its classification decisions |
| Evidence | Final Phase 3 acceptance evidence and approved decision register; inherit the reconciled baseline without repeating completed investigations |
| Handover | All canonical JSON/CSV files copied into corresponding handover paths; index and hashes regenerated; no stale duplicate instructions |

For each discrepancy record: requirement/record ID, source paths, prior claim, current evidence or approved decision, resolution, affected artifacts, verification test, and status. Classify as stale documentation, factual correction, harness defect, fixture limitation, known unsupported, unresolved capability, or scope conflict. Preserve history and original identifiers; explicitly map any new/split/retired IDs. Never discard an original obligation just because it cannot run. Reconcile the active research spec, machine-readable contracts, README, handover and derived reports together. Preserve an immutable original baseline or commit reference. If a change truly requires changing deck scope, flag it rather than unilaterally rewriting the deck. Persist the reconciliation report and a canonical spec revision/hash before suite generation. Use actual repository conventions for filenames.

## 3. Inherit Phase 3; do not rebuild it

Reuse the existing Docker Compose stack, independent runtime pins, operation adapter interfaces, abstract state model, planner, executor, independent metadata/storage/row oracles, transition executor, failure controls, report command and replay artifacts. Reuse the Phase 3 generation implementation addendum and WG acceptance tests. Run the relevant regression tests after changes. Fix demonstrable core defects as needed, with regression coverage, but do not introduce a parallel planner or replace existing working machinery simply to expand operation coverage.

Phase 4 is largely implementing and parameterizing reusable operation families, validating their semantics and materializing the full coverage plan. It includes representative execution and controls to establish adapter correctness; it does not require claiming formal full-suite results. Do not treat a plan, successful compilation, artifact attestation or a prototype pass as a formal compatibility finding.

## 4. Full inventory and capability reconciliation (P4-02, P4-08)

Account for every original operation candidate, plus any evidence-backed missing variants discovered during audit. The original counts are traceability denominators, not a claim that all candidates are supported or require separate code. Group operations by shared implementation semantics (namespace/table DDL, data writes and reads, schema/partition evolution, snapshots/refs, metadata reads, maintenance, delete representation, etc.). Parameterize adapters rather than hand-writing every case.

Each operation record must resolve to a real adapter or an explicit disposition, with source/version evidence, fixtures, typed parameters, preconditions, expected effects, independent oracle(s), applicable formats/releases, and negative/expected-rejection behavior where established. Distinguish `NO_ADAPTER` (implementation missing) from unsupported capability, unavailable fixture, unavailable artifact, inapplicable and unknown capability. An executable and in-scope supported operation with a missing adapter is unfinished Phase 4 work, not a convenient blocker. A missing capability proof stays unknown, not automatically unsupported. Known unsupported paths may be deliberately executed as negative tests where a contract establishes the expected safe rejection. Preserve request-boundary evidence: client-local rejection cannot establish server behavior.

Validate each family with positive baseline controls, negative controls and targeted mutation tests where needed. Verify exact expected rows, schema field IDs, partition specs, metadata/snapshot/ref histories, physical representation, or failure semantics as appropriate; generic success/exit code is insufficient. Use independent oracles rather than the same code path under test wherever feasible. Explicitly test fixtures before relying on them. Record adapter and fixture revisions in plans.

## 5. Full suite generation contract

### 5.1 Common inputs and ledger

Use the reconciled operation inventory, fixtures, capability evidence, independent client/server manifests, initial table formats, ordered workload templates, transition rules, bounds and oracle registry. Generate obligations before capability/adapter admission so missing evidence remains visible. Each obligation has a stable ID, provenance, initial configuration, initial/current format where meaningful, scenario/mode, ordered operations and parameters, fixture, actor/session policy, transition path and placement, decision reason and links to executable plan or blocker. Non-table operations use the canonical format-independent/N/A treatment; do not inflate counts by pretending they depend on a table format. Preserve all required table-format cells even if an individual capability is unavailable.

With four stable client and four stable server pins, the baseline is 16 release pairs and 64 release-format cells; 96 directed single-component release edges and 384 edge-format cells. These are census checks, not executable case counts. Recompute from the actual locked manifests. Include the frozen official main development artifacts as distinct experimental bindings with stable/main and main/main combinations and transitions as required; report the stable census separately. Do not silently refresh the frozen commit during this study. If an artifact is genuinely unavailable, register obligations with reproducible blocker evidence. Keep adopted and V4 experimental denominators separate without dropping V4.

### 5.2 Atomic suite (P4-03)

Enumerate all required independent client/server pairings, including diagonals and both mismatch directions, across V1–V4 and applicable operation variants, fixtures and meaningful parameter bindings. Resolve prerequisites and support per step/configuration. For each admitted case prepare isolated state, run the target semantic operation, verify independent assertions and retain baseline/control linkage. Negative cases have explicit expected outcomes and no unintended state changes. Do not treat prerequisite setup as additional coverage of an operation unless its own assertions and provenance are present.

### 5.3 Stateful suite (P4-04, P4-05)

Use hybrid workload generation: mandatory domain-driven curated paths plus systematic bounded exploration. These are complementary, not alternative implementations. The six patterns are coverage predicates over histories, not six hardcoded scripts and not disjoint classes.

| Pattern | Illustrative sequence (prerequisites implicit) | Required semantic evidence |
|---|---|---|
| Data evolution | create → insert → update → delete → read | exact data and accumulated snapshots |
| Schema evolution | insert → rename column → insert → read | stable field IDs and old/new row interpretation |
| Partition evolution | write → change partition spec → write → query | distinct specs and correct reads across both |
| Format evolution | V1 → V2 → V3 → V4 draft | explicit supported upgrades; existing history preserved; experimental steps separately classified |
| Historical state | write → create tag → modify → time travel | old reference resolves to old state; current state distinct |
| Maintenance | write → delete → compact → verify | logical equivalence and relevant physical rewrite evidence |

Instantiate all applicable curated interactions (historical baseline 44), auditing their intent and recording any blocked/inapplicable variants. A pattern may need multiple fixtures/parameterizations to exercise its actual semantics. Include meaningful mixed patterns, e.g. rename column followed by partition evolution and writes, or historical refs plus maintenance. Treat format evolution as explicit operations, not an automatic side effect of binary changes. No implicit table-format rollback. Use version-specific evidence to determine what upgrades and operations are supported.

Systematic search traverses the tree of ordered histories over a state-transition model. Nodes represent abstract state plus history, not just final rows. Edges are bound operations with preconditions and effects. Use the Phase 3 implementation (bounded DFS or equivalent deterministic traversal). Curated sequences enter the same planner, validator and executor as generated sequences. Include seeded roots and empty roots where appropriate. Use copy-on-write or equivalent isolation between search branches. Emit meaningful prefixes as well as complete paths. Keep different histories distinct even if their final logical state agrees; snapshots, field IDs, physical files and references can differ.

```text
for initial_configuration in required_configurations:
    for root in applicable_fixture_roots(initial_configuration):
        curated = validate_curated_histories(root, pattern_requirements)
        generated = bounded_search(root, ordered_operation_bindings,
                                   preconditions, effects, coverage_policy)
        for history in exact_identity_union(curated, generated):
            register_stateful_obligation(history, initial_configuration)
            validate_steps_and_bind_oracles(history, initial_configuration)
            admit_or_record_reason(history)
```

Use deterministic ordering and explicit budgets. The provisional v0.6 automatic-generation bounds were six semantic operations and four binary transitions; verify the actual approved implementation contract and record effective bounds. Longer mandatory curated histories remain permitted. Count semantic operations consistently, explicitly distinguishing setup, oracle checks and transitions. Coverage-guided exploration may prioritize uncovered operations, interactions, state features, patterns and transition boundaries; it must not quietly remove mandatory obligations. Record rejected branches, pruning criteria, explored/admitted counts and unfulfilled goals. Do not collapse histories solely on final state. Unknown support must not erase the associated obligation; record the blocked/unknown step and mark dependent suffixes NOT_RUN when appropriate. Do not fabricate an executable successful path through an unknown prerequisite.

Define a machine-readable pattern/coverage registry if absent, including predicates, required representative interactions, supported fixture roots and expected assertions. Report which actual generated histories satisfy each predicate. A pattern label alone is not evidence of coverage. Full means complete against the declared finite coverage contract, not all mathematically possible histories. Any change to bounds or coverage policy must be explicit, justified, traceable and consistent with the deck. If enumeration is too large, use deterministic streaming/materialization and expose the count; do not silently sample mandatory cases.

### 5.4 Dynamic suite (P4-06)

Construct directed single-component release edges for client upgrade, client rollback, server upgrade and server rollback. Include adjacent and skip transitions over selected release pins, direct reverse paths, round trips, both mixed client/server orders and applicable multi-transition paths within declared bounds. Same-pin restart is a control, not a binary transition. Preserve required old-client/new-server, new-client/old-server, server-only, client-only, mixed and rollback scenario classifications. Use the existing multi-actor lane for two live Spark clients on one table; alternation is not replacement.

Interleave ordered transition paths with ordered workload operations at meaningful boundaries. Revalidate every prefix against the actual client release, server release, current format and accumulated abstract state; never assume a workload valid on its starting configuration remains valid after replacement. Enumerate meaningful placements, not just before/after replay. Preserve multiple placements as distinct cases. Apply the existing policy for multiple transitions at one boundary and record it. No mid-RPC fault injection is implied by ordinary operation-boundary placement; use the existing failure-semantics tests for their distinct purpose.

```text
for starting_configuration in required_configurations:
    for workload in curated_and_generated_history_pool(starting_configuration):
        for path in bounded_directed_release_walks(starting_configuration):
            for placement in ordered_meaningful_boundaries(workload, path):
                plan = interleave(workload, path, placement)
                register_obligation_before_gating(plan)
                state = initial_state(plan)
                for step in plan:
                    validate_applicability_and_evidence(step, state)
                    bind_expected_effect_and_oracle(step, state)
                    advance_state_only_as_justified(step, state)
                admit_or_record_reason(plan)
```

Illustrative candidate: create V2 → insert → server upgrade → insert → client upgrade → explicit format upgrade to V3 → server rollback → read/modify if admitted → client rollback → verify. This is a candidate, not a claim that every combination supports the suffix. At each binary transition preserve the table UUID, namespace, warehouse/catalog state, snapshots and metadata history; attest the new binary and unchanged counterpart. For server-only transition test retained Spark application and fresh-session control separately. Guard rollback that cannot safely interpret newer persisted state; record evidence rather than restoring older volumes to manufacture success. Include same-version restart controls and independently verify durability before new mutations. A failed step must not make subsequent unexecuted steps appear failed or passed.

## 6. V4 experimental lane (P4-07)

Use the already resolved and frozen latest-main SHA from Phase 3 and its attested Spark/client and REST server builds; do not select a new floating main during Phase 4. Verify the current lock and audit rather than copying a SHA from an old report. Expand the V4-R01 capability audit, pinned-artifact evidence, real format-4 operations, stateful/dynamic histories, all four transition directions and stable/main combinations wherever executable. Maintain the separate V4-R05 experimental ledger and link actual features to source and physical/runtime evidence. Stable format-4 support is not proof of main-only draft capabilities. Record unavailable artifacts/features individually with evidence. Do not mix experimental outcomes into adopted-format acceptance statistics. Keep synthetic extensibility tests as framework checks, not substitutes for real V4 execution.

## 7. Coverage accounting and reporting

Inherit the finalized Phase 3 verdict, fixture, capability and evidence contracts. The ongoing Phase 3 findings review and corrections are not repeated as Phase 4 tasks; use their final approved outcomes as inputs to coverage expansion. If new evidence arises during Phase 4, record it under the existing contracts rather than reopening settled decisions.

Count executed target obligations only when linked to actual evidence. Distinguish Phase 3 prototypes, Phase 4 validation runs and Phase 5 formal results. Preserve exact ordered plans, environment, attestation, controls and artifact references. Stable case IDs use canonical ordered identity; exact deduplication retains all provenance. Verify determinism and replay using the existing framework.

Generate aggregate coverage from the existing report command, actual JSON results and ledger. Reconcile every registered obligation to a disposition and every admitted plan to its obligations. Explain differences among raw combinations, unique obligations, admitted plans, executed plans and verdicts. Keep status summaries current and evidence-derived.

## 8. Suggested implementation order

1. Reconcile Phase 3 exit evidence and perform P4-01 preflight; persist the revised spec and correction ledger.
2. Run existing regression tests; inventory adapter readiness and group remaining candidates into semantic families.
3. Implement and validate families in batches, including parameter binding and targeted independent assertions. Parallelize independent research or adapter work if safe; coordinate shared specs and IDs.
4. Generate complete Atomic obligations and admitted plans; reconcile census and operation coverage.
5. Complete curated pattern registry and histories; expand bounded search and coverage predicates; generate Stateful obligations and plans.
6. Generate Dynamic obligations through reusable transition interleaving; include all four directions, mixed histories and multi-actor lane; verify representative real execution and controls.
7. Complete the separate V4 experimental coverage expansion and evidence accounting; preserve draft and adopted lanes.
8. Run representative end-to-end validation and relevant mutation/failure/replay regressions. Reconcile aggregate reports, canonical files and handover copies.
9. Freeze the Phase 4 suite revision and prepare the Phase 4.5 handoff. Do not optimize away obligations or claim full formal evaluation before Phase 5.

## 9. Phase 4 exit gates

These are proposed implementation acceptance gates for this addendum; map them to existing repository test conventions without weakening any deck requirement. Report each as met, partial, not started or blocked with evidence, not merely a declaration.

| ID | Gate | Required evidence |
|---|---|---|
| P4-01 | Reconciliation | Slide-to-spec crosswalk, correction ledger, actual Phase 3 evidence audit, approved decision register, canonical spec hash and consistent handover |
| P4-02 | Inventory accounting | Every original candidate traceable; all applicable executable operations implemented; explicit evidence-backed dispositions for exceptions; no silent omissions |
| P4-03 | Atomic suite | Full required release-format census and operation/fixture/parameter obligations, deterministic admitted plans and representative validation |
| P4-04 | Curated workload coverage | All six pattern families and applicable curated interactions accounted for, predicates checked and linked to histories; explicit blockers |
| P4-05 | Systematic exploration | Deterministic bounded traversal over reconciled adapters, meaningful prefixes and mixed patterns, declared budgets/pruning, measured coverage goals and gaps |
| P4-06 | Dynamic suite | Full required directed transition census, placement and mixed-order coverage within declared bounds, restart/multi-actor controls, real representative validation preserving state |
| P4-07 | V4 experimental coverage | Frozen artifacts, version-specific draft audit, real format-4 obligations and separate ledger; stable/main paths included; no synthetic substitution |
| P4-08 | Adapter/oracle quality | Operation-specific assertions, appropriate fixtures, positive and negative controls, mutation/failure tests and independent physical-state checks where required |
| P4-09 | Ledger integrity | Every obligation linked to plan or explicit disposition; every admitted plan traceable; deterministic counts and IDs; aggregate report distinguishes observed outcomes from non-execution |
| P4-10 | Evaluation readiness handoff | Frozen suite/spec/artifact manifest, replayable plans, valid Compose delivery, regression results, limitations and complete Phase 4.5 benchmark inputs |

A gate is not met merely because the corresponding JSON exists. Record evidence and distinguish unavoidable research/capability blockers from unfinished implementation. Do not declare full completion with unresolved mandatory engineering work. If a required path is genuinely unavailable, preserve its obligation and blocker evidence, report the limitation, and apply the existing acceptance policy without relabeling it PASS.

## 10. Required deliverables and Phase 4.5 handoff

Produce or update (names may follow existing repository conventions):

- Phase 4 reconciliation report and machine-readable correction ledger; updated research/spec package with traceability and decision records.
- Complete operation/fixture/capability/oracle registries and reusable adapters, tests and evidence.
- Pattern registry, curated and generated history inventories, declared search bounds and coverage goals.
- Atomic, Stateful and Dynamic plan manifests or deterministic streaming generator with reproducible materialization, counts, IDs and checksums.
- Coverage/admission ledger, experimental V4 ledger, aggregate report command and representative execution evidence.
- Updated handover with all active JSON/CSV specs mirrored at corresponding paths and SHA-256 identity verified; no stale copies.
- Phase 4 acceptance report and frozen suite manifest (spec revision, code revision, exact artifact pins, fixtures, generator settings and replay instructions).

Hand Phase 4.5 the actual admitted counts by mode, configuration, transition type, format and fixture complexity, plus a reproducible stratified benchmark candidate selection (approximately 100 cases as a starting point, not a coverage sample replacing the full suite). Use `PHASE4.5_PERFORMANCE_OPTIMIZATION.md` for scheduling, infrastructure/session reuse, isolation, parallelism, checkpoint/resume, caching, baseline-versus-optimized correctness and runtime estimation. Formal full-suite evaluation occurs in Phase 5 on the frozen, validated configuration. Optimize execution, not coverage.

## 11. Final report to the user

Return a concise gate-by-gate report with evidence paths, counts before/after reconciliation, newly discovered or corrected operations, unresolved capability/fixture/artifact blockers, remaining engineering work, plan counts and representative validation results. Identify assumptions and decisions made autonomously. Explicitly state whether Phase 4 exit criteria are satisfied and whether Phase 4.5 can begin. Persist this report and approved decisions in the repository so context compaction does not reset project governance.

**Author's limitation:** this guide is based on the approved project direction and Phase 3 reports supplied in conversation; it is not an independent audit of the current repository or a claim that the reported experiments have been reproduced. The preflight audit must establish the actual current state. The ongoing Phase 3 corrections are inherited from the final Phase 3 baseline, not separately assigned by this guide. This addendum does not modify the authoritative deck or the existing package by itself.
