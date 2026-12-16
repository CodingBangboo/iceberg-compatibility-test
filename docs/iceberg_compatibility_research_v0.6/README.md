# Apache Iceberg Operation and Compatibility Scenario Inventory

**Scope authority:** the approved [v0.6 deck](deck/iceberg_compatibility_framework_plan_v0.6.pdf) governs scope. The package elaborates the deck; report and reconcile any disagreement in favor of the deck. Do not treat inherited examples, implementation choices or historical research as competing requirements.


## v0.6 approved coverage and execution contract

`phase2/workload_transition_contract.json` is the machine-readable elaboration of the deck. Client and server are actual software-release axes, independently varied, each >= 1.10.1. All official stable releases in scope (currently 1.10.1, 1.10.2, 1.11.0, 1.12.0 per [release index](https://iceberg.apache.org/releases/)) and future releases enter the candidate census. Add pinned main builds for real V4 draft testing; no below-floor actors or rollback endpoints. Historical source links remain evidence only. Register all C × S × V1–V4 combinations **before** capability constraints (64 stable configuration obligations today, not executable cases); every applicable operation and path gets all four initial format obligations, with explicit reasons for non-applicability, known rejection or blockage. Non-table operations use N/A only. Record client attempt, actual correlated catalog REST request/response or local rejection, then independent commit/state oracle; a local rejection does not test server behavior. Supplemental server probes are separate, not evidence of Spark end-to-end success.

| Mode | State lifetime | Required behavior |
|---|---|---|
| Atomic | Isolated disposable case | One target operation plus setup/oracle |
| Stateful | Same table and persistent catalog/warehouse throughout workload | Generate ordered operations from preconditions/effects at fixed releases; include schema, partition, snapshot, data and format evolution |
| Dynamic | Same persistent state across component replacements | Interleave operations with client upgrade, client rollback, server upgrade, server rollback; resume suffix, verify after every action/transition |

Both core missions remain; all seven classifications are required delivery lanes with separate denominators. Client-only upgrade/rollback and mixed client/server transitions remain extension classifications, not optional work. Enumerate every directed distinct edge at each fixed other release (adjacent and skipped); include direct downgrade challenges, upgrade-then-rollback with and without intervening writes, both component orders, mixed directions and repeated transitions. Preserve committed state and current format; never restore old DB or warehouse to claim compatibility. Client replacement restarts the client into an exact pin, not hot-swapping JARs; server-only retains the same client process with fresh-session control. Guard rollback and mark unsupported/unknown distinctly. State before/after a rejected or blocked action must not be fabricated. Dependent suffix cannot be claimed executed if transition is blocked.

For format evolution, explicitly request V1→V2→V3→V4 draft (and supported skips) and test newer-format operations without requested evolution; expect automatic upgrade only when supported by documented/version-specific evidence, otherwise safe rejection or blocked. Track actual format at each step, never implicitly upgrade/downgrade on binary replacement. Bind all four starting formats, not force an inapplicable evolution. Preserve V4 mandatory experimental audit and real execution, separate from adopted results.

Proposed finite generator defaults (review before full run): up to six semantic operations, up to four binary transitions, enumerate all meaningful boundaries, all one-edge placements and ordered two-edge mixed directions/loops, longer bounded paths by preconditions; include curated longer histories. Do not sample away the required release/format grid or any of the four single-transition matrices. Shard instead. Keep raw obligations, reasons, exact ordered state history and canonical IDs; deduplicate only identical full plans. For an N-operation workload, each single edge has N−1 internal placements before constraints; two ordered edges at distinct boundaries have choose(N−1,2) placements, plus explicitly modeled same-boundary no-write controls. Counts are not test results.

**Delivery:** Phase 3 starts by actually running and inspecting the [official Spark quickstart Docker Compose](https://iceberg.apache.org/spark-quickstart/). The final runnable framework is Docker Compose, simple shareable execution with pinned images/JARs, persistent DB and warehouse volumes within each case, isolated project teardown after evidence, case replay and reports. No additional engine or independent infrastructure axis. Phase 3 vertical slice must exercise atomic, stateful and dynamic workloads and all four transition directions where executable; Phase 4 expands full matrix and bounded histories; Phase 5 executes and reports all required lanes. Explicit blockers do not count as passes. Existing inventories are unbound research seeds, not executed cases. See `phase2/generation_trace_EX012_dynamic.json` and `phase2/release_format_matrix.csv`.



Revision **0.6 — full release/format and dynamic workload baseline**. Original research snapshot: 2026-12-13. User-approved two-mission scope; not a closed historical audit or empirical compatibility report. Supersedes v0.5 for implementation.

The user-approved mission has exactly two questions:

1. **Cross-version compatibility:** Can Spark clients and catalog servers running different Iceberg releases successfully and correctly execute each supported operation?
2. **Stateful upgrade compatibility:** After upgrading the catalog server, can existing clients continue performing operations correctly against existing tables?

**User-approved scenario classification**

| Scenario | Classification |
|---|---|
| Old client + new server | Cross-version |
| New client + old server | Cross-version |
| Server-only upgrade | Upgrade |
| Client-only upgrade / rollback | Upgrade extension |
| Mixed client/server transitions | Upgrade extension |
| Multiple Spark client versions operating on the same table | Cross-version interaction |
| Server rollback | Upgrade extension |

Old client/new server and new client/old server are core static cases. Server-only forward upgrade with the same client release is core. Multiple Spark client releases on the same table are cross-version interactions. Client-only upgrades/rollbacks, mixed client/server transitions, and guarded server rollback are mandatory upgrade-extension lanes, separately reported from core acceptance. Format evolution and ordered workload histories are mandatory; concurrency and faults remain supporting dimensions. Other query engines and their compatibility matrices are out of scope; a narrowly scoped, pinned Java fixture/inspection helper is permitted, not a new target engine. Exact artifact pins, backend, secondary coverage bounds and tool choices remain open; the complete in-scope release census is mandatory. `scope.json` encodes the deck-approved scope.

**System-under-test boundary (user approved)**

| Role | Component |
|---|---|
| Independent version axis | Iceberg client library release |
| Independent version axis | Iceberg catalog server release |
| Controlled supporting infrastructure | Spark runtime, FileIO/SDK, object storage, catalog database, JVM/Scala and deployment configuration |

Only the client and catalog server releases are independently varied. Pin supporting infrastructure and hold configuration constant across matched cases wherever feasible. FileIO is required for actual file access but is not an independent compatibility target. Resolve release-coupled dependencies to their owning release, document unavoidable changes and required backend migrations, and use matched controls or mark blocked when a valid comparison is impossible. Do not generate independent infrastructure-version matrices. Preserve catalog DB and warehouse identity/state through server upgrades. Table formats and operation histories remain semantic scenario inputs, not independent software-release axes.

## Format-version coverage and release selection (approved direction)

| Table format | Coverage policy |
|---|---|
| V1 | Required — analytic table operations |
| V2 | Required — row-level changes and delete files, where applicable |
| V3 | Required — extended types, row lineage, deletion vectors and other supported capabilities |
| V4 | Required experimental coverage — pinned main; separate results and explicit gaps |

Source: [Iceberg table specification, format versioning](https://iceberg.apache.org/spec/#format-versioning). V1–V3 are adopted; V4 remains under development. A table format is not a deployable client or server release. **Enforce release floor 1.10.1 and include every in-scope stable release.** Resolve every in-scope release pin independently, including patches; use capability evidence for admission, not census pruning. Preserve explicit gaps. The four in-scope stable release candidates are mandatory census entries; exact artifacts and Spark runtime remain unverified. Hold supporting infrastructure constant within matched cases where feasible. For non-table operations use format N/A. V4 is a required experimental lane now; use the same schema and planner and keep experimental results separate from adopted-format tests. See `scope.json` and `phase1/version_manifest.json` for the binding contract.

### Future-format extensibility — implementation requirement

**V4 draft testing is mandatory (P0).** The incomplete implementation on `main` limits which cases are executable, not whether V4 is in scope. Run two required lanes: adopted V1–V3 and experimental V4, with separate coverage and results. V4 is already approved for experimental testing; do not wait for adoption or additional approval. See `phase2/v4_experimental_requirements.json` for the machine-readable work and acceptance contract.

- Audit the V4 draft specification and real implementation/tests on `main`, freeze exact source revisions, and enumerate feature-level operations, behavioral variants and applicability. Record implemented, partial, not implemented and unknown capabilities separately. Initial draft leads in `phase1/format_registry.json` are not exhaustive or verified.
- Build and attest actual Iceberg client and catalog server artifacts from pinned development commit(s). Include every in-scope stable release and resolve eligible pinned development commits; use capability evidence to gate execution, not census membership; keep supporting infrastructure controlled, and never execute floating `main` or `latest` artifacts.
- Extend operation, fixture and validator registries and generate applicable cases using the same seven scenario types. Register V4 for every release pair and all four transition directions, mixed paths, and all three workload modes; execute every admissible V4 obligation across all seven mandatory classifications with appropriate controls. Apply independent data, metadata, transaction and durability checks. Never infer compatibility from a draft specification alone.
- Report executable and executed obligations, expected rejection, failure, blocked/unknown/unimplemented features, exact pins and replay evidence in a separate experimental ledger. Do not count experimental results in V1–V3 adopted-format acceptance. Re-audit capabilities and regenerate affected cases for new reviewed `main` commits.

**Phase 3 acceptance:** real V4 vertical slice using an actual format-version=4 table and pinned development artifacts, with an independently validated Spark operation, baseline control, atomic/stateful/dynamic coverage and all four transition directions wherever executable; preserve explicit blockers for unavailable paths. If no executable path exists, retain reproducible blocker evidence and mark the real V4 gate BLOCKED, not passed. **Phase 4:** implement every executable reviewed V4 obligation and retain gaps. **Phase 5:** run admitted obligations and publish separate V4 experimental findings. A synthetic future-format test does not satisfy real V4 acceptance.

**Separate extensibility acceptance:** read `phase1/format_registry.json` instead of hard-coding format IDs. Register a synthetic future format with mock capabilities and fixture/validator adapters; prove planning and reporting work without changing the core planner, executor, schema or reporter. Unknown capability remains blocked/unresolved. Adoption later changes stable coverage policy, not the core architecture. See `scope.json#/format_coverage_policy/extensibility_contract`.



## Operation discovery and decomposition

**Breadth:** audit official Iceberg docs (DDL, DML, queries, procedures, streaming, and other in-scope sections) and historical tagged sources; map each feature/heading to operation IDs or reviewed exclusions. **Depth:** decompose each operation into behaviors, edge cases, execution modes and meaningful parameter combinations. For each variant record source, format/capability evidence, fixture, expected result, metadata and transaction assertions, and reserved test ID. Do not equate one command with full coverage.

Example — `MERGE INTO`:

| Dimension | Illustrative variants |
|---|---|
| Behaviors | Insert unmatched; update matched; delete matched; combined actions |
| Edge cases | Duplicate source matches; NULL keys; empty source; no matching rows |
| Execution modes | Copy-on-write; merge-on-read |

| Variant | Example oracle |
|---|---|
| Insert unmatched | Expected new rows |
| Update matched | Expected changed rows |
| Duplicate matches (ambiguous update) | Expected safe rejection; no partial commit |
| Merge-on-read | Expected rows and applicable delete artifacts |

Empty source and no matching rows are parameter-audit candidates, not additional implemented operations or universal no-op expectations. See `phase1/operation_decomposition_example.json` for existing IDs and unresolved parameter variants. Combine dimensions only when applicable, then apply the seven scenario types, bind format and exact releases, and generate an executable plan plus coverage obligations. Controls, blocked cases and safe-negative expectations are retained.

## Read in order

1. `deck/iceberg_compatibility_framework_plan_v0.6.pdf` — scope authority; `scope.json` encodes its classification and policy.
2. `phase1/RESEARCH.md`, `operations.json`/CSV, `fixtures.json`, `version_manifest.json`, `feature_evolution.csv`, `sources.json`, `operation_decomposition_example.json`.
3. `phase2/SCENARIO_SPECIFICATION.md`, `scenario_templates.json`, `scenario_catalog.json`, `interactions.json`, `example_scenarios.json`, `traceability.csv`, `scenario_type_mapping.json`, `workload_transition_contract.json`, `release_format_matrix.csv`, `transition_format_matrix.csv`, `generation_trace_EX012_dynamic.json`, `GENERATION_ALGORITHM.md`.
4. `RESEARCH_GAPS.md` — research closure register.
5. `handover/IMPLEMENTATION_HANDOVER.md` and `AGENT_START_PROMPT.md` — implementation contracts and coordinator prompt.
6. `validate_package.py` — structural and deck-alignment consistency checks; `validation.txt` — recorded run.
7. `DECK_PACKAGE_AUDIT.md` — reconciliation findings and slide-by-slide crosswalk. `handover/MACHINE_READABLE_INDEX.json` indexes complete byte-identical active JSON/CSV copies in `handover/phase1`, `handover/phase2`, and `handover/scope.json`.

## Inventory summary

- 342 active Spark-target candidates, 21 categories, 37 fixture recipes; 15 other-engine candidates deferred.
- Four in-scope stable Java release candidates, all required for census; exact artifact resolution remains open. Required adopted formats V1–V3 and required experimental format V4; actual V4 implementation audit remains open.
- 17 templates, 1,412 unbound records: 684 direct core, 342 client-upgrade extension, 342 coexistence interaction, 44 curated interaction histories (classified individually). 11 illustrative plans, 44 curated interactions. These are candidates, not executed cases. Other template families generate additional obligations after binding.
- Zero implemented or executed Iceberg tests. All test IDs reserved only.

## Revision and remaining limitations

`deferred/` archives prior other-engine candidates, examples, template and retired scenario IDs; do not consume as active input. Original operation IDs and retained scenario IDs remain stable; new coexistence IDs replace no prior semantic ID. Scope-specific actor labels now refer to Spark; source references and historical evidence retained. The prior research was not a complete line-by-line audit. Exact historical capability boundaries, concrete parameters, artifact availability, fixture feasibility and secondary history bounds remain open. Source URLs must be frozen before reproducible results. Validation is structural, not proof of actual compatibility or source completeness. No runtime results exist.

## Operation-to-verdict workflow (Slide 19)

Example: execute `INSERT INTO` with an old Spark Iceberg client against a new catalog server. Compute the expected outcome independently before execution, then compare expected and actual results using applicable operation-specific assertions.

| Check | Example |
|---|---|
| Data | Expected inserted rows are present |
| Metadata | Expected snapshot is committed correctly |
| Transactions | Complete commit, or expected rejection without forbidden committed changes |
| Durability | Required table/catalog state and reachable objects are preserved; after upgrade, verify before new mutation |

**Pass:** expected outcome and all required assertions hold. **Fail:** unexpected compatibility or correctness result. **Inconclusive:** executed case lacks sufficient evidence. A correctly rejected unsupported operation may pass its test but must never be counted as supported. Blocked, not-run and not-applicable obligations stay separate in the coverage ledger, not executed verdicts. These four checks are correctness assertions, not additional independent compatibility axes.

Use `phase2/correctness_verdicts.json` for the presentation grouping; retain the detailed canonical statuses and evidence in the Phase 2 specification. Do not replace them with three coarse statuses. Use independent oracles and matched controls where feasible, and reconcile ambiguous commits before retry. The example is illustrative, not an executed result.



## Generation algorithm and upstream design provenance (v0.6)

The implementation agents must follow [GENERATION_ALGORITHM.md](phase2/GENERATION_ALGORITHM.md) and reproduce the complete [EX.002 generation trace](phase2/generation_trace_EX002.json). Also reproduce the [EX.012 mixed-transition trace](phase2/generation_trace_EX012_dynamic.json), covering both binary upgrades and both rollbacks. This preserves the two missions while expanding required coverage and generation rules. The [design provenance crosswalk](phase1/DESIGN_REFERENCES.md) links exact upstream source locations to our design decisions; its machine-readable companion is `phase1/design_references.json`. Seven scenario categories retained, with mandatory client rollback and mixed transitions made explicit; real V4 draft testing remains mandatory. The trace is a blocked/unrun illustrative candidate; no artifacts or compatibility are verified.
