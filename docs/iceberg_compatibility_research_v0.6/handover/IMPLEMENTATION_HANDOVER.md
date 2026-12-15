# Phase 3+ engineering handover — for implementation agents

**Scope authority:** the approved [v0.6 deck](../deck/iceberg_compatibility_framework_plan_v0.6.pdf) governs scope. The package elaborates the deck; report and reconcile any disagreement in favor of the deck. Do not treat inherited examples, implementation choices or historical research as competing requirements.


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



**Read after the Phase 1 and Phase 2 specifications.** Research snapshot 2026-12-13, revision 0.2. No runtime framework or Iceberg tests have been implemented. This handover defines the engineering contract, not a claim of compatibility or completed research closure. Follow `phase1/RESEARCH.md`, `phase2/SCENARIO_SPECIFICATION.md`, and machine-readable artifacts before changing architecture. If a research record is unclear, record an issue and resolve with version-specific evidence rather than inventing expected behavior.

## 1. Mission and scope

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

Build a reproducible operation-level framework; every result must trace to operation ID, scenario ID, resolved environment, history and independent assertions. Recommended initial architecture: Python + pytest or standalone runner, Docker Compose (required final delivery; other tools only as implementation helpers), isolated Spark SQL/PySpark jobs, separately versioned REST catalog, persistent DB and S3 storage. Optional pinned Java fixture/inspection helper only. Attest one effective Iceberg runtime per Spark client. Read `scope.json`; do not add a second engine or omit mandatory extension vertical-slice obligations. Architecture choices require ADRs, not arbitrary scope expansion.

## 2. Required architecture and repository contract

Suggested repository structure:

```
README.md
spec/                         # import phase1/phase2 files with provenance
  operations.json
  scope.json
  fixtures.json
  version_manifest.json
  scenario_templates.json
  scenario_catalog.json
  interactions.json
  capability_ledger.json       # filled from evidence and probes
  # Define versioned execution schemas in Phase 3
src/iceberg_compat/
  model/                       # typed objects and schema loading
  planner/                     # deterministic version binding, eligibility, IDs
  services/                    # runtime, REST, storage, catalog DB
  adapters/                    # Spark; optional Java fixture/verifier helper
  fixtures/                    # deterministic setup and physical artifact checks
  operations/                  # registry keyed by stable operation ID
  oracles/                     # independent row model, metadata, storage checks
  runner/                      # step execution, capture, transition, reconcile
  reports/                     # coverage, results, replay, classification
infra/                         # pinned images, Compose profiles, backend migrations
tests/                        # unit + harness acceptance + executable scenarios
artifacts/<run-id>/<case-id>/  # generated results, never edited into spec
```

Use dependency boundaries: planner cannot call Docker; operation implementations cannot provision arbitrary environments; runtime providers cannot decide expected outcomes; reporting cannot reinterpret unknown support as pass. The harness itself needs unit and integration tests. Isolate cases by warehouse/bucket or unique protected prefix, catalog namespace, database/schema/instance, checkpoint path, network and job IDs. For initial proof use one stack per scenario. Reuse stacks only when isolation can be independently proven and never for stateful transition across cases. Separate static immutable image caching from state reuse. Support explicit teardown and optional retain-on-failure. No global Docker prune.

## 3. Contracts (language-neutral pseudocode)

```
ReleasePin = {implementation, engine_version?, iceberg_version?, scala_abi?,
              java_version?, image_digest, source_commit?, artifact_hashes,
              fileio?, dependency_lock}  # supporting dependency pins; not independent release axes
Actor = {actor_id, role, release_pin, session_policy, effective_config}
Environment = {actors, catalog_pin, backend_pin, backend_schema,
               storage_pin, warehouse, credentials_profile, namespace, network}
OperationSpec = record from operations.json
CapabilityKey = {operation_id, actor_pin, server_pin, format, feature_mode, backend}
CapabilityEvidence = {key, status, source_url, release_or_commit, rationale,
                      documented_contract, probe_case_id?, observation?}
CasePlan = {case_id, scenario_id, template_id, operation_id, fixture_id,
            bindings, actions[], expected_contract, obligation_ids[], seed}
Step = {step_id, kind, actor?, operation_id?, parameters?, transition?,
        barrier?, fault?, expected_observations[], timeout_s}
Observation = {actor, step_id, timestamp, status, data, metadata,
               durable_state, diagnostic_refs}
CaseResult = {schema_version, case_id, scenario_id, operation_id, plan_hash,
              resolved_pins, status, expected_contract, step_results[],
              assertion_results[], evidence_paths[], failure_stage?, reason?,
              coverage_obligations[], reproduction_command}
```

`CapabilityEvidence.status` must distinguish documented supported, documented unsupported, observed supported, observed rejection, unknown, contradictory evidence and blocked artifact. Observation is never by itself the expected contract. Probe cannot declare a feature unsupported solely because it failed. Capability key must capture prerequisites, including format and catalog capabilities. Store source evidence with exact version or tag plus section. Use separate applicability function with reason code: applicable, expected-negative, unknown, not-applicable, blocked. No loose string condition evaluation; compile rules into typed predicates. Validate input files and all references before planning. Unknown field handling must be explicit; schema versioning required.

Required abstract interfaces:

```
resolve_pin(candidate) -> ReleasePin | BlockedReason
plan(scope, inventory, capabilities) -> iterable[CasePlan + ExclusionRecord]
start_environment(environment) -> ServiceHandles
replace_component(handle, new_pin, preserve_state=True) -> TransitionEvidence
create_actor(handle, actor_pin, session_policy) -> ActorHandle
execute_operation(actor, operation_id, params, context) -> OperationObservation
prepare_fixture(recipe, context) -> FixtureEvidence + ExpectedModel
capture_state(context, actor_or_verifier) -> StateObservation
verify(contract, model, observations) -> AssertionResults
reconcile_commit(marker, context) -> Committed | Aborted | Unknown
execute_plan(plan) -> CaseResult
report(plan_ledger, results) -> Coverage + CompatibilityMatrix
```

A service handle must expose actual container/process identity and observed version. A transition returns old/new artifact pins, database and bucket identity, readiness and snapshot preservation evidence. `replace_component` must not tear down dependencies or reinitialize the catalog. `execute_operation` uses engine-specific adapter mapping; semantic operation IDs stay stable, SQL strings are adapter details. Fixture setup can use a designated compatible producer, never silently switch actor versions. The expected model is seeded independently; verifier uses an independent expected-state model plus catalog/object metadata; a fresh Spark session is permitted. Faults are controlled only within the test environment. Do not use credentials for real systems or production buckets.

## 4. Concrete execution details

### A. Environment and release resolution

Use Spark 3.5 fixed patch + Scala 2.12 for baseline if verified; Maven coordinates from version manifest, AWS bundle matched to client, Java version explicit (1.11 removed Java 11 support). Resolve pinned Spark distribution, JARs, catalog fixture source tags/images, backend and storage images. For unsupported fixture releases, attempt a tagged-source build from the actual release if feasible; record build commit, dependency tree, entrypoint and reproducible recipe. Do not silently substitute current REST fixture for historical release. If no corresponding server artifact exists, mark blocked and preserve the obligation. Apache fixture is a test implementation, not a proxy for all commercial catalogs. Keep supporting infrastructure fixed where feasible; resolve FileIO/SDK artifacts as release-coupled dependencies, never as independent scenario axes. Keep exact server version independent of client, and verify runtime artifact digest (1.9.0 version API can report unknown). Prefer stable persistent JDBC backend verified across releases; explicit volumes; record DB schema before/after. For catalog migration path, use documented migration or record unsupported. Do not fabricate rollback by restoring state.

The initial acceptance lane must start oldest and newest resolved Spark client and REST fixture, test diagonals and both mismatch directions. Keep warehouse URI `s3://...` and endpoint internally consistent for all actors, with explicit S3FileIO and path-style behavior when required. Pin MinIO or other S3-compatible image and initialization. Catalog URL reachable by client containers; client and server use same bucket identity; ensure isolated test bucket/prefix. Capture REST effective defaults and overrides without secrets. Provide host command using container network, no dependence on existing notebook session. Backend health check is necessary but insufficient: check catalog config and a real namespace/table load. When server replaced, first verify previous entry/UUID/history, then mutate.

### B. Operation implementation

Implement registry keyed by `operation_id`, one entry per admitted variant, with explicit fixture and parameters. Reuse a generic helper for variants only when each variant has independent expectations and coverage ID. Define concrete data and parameters for each operation (source rows, predicates, branch names, snapshot selectors, properties, timing) and validate against version-specific docs. `test::...` IDs in the spec are reserved, not executable. Resolve them to actual adapter implementation and tests when completed. Keep SQL API and DataFrame API distinct if they exercise different paths. Direct Java helper may produce actual equality delete files and inspect metadata when SQL cannot. For Spark SQL examples render quoted identifiers and literals safely, no raw external input; use deterministic names. Do not simulate deletes by editing metadata JSON. For physical states Spark cannot produce, use a separately pinned, verified Java fixture helper or mark blocked; never add an engine target. Set explicit format and write mode; check physical files after MoR/COW. Use two separate writes and capture actual snapshot IDs; never hardcode them. For `rewrite_table_path` test staging output separately, then explicitly copy/register before read checks. For view/metadata maintenance, model expected exceptions and actual protected state. For semantic failure, assert failure class and no forbidden commit, not substring alone.

### C. Planner and lifecycle

Implement typed generators for the two core templates STATIC and SERVER plus same-version restart controls first. Add Spark STATIC-HISTORY and COEXIST as cross-version interactions. Implement CLIENT, CLIENT-ROLLBACK, BOTH-SERVER-FIRST, BOTH-CLIENT-FIRST, MIXED-TRANSITIONS, ROLLBACK-NOWRITE and ROLLBACK-WRITE as mandatory separately reported upgrade extensions; targeted selection is for replay only, not final acceptance. Implement supporting templates according to reviewed history/risk coverage; 17 templates are specified; the seven delivery classifications are mandatory, while concurrency/fault coverage remains bounded supporting work. Preserve record of every generated candidate, including excluded and unresolved. Stable case IDs independent of run time. Every case step logged; capture before/after transitions and target. Keep client alive for live-session variants; a fresh client is separate. For same-version restart control remove/recreate server with exactly same pin, preserve database and warehouse, check identity and state. For both orderings validate intermediate state and run target/representative workload before second transition. Multi-hop edges must include each intermediate state. Guard rollback and downgrade; if not allowed, isolate test and never mutate shared state. Use explicit actor/step references and captured values for snapshot IDs and timestamps. Fixture prerequisites must be checked, not inferred from recipe name. A step failing setup may itself be a compatibility issue, classify using baseline comparison rather than blanket infrastructure failure.

### D. Oracles and reporting

Reference row model should compute exact rows for append, overwrite, merge, update, delete and projections independent of the code under test. Compare typed multisets with duplicate counts and nested/null/decimal/timestamp semantics. Parse metadata JSON independently (schema/format/ref/snapshot fields) and inspect manifests and physical delete encodings with a verifier pinned to capable version, recording verifier identity. Global invariants defined in Phase 2 are conditional on operation: no identity preservation requirement on explicit create/drop; no live-reference checks for deliberately purged target; no pointer equality after valid mutation. `PASS_EXPECTED_REJECTION` requires exact contract and safe state, not simply any exception. Reconcile unknown commit before retry or cleanup. Log full step timestamps, query/operation parameters, server logs, storage object listing and before/after metadata pointers. Redact credentials, tokens, secrets and signed URLs. Archive relevant metadata/manifests if feasible; record hash and location if large. Retain diagnostic state on failure when requested; no automatic destructive teardown before artifact capture.

Result JSONL, plan JSONL and coverage ledger must be machine-readable. Generate HTML/Markdown/CSV matrix from actual JSON results, not handcrafted values. Distinguish not-run, blocked, inapplicable, expected rejection, supported pass, compatibility failure, correctness failure and inconclusive. Show version pairs plus operation, format, producer, history and transition order; do not compress into an unqualified yes/no. Reports should support drilldown from cell to case manifest and replay command. Report denominators for raw, admitted, deferred, executed and pass separately. Shards must merge without duplicate IDs; repeated execution retains run identity.

## 5. Suggested command contract (implement, do not treat as available today)

```
iceberg-compat doctor --scope spec/smoke.json
iceberg-compat validate-spec --spec spec/
iceberg-compat resolve --scope spec/core.json --output resolved-lock.json
iceberg-compat plan --scope spec/core.json --lock resolved-lock.json --output plan.jsonl
iceberg-compat run --plan plan.jsonl --case <case-id> --retain-on-failure
iceberg-compat run --plan plan.jsonl --shard 0/8
iceberg-compat replay --manifest artifacts/<run>/<case>/manifest.json
iceberg-compat report --plan plan.jsonl --results artifacts/ --output reports/
```

Exit codes: define 0 for successful command (for run: all required executed cases satisfy contract), nonzero for validation failures, test failures, blocked/inconclusive outcomes or infrastructure failures with distinct codes and machine-readable reasons. Never return success for an empty plan or missing required tests. Allow explicitly selected exploratory runs with no pass claim. Make user-visible docs give exact install, Docker resource requirements and example execution; do not hide dependencies behind notebook images. Support x86_64 first with platform disclosure; ARM/native/emulated compatibility separately pinned and evaluated.

## 6. Multi-agent work packages and dependencies

| Agent / package | Inputs | Deliverables | Depends on |
|---|---|---|---|
| A — Historical research & capability ledger | Phase 1 sources, ops, version manifest | audited versioned docs/PRs/tag evidence, exact actor/release capability ledger, missing headings and parameter variants | none; parallel with B/C |
| B — Runtime infrastructure | architecture, version manifest | independently pinned images/JARs, persistent backend, storage, version attestation, restart and upgrade acceptance tests | none; coordinate with A |
| C — Model and planner | JSON specs, Phase 2 rules | schema loader, structured generation rules, stable IDs, applicability and exclusion ledger, counts, replayable plans | none; A for full capability resolution |
| D — Engine adapters & operations | operations, fixtures, B | Spark adapter, operation registry, optional pinned Java fixture/inspection helper, tests | B contracts; coordinate with E |
| E — Oracle and fixture library | Phase 1 fixtures, Phase 2 correctness | independent expected model, metadata/storage checks, fixture evidence, failure/retention helpers | B/C contracts; D for execution |
| F — Executor, upgrades and faults | C plan schema, B service APIs, D/E | lifecycle state machine, restart/upgrade flows, all four binary transition directions, mixed paths, restart controls, persistent workload resume; bounded barriers/faults/reconciliation | B/C/D/E interface agreements |
| G — Reporting, CI and reproducibility | plan/result schemas, F | coverage traceability, CI lanes, result matrices, exact replay docs and artifact manifest | C/F contracts |
| H — Independent reviewer | all above | coverage gap audit, version evidence check, deliberate harness defect detection, acceptance sign-off | first integrated prototype |

Suggested merge order: shared schema contracts and ADRs → release-resolution and persistent environment proof → planner and operation/oracle interfaces → baseline end-to-end tests → server replacement controls → fixed-client server upgrades → same-engine cross-version interactions → mandatory upgrade extensions → coverage expansion and CI. A remains a research work package, not runtime test implementation; ideally close Phase 1/2 research gaps before scaling operation implementation. A small vertical slice can validate feasibility in parallel but must not be represented as research completion. Agents should not each invent new case IDs, duplicate schemas or fork the operation inventory. Assign a single schema owner (C) and one inventory owner (A). Have reviewers compare changes to the spec, not merely code style. Commit source updates with reason and provenance.

## 7. Acceptance gates (Phase 3 prototype)

1. **Spec validation:** unique IDs and valid references, every operation visible in planner/coverage ledger; duplicate IDs, unknown fixture, and missing source fail validation.
2. **Version independence:** run at least two resolved client pins and two resolved server pins in four combinations; attest effective runtime artifacts, include both diagonals, no latest tags. Run genuine create/append/read using catalog; inspect expected rows and metadata, not just config endpoint.
3. **Persistence:** populate namespace properties, table and two snapshots. Remove/recreate same-version server. Database and warehouse identity preserved, namespace properties/UUID/snapshot history correct before post-restart write. Deliberately replace DB with empty volume in a harness test: check must fail. A catalog that cannot preserve state is not eligible for upgrade results.
4. **Server-only upgrade:** same client process/old pin remains in live-session lane; upgrade server; check preserved state; read historical snapshot; append one uniquely marked row; independently verify. Separate fresh-session lane. A failed upgrade is acceptable as a research result if baseline works and classification correct.
5. **Upgrade extensions (mandatory separate acceptance):** client-only upgrade/rollback, mixed component orders/directions with intermediate validation, and guarded server rollback preserving state. No rollback by DB restore.
6. **Spark cross-version interactions:** separately verify old→new and new→old Spark actors on the same server/table, both live where coexistence is claimed. Verify alternating operations and refresh; no second engine.
7. **Operation granularity:** separate tests for append, conditional overwrite, MERGE duplicate-match rejection, nested schema rename, partition evolution, branch/tag time travel, delete semantics and maintenance. Each has targeted assertions and reserved ID mapping. A deliberately wrong expected row or mutated field-ID expectation causes failure.
8. **Physical state coverage:** where admitted, prove actual position/equality delete or DV representation using Spark and, if necessary, a pinned Java fixture helper. Block unresolved fixture capabilities, not the entire core prototype.
9. **Failure semantics:** controlled conflicting and nonconflicting writes, response loss after commit, known precommit failure, deterministic unique markers. Unknown commit must not blindly retry or clean up. Test harness classification with intentionally wrong data and simulated infrastructure failure.
10. **Reproducibility:** identical logical plan generation for same inputs, full pin lock, deterministic fixtures, replay one failed case on clean machine. No credentials in logs. Plan and coverage report reflect all unresolved obligations and no results for unexecuted cases.

Phase 3 core gate is a vertical slice of STATIC + SERVER and persistence/restart controls, representative operation oracles, and reproducible reporting; mandatory separate extension gates; no second-engine gate. In addition the mandatory real V4 experimental vertical slice and separate synthetic extensibility test must be accounted for; a blocked V4 gate is not a pass. Phase 4 expands across the 342 existing candidate operations, newly audited V4-specific variants, and reviewed interaction scope. Phase 4 implements reviewed operation inventory and admissible scenarios; Phase 5 runs and publishes evidence. Do not claim complete coverage until document/operation/version/server-transition/history denominators from Phase 2 are satisfied or approved exclusions recorded.

### Mandatory V4 experimental gate (P0)

Agents A–H must deliver their assigned V4 work in `phase2/v4_experimental_requirements.json`. B builds pinned main artifacts; A records draft feature evidence; C plans; D/E implement real operations and independent oracles; F runs real V4 scenarios in all required lanes, including all four transition directions where executable; G reports a separate experimental ledger; H verifies real evidence and rejects synthetic-only sign-off. See the Phase 3/4/5 acceptance contracts above. Do not sign off V4 when required runtime cases are blocked or unexecuted.

## 8. Open research and engineering decisions

Required decisions: exact artifact resolution for the complete in-scope release census; historically available server artifacts; baseline engine patch/JVM; catalog backend driver and supported schema migration; stable source commit for every docs page; which catalog implementations beyond fixture; complete parameter-domain decomposition and first/last release per operation; V3 and V4 support by actor and server; handling unsupported format changes; bounded histories and covering-array strength; concurrency and fault coverage; security/auth, credential-vending and multi-replica topology; resource budget and sharding strategy. Record each in an ADR or research gap ticket with owner/evidence and impact. User has approved V1–V3 adopted format coverage and mandatory V4 experimental testing, not the Spark 3.5 runtime proposal, exact artifact pins, chosen backend, language or breadth of secondary lanes. They are proposals. Do not silently narrow the final project to make implementation easier.

## 9. Definition of handover success

Agents can independently locate the research, load and validate the spec, agree on interfaces and implementation dependencies, implement the same named cases, and classify results with consistent evidence. The handover is intentionally prescriptive about invariants, traceability and no false pass; flexible about framework language and provider. Research is not yet exhaustive, so agents should extend the inventory rather than treat the 342 active rows as a ceiling. The three project outputs remain the Specification, Framework and Findings.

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

The implementation agents must follow [GENERATION_ALGORITHM.md](../phase2/GENERATION_ALGORITHM.md) and reproduce the complete [EX.002 generation trace](../phase2/generation_trace_EX002.json). Also reproduce the [EX.012 mixed-transition trace](../phase2/generation_trace_EX012_dynamic.json), covering both binary upgrades and both rollbacks. This preserves the two missions while expanding required coverage and generation rules. The [design provenance crosswalk](../phase1/DESIGN_REFERENCES.md) links exact upstream source locations to our design decisions; its machine-readable companion is `phase1/design_references.json`. Seven scenario categories retained, with mandatory client rollback and mixed transitions made explicit; real V4 draft testing remains mandatory. The trace is a blocked/unrun illustrative candidate; no artifacts or compatibility are verified.

## Local handover data snapshot

Load [MACHINE_READABLE_INDEX.json](MACHINE_READABLE_INDEX.json). Every active JSON/CSV is copied under `handover/phase1/`, `handover/phase2/` and `handover/scope.json` and checked against canonical package sources by hash. Use the full package root for resolution and validation; do not edit mirrors independently.
