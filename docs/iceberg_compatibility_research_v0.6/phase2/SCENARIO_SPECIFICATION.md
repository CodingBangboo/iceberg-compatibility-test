# Phase 2 — Scenario model and coverage specification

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



Version 0.6 | 2026-12-13 | Research specification, not empirical findings.

## 1. Formal model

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


A scenario is an ordered execution plan, not a pair of versions. Define S = (environment, actors, initial state, action sequence, expected observations, coverage obligations). Environment includes catalog implementation and backend schema, server binary, engine/client/Scala/JVM/FileIO pins, storage identity, auth and cache profile. Actors have independent runtime pins, session/process lifetimes and roles (producer, target, verifier). Initial state contains catalog entries, table UUID, format, schemas, specs, refs, snapshot history, physical files and independent logical model. Actions include user operations, capture, assertion, component start/stop/replace, refresh, barrier, fault, recovery and teardown. An upgrade modifies software environment, not the table format unless an explicit action does so. A target operation has fixture requirements and applicable capability/format constraints. Exact versions are bindings of a template, not separate hand-written tests.

Each case has a stable ID derived from template ID, operation/interaction ID and canonical serialized ordered binding (include full versions, state fixture, options, actors, step order, fault boundary and seed). Use deterministic hash of canonical JSON plus readable prefix. Do not hash timestamps or random container names. Preserve original generated plan and actual event trace separately. Never deduplicate by final environment alone: same endpoints reached through different histories can differ. Distinguish target fixture from history fixture (curated interactions may produce target prerequisites themselves).

State dimensions to model explicitly:

| Axis | Values / rationale |
|---|---|
| Client/server version | Independently ordered release sets; diagonal controls; old→new and new→old |
| Actor engine | Spark only; independently pinned Iceberg clients, directed producer/target and session lifetimes |
| Table format | V1/V2/V3 required coverage (support verified per binding); V4 required experimental (pinned main, evidence-gated bindings); V1→V2 and V2→V3 edges, older-reader challenge; N/A for non-table operations |
| Data/metadata history | Empty, populated, multi-snapshot, multiple schemas/specs, refs, staged changes, expired snapshots, actual delete artifacts, imported data, streaming checkpoints |
| File format | Parquet baseline, Avro and ORC separate where applicable |
| Operation mode | SQL/DataFrame/API, CoW/MoR, isolation policy, overwrite mode, caching, configuration flags |
| Transition | No change, same-version recreate, server upgrade; extensions: client upgrade, both orders, multi-hop, guarded server downgrade, live old client vs restarted client |
| Event order | Pre-upgrade operation vs post-upgrade operation; write on intermediate mixed state; conflicts/barriers; failure before/after commit |

The state space is unbounded if arbitrary histories, inputs, or concurrency schedules are allowed. Exhaustiveness is a claim only relative to a versioned coverage contract. Record scope, admitted and excluded bindings, bounded history length and exact denominators. Keep full release matrix for core pairs; do not use pairwise sampling to replace the central research question.

## 2. Deliverable D2.2 — Scenario catalog and generation

The active inventory contains 342 Spark-target operation candidates, 17 templates, 44 curated interactions and 1,412 unbound scenario records: 342 static, 342 server-only upgrade, 342 client-upgrade extension, 342 Spark coexistence interaction, and 44 curated history cases. The latter two per-operation sets are candidate obligations, not proof that every operation admits a two-actor or client-replacement binding. 684 direct primary-mission records precede history/interaction bindings. The remaining templates (both orders, server rollback, restarts, fault, format, static historical producer, concurrency) generate further cases only through their explicit template rules. Eleven illustrative plans are in `example_scenarios.json`; none has run. `traceability.csv` maps all active records to reserved test IDs. `deferred/` is archival only. No record is a result.

| Classification | Templates | Policy |
|---|---|---|
| Cross-version core | STATIC | Full directed C × S grid, including diagonals |
| Server-upgrade core | SERVER | All declared forward S0→S1 edges at each fixed C; retained and fresh-session variants |
| Required controls | SERVER-RESTART, CLIENT-RESTART | Same-pin persistence and cache/session controls; not extra missions |
| Cross-version interaction | STATIC-HISTORY, COEXIST | Different Spark client releases on shared state; ordered producer/consumer and coexistence, reverse direction when applicable |
| Upgrade extensions | CLIENT, CLIENT-ROLLBACK, MIXED-TRANSITIONS, BOTH-SERVER-FIRST, BOTH-CLIENT-FIRST, ROLLBACK-NOWRITE, ROLLBACK-WRITE | Mandatory separate plan and coverage; no conflation with core verdict |
| Supporting dimensions | FORMAT, CONCURRENT, FAULT, INTERACTION | Bind to core or extension by actual transition; never a third mission |

### Deterministic generation policy

1. Start with all required V1–V4 format-specific operation obligations, and resolve all in-scope independent client/server pins and exact artifact digests. Resolve one controlled infrastructure profile for matched cases; do not enumerate independent FileIO, Spark, backend or storage releases. Construct version/capability evidence ledger by operation, actor, server, format, parameters and backend. SemVer-sort releases. Never infer unsupported from missing evidence; retain unknown, blocked, and explicit exclusions.
2. For every in-scope ordered C,S pair (both mismatch directions and same-version), register each table operation across all four formats before gating; bind fixture, options, and oracle. For unsupported documented contracts generate safe-negative obligations when feasible. Keep both raw and admitted counts. Fixtures normally use target Spark actor; a specialized pinned Java helper may create physical state if needed, but never substitute for the Spark target.
3. At every fixed C enumerate every in-scope increasing S0,S1 pair, adjacent and skipped. Generate before/after comparison and continuous workload variants. At each meaningful boundary run prefix at C,S0, capture initial state, replace only catalog server, prove DB and warehouse identity and state preservation before new mutation, resume suffix using C and independently verify every action. Run same-version restart control; distinguish retained old client session from fresh session on identical C. If setup or upgrade fails compare matched control before classifying. No table-format upgrade is implied.
4. For Spark cross-version interactions bind distinct producer and target releases in both directions on fixed server; record state provenance, explicit refresh and session lifetime. Coexistence requires two live Spark actors. No cross-engine adapter or independent engine acceptance gate. An independently computed row model and metadata/object inspection provide oracle independence.
5. At every fixed S enumerate all distinct directed client edges; at every fixed C enumerate all reverse server edges. Require client-only upgrades/rollbacks, mixed paths in both orders and directions, loops, and guarded server rollbacks as mandatory extension lanes. Insert each edge at every meaningful boundary; validate intermediate state, resume the same workload, preserve committed state; rollback must never restore a database snapshot and call it software compatibility.
6. Include curated in-scope histories and generate ordered mutation/target pairs where preconditions hold. Place all four binary transition types between history steps when meaningful; deduplicate only identical canonical full plans; do not collapse distinct histories. Proposed bound: six semantic operations and four binary transitions; extended sequences, secondary configurations, concurrency and failure injection use approved risk-based bounds. Table-format changes are user operations, not software upgrade axes.
7. Validate and count plan obligations before execution: raw, admitted, expected-negative, blocked, excluded, deferred, unresolved. Keep stable case IDs and immutable ordered plan; record results separately. Shard rather than silently drop cases. `scope.json` encodes the deck’s lane classification. Core and extension planning reuse one generic transition executor.

### Matrix counts and execution strategy

For N_C in-scope clients and N_S in-scope servers: static N_C × N_S × 4 initial formats. Server upgrade and rollback each have N_C × choose(N_S,2) directed edges; client upgrade and rollback each have N_S × choose(N_C,2). Multiply by four initial formats and meaningful placement choices, then expand operations and workloads. For four stable releases: 64 raw configuration obligations and 384 raw single-edge initial-format obligations. Mixed paths require ordered bounded walk enumeration; do not collapse by endpoints. Report all raw, admitted, blocked and executed counts. Extensions are mandatory separately reported delivery obligations.

Smoke: oldest/newest pins, both mismatch directions and diagonals, one server transition plus restart control. Core: full in-scope static grid and forward server edges for each fixed client, all admitted in-scope operation obligations. Include every in-scope patch release. All reverse server edges and both client directions, mixed paths and interactions are mandatory separately planned lanes; smoke coverage is not final acceptance. Exact artifact pins and secondary bounds remain subject to review; required V1–V4 coverage is not optional. Avoid using pairwise sampling to reduce the primary matrix.

## 3. Correctness specification (D2.4)

A case passes only if both operation result and expected invariants hold. No version combination gets an aggregate compatible label merely because a handshake or simple SELECT works. Independently record transport/service readiness, semantic operation outcome, data oracle, metadata oracle, durability oracle and scope. Expected behavior is derived from version-specific documented or reviewed contracts, not the observed implementation; a failed baseline cannot automatically prove unsupported capability.

| Invariant | Concrete assertion and cautions |
|---|---|
| GLOBAL.IDENTITY | UUID and identifier mapping retained across ordinary upgrade; explicit create/drop/replace/rename use operation-specific identity rules. Do not require unchanged metadata pointer after valid commit. |
| GLOBAL.REACHABILITY | All objects required by current and protected snapshots/refs exist; metadata graph is internally consistent. Exclude intentionally expired/removed references and explicit purge targets. |
| GLOBAL.NO_COMMIT_ON_REJECTION | For known pre-commit semantic failure: no visible partial table state, no extra committed rows, relevant catalog pointer/refs unchanged; unreferenced files may remain. Not for ambiguous network failures. |
| GLOBAL.NO_CORRUPTION | Table and catalog remain readable by a known-capable independent verifier and protected state remains intact; expected logical state unchanged if rejected before commit. |
| Rows | Typed multiset with duplicates, null vs missing, decimal precision, timestamps, binary, NaN policy, nested types. SQL ORDER BY only if order required. Expected rows computed without relying on same Iceberg code path. |
| Schema/spec/order | Match stable field/source IDs, uniqueness, types, nullability, spec IDs and transforms; preserve old generations; check relevant sort IDs. |
| Snapshots/refs | Capture runtime IDs, parent relationships, branch heads, tag target, history and retention. Do not assume fixed snapshot IDs or a snapshot on every no-op. |
| Delete semantics | Verify actual file content/type, applicability, sequence rules and visible rows, never just table properties. For V3 verify DV/inherited files distinctly. |
| Atomicity | Successful commit visible as a complete change; known rejection leaves prior state. For multi-table commit verify all or none if supported. |
| Concurrency | Both acknowledged non-conflicting writes retained; conflicting operations must produce allowed serial outcome or documented conflict. Model isolation policy; do not require every conflict to reject. |
| Unknown commit | Reconcile current and historical committed metadata and unique operation marker before retry/cleanup; report unknown if cannot establish outcome. |
| Persistence | After server replace prove same storage identity, catalog entry and UUID, original data/snapshot graph/namespace properties. Compare before any new mutation. |
| Streaming | Finite source with unique markers, checkpoint state preserved, offsets/epochs reconcile; distinguish documented replay semantics from data duplication. |
| Cleanup | Never delete another run's objects. For orphan/expiry tests check live and protected references; assert selected expected deletions, not all warehouse files. |

Oracle fixture base: `(id,p,v,note) = (1,a,10,x), (2,a,20,null), (3,b,30,z), (4,b,40,w)`. IDs may be duplicated on purpose (Iceberg identifier is not a general uniqueness constraint). Use explicit deterministic rows and parameterized SQL rendering. For targeted operation use an independent expected-model transformation; inspect metadata via catalog plus independent JSON/manifest reader as appropriate. Independent verification should avoid sharing the same code path under test where feasible. Compare logical equivalence, not binary equality of manifests or arbitrary file names/counts. For retention use deterministic snapshot IDs/cutoffs and explicit test clock or reliable time handling; avoid sleeps used as correctness assertions.

### Operation-to-verdict workflow (Slide 19)

Example: execute `INSERT INTO` with an old Spark Iceberg client against a new catalog server. Compute the expected outcome independently before execution, then compare expected and actual results using applicable operation-specific assertions.

| Check | Example |
|---|---|
| Data | Expected inserted rows are present |
| Metadata | Expected snapshot is committed correctly |
| Transactions | Complete commit, or expected rejection without forbidden committed changes |
| Durability | Required table/catalog state and reachable objects are preserved; after upgrade, verify before new mutation |

**Pass:** expected outcome and all required assertions hold. **Fail:** unexpected compatibility or correctness result. **Inconclusive:** executed case lacks sufficient evidence. A correctly rejected unsupported operation may pass its test but must never be counted as supported. Blocked, not-run and not-applicable obligations stay separate in the coverage ledger, not executed verdicts. These four checks are correctness assertions, not additional independent compatibility axes.

Use `phase2/correctness_verdicts.json` for the presentation grouping; retain the detailed canonical statuses and evidence in the Phase 2 specification. Do not replace them with three coarse statuses. Use independent oracles and matched controls where feasible, and reconcile ambiguous commits before retry. The example is illustrative, not an executed result.

### Classification

| Status | Definition |
|---|---|
| PASS_SUPPORTED | Documented/admitted operation succeeds and all required assertions pass |
| PASS_EXPECTED_REJECTION | Precisely expected rejection type/semantics and no forbidden state mutation; not reported as supported |
| FAIL_COMPATIBILITY | Unexpected rejection of supported behavior or incompatible version transition with valid baseline |
| FAIL_CORRECTNESS | Wrong rows, schema/history, physical representation, lost update or corruption; prioritize even if operation returned success |
| FAIL_UNSAFE_REJECTION | Rejection with forbidden committed mutation, destructive cleanup or corruption |
| BLOCKED_ARTIFACT | Required image/JAR/build absent or cannot be resolved |
| BLOCKED_CAPABILITY_UNKNOWN | Contract or probe insufficient; no conclusion about support |
| BLOCKED_FIXTURE | Fixture or same-version control invalid, no compatibility conclusion |
| INCONCLUSIVE_INFRA | Environment or network failure not intentionally injected; test did not establish contract |
| INCONCLUSIVE_COMMIT | Durable commit status cannot be reconciled; preserve artifacts |
| NOT_APPLICABLE | Proven incompatible preconditions/engine interface; evidence and reason required |
| NOT_RUN | Obligation not yet executed; never displayed as pass |

If setup itself exposes compatibility issue, identify it as a separately named setup operation and compare its same-version control. Unexpected server startup after upgrade with preserved state may be a valid incompatibility finding, not always infrastructure failure. Require evidence from matched restart/control and exact artifact pins before classification. Never treat unknown feature support as expected rejection automatically. A known unsupported behavior that unexpectedly succeeds may indicate capability ledger drift; verify correctness and update evidence before grading. Version-matrix visualization must distinguish supported success, safe rejection, actual failures, and unknown/unrun.

## 4. Coverage specification (D2.3)

Maintain denominators as sets of stable obligation IDs, not test function count. Measure separately:

| Coverage | Numerator / denominator | Gate |
|---|---|---|
| Documentation | reviewed in-scope headings mapped or explicitly excluded / identified in-scope headings | all headings reviewed; current audit partial |
| Operation | operations with executable targeted oracle / admitted operation IDs | 100% or explicit approved exclusions |
| Capability evidence | resolved actor/release/server/format feature contracts / relevant capability keys | unknown explicitly recorded, not assumed |
| Static version | pairs with required operation-format obligations executed / eligible required pairs and obligations | full directed grid for declared release set |
| Server upgrade | fixed-client server-transition/operation/state obligations executed / admitted obligations | all declared forward server edges; separate retained and fresh client sessions |
| Upgrade extensions | admitted extension obligations executed / admitted extension obligations | separate denominator; not a primary gate |
| History / interaction | state predicates and ordered pairs exercised / declared feasible predicates and pair obligations | curated interactions plus generated bounded set |
| Spark cross-version interactions | directed Spark producer/target obligations executed / admitted bindings | both directions within declared interaction scope |
| Negative | required invalid/unsupported cases with safe-state evidence / declared negative obligations | separate from positive pass rate |
| Reproduction | cases with full pins/trace/artifacts / executed cases | 100% |

A case counts as executed when reached target and required oracle observations, not when a container started. Record both coverage and pass rates; blocked/unknown/excluded are visible and denominators for raw and admitted sets are separately published. If a configuration cannot execute due to artifact absence, record the missing evidence instead of reducing denominator without trace. Report achieved ordered-pair/secondary t-way coverage and constraints. Include an auditable explanation for every exclusion (out-of-scope, unsupported, impossible state, budget-deferred, artifact blocked). Do not claim arbitrary history exhaustiveness.

## 5. Core risk matrix and validation

For every high-risk interaction in `interactions.json`, execute matched control where possible, preserve pre-state, introduce transition at meaningful boundary, perform target operation and compare logical/physical invariants. Examples: rename→upgrade→read, V1 files→format upgrade→MoR write→old reader, equality deletes→new same-key append, tagged snapshot→expiry, partition change→overwrite, server swap→old client refresh, concurrent commit→response loss, old Spark append→new Spark read/modify. In the upgrade-extension lane, server-first and client-first are separate obligations. Upgrade with no new writes and rollback after new-format writes are distinct. A multi-server rolling upgrade requires a catalog deployment that actually supports shared backend/rolling process semantics; do not pretend a single-container replacement is rolling. Add that as extension with real topology and supported migrations.

## 6. Outstanding decisions and closure

Completed model, candidate inventory mapping, templates, 44 interactions, coverage contract, assertion taxonomy, and illustrative plans. Not completed: full per-release capability audit, exact schema of each operation's parameters, full feature/config option domain, validated feasibility of all generated histories, complete Spark operation/parameter inventory, generated exhaustive bound case list, executable adapter bindings and empirical results. The research has been structured so these gaps cannot become implicit passes. Phase 2 is an implementation-ready draft of the architecture and candidate universe, not a completed proof of exhaustiveness. Close research gaps in parallel with minimal environment feasibility work; block broad coverage claims until reviewed. Phase 3 can begin adapter prototyping from the explicit examples while maintaining open research tickets.


## Generation algorithm and upstream design provenance (v0.6)

The implementation agents must follow [GENERATION_ALGORITHM.md](../phase2/GENERATION_ALGORITHM.md) and reproduce the complete [EX.002 generation trace](../phase2/generation_trace_EX002.json). Also reproduce the [EX.012 mixed-transition trace](../phase2/generation_trace_EX012_dynamic.json), covering both binary upgrades and both rollbacks. This preserves the two missions while expanding required coverage and generation rules. The [design provenance crosswalk](../phase1/DESIGN_REFERENCES.md) links exact upstream source locations to our design decisions; its machine-readable companion is `phase1/design_references.json`. Seven scenario categories retained, with mandatory client rollback and mixed transitions made explicit; real V4 draft testing remains mandatory. The trace is a blocked/unrun illustrative candidate; no artifacts or compatibility are verified.
