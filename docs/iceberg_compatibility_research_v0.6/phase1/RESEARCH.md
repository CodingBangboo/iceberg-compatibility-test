# Phase 1 — Iceberg domain analysis and operation inventory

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



Research snapshot: 2026-12-13. Version 0.6, research baseline for review. The latest documentation examined identifies Java Iceberg 1.12.0 (released 2026-09-29). All empirical outcomes are untested. This document, the operation inventory, version manifest, fixtures, feature evolution records and source registry jointly constitute Phase 1. They are intentionally not an assertion of complete historical support.

## 1. Research method and scope

We use the official documentation as a surface inventory, the table specification as the normative physical-data contract, engine and release documentation as feature/version evidence, and implementation-specific docs for catalog behavior. For each surface, decompose by behavior, invalid input, persistent representation and parameter choice that changes semantics. A SQL verb is not an adequate coverage unit. Record actor/API, fixture, expected data and metadata, historical evidence, test identifier and applicable scenario families. The operation ID is stable; the implementation may change. An operation variant is a semantic test obligation, not a claim that every engine supports that SQL syntax.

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

Candidate Spark 3.5.x / Scala 2.12 remains unverified; Java client / Apache REST fixture release floor is 1.10.1. Resolve exact client/server artifacts for every in-scope stable release and eligible pinned development build; audit V1–V4 operation capabilities and behavior changes for execution admission, not census exclusion. The [engine support table](https://iceberg.apache.org/multi-engine-support/) can help select a common runtime. Independently resolve artifacts, runtime and persistent backend support. Refresh the complete in-scope stable census as new releases appear, plus eligible pinned V4 builds; alternative catalog implementations require review.

Exclude standalone RCK conformance, performance benchmarking, unrelated Spark operations, other query engines, and production acceptance claims for draft format V4 (require experimental V4 testing separately). Include functional catalog operations and capabilities when they affect actual Spark table outcomes. The direct Java API is relevant only for fixture creation/inspection or explaining Spark behavior; do not make a comprehensive Java API suite a requirement.

## 2. Architecture (D1.1)

The executive system-under-test diagram intentionally shows the compatibility boundary, not detailed data flow:

```mermaid
flowchart TB
  subgraph SUT[System under test]
    direction LR
    A[Iceberg client: Version A] <--> B[Catalog server: Version B]
  end
  A --- I[Supporting infrastructure: Spark · Object storage · Catalog database]
  B --- I
```

The following detailed architecture is explanatory only. FileIO and the other supporting services are not independently versioned test targets.

```mermaid
flowchart LR
  A[Spark + Iceberg client A] -->|REST config, load, commit requirements/updates| C[Versioned REST catalog server]
  B[Spark + Iceberg client B (interaction lane)] -->|REST operations| C
  C -->|Durable namespace and table pointer state| DB[(Catalog database)]
  C -->|FileIO as needed: metadata and purge| S[(S3-compatible object storage)]
  A -->|FileIO: manifests, data and deletes| S
  B -->|FileIO: manifests, data and deletes| S
  V[Independent verifier] -->|Catalog and object observations| C
  V --> S
```

Typical write: client loads table metadata via catalog, reads manifests as needed, plans and writes immutable data/delete files and manifest artifacts, proposes updates and requirements against a base state, server validates and atomically publishes a new metadata pointer via its catalog backend. Exact metadata creation ownership, planning and purge responsibility are implementation/capability dependent. A read resolves the catalog entry and snapshot, plans from metadata, accesses files and applies delete semantics. The REST catalog is not normally a data-plane proxy for every row. A stale client may retain a snapshot until refreshed; cached reads are not automatically a violation of consistency. An unknown response after commit is not equivalent to an aborted transaction. Query execution alone cannot verify persistence, physical representation or history correctness.

State layers:

| Layer | State that survives ordinary binary replacement | Example evidence |
|---|---|---|
| Catalog | namespaces, properties, table/view identity and metadata pointers, implementation DB schema | REST load/list, DB volume ID and migration evidence |
| Table metadata | UUID, format version, schemas/IDs, specs/IDs, sort orders, refs, snapshot graph, properties, statistics | metadata JSON via catalog pointer and independent parsing |
| Warehouse | manifests, manifest lists, data and delete files, statistics and retained metadata | object listing, referenced-object reachability, file type/size/hash where meaningful |
| Client | process-local catalog caches, active reads, Spark session settings, streaming checkpoint persisted outside process | effective config, process instance, checkpoint URI/offsets |
| Test harness | expected row model, captured IDs and times, version pins, run history | immutable run manifest and JSON step trace |

A successful server upgrade must preserve the database **and** warehouse. The current fixture README describes a default file-backed SQLite JDBC catalog under `/tmp`; older docs describe an in-memory catalog. Neither a container-local DB nor an ephemeral catalog can establish an upgrade claim. Explicitly provision a durable backend per release (e.g., a compatible shared JDBC database or a mounted SQLite database with compatible driver and schema). Do not assume one JDBC driver/config works with all tags. Preserve volumes and bucket identity; first demonstrate same-version remove/recreate, not just process restart. A catalog DB schema migration is itself part of server upgrade history. A downgrade that silently restores an older database snapshot is disaster recovery, not downgrade compatibility.

## 3. Version and capability model (D1.3)

Keep distinct: engine runtime and patch, Scala ABI, JVM, Iceberg client artifacts and their digests, catalog implementation/release and underlying Iceberg dependency, backend DB/schema, REST advertised capabilities, FileIO and SDK, table-format version, physical encoding and metadata history. For a non-Java catalog, its own version is not an Iceberg Java release. REST URL v1 does not imply table format V1. Pin versions, never use a floating image.

Format V1 describes analytic tables; V2 introduces delete-file representation; V3 adds more types, defaults, row lineage, DVs and other capabilities. V4 remains under development in the current spec. V1 files remain valid on a V1→V2 upgrade. V3 prohibits writing new position delete files (inherited V2 artifacts still matter), supports DVs; equality deletes have sequence, partition and field-ID semantics. A V3 spec feature is not necessarily implemented by every Spark client release. CoW modifications and MoR delete artifacts are different; do not infer one from a successful SQL command. Format versions must be explicitly chosen, not defaults. Unsupported format downgrades are negative tests rather than upgrade routes.

Version manifest contains all four current in-scope stable release candidates. Candidate release census is based on release index, not verified artifact builds. Resolve every in-scope stable pin; audit V1–V4 capabilities and behavior boundaries without pruning the required census. Historical releases below 1.10.1 are evidence only, never runtime candidates. Exact supported releases, initial feature version, behavior changes, removal, implementation support and format bounds belong in a capability ledger with evidence and test probes. The operation inventory has historical family evidence for 96 variants, but the exact introduction is deliberately null where unresolved. Do not propagate family evidence to all behavioral variants as confirmed support. The full historical release-by-operation audit is an outstanding research task, not an accomplished matrix.

Important documented regression boundaries (see [release notes](https://iceberg.apache.org/releases/)):

- 1.4.0: Spark 3.5 support, MERGE target-only clause and fast-forward procedure. Historical 1.4.0 DDL includes branch/tag creation, replacement and retention; writes include branch writes and MERGE clause order/duplicate-match errors; queries describe append-only incremental scanning.
- 1.5.0: REST/JDBC view support and Spark 3.4/3.5 SQL view support. Exact variants and persistent backend requirements still matter.
- 1.5.1: JDBC V0→V1 schema commit fix; REST client retry changes for 502/504. Both are candidate regression boundaries.
- 1.8.0: Core DV read/write and Spark V3 DV write additions; do not equate these with universal V3 compatibility.
- 1.9.0: version API may report unknown due to build issue, fixed in 1.9.1. Verify resolved artifacts and manifests, not only a runtime string.
- 1.10.1: stops retrying 502/504 to avoid corruption due to self-conflicts. Include response-loss and gateway-error boundaries.
- 1.11.0: Java 11 support removed; Java version must be separately pinned and validated.
- 1.12.0: Spark 3.4 removed, still supports 3.5. Lakekeeper's engine guide documents a server-side purge setting for this client generation; treat purge ownership as negotiated/configured, not a universal rule.

## 4. Operation decomposition (D1.2)

Canonical file `operations.json` (CSV projection for inspection). There are 342 active Spark-target candidate operations across 21 categories (15 other-engine candidates archived); each contains a fixture, proposed target assertion, source URL, expected supported behavior, version evidence status, format candidate, interaction IDs and reserved executable test ID. `source_section` is a search locator, not an independently verified anchor. The machine-readable record is the source of truth. A row's generic global checks do not substitute for the targeted oracle. Target operation can depend on fixture production by a different actor, particularly equality deletes or V3 artifacts. `fixtures.json` contains 37 state recipes. `validate_package.py` checks structural consistency; exact semantic/parameter validation remains open.

Examples of required semantic distinctions:

- Schema: field ID, not name/ordinal, governs historical projection. Rename preserves ID; drop/re-add must not accidentally expose old values. Nested arrays/maps/structs have individual IDs. Map-key shape changes are disallowed by documented Spark DDL. Integer-to-long, float-to-double and same-scale decimal precision widening are distinct; narrowing and nullability tightening require safe rejection. Test old files + new files, not just empty table DDL.
- Partitioning: old and new partition specs must remain readable simultaneously. A partition transform is not a visible column. Dynamic overwrite semantics can change with partition evolution; calculate correct expected result from selected operation and documented current spec, not from an assumed stable partition mapping. Sort order metadata and physical output order are not SQL ORDER BY promises.
- Writes: INSERT values vs select vs DataFrame writer are separate interfaces. MERGE action selection, clause order, null matching, duplicate matches, CoW/MoR, partition-changing updates and failures have different assertions. An identifier field is not an enforced SQL primary key in general. Negative tests must inspect durable state.
- Deletes: logical result must match the reference model; additionally prove actual file representation. Position deletes apply to file positions, equality deletes use field IDs and values (including null), sequence/partition applicability matters. V3 DVs represent positions in a bitmap; no more than one DV per referenced data file in a snapshot. Do not equate an engine's success with producer ability to write equality deletes.
- Snapshots: latest Spark docs specify snapshot schema for snapshot-ID/time/tag reads and current table schema for branch reads. Verify historically. Incremental append scans are not generic CDC. Branch and tag retention protect data from expiry; branch writes should not change main. Snapshot rollback is a table operation, not a binary rollback.
- Maintenance: compare exact row multiset before and after rewrites; protected snapshots/files remain reachable. Orphan cleanup must be isolated and use known safe cutoffs. Physical files left unreferenced after known failed operations may be expected; referenced file deletion is not acceptable. Rewrite-table-path prepares metadata and a list of files to copy; the procedure alone does not perform target copy. Validate staging output and then a separate copy/register/read if testing replication end to end.
- Cross-version interaction: compare typed values, delete applicability, refs and schema behavior when two independently versioned Spark clients operate on the same table. Preserve actor direction and exact version evidence. A Java fixture helper may create otherwise inaccessible physical representations; it is not a target engine.

## 5. Documentation surface audit

| Surface reviewed | Inventory coverage | Remaining granularity / audit obligation |
|---|---|---|
| [Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/) | TABLE, SCHEMA, PART, SORT, REF, VIEW | Every syntax variant and parameter; nested map-key negative, view dialect and API differences; historical evidence for all in-scope releases |
| [Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/) | WRITE, UPDATE, DELETE, MERGE, TYPE | All option value boundaries; schema merge update vs insert semantics; exact Spark-version requirements |
| [Spark queries](https://iceberg.apache.org/docs/latest/spark-queries/) | READ, META, TYPE | All system functions, all metadata table columns, branch/tag syntax and historical schema behavior |
| [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/) | SNAP, MAINT, MIG, CDC | Full parameter domain, invalid combinations, partial progress/retry options and historical signatures |
| [Structured streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/) | STREAM | Async planning, rate limit bounds, microbatch option variations and checkpoint compatibility |
| [Table evolution](https://iceberg.apache.org/docs/latest/evolution/), [spec](https://iceberg.apache.org/spec/) | SCHEMA/PART/FORMAT/TYPE/DELETE | Complete V3 type/transform/encryption/lineage and all normative writer/read rules, independent metadata inspector |
| [Maintenance](https://iceberg.apache.org/docs/latest/maintenance/), [configuration](https://iceberg.apache.org/docs/latest/configuration/) | MAINT/WRITE/CAT | Full property value/default audit; compression, metrics, planning, compatibility flags, failure settings |
| [Java API](https://iceberg.apache.org/docs/latest/api/) | subset shared with Spark and catalog APIs | Only helper operations or Spark-backed catalog behavior; no standalone Java API coverage mandate |
| [REST connection docs](https://iceberg.apache.org/docs/latest/rest-catalog/), [REST OpenAPI](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) | NS, TABLE, CAT, VIEW | Actual endpoint capability per tag, auth/error variations, request/update mappings. RCK conformance not repeated. |
| [Historical 1.4 DDL](https://iceberg.apache.org/docs/1.4.0/spark-ddl/), [writes](https://iceberg.apache.org/docs/1.4.0/spark-writes/), [queries](https://iceberg.apache.org/docs/1.4.0/spark-queries/), [procedures](https://iceberg.apache.org/docs/1.4.0/spark-procedures/) | family-level evidence | Complete per-release diff and tagged upstream regression audit; latest-only documentation must never substitute for historical evidence |

The source registry contains these sources and reference projects. Links use current or historical official pages; freeze downloaded document content/commit hashes in Phase 3 before claiming reproducibility. Source audit is a substantive first pass, not a line-by-line proof of every subsection or property. Any unmapped heading should be either added or explicitly excluded in a future audit revision.

## 6. Five external research tracks and decisions

| Track | Source | Borrow | Do not assume |
|---|---|---|---|
| Granularity | [Doris coverage](https://apache.googlesource.com/doris/+/8e10b235cf030d486b6840cfd64b6218ab515e6d/regression-test/suites/external_table_p0/iceberg/write/ICEBERG_WRITE_P0_COVERAGE.md), [Iceberg Matrix](https://github.com/moomindani/iceberg-matrix) | explicit risks, expected outcomes, fine-grained tests and feature-to-test mapping | their scope is our complete inventory |
| Enumeration | [Cassandra DTest manifest](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/upgrade_manifest.py) | release and transition manifest, constrained generation | Cassandra upgrade restrictions apply to Iceberg |
| Lifecycle | [Cockroach MixedVersion](https://github.com/cockroachdb/cockroach/blob/master/pkg/cmd/roachtest/roachtestutil/mixedversion/README.md) | phase hooks, deterministic seed and trace, workloads in mixed state | a single-server replace constitutes a rolling multi-replica upgrade |
| Distributed architecture | [Kafka system tests](https://apache.googlesource.com/kafka/+/a9565a799f3f87eb1d932b114dde7373748551ac/tests/), [Ducktape](https://github.com/confluentinc/ducktape) | service lifecycle, parameterized version tests, distributed logs and targeted local reruns | full adoption of Ducktape is necessary or best for Docker |
| Iceberg infrastructure | [Lakekeeper developer guide](https://docs.lakekeeper.io/docs/latest/developer-guide/), [engine guide](https://docs.lakekeeper.io/docs/latest/engines/) | Compose overlays, independently pinned engine packages, real storage integration | Lakekeeper's Rust release corresponds to Java Iceberg release |

Research sources were accessed via public documentation and targeted repository files; no upstream project was cloned, built or executed. Some repository directory listings did not open directly; alternate primary documentation and source README pages were used. Patterns are architectural recommendations rather than dependency commitments.

## 7. Phase 1 closure criteria and current status

Delivered: system architecture, 342 active Spark-target candidate operation records, fixture catalog, candidate version census, selected release evidence, source registry and initial document coverage audit. Not closed: independently verified exact first/last version per operation, complete in-scope Spark parameter-domain and relevant helper feasibility audit, and historical artifact resolution. These are explicit gates before asserting exhaustive coverage. A subsequent review can refine or expand the inventory without breaking stable IDs; mark superseded IDs rather than reassign them. Phase 2 model deliberately treats unknown capabilities as unknown.


## Generation algorithm and upstream design provenance (v0.6)

The implementation agents must follow [GENERATION_ALGORITHM.md](../phase2/GENERATION_ALGORITHM.md) and reproduce the complete [EX.002 generation trace](../phase2/generation_trace_EX002.json). Also reproduce the [EX.012 mixed-transition trace](../phase2/generation_trace_EX012_dynamic.json), covering both binary upgrades and both rollbacks. This preserves the two missions while expanding required coverage and generation rules. The [design provenance crosswalk](../phase1/DESIGN_REFERENCES.md) links exact upstream source locations to our design decisions; its machine-readable companion is `phase1/design_references.json`. Seven scenario categories retained, with mandatory client rollback and mixed transitions made explicit; real V4 draft testing remains mandatory. The trace is a blocked/unrun illustrative candidate; no artifacts or compatibility are verified.
