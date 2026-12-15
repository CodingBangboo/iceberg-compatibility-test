# Research closure register

Do not mark Phase 1 or Phase 2 exhaustive until the applicable open items are closed or formally excluded with justification. P0 means must close before making broad coverage claims, not before starting all exploratory prototypes.

| ID | Priority | Gap | Closure evidence |
|---|---|---|---|
| G01 | P0 | Complete release census >=1.10.1, artifact resolution, Spark runtime and catalog implementation (two missions, V1–V3 adopted and V4 experimental coverage approved) | Reviewed format/operation/role evidence, complete release census and exact artifact/backend evidence; `scope.json` fixes mission and format policy |
| G02 | P0 | Full per-release operation capability audit; current exact introductions unresolved | Version-tag docs, release/PR evidence, tagged regression tests, or explicit unknown probe contracts |
| G03 | P0 | Historical server fixture artifact/tag availability and backend schema | Lockfile or documented blocked release; no substitution |
| G04 | P0 | Latest docs heading-to-operation audit at subsection and parameter level | Frozen source heading/option ledger and mapped IDs or exclusion rationale |
| G05 | P0 | Concrete target parameters and fixtures for all 342 active Spark candidates | Typed operation input schema, deterministic data, valid target oracle, reviewed fixture compatibility; include MERGE empty/no-match parameter audit |
| G06 | P0 | Full scenario binding and applicability | Deterministic planner with exact raw/admitted/blocked/excluded counts and reviewed constraints |
| G07 | P0 | Same-engine producer/target history mapping and equality-delete fixture producer | Exact Spark pins, directed same-engine bindings; verified Java helper or blocked fixture |
| G08 | P0 | V1–V3 per-operation capability support and V2/V3 physical representation variants; mandatory V4 draft testing | Separate actor/server/format ledger for all adopted formats, V3 feature and inherited deletes evidence; complete V4 draft implementation/capability ledger, pinned builds, executable cases and explicit gaps outside adopted acceptance |
| G09 | P0 | Independent metadata and delete oracle feasibility | Parser/verifier selection and targeted assertions for field IDs, specs, deletes and refs |
| G10 | P1 | Java API fixture/inspection helper feasibility only | Document helper capabilities or blocked physical state; no standalone Java API test suite |
| G11 | CLOSED-SCOPE | Other engine coverage removed from active scope | Archived candidates in `deferred/`; Spark streaming/CDC still in scope |
| G12 | P1 | Procedure option boundaries and required configuration properties (auth/storage fixed supporting profile) | Parameter domains, default changes, constrained operation interaction coverage; no independent infrastructure matrix |
| G13 | P1 | Catalog backend migration and mandatory guarded server/client rollback and mixed transitions; multi-replica topology only if separately approved | Supported deployment/migration topology, preserved DB proof, guarded downgrade rules |
| G14 | P1 | Coverage strength and history bound | Approved bounded workload and transition domains (provisional six operations/four transitions), every meaningful placement, achieved coverage, excluded histories |
| G15 | P1 | Exact source commits and immutable doc snapshots | Source lock and provenance; latest URLs only as navigation |
| G17 | P0 | Mandatory real V4 experimental lane — not yet audited or executed | `phase2/v4_experimental_requirements.json`: frozen spec/main commits, feature-by-feature audit, operation/fixture/oracle mappings, real pinned V4 vertical slice, full eligible execution and separate reporting; blocked gate if not executable |
| G16 | P1 | Failure injection boundaries and classification | Matched controls, precise known vs unknown commit model, artifact and error evidence |

Note: `G02`–`G05`, `G07`–`G08`, and `G14` are primarily research gaps; artifact builds and implementation can proceed as feasibility probes but do not replace the audit. The handover identifies these explicitly so agents cannot assume unverified constraints or silently erase cases.

**V4 is mandatory:** Phase 3 must deliver both registry-driven extensibility and the real experimental V4 lane. Feature audit, artifact pins, and V4-specific fixtures/validators remain open requirements, not optional scope. Draft results do not count toward adopted acceptance.

**v0.6 P0:** resolve all >=1.10.1 client/server artifacts; audit each V1–V4 pairing, request reachability, operation preconditions/effects and explicit/implicit format evolution; implement persistent workloads and all four binary transition types with bounded placements and mixed paths. Run official quickstart Compose first; real V4 and rollback evidence remain open.
