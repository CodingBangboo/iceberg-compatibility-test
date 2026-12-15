# Scenario generation algorithm — normative planner elaboration

**Scope authority:** the approved [v0.6 deck](../deck/iceberg_compatibility_framework_plan_v0.6.pdf) governs scope. The package elaborates the deck; report and reconcile any disagreement in favor of the deck. Do not treat inherited examples, implementation choices or historical research as competing requirements.


## Provenance and adaptation

Cassandra DTest's `VersionMeta` describes a software version and constraints; `MANIFEST` maps origins to candidate destinations. `build_upgrade_pairs()` applies selection, defined-version, protocol and current-family checks, yielding upgrade paths. Its CQL suite reuses workloads with upgrade paths. See [manifest](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/upgrade_manifest.py) and [CQL tests](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/cql_tests.py). Our planner borrows the manifest → path → reusable workload pattern; it is not Cassandra's algorithm verbatim. Do not copy Cassandra's allowed paths or protocol filters. Iceberg has two independent binary axes plus a table-format capability dimension. Unknown, infeasible, excluded and safe-negative obligations must be visible, not silently skipped. No upstream code is imported.

## Inputs, output and ordering

- `scope.json` and `scenario_type_mapping.json`: seven approved types, two missions, separate extension/interaction lanes; diagonal and restart controls remain required.
- `version_manifest.json` + resolved lockfile: all in-scope client and server releases and independently resolved artifacts, exact digests/source commits, capability ledger and controlled infrastructure. No fixed release count. Sort releases semantically; draft commits use explicit reviewed ancestry/order, never lexical SHA order. The manifest records candidate transitions and evidence (supported/known unsupported/unknown), not a compatibility verdict.
- `format_registry.json`: required V1–V3 and required experimental V4, separate lanes; format-independent operations may bind N/A. V4 audit/real execution gates remain mandatory.
- `operations.json`, `fixtures.json`, `scenario_catalog.json`, `scenario_templates.json`, `interactions.json`: operation variants, admissible parameters, setup prerequisites, histories, action skeletons and expected invariants.
- Output: immutable ordered plans plus complete obligation ledger, traceability and coverage denominators. Actual execution results are separate. The 1,412 existing records are unbound seeds, not the fully expanded matrix; templates and curated histories also generate obligations beyond those seeds.

## Deterministic algorithm (v0.6)

```text
C = stable_release_census(minimum="1.10.1") + eligible_pinned_client_main_builds
S = stable_release_census(minimum="1.10.1") + eligible_pinned_server_main_builds
F = registry.required_adopted_and_experimental_formats()  # currently [1,2,3,4]; register before capability gates
E = directed_single_component_edges(C,S)  # all 4 types; adjacent + skip
for c,s,f in product(C,S,F):
    register_configuration(c,s,f)
    for operation in inventory: register_atomic_obligation(c,s,f,operation)
    for workload in bounded_state_aware_sequences(f, preconditions, effects):
        register_stateful_obligation(c,s,f,workload)
        for path in bounded_walks(E,start=(c,s),max_transitions=reviewed_bounds.max_binary_transitions):
            for placements in ordered_meaningful_boundaries(workload,path):
                register_dynamic_obligation(c,s,f,workload,path,placements)
# Also generate coexistence, before/after comparison, restart and matched controls.
for raw in obligations_in_stable_order():
    simulate_expected_state_and_validate_each_action_and_edge(raw)
    resolve_artifact_pins_and_capability_evidence(raw)
    if feasible_supported_or_evidenced_safe_negative(raw):
        compile_ordered_plan_with_request_and_state_oracles(raw)
        emit_or_link_canonical_case_id(raw)
    else: retain_blocked_or_excluded_reason(raw)
    record_ledger(raw)  # never silently drop V4 or local rejection
```

Cassandra supplies manifest/path/workload reuse, not the stateful workload algorithm. The bounded state-aware planner is our adaptation: operation preconditions/effects, format-specific capabilities, model state and ordered transition placement. All four transition directions are mandatory, including direct reverse and upgrade/rollback loops, both mixed orders and repeated edges. See `workload_transition_contract.json` for finite defaults and state model. A client-local rejection cannot prove server support; correlate catalog requests, responses and commit outcome. For data-plane actions with no catalog request, state why. V4 remains mandatory experimental with real pinned main and separate results. Keep every stable C×S×V4 obligation even if unavailable. Preserve same table and volumes; client replacement restarts process, server replacement retains client where applicable. Format evolution is explicit unless documented behavior mandates otherwise. No in-flight transaction interruption implied by between-operation transitions; fault injection remains separate. Every raw obligation has reason and ID; only exact complete plan duplicates collapse.

## Constraint and identity contract

Check structural applicability, format and mode, fixture construction and producer provenance, exact artifact resolution, persistent backend transition, operation capability at each phase, session and control feasibility, and the expected oracle. Check order must be deterministic; store all relevant reasons. Use the canonical status taxonomy in `correctness_verdicts.json`. An unverified support contract cannot yield a positive or safe-negative pass. The coverage ledger retains raw candidate IDs, reason/evidence, admitted case ID (nullable), controls, lane, and operation/scenario/test IDs. Stable bound case ID: readable template/operation prefix + SHA-256 of UTF-8 canonical JSON (sorted keys, compact separators, ordered arrays, no timestamps or ephemeral names; normalized typed values). Include exact binary pins/digests, format, fixture, parameters, actor/session, ordered history/transitions, fault seed if relevant, oracle and controlled profile. No final ID until pins and ordered plan are resolved. Different histories or transition order cannot collapse even with identical endpoint versions.

## Worked trace: EX.002

See `generation_trace_EX002.json` for source → operation ID → seed → version path → binding → gate decisions → conditional execution plan → oracle → controls. The two illustrative client and server candidates 1.10.1 and 1.12.0 yield four ordered static configurations and two fixed-client forward paths before format/operation expansion. Select C=1.10.1, S=1.10.1→1.12.0, V2, `base`, `WRITE.insert_values`, `TPL.SERVER`, retained session. This is a real inventory entry, but artifact availability and exact capabilities have not been verified. It is blocked on evidence, not an executed compatibility finding. The full conditional plan creates four rows in two commits, captures state, replaces only the server, proves persistence before mutation, appends the fifth row and independently verifies all five rows, snapshot ancestry, identity, reachability and commit behavior. A fresh session and same-pin restart are separate linked plans, as are applicable diagonal controls.

## Planner acceptance tests (mandatory handover)

1. Tiny illustrative manifest C={a,b}, S={a,b}: 4 ordered static configurations, 16 release-format obligations, 2 edges per transition direction, 8 total directed edges, 32 initial-format edge obligations before operation/placement expansion. Three releases yield adjacent and skipped paths. Four stable releases yield 64 configuration-format obligations and 384 edge-format obligations (96 per direction). Test exact set equality, not just counts. These are obligations, not results.
2. For one applicable operation/format/fixture, repeat generation with reordered input records; canonical IDs and ledger counts must be identical. Change session or transition order and IDs must differ. Preserve reason and nullable bound ID for blocked or excluded combinations.
3. Unknown capability remains blocked; known safe unsupported produces a negative obligation, not a supported-pass. Missing artifacts and impossible fixtures retain explicit reasons. A reported pass requires runtime evidence.
4. Reproduce EX.002's trace and expected typed rows, pre-mutation durability check, independent oracle, fresh-session variant and linked controls. Never mark it executable with unresolved digests. Once resolved, final case ID is stable and actual results remain separate.
5. V4 uses the same planner, real pinned development artifacts and independent experimental ledger; a synthetic registry test is insufficient. Preserve draft feature evidence, unknowns and gaps; no fixed format cap.
6. Compare all raw, admitted, blocked, excluded, and linked/deduplicated obligations against the reviewed denominator. No silent removal or collapsing by endpoints. Extensions are mandatory separately reported delivery obligations.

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

### Additional planner acceptance
For four stable releases, 16 ordered pairs × 4 formats = 64 configuration obligations. Each transition direction has 4 × choose(4,2) = 24 raw edges (96 total; 384 initial-format edge obligations). For a four-operation workload, three internal boundaries yield 1,152 raw single-edge placements before applicability, not final test count. Verify each direction, reverse and skip paths, mixed order, distinct placement IDs, V4 blockers, client-local rejection attribution, persistent state and exact format evolution. Reproduce EX.012 trace as a blocked candidate until capabilities and pins are resolved.
