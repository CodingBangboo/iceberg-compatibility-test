# Phase 3 implementation addendum: hybrid workload generation

**Baseline:** audited v0.6, Apache Iceberg Compatibility Testing Framework  
**Audience:** coding agent implementing the existing Phase 3 prototype  
**Purpose:** make the planner's stateful workload generation and binary transition placement concrete and testable.  
**Status:** implementation instructions and proposed engineering defaults, not a report of executed tests.

## 0. Instructions to the coding agent

Read this document together with the authoritative v0.6 deck and the audited research package, especially `phase2/GENERATION_ALGORITHM.md`, `phase2/SCENARIO_SPECIFICATION.md`, `phase2/workload_transition_contract.json`, `phase2/scenario_type_mapping.json`, `phase2/correctness_verdicts.json`, `phase2/v4_experimental_requirements.json`, `handover/IMPLEMENTATION_HANDOVER.md`, and `handover/AGENT_START_PROMPT.md`. The deck remains the source of truth for scope. This addendum elaborates the algorithm; it does not supersede the approved missions, change the gate numbering, or relax any acceptance criteria.

Inspect the existing repository, planner, executor, state model, schemas, lockfile, operation adapters, tests and Docker Compose lifecycle before editing. Reuse existing interfaces and identifiers where possible. The original Quickstart-first and Docker Compose delivery requirements remain in force. Do not replace working infrastructure or create a second framework. Keep the changes simple, deterministic and modular. If a proposed interface below conflicts with the existing implementation, adapt its shape while preserving its semantics. Report conflicts with the deck rather than silently changing scope.

Implement the **generation machinery and representative end-to-end proof** in Phase 3. Do not implement the complete 342-operation inventory, exhaust the full workload search space, or run the full compatibility campaign in this phase. All existing operation IDs must nevertheless be visible in the coverage ledger, including operations whose adapter has not yet been implemented. Existing V4 gates are already present in the project; preserve them without adding a duplicate gate.

## 1. What the generator is responsible for

One reusable operation inventory feeds three suites, not three separate handwritten test harnesses.

| Suite | Generation mechanism | Release behavior | State lifetime |
|---|---|---|---|
| Atomic | Cartesian product of configuration and operation variant domains | Fixed client/server | Isolated, disposable fixture; state retained for assertions |
| Stateful | Curated workload seeds plus bounded state-space exploration | Fixed client/server | Same evolving logical table throughout workload |
| Dynamic | Bounded binary-transition walks and constrained interleaving with stateful workloads | Client and/or server changes | Same table, catalog database and warehouse across replacements |

A workload is an ordered sequence of semantic operations and parameter bindings. A scenario plan adds actor assignments, exact release/build bindings, fixtures, transition placement, expected outcomes, assertions and linked controls. The generator emits plans and coverage obligations; the executor produces observations and verdicts. A generated case is not a passed test.

```mermaid
flowchart TD
    A[Release manifest and format registry] --> B[Ordered release pairs and directed transition graph]
    C[Operation inventory and state contract] --> D[Curated workload seeds]
    C --> E[Bounded state-space exploration]
    D --> F[Unified workload pool]
    E --> F
    C --> G[Atomic operation candidates]
    B --> H[Bind configurations and initial formats]
    G --> H
    F --> H
    H --> I[Stateful candidates and dynamic transition interleavings]
    I --> J[Register obligations and evaluate stepwise constraints]
    J --> K[Admitted positive or safe-negative plans]
    J --> L[Blocked or inapplicable obligations with evidence]
    K --> M[Shared executor and independent oracles]
    K --> N[Coverage ledger and stable plan IDs]
    L --> N
    M --> O[Actual results and execution traces]
```

The Cassandra DTest inspiration is manifest-driven path enumeration and reusable workload binding, not the tree traversal algorithm itself. The latter is our proposed model-based workload extension. See upstream [upgrade_manifest.py](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/upgrade_manifest.py) and [cql_tests.py](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/cql_tests.py), plus `phase1/DESIGN_REFERENCES.md` in the package. Do not import Cassandra's version or protocol restrictions into Iceberg.

## 2. Gate ownership and Phase 3 completion criteria

Keep the user's existing ten gates and existing separate V4 criteria. The following are additions/clarifications to the current acceptance tests, not replacements for them.

| Gate | Responsibilities introduced or clarified by this addendum | Minimum Phase 3 evidence |
|---|---|---|
| 1 — Spec validation | Expand planner to atomic enumeration, curated loading, bounded workload generation, constraint classification, transition placement planning, coverage ledger | Small deterministic branching search; automatically generated and curated plans; every inventory operation visible; unresolved combinations retained; synthetic planner count tests |
| 2 — Version independence | Consume independently attested client/server pins; bind all initial formats before gating | Existing 2×2 prototype, both diagonals; actual pins verified; metadata oracle still required as specified in current gate |
| 3 — Persistence | Same-table workload state across steps and replacements | Verify UUID, namespace properties, snapshot history, logical data and persistent volume identity where applicable; empty-volume negative control detects state loss |
| 4 — Server-only upgrade | Execute generated mid-workload server upgrades | At least two distinct meaningful placements in a representative workload; same client and persistent state; verify before suffix mutation |
| 5 — Upgrade extensions | Execute client upgrade/rollback, server rollback and mixed transition paths | Representative all-four-direction cases, direct reverse and upgrade-then-rollback paths, both mixed orders, and at least two meaningful placement variants; guard unsafe transitions and report blockers |
| 6 — Spark cross-version interactions | Actor-aware state and shared workload execution | Two live independently pinned Spark actors operate on the same table with explicit roles; preserve actor provenance; do not confuse actor alternation with binary replacement |
| 7 — Operation granularity | Reusable typed parameters, preconditions, effects, request evidence and independent oracles | Eight existing representative behaviors plus mutation test; add minimal setup/verification helpers where required. No requirement to implement all 342 adapters in Phase 3 |
| 8 — Physical state coverage | Physical artifact state and operation-specific evidence | Actual position/equality delete or DV representation where admitted; unresolved fixtures block individually |
| 9 — Failure semantics | Expected rejection and unknown-commit state propagation | Existing conflict, precommit failure, response-loss and reconciliation tests; a blocked/ambiguous prefix cannot lead to a falsely successful suffix |
| 10 — Reproducibility | Deterministic traversal, canonical identity, immutable plans, replay | Repeat under reordered inputs; stable IDs/ledger; distinct history and placement IDs; clean-machine replay and credential redaction |
| Existing V4 criteria | Use the same planner/registry for real V4 and synthetic future-format extensibility | Keep existing mandatory real V4 vertical slice, separate draft findings and explicit blockers; synthetic format test does not replace real V4 evidence |

Gate 1 owns generation; Gates 4–5 own actual binary transition execution. Gate 7 provides the semantic interface that Gate 1 consumes. A pure planner test cannot close an executor gate, and a handwritten SQL demo cannot close the workload-generation requirement.

## 3. Input and output contracts

### 3.1 Inputs

- **Release manifest:** independent software release/build IDs for client and server; minimum stable release 1.10.1, plus approved pinned development builds at/above the floor. Keep all in-scope releases in the full coverage census; Phase 3 may use the existing 2×2 runtime subset for prototype execution.
- **Format registry:** V1, V2, V3 and mandatory experimental V4; future IDs extensible. A binary release is not a table format. Register the required release-format matrix before gating. Non-table operations may be format N/A, with explicit reason and separate denominator.
- **Operation registry:** existing operation IDs and adapter readiness; typed parameter domains, structural preconditions, expected semantic effects, supported/unsupported/unknown capability evidence, fixture requirements, independent oracle definitions.
- **Fixture registry:** initial state recipes with producer provenance and deterministic expected state. Start from an empty catalog or an explicitly seeded fixture, not only from one root.
- **Curated histories:** existing 44 interaction records and reviewed workload patterns. Load them as declared seeds with traceable IDs; do not assume every existing interaction is a valid sequential same-table workload without checking its actor, fixture and concurrency requirements.
- **Policy:** finite parameter domains, workload and transition limits, scenario templates, coverage goals, deterministic order, execution admission rules and reporting taxonomy.

### 3.2 Outputs

Use existing plan/ledger schemas where available. At minimum expose:

- Candidate obligation ID, operation/interaction IDs, source/template/scenario classification, generation provenance (atomic, curated, search), coverage tags, initial and evolving table format, actor/session assignments.
- Ordered semantic operations, parameter bindings, predicted state checkpoints, release path, binary transition placements and required controls.
- Exact pins and infrastructure profile for admitted plans; nullable bound case ID for unresolved candidates; evidence/reasons for nonadmission.
- Separate planning/admission status and runtime result; immutable plan plus actual execution trace; coverage counters by operation, format, release pair, transition direction, mode and pattern.

An operation without an adapter is a Phase 4 implementation gap, not an unsupported Iceberg feature. Record readiness separately (or use an existing compatible planner-gap field); do not invent a passing runtime verdict for it. Preserve canonical runtime statuses from `correctness_verdicts.json`.

## 4. Abstract state and operation model

Use a small immutable or copy-on-write abstract state model. The search model predicts semantic state; it does not query the system under test to manufacture expected outcomes. The real executor observes and validates actual state independently.

Suggested minimum Phase 3 state fields (extend existing model, do not force a duplicate schema):

```python
@dataclass(frozen=True)
class TableState:
    exists: bool
    logical_table_id: str | None       # stable logical identity, not guessed runtime UUID
    format_version: int | None
    schema: SchemaModel
    partition_spec: PartitionModel
    rows: TypedMultiset
    snapshot_history: tuple[SnapshotToken, ...]
    refs: Mapping[str, SnapshotToken]
    artifact_expectations: tuple[ArtifactExpectation, ...]
    namespace_properties: Mapping[str, str]
    # Additional state as needed: schema/spec history, delete provenance,
    # branches, checkpoints, operation counters and session-sensitive state.
```

The complete planning context additionally tracks client/server pins, actor/session roles, catalog DB and warehouse identity, ordered semantic history, current expected capability decisions and whether the suffix remains executable. Runtime UUIDs, snapshot IDs, file paths and actual artifact counts may not be known at generation time; represent these symbolically and bind them from verified observations when necessary. Compare required relationships (same UUID, parent snapshot, reachable refs), not guessed numeric IDs. Do not collapse histories merely because their logical rows match.

Suggested operation adapter interface:

```python
class OperationAdapter(Protocol):
    operation_id: str
    def parameter_domain(self, state, policy): ...  # finite, canonical order
    def structural_precondition(self, state, args): ...
    def capability(self, environment, state, args, evidence): ...
    def expected_effect(self, state, args, expected_outcome): ...
    def compile(self, state, args, actor): ...
    def independent_oracle(self, before, after, expected_outcome): ...
```

Separate three concepts:

1. **Structural applicability:** does the operation make semantic sense in this state? E.g. INSERT needs a table. A deliberately invalid operation must be modeled as a negative-test variant, not admitted as normal success.
2. **Version capability:** can the particular client, server and table format support this behavior? Use evidence-backed supported / known unsupported / unknown decisions. A table that structurally supports a feature can still be inaccessible to a selected binary.
3. **Expected outcome and state effect:** success, safe rejection, or unresolved. On supported success, predict the correct state change. On expected safe rejection, assert no forbidden committed change; track only explicitly allowed incidental effects. Unknown is not an expected rejection and must not be used to advance a predicted success path as though verified.

For operations involving explicit format evolution, advance format only on an expected successful documented upgrade. A client/server binary transition never implicitly downgrades the table format. Attempting a newer-format-only operation before explicit format upgrade is a separate case with source-backed expected behavior (safe rejection unless documented automatic upgrade is supported). Keep metadata and logical data oracles independent of Spark's success return.

## 5. Hybrid workload generation: curated paths plus tree exploration

A state-space search tree is the unfolding of possible action histories. Each node is an abstract state *and its path history*; each edge is a bound operation. The same abstract state may be reached through different histories, and read-only operations can create loops in the underlying state graph. Curated workloads are a finite subset of meaningful paths, not a restriction on the search tree. A prefix at any useful depth may itself be a complete workload; a test need not reach a terminal leaf.

```mermaid
flowchart TD
    A[Empty catalog] --> B[CREATE V2]
    B --> C[INSERT]
    C --> D[UPDATE]
    C --> E[RENAME COLUMN]
    C --> F[UPGRADE FORMAT V3]
    D --> G[DELETE]
    D --> H[INSERT]
    E --> I[INSERT]
    E --> J[EVOLVE PARTITION]
    F --> K[V3-specific operation]
    G --> L[READ]
    H --> M[MERGE]
    I --> N[READ]
    J --> O[INSERT]
    K --> P[READ]
```

The tree is illustrative; individual edges require the relevant parameter, fixture and capability checks. In particular, do not assume a format upgrade or a V3-specific feature is supported on every pin.

### 5.1 Curated lane: known high-value interactions

Preserve existing curated records and add a loader that converts declared operation IDs, actor assignments, parameters and fixtures into the same workload representation used by the automatic search. Validate each step with the same state model. Invalid/unresolved curated paths receive explicit reasons; never silently delete them.

The following six pattern families are **coverage goals**, not mutually exclusive classifications and not the only allowed histories. For Phase 3 implement the pattern/tag mechanism and a small representative subset; Phase 4 completes the registry and actual domain coverage.

| Pattern | Illustrative operation sequence | Coverage predicate (semantic, not exact SQL string) |
|---|---|---|
| Data evolution | CREATE → INSERT → UPDATE → DELETE → READ | Observe accumulated writes and row-level changes, then verify full expected rows |
| Schema evolution | INSERT → RENAME COLUMN → INSERT → READ | Data spans schema change; verify field identity and typed rows |
| Partition evolution | WRITE → CHANGE PARTITION SPEC → WRITE → QUERY | Files/rows under old and new specs remain readable and query results correct |
| Format evolution | V1 → V2 → V3 → V4 draft | Requested and verified format transitions with inherited state, plus target-format features where supported; adjacent and documented skip edges |
| Historical state | WRITE → CREATE TAG → MODIFY → TIME TRAVEL | Referenced historical snapshot retains the intended content despite subsequent changes |
| Maintenance | WRITE → DELETE → COMPACT → VERIFY | Logical results preserved while admitted physical artifacts/metadata change appropriately |

A sequence such as INSERT → RENAME COLUMN → EVOLVE PARTITION → INSERT can satisfy multiple pattern goals. Keep tags many-to-many. Record which predicate is satisfied and why, including inherited fixture history if relevant. Do not claim a pattern is covered merely because its name was assigned to a case. Phase 3 may use shorter representative sequences and actual operations selected from the eight Gate 7 behaviors.

### 5.2 Generated lane: deterministic bounded DFS

A straightforward depth-first search with a reviewed finite parameter domain is the suggested Phase 3 default. BFS or another deterministic traversal is acceptable if it meets the same contract. The following is executable-style pseudocode, not a requirement to copy function names verbatim.

```python
def explore(initial_state, registry, policy, emit_candidate, ledger):
    def visit(state, history, depth):
        if depth >= policy.max_semantic_operations:
            ledger.record_frontier(history, reason="depth_bound")
            return

        for op in sorted(registry.ready_adapters(), key=lambda x: x.operation_id):
            for args in canonical_order(op.parameter_domain(state, policy)):
                action = bind(op.operation_id, args)
                check = op.structural_precondition(state, args)
                # Record the evaluated expansion and reason, even when invalid.
                ledger.record_expansion(history, action, check)
                if check.is_unknown:
                    ledger.record_unresolved(history, action, check.reason)
                    continue
                if not check.is_applicable:
                    # Explicit negative variants use their own predicates.
                    continue

                predicted = op.expected_effect(state, args, expected_outcome="success")
                if predicted.is_unknown:
                    ledger.record_unresolved(history, action, predicted.reason)
                    continue

                child = history + (action,)
                tags = evaluate_coverage_predicates(child, predicted.state)
                # The search phase is semantic and provisional, not release support.
                if useful_prefix(child, tags, policy):
                    emit_candidate(child, predicted.state, tags, provenance="search")

                if policy.can_prune(child, predicted.state, tags):
                    ledger.record_frontier(child, reason=policy.prune_reason(child))
                    continue
                visit(predicted.state, child, depth + 1)

    visit(initial_state, (), 0)
```

Important implementation details:

- Enumerate operation and parameter choices canonically. Keep state/history immutable across siblings, so one branch cannot mutate another branch's expected rows or metadata.
- Missing adapters remain visible at inventory level even though they cannot provide a search edge. Distinguish unavailable implementation, unknown capability and structural inapplicability.
- Search is a semantic workload construction step. A nominal success edge is a hypothesis for later release-specific gating, not proof that a selected client/server supports it. All admitted plans undergo full sequential validation after version binding and interleaving. Where semantic effects themselves are unknown, retain an unresolved obligation instead of inventing a successor state.
- Explicit safe-negative variants can be represented by an additional edge with its rejection preconditions and state-preserving effect. Never conflate unknown support with safe rejection. Do not treat a failed precondition as an unmodeled successful operation.
- Emit all mandatory curated histories and eligible reviewed prefixes. An optional coverage-guided ordering can prioritize new operation pairs, state features, format transitions, cross-pattern tags and physical-state changes; it must not silently discard required coverage. Start with simple bounded DFS and coverage bookkeeping in Phase 3, not a sophisticated optimization engine.
- The audited contract proposes up to **6 semantic operations** and **4 binary transitions** for automatic generation. Keep these configurable and review them before full enumeration. For unit tests use small explicit limits (e.g. 3–4 operations); curated longer paths remain legal. Count semantic setup actions consistently; do not count infrastructure commands or oracle checks as semantic operations. Clearly document how seeded fixture history is accounted for.
- Prune only with explicit reviewed rules: depth/transition bound, impossible structural state, finite parameter-domain exclusion, or a justified coverage policy. Record reason and frontier counts; never claim exhaustiveness outside the finite domain. Do not prune a prefix merely because another path reaches the same rows/schema; history and physical state matter. Repeated reads may be bounded with an explicit policy but not universally declared equivalent (cache/session effects can matter).

### 5.3 Merge the lanes

Union curated and search-generated workloads using exact canonical semantic sequence identity (including initial fixture/provenance, parameters, actor roles, ordered history and expected state/oracle contract). Retain all origin IDs and tags when genuinely identical sequences coincide. Do not deduplicate by endpoint state or final format. Binding the same workload to different releases, session modes, initial formats or transition placements yields distinct test obligations/plans.

## 6. Release enumeration and dynamic interleaving

### 6.1 Atomic and fixed-release bindings

For selected client census C, server census S and required formats F={1,2,3,4}, register every `C × S × F` configuration obligation before capability gating, including diagonals. Register operation-level obligations from the entire inventory; bind finite operation parameter/fixture variants where relevant. Bind every workload family to the applicable initial formats with explicit reasons for inapplicability. Format N/A is only for genuinely non-table operations. Do not use Phase 3's small execution subset to redefine the complete coverage census.

Atomic means one target semantic operation with setup/teardown and assertions. Stateful means multiple ordered semantic operations on the same evolving table with fixed binary pins. The same executor and operation adapters serve both.

### 6.2 Directed release-transition graph

Nodes are `(client_pin, server_pin)`. For every ordered pair of distinct pins of one component, add the directed edge with the other component held fixed. Classify the direction using reviewed release order (development commits use reviewed ancestry/order, not lexical SHA order).

| Edge | Source → destination | Preserved |
|---|---|---|
| Server upgrade | `(C,Sold) → (C,Snew)` | Client pin/process where feasible; same persistent table and storage |
| Server rollback | `(C,Snew) → (C,Sold)` | Client; current committed state (not older backup) |
| Client upgrade | `(Cold,S) → (Cnew,S)` | Server and persistent state; replace client process/session as required |
| Client rollback | `(Cnew,S) → (Cold,S)` | Server and current committed state |

Enumerate adjacent and skipped forward/reverse edges; retain all four directions before gating. A reverse edge may be a direct downgrade challenge or part of an upgrade-then-rollback history. Unsafe rollback attempts require isolated guards and evidence; blocked is not passed. Do not remove a reverse edge just because forward support was not established.

Bounded walks can revisit nodes and may mix components. Do not use a visited-node set that eliminates loops or paths that reach identical endpoints in different orders.

### 6.3 Interleave ordered operation and transition sequences

For a workload `W=(A1,...,An)` with n semantic operations, internal boundaries are integers 1 through n−1: boundary i is immediately after Ai and before A(i+1). A version path `P=(e1,...,ek)` is an ordered sequence of connected transition edges. Preserve order within W and P.

- For one transition, enumerate every meaningful internal boundary, with explicit reasons for those that cannot execute.
- For two ordered transitions at different boundaries, enumerate strictly increasing pairs. Allow equal boundaries only for explicitly modeled no-write/mixed-order controls; preserve transition order within that boundary.
- Preserve both client-first and server-first ordering, direct reverse cases, round trips, and repeated/mixed changes within the reviewed transition bound. Generate same-pin restart controls separately; these are not counted as binary upgrades or rollbacks.
- After interleaving, replay the abstract model *from the initial state*, checking each operation's preconditions and capability against the pins effective at that step. Do not assume a workload valid under its original fixed pins remains valid after a transition.

```python
def placement_vectors(n, k, allow_same_boundary=False):
    boundaries = range(1, n)
    if allow_same_boundary:  # only explicit no-write control policy
        yield from combinations_with_replacement(boundaries, k)
    else:
        yield from combinations(boundaries, k)


def compile_schedule(workload, path, placements):
    assert len(path) == len(placements)
    result = []
    for i, operation in enumerate(workload, start=1):
        result.append(operation)
        for j, boundary in enumerate(placements):
            if boundary == i:
                result.append(path[j])
    return tuple(result)


for c, s, f in required_configuration_grid:
    register_configuration(c, s, f)
    for workload in workload_pool_for(f):
        register_and_evaluate_fixed_workload(c, s, f, workload)
        for path in bounded_walks(start=(c, s), graph=E, policy=policy):
            for positions in placement_vectors(len(workload), len(path)):
                schedule = compile_schedule(workload, path, positions)
                obligation = register_raw_candidate(c, s, f, workload, path, positions)
                decisions = validate_stepwise(schedule, initial_state, evidence)
                emit_admitted_plan_or_blocker(obligation, decisions)
```

Generate same-boundary controls via a separate explicit policy branch and link them; do not accidentally include arbitrary zero-operation transition-only paths. For the audited finite contract, cover every one-edge path at each meaningful boundary and ordered two-edge mixed directions/round trips, and longer bounded walks subject to reviewed constraints. Phase 3 validates this on a small domain, Phase 4 expands it. Do not sample away the required full release-format grid or four single-transition matrices.

### 6.4 Stepwise admission and execution semantics

For each raw candidate, check structural preconditions, artifact resolution, fixture/producer provenance, actual role-specific capabilities, backend migration/rollback safety, actor/session feasibility, request observation contract and oracle availability. Preserve individual reasons. Known unsupported behavior can become an admitted safe-negative test if feasible; unknown capability stays blocked. A negative or blocked prefix may make the remaining operations structurally invalid: mark the dependent suffix not executed (or define an explicit alternative continuation with its own expected state and ID).

At each binary transition, capture the current verified state, replace only the designated component, attest effective pins, and validate persistence before the next mutation. Do not restore an older database/warehouse or recreate the table to make rollback succeed. Retained-client and fresh-session controls differ; a client binary replacement generally means a new process/session, not magically swapping a JAR inside a live Spark process. For server-only transitions preserve the existing client process where feasible; link the fresh-session control.

Correlate client attempt, client-local rejection, REST request actually observed at server, server response and independent commit/state observations. Client-local rejection establishes no server support. If no REST request is expected for a data-plane operation, mark that observation N/A with evidence. Supplemental direct probes do not replace end-to-end Spark evidence.

For lost response/unknown commit, reconcile against independent metadata and logical state before retry or suffix continuation. If uncertain, preserve the `INCONCLUSIVE_COMMIT` verdict and prevent false suffix success. Keep known precommit failure and expected rejection distinct from ambiguous commit.

## 7. Worked example: one tree branch, several dynamic cases

The example is a planning trace, not an executed compatibility claim. Use the existing independently pinned Phase 3 releases and supported fixtures. Labels C1/C2/S1/S2 stand for actual in-scope releases/builds; they are not Iceberg format profiles.

Assume a V2 workload in the small semantic registry:

| Step | Action | Predicted semantic state (conditional on admitted success) |
|---|---|---|
| A | CREATE V2 table `n.t` with `(id INT, value STRING)` | Table exists, format V2, zero rows |
| B | INSERT `(1,'a'), (2,'b')` | Two rows; append snapshot |
| C | RENAME COLUMN `value` TO `label` | Same field identity and rows; renamed schema |
| D | INSERT `(3,'c')` | Three rows, current schema; verify rows and history |

The search starts empty; CREATE is applicable and INSERT initially is not. After CREATE, INSERT becomes applicable. After INSERT, RENAME is one of several branches. The search follows that edge, predicts the schema change, and binds another INSERT against the new schema. A sibling branch could use DELETE or another supported operation; the parent's state must remain unchanged. The resulting workload has both data and schema evolution characteristics; if a curated sequence matches it exactly, retain both provenances.

For the same workload, a server upgrade edge gives three distinct dynamic placements:

```text
A -> [SU] -> B -> C -> D
A -> B -> [SU] -> C -> D
A -> B -> C -> [SU] -> D
```

For the connected path `(C1,S1) --SU--> (C1,S2) --CU--> (C2,S2)` the distinct-boundary placement vectors are `(1,2)`, `(1,3)`, `(2,3)`. Example:

```text
A(C1,S1) -> B(C1,S1)
  -> SERVER_UPGRADE(S1,S2)
  -> verify same table UUID, rows and reachable prior snapshots
  -> C(C1,S2)
  -> CLIENT_UPGRADE(C1,C2)
  -> verify same catalog and table state with new client
  -> D(C2,S2)
  -> independent row/schema/snapshot assertions
```

Use the same workload and reverse the component order for a different mixed path; add direct client/server rollback edges and round-trip cases. Replacing a binary cannot revert `label` to `value` or remove row 3. For format-evolution workloads, a rollback must preserve the *current* format even if an older binary cannot access it. Unsupported or unsafe continuations must be classified, not forced to pass.

The current audit package's `generation_trace_EX002.json` and `generation_trace_EX012_dynamic.json` remain the canonical full examples. This smaller illustrative trace is for planner unit tests and code review, not an additional scope requirement or verified support claim.

## 8. Determinism, counts and coverage

- Register raw obligation identity before capability admission. Use a stable candidate ID, and an admitted case ID from canonical full ordered plan and exact pin/digest bindings. Reuse existing canonical serialization/ID policy. Exclude timestamps, random project/container names and credentials; preserve ordered arrays, typed parameter values, initial fixture, actor/session roles, transition order/placement, oracle and relevant policy version. Exact duplicates may link to one executable case while retaining all source obligations.
- Keep raw, admitted, blocked, not-applicable, not-run and executed counts distinct. Report all operation IDs, all required formats and release pairs, all four transition types and workload provenance. A prototype-only execution subset is not full coverage.
- For a 2×2 synthetic release manifest with four formats: 4 ordered release pairs, 16 configuration-format obligations; 2 directed edges per transition direction (8 total), 32 initial-format edge obligations. For one four-operation workload, one-edge placement gives 32×3=96 raw format-bound placements before constraints, assuming the same workload family is instantiated in all formats. These are planner arithmetic assertions, not real Iceberg test counts.
- For the audited four-stable-release census: 16 pairs, 64 configuration-format obligations; 24 edges per direction, 96 total, 384 initial-format edge obligations. For the same four-operation workload family, 384×3=1,152 raw single-edge placements. Development pins and operation/parameter/history domains expand these figures. Recompute from manifest; do not hard-code counts as permanent release policy.
- Preserve V4 obligations even when a stable release rejects or cannot access V4. Mandatory real V4 execution uses reviewed pinned development builds where executable; report experimental results separately. Synthetic future-format acceptance verifies extensibility only. Reuse the existing V4 gate and do not weaken it.

## 9. Required Phase 3 acceptance tests

Add tests to the existing project test layout. These cases define the minimum proof of the generator mechanics, alongside (not instead of) current runtime gates.

| ID | Test | Expected evidence |
|---|---|---|
| WG-01 | Load existing operation inventory and small implemented subset | Every operation ID visible; missing adapter readiness explicit; no fake runtime pass |
| WG-02 | Enumerate 2×2×4 raw configuration grid and directed edges | 16 configuration-format obligations, 32 edge-format obligations; diagonals and all four directions present |
| WG-03 | Bounded branching search from empty and seeded roots | At least two distinct automatically generated valid histories; invalid initial INSERT rejected in positive lane; useful prefixes emitted |
| WG-04 | Sibling isolation and deterministic state propagation | Mutating one candidate's rows/schema cannot alter sibling; verify expected typed state after each step |
| WG-05 | Curated loading and union | Both curated and search workloads compile into same plan type and executor; exact duplicate links retain both origins |
| WG-06 | History distinction | Different operation orders or physical/history provenance remain different cases even if final logical rows match |
| WG-07 | Constraint decisions | Supported, known unsupported, unknown, missing artifact, missing fixture and no adapter separately observable; expected rejection leaves required committed state unchanged |
| WG-08 | Boundary interleaving | Four operations: 3 internal one-edge placements; two ordered edges: 3 distinct-boundary placements; explicit same-boundary control separately counted |
| WG-09 | Direction/order/loop enumeration | Client/server up/down, both mixed orders, direct reverse and round-trip paths emitted; revisit endpoint without collapsing histories |
| WG-10 | Stepwise revalidation | Artificial change in capability after a binary transition blocks the affected suffix or admits an explicit safe-negative branch; initial format and current format remain distinct |
| WG-11 | Format evolution | Representative explicit format change updates predicted state and retains logical table identity; binary rollback does not downgrade format; unsupported newer-feature attempt handled separately |
| WG-12 | Real E2E prototype | Atomic and both curated/generated stateful plans executed with independent oracles; generated dynamic plans exercised through existing Gates 3–5; actual state retained, not recreated |
| WG-13 | Failure propagation and request attribution | Client-local rejection is not server evidence; ambiguous commit reconciled or suffix marked not executed; mutation test detects intentionally wrong expected state |
| WG-14 | Replay and stable IDs | Shuffled registry insertion order yields identical canonical plan/ledger; changed placement/order changes ID; replay in fresh isolated Compose project with redacted logs |
| WG-15 | V4 and future-format regression | Existing real V4 gate remains required; all four formats registered before gating; separate experimental ledger and synthetic extensibility tests; no hard-coded format cap |

If an actual transition or format feature cannot execute, provide exact evidence, reproduce the blocker and retain the corresponding incomplete gate/obligation. Do not claim success using only mocked planner tests. The Phase 3 prototype can have individually blocked fixtures and unsupported paths; actual gate status must accurately reflect missing required evidence.

## 10. Recommended implementation order

1. Inspect current schemas, planner and gate tests. Identify the minimum changes required to satisfy WG-01–15. Report where current code already meets the contract.
2. Extend Gate 7 adapter semantics and Gate 1 state model together, using the existing representative operations; implement immutable state propagation and independent oracles.
3. Extend Gate 1 planner with curated loader, deterministic bounded search, workload union and explicit ledger decisions. Add pure unit tests first.
4. Extend release graph, placement enumeration and ordered plan compilation. Test all directions, ordering, loops and stepwise capability decisions without containers.
5. Wire plans into the existing Compose executor, persistence checks, actual server/client replacement, actor handling and request observations. Exercise Gates 3–6 and failure semantics, retaining existing controls and guards.
6. Run deterministic generation, mutation and clean-machine replay tests; preserve existing V4 acceptance. Produce a short status report against each relevant gate and each WG test, with exact commands, evidence paths, unresolved blockers and remaining Phase 4 work.

Use simple modules/functions and the project's existing language/toolchain. Do not introduce a graph database, workflow engine, property-testing dependency or distributed scheduler solely for this addendum. Such tools may be evaluated later if warranted. Prefer a small pure state model and deterministic planner, with Docker Compose for real execution.

## 11. Phase boundary: do not over-implement Phase 3

| Phase 3 — machinery and representative evidence | Phase 4 — complete suite implementation |
|---|---|
| Base state model and adapter protocol | Complete state fields, operation and parameter semantics for reviewed inventory |
| Small curated loader and bounded deterministic search | Complete six pattern families, curated interaction review and cross-pattern search |
| Basic coverage tags, ledgers and explicit pruning/frontier records | Refine reviewed coverage predicates, parameter domains, search bounds and coverage-guided exploration |
| Full transition mechanism proven on representative paths | Full required release/format matrix and all reviewed bounded workloads/transition combinations |
| Real representative V4 and existing extensibility gates | All executable audited V4 features and explicit partial/unknown gaps |
| Shared executor and Compose prototype | Complete generated Atomic, Stateful and Dynamic suite artifacts ready for Phase 5 |

Phase 5 executes the admitted full suites and reports empirical compatibility findings. Phase 3 and Phase 4 still run tests necessary to establish implementation correctness; they do not defer all execution until Phase 5. “Complete” means complete relative to the approved finite coverage contract, not arbitrary infinite operation histories.

**Definition of done for this addendum:** the coding agent demonstrates that both curated and automatically generated sequences flow through one state-aware planner and executor, can be bound and interleaved with all four binary transition directions, retain explicit coverage obligations and persistent history, and are deterministic and independently validated. No requirement to handwrite every eventual Phase 4 case.
