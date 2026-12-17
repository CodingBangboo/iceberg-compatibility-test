# Phase 4 Step 7: the Dynamic suite (P4-06) and the Phase 4 exit

Branch `phase4/step7`. Decision: **D21** (DECISIONS.md). Ledger: RL-0074 to RL-0077
(and later entries listed in §6). Generator: `src/iceberg_compat/planner/dynamic_suite.py`
(`dynamic-suite/1`).

## 1. What the suite is

The Dynamic suite takes the Step 6 Stateful suite as its workload pool. Every Stateful
test, at its own start pair and initial format, is interleaved with binary transitions.
Nothing is searched again: the pool is read from the Stateful manifest, and the manifest
must match the committed checksum in `reports/stateful_suite.json`.

| Element | Rule (D21) |
|---|---|
| Edges | `directed_edges` over the stable releases and the frozen main build: 200 directed edges, all four directions, adjacent and skip |
| Meaningful boundary | After a completed operation and before the next one. A non-empty root (base, typed or a recipe root, built by the starting binaries) counts as completed production, so boundary 0 is meaningful there. Never inside fixture production, never after the last operation |
| **T1** (complete) | Every 1-edge walk × every meaningful boundary × every pool test |
| Multi-transition pool | All curated tests, plus, per start pair and format, the first selected search history that satisfies each of the six patterns |
| **T2** | On that pool: every ordered 2-edge walk (mixed in both orders, loop, repeated, partial reverse) × every pair of distinct boundaries; the same boundary only for mixed-order and loop walks, which are the contract's explicitly modelled no-write controls |
| **T3** | None. A closed walk of three adjacent edges does not exist (parity) |
| **T4** | On that pool: closed walks of four adjacent edges, back to the start node, × every 4-combination of distinct boundaries |
| Session lanes | A plan whose transitions are all server transitions exists twice: `retained` (one client application spans every replacement) and `fresh` (its control) |
| Restart controls | Per pool test and boundary: a same-pin client restart and a same-pin server restart, with 0 binary transitions |
| Multi-actor lane | Per multi-transition-pool test, client edge and boundary: a second live client at the target release joins and runs the suffix while the first stays live; then the first reads |
| Lane seed | `INT.server_live_session` (Step 6 `other_lane`) compiled into the retained lane (RL-0077) |
| Lanes | `experimental_main` if any node of the walk is the main build; otherwise `experimental_v4` at initial format 4; otherwise `adopted` |

Admission is D11 (dynamic = measured tier). It is replayed step by step from the root,
with the client, server and format in force at each step. A transition never changes the
format, and a rollback is guarded. A plan whose only obstacle is missing measured
evidence is `BLOCKED_PENDING_ATOMIC_EVIDENCE` and lists its evidence keys. The keys'
atomic candidates are in `pending-links.jsonl`. Candidate IDs do not depend on evidence.

Coverage metadata on every line, for Phase 4.5's selection (D21):

- directions, components and adjacency;
- ordering class and placement classes, including the same-boundary flag;
- operations between transitions and the end node;
- the releases touched, and whether a rollback comes after a format change;
- the session, tier and lane;
- a join key to the workload's operations and patterns.

## 2. Artifacts

`artifacts/dynamic/` is not committed. It is reproducible with
`iceberg-compat dynamic-suite generate`, and checked with `dynamic-suite verify`. It holds:

- `shards/NN.jsonl.gz`: one shard per start pair, gzip with mtime 0; each SHA-256 is
  taken over the uncompressed lines;
- `workloads.jsonl`, `pending-links.jsonl` and `index.json`.

The committed record is `reports/dynamic_suite.json`. It is the index without machine
timings, and a regeneration that does not match it fails `verify`.

## 3. Execution lanes added to the executor (RL-0076)

| Lane | How it runs | What it must prove |
|---|---|---|
| fresh | every operation in a new `spark-sql` process (unchanged) | runtime of the new binary attested; state preserved before the next mutation |
| retained | operations run in one `session_server.py` application that stays alive across server replacements | the same application id after every replacement (`client_application_retained`) |
| multi-actor | two live applications; `client_actor_join` starts B and keeps A, `client_actor_return` switches back | both live with distinct application ids; B's runtime attested; A's closing read matches the model |
| restart control | server: container recreated at the same image; client: a new process at the same classpath | same pin, container actually replaced, state preserved |

Independent oracles always run in their own fresh processes, so a stale retained session
can never vouch for itself.

## 4. Suite counts (final generation)

`reports/dynamic_suite.json`: suite SHA-256 `6c7896a352108f6b…`, 25 shards. The Stateful
pool it was built from is `reports/stateful_suite.json`, regenerated after RL-0078.

**Generated: 1,098,920 dynamic candidates. The offline audit
(`scripts/dynamic_completeness.py`) finds every one a fully specified, exportable test
with 0 implementation gaps.** The export is checksummed in memory, not written
(`ae0007123b4a31d7…`, plan-export/1).

| | Count |
|---|---|
| Admitted for execution (D11, current measured evidence) | 12,538 |
| Pending atomic evidence (D20; 15,130 distinct evidence keys, linked) | 880,248 |
| Blocked otherwise (a genuine unknown, known limitation, unregistered rejection, V4/main without standing) | 206,134 |

| Axis | Generated |
|---|---|
| Kind | transition 1,019,420; restart control 61,200; multi-actor 18,300 |
| Tier | T1 367,200; T2 563,300; T4 88,920; controls 61,200; multi-actor 18,300 |
| Binary transitions | 0: 79,500 (controls, actors); 1: 367,200; 2: 563,300; 4: 88,920 |
| Direction (plans containing it) | server upgrade 507,220; server rollback 507,220; client upgrade 351,370; client rollback 351,370 |
| Ordering | single 367,200; mixed client-first 145,600; mixed server-first 145,600; loop 109,200; partial reverse 108,600; repeated 54,300; closed 4-walks 88,920 (all eight component signatures) |
| Placement | interior 712,820; before last 327,860; after root 282,456; after fixture 111,960; after last (actor return only) 18,300; same boundary (no-write controls) 201,300 |
| Session | fresh 854,520; retained 226,100; multi-actor 18,300 |
| Lane | adopted 360,960; experimental_main 615,416; experimental_v4 122,544 |
| Initial format | V1 260,650; V2 280,540; V3 279,640; V4 278,090 |
| Other | rollback after a format change 76,772; round trip with intervening operations 54,300 |

Every one of the 200 directed edges appears as a T1 test at every format (exit
requirement D1).

Generation: 94.9 s on 7 workers, peak RSS 175 MB per worker. The search is not rerun.

**Selected: none.** Selection is Phase 4.5's, by measured cost (D21). **Executed:** §5
only.

Curated interactions with no workload have no dynamic test. Their Step 6 categories
carry over: implementation gap 900 (RL-0072), inapplicable 415, other lane 800 and
technically blocked 100 obligations. Of the other-lane interactions,
`INT.server_live_session` is now a Dynamic lane seed (RL-0077); the 5 concurrent and 2
fault interactions remain with gates 6 and 9.

## 5. Representative runtime validation (executed coverage only)

Bounded and stratified (`dynamic_suite.representative_selection`, Step 7 instruction 4).
The start pairs are the measured cell 1.12.0 x 1.12.0 plus the pairs one adopted
upgrade below it, so every direction and both mixed orders exist in the adopted lane.
Pending evidence was measured first (D20 flow):

1. select the tests;
2. collect their evidence keys;
3. run the linked atomic cases (run-s7-atomic-a/b/c, 4 cases, all PASS_SUPPORTED);
4. record them with `capability-record`;
5. revalidate (candidate IDs unchanged).

The selection never picks a test whose expected-negative step is on an operation with no
registered expected rejection: under D9 such a test can only end BLOCKED.

`reports/dynamic_validation.json`, all with fresh `spark-sql` processes, on the
`icebergcompat-s7` stack:

- 17 tests executed:
  - 9 PASS_SUPPORTED;
  - 4 PASS_EXPECTED_REJECTION, each a registered rejection;
  - 3 BLOCKED_CAPABILITY_UNKNOWN: an unregistered rejection, correct under D9;
  - 1 BLOCKED_FIXTURE, which found RL-0078.
- Mutation: 2 of 2 detected (a mixed-order transition and the multi-actor lane), each at
  the mutated step with its suffix NOT_RUN.
- Proven at run time:
  - every direction; both mixed orders;
  - a round trip with intervening writes;
  - a binary rollback after a format upgrade (V2 to V3, server 1.12.0 to 1.10.1, in the
    retained lane);
  - a retained client application across two server replacements;
  - two simultaneously live clients (1.12.0 and 1.10.1, distinct application ids,
    closing read by the first);
  - same-pin client and server restart controls;
  - V4 client and server transitions;
  - a server upgrade into the frozen main build;
  - binary replacement and runtime attestation at every transition, with state verified
    before the next mutation.
- Not executed on the final suite: a T1 interior-placement test. The one selected was
  removed by RL-0078, and its replacement was not run under the one-hour limit. Interior
  placements did execute inside T2 tests.

## 6. Harness defects found and fixed

| Ledger | Found by | Defect | Fix | Regression test |
|---|---|---|---|---|
| RL-0075 | session smoke test | client runtime attested by version string; main reports `3c9c63e.dirty`, so every main client transition would have been FAIL_CORRECTNESS | attest a build from a pinned commit by its commit | `test_runtime_matches_by_version_or_commit` |
| RL-0076 | Step 7 design | no retained-session lane, no multi-actor lane, no in-plan restart control, no placement after the root | session server and drivers; boundary 0 | `test_boundary_zero_places_the_transition_before_the_first_operation` |
| RL-0078 | run-s7-dynamic (`DY.98e8f4041f36a8e45c74`, BLOCKED_FIXTURE) | V1 histories contained steps whose delete-file fixture cannot exist below V2 (275 Stateful tests); atomic already called these cells inapplicable | `FIXTURE_FORMAT` contract; suites regenerated | `test_a_delete_fixture_below_v2_is_pruned_and_curated_is_inapplicable` |

Correctly graded, not defects: `FORMAT.v3_default_read` was rejected safely by a
1.11.0, 1.10.1 or main-server-era client with "setting default values in Spark is
currently unsupported". No expected rejection is registered for it, so the result is
BLOCKED, never a pass (D9). The cause is a Spark-side limitation, not the V3 format
floor, and stays unclassified until it is registered with an independent basis.

### Pooled Spark applications (D22, explored and deferred)

At the user's request, `spark.run_sql` could be routed through long-lived applications
(`runner/sql_pool.py`). The user then deferred the optimisation to Phase 4.5. It is
opt-in only and no Step 7 result uses it. The equivalence check found one difference:
`DY.5194448a3670cec7150c` was BLOCKED_FIXTURE pooled and PASS fresh (RL-0079, OPEN).

## 7. Phase 4 exit

`scripts/phase4_exit.py` writes two records:

- `reports/phase4_exit.json`: every requirement with its evidence;
- `spec/reconciliation/suite-freeze.json`: the three suites' generators, policy,
  checksums and line counts, the dynamic export checksum, the lockfile, server images,
  client jar manifests, the frozen main commit, and the capability evidence files.

The spec is frozen as **phase4-r18**.

**All 17 exit requirements are met:**

- census: C1, C2;
- Atomic: A1, A2;
- Stateful: S1–S3;
- Dynamic: D1–D9;
- representative validation: V1.

All three suites are fully specified, materialisable, exportable and independently
audited. Pending admission does not prevent their generation or export.

**Determination: the Phase 4 exit criteria are satisfied for suite definition.** This
is not a claim of empirical coverage. Executed coverage is the representative runs only
(Atomic Step 5, Stateful Step 6, Dynamic §5). Most candidates wait for atomic evidence,
which is Phase 4.5/5 scheduling.

**Remaining blockers, reported, not resolved:**

- open ledger entries: RL-0003, RL-0005, RL-0014, RL-0019, RL-0020, RL-0022, RL-0026,
  RL-0042, RL-0050, RL-0055, RL-0066, RL-0067, RL-0072 (9 curated interactions still
  implementation gaps) and RL-0079 (pool equivalence, Phase 4.5);
- 206,134 dynamic candidates blocked other than by pending evidence;
- the assumption A-P4-11, still awaiting user confirmation.

