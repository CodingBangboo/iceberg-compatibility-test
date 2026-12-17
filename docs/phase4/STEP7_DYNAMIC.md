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

<!-- §4–§7 are filled from the final generation, audits and runs. -->
