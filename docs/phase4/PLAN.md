# Phase 4 + 4.5 plan

**Governing guides:** [PHASE4_IMPLEMENTATION_GUIDE.md](PHASE4_IMPLEMENTATION_GUIDE.md),
[PHASE4.5_PERFORMANCE_OPTIMIZATION.md](PHASE4.5_PERFORMANCE_OPTIMIZATION.md). The v0.6
deck still governs scope. This plan only orders the work and records what the guides
leave to the implementer.

**Framing:** Phase 4 expands *coverage* on the Phase 3 machinery. It does not redesign
it. Framework changes are allowed only where a family of adapters cannot be expressed
otherwise. Each one needs a regression test and a line in the reconciliation ledger.

---

## 0. Where we start (measured on `ai_main` @ 25b6375; Phase 3 corrections merged at c1cdbf7)

| Item | Current state | Phase 4 target |
|---|---|---|
| Operation inventory | 342 candidates, 21 categories; **14 READY, 328 NO_ADAPTER** | every candidate has an adapter or an evidence-backed disposition |
| Capability evidence | `CapabilityEvidence` defaults to UNKNOWN; research gap **G02** (per-release capability audit) is open | per-(op, client, server, format) evidence, mostly measured |
| Release pins | 4 client + 4 server resolved; all 4 server images built (1.10.1, 1.10.2, 1.11.0, 1.12.0) | — |
| Attested combinations | **4 of 16** (only the 1.10.1/1.12.0 corners) | 16/16 attested |
| Fixtures | 37 declared | each used fixture validated before relying on it |
| Curated interactions | **5 of 44 compile**, 39 retained with reasons | every one compiled or dispositioned |
| Planned obligations | 1104 (latest plan run), 0 executed | full Atomic/Stateful/Dynamic manifests |
| Execution model | one `spark-sql` JVM per invocation (`adapters/spark.py`); long-lived sessions exist only for the retained/coexistence lanes (`infra/compose/spark/retained_session.py`) | unchanged in Phase 4; it is the main Phase 4.5 lever |
| Parallel stacks | Compose project, container names and host ports are parameterised; the Phase 3 correction agents ran two isolated stacks (`icebergcompat-f01`, `icebergcompat-v4`) next to the main one without collision | basis for P03/P06 workers |

**Entry blocker: resolved.** The five Phase 3 review corrections are merged (`1ca8c25`
F-01, `67212d1`…`c1cdbf7` V4). Phase 4 inherits this baseline (guide §1, §7) and does
not reopen it:

- **Verdict rules (D9, ADR-0007).** `PASS_EXPECTED_REJECTION` requires an entry in a
  registry committed before the run (`v4/V4-expected-rejections.json` is the
  pattern), with an independent basis (spec text, a source guard with ref and line,
  or an audit entry). It must match the exception type and message, and nothing may
  change. An explicit "unsupported" that nobody predicted stays
  `BLOCKED_CAPABILITY_UNKNOWN`, tagged. Adding an entry never relabels an old
  result. An ambiguous commit is `INCONCLUSIVE_COMMIT` until `reconcile_commit`
  resolves it.
- **F-01:** all 16 `META.*` operations executed. All fail on client 1.10.1 × server
  1.12.0 only (`FAIL_COMPATIBILITY`, caused by the Apache fixture's Jetty).
- **REST fixture defect:** every fixture release (1.10.1, 1.12.0, main) answers an
  unparseable or unknown request with HTTP 500 HTML; the OpenAPI requires 400. This
  is graded `FAIL_COMPATIBILITY` on the V4 cells. Kept as decided, with the
  alternative reading (a conformance defect, not version skew) recorded in ADR-0007.

**Open items inherited from Phase 3, all assigned to Step 1 below:**

| # | Item | Why it matters for Phase 4 |
|---|---|---|
| O1 | `runner/execute.py` grades differently from `runner/v4_verdicts.py`: it folds expected rejections into `PASS_SUPPORTED`, and grades an expected rejection that succeeds as `FAIL_COMPATIBILITY` (noted in ADR-0007) | Every Phase 4 suite runs through `execute.py`, so two grading rules would put two meanings on one verdict |
| O2 | The fixture's 500-for-bad-request also reaches V1–V3, but no V1–V3 case is graded on it | Adopted-format verdicts are missing a known contract violation |
| O3 | `iceberg-compat report` does not read the V4 ledger | The aggregate report undercounts the experimental lane (P4-09) |
| O4 | `iceberg-compat status` run in a fresh worktree silently drops the attested-combination table (`artifacts/` is gitignored) | Every parallel Phase 4 agent regenerates STATUS.md; without a fix this corrupts it on merge |

---

## 1. Decisions needed from you before or early in Phase 4

The guide lets the agent make a reversible, labelled assumption on any of these and
carry on. The proposed default is what will happen if you say nothing.

| # | Decision | Why it matters | Proposed default |
|---|---|---|---|
| D-P4-1 | **Source of capability evidence (G02).** With UNKNOWN as the default, the planner admits almost nothing outside the 14 Phase 3 ops. | Determines whether Stateful/Dynamic plans are admitted at all | Two tiers. Atomic cases double as **capability probes**: they run under an "observe" admission and their measured outcome becomes keyed `CapabilityEvidence`. Stateful/Dynamic admission then uses only that measured evidence. Source citations can justify *expected rejection* only through the D9 registry, committed before the run. UNKNOWN is never turned into expected rejection. |
| D-P4-2 | **Families with a non-SQL or extra-system surface.** VIEW (13), STREAM (12), MIG (10), CAT (10). | MIG (`snapshot`/`migrate` procedures) needs a non-Iceberg source table in a session or Hive catalog. That could count as a second catalog product, which the deck excludes as an axis. STREAM needs a Structured Streaming driver. | VIEW, CAT: in scope (REST endpoints, Spark SQL). STREAM: in scope through a small streaming driver on the same Spark client. MIG: a Spark *session-catalog parquet table* as a **fixture producer**, not a system under test. Flagged as a scope question in the ledger. |
| D-P4-3 | **How much Phase 4 runs live.** The guide asks for *representative* validation, not full execution. | Execution time | Each adapter runs on the 4 corner pairs (both diagonals, both mismatch directions of 1.10.1/1.12.0) × the formats it applies to, plus one mutation test per family. The other 12 pairs are planned and attested, not executed. Full execution is Phase 5. |
| D-P4-4 | **Extending the Java fixture helper for V4** (V4-F02 rejection path, F03, F07, F09). | P4-07 says "wherever executable", and the helper already writes equality deletes | Extend it for the features that need only a Java API call. Anything that would need new Iceberg code stays BLOCKED with evidence. |
| D-P45-1 | **Evaluation platform.** The attested lane runs x86_64 under emulation; the native arm64 lane is a *control*. | Emulation is probably the biggest single slowdown | Phase 4.5 measures both. Switching Phase 5 to native arm64 needs your explicit decision, and the other lane is kept as the control. Never changed silently. |

---

## 2. Phase 4 work, in order

The steps follow guide §8. Gate IDs are from guide §9.

### Step 1: Reconciliation (P4-01)
- Build `spec/reconciliation/` holding the deck→spec→code→test→evidence crosswalk (JSON) and
  the correction ledger, using the guide §2 columns and classes.
- Audit specifically:
  - **O1:** make `execute.py` use the D9 classifier (or one shared module), so
    every suite grades one way. Include regression tests for both of the current
    divergences.
  - **O2:** add a V1–V3 case graded on the REST 400 contract (client-free probe plus
    one Spark-level case), attributed to the fixture
  - **O3:** make `report` read the V4 ledger, kept in its own experimental section
  - **O4:** make `status` fail loudly when the artifacts it needs are missing, rather
    than silently dropping rows, or let it take an `--artifacts` path. Until then,
    agents must regenerate STATUS.md against the primary checkout's artifacts and diff
    it against `ai_main`.
  - generalise the expected-rejection registry from V4 to all formats:
    `spec/expected_rejections/<family>.json`, same rules
  - 4/16 attested combinations
  - the 39 curated interactions that don't compile, re-checked against their intent
  - handover mirrors and hashes (`validate_package.py`)
- Freeze `spec` revision + SHA-256 before generating any suite. Record D-P4-* in
  `DECISIONS.md`.
- **Exit:** ledger persisted, spec hash recorded, `scripts/check.sh` green.

### Step 2: Attest the full release census
- Bring up and `doctor`-attest all **16** client×server pairs at V2 (12 remaining). This
  is cheap, uses existing commands, and is a prerequisite for every atomic plan.
- Recompute the census from the lock (16 / 64 / 96 / 384) and keep the guard test.

### Step 3: One small framework change so adapter work can run in parallel
- Today all adapters live in `planner/operations.py` and one `PHASE3_ADAPTERS` tuple.
  Five agents editing that would conflict on every merge.
- Split into `adapters/families/<family>.py` with a registry that discovers modules.
  Add capability-evidence files per family: `spec/capability/<family>.json`, keyed by
  `CapabilityKey`.
- This is a pure move: the readiness report and the existing tests must stay
  byte-identical (WG-01, WG-14).
- **Why this counts as allowed framework work:** it changes no behaviour, and it is
  what makes coverage work parallelisable.

### Step 4: Adapter families in batches (P4-02, P4-08)
Each batch is one branch / one agent, merged under the same lock protocol used in
Phase 3.

| Batch | Categories (count) | Notes |
|---|---|---|
| **A: core data plane** | TABLE 25, NS 14, WRITE 30, READ 30, DELETE 14, UPDATE 8, MERGE 19 (**140**) | extends 7 READY adapters; most row-oracle work is here; CoW vs MoR and the F-03 layout control apply |
| **B: evolution** | SCHEMA 32, TYPE 8, PART 16, SORT 7, FORMAT 18 (**81**) | field-ID, spec-ID, and format-floor oracles; no implicit format rollback |
| **C: history & metadata** | SNAP 12, REF 18, META 16 (**46**) | META behaviour on the failing cell is already measured (F-01); the adapters must reproduce it as a control. Physical truth comes from object storage, not metadata tables |
| **D: maintenance & changelog** | MAINT 25, CDC 5 (**30**) | needs physical-rewrite evidence; procedures through `CALL` |
| **E: special surfaces** | VIEW 13, STREAM 12, MIG 10, CAT 10 (**45**) | depends on D-P4-2 |
| | **Total 342** | |

Every batch must deliver, per operation:
- the adapter (parameterised by family), or a disposition: one of NO_ADAPTER /
  KNOWN_UNSUPPORTED / BLOCKED_FIXTURE / BLOCKED_ARTIFACT / NOT_APPLICABLE / UNKNOWN,
  with evidence
- typed parameters, preconditions and effects in the state model
- an independent oracle (rows, field IDs, specs, snapshots/refs, or physical files)
- fixture validation before use
- a positive control, a negative control, and at least one mutation test per family
- representative live runs per D-P4-3, which produce capability evidence (D-P4-1)

Rule: an operation that is in scope, executable and supported but has no adapter is
**unfinished work**, not a blocker.

Order: A first, because B–D's stateful patterns need its writes and reads. Then B, C
and D in parallel. E once D-P4-2 is settled.

### Step 5: Atomic suite (P4-03)
- Generate every obligation before admission, over 16 pairs × V1–V4 × variants ×
  fixtures × meaningful bindings. Non-table ops are marked format-independent rather
  than multiplied by format.
- Produce a deterministic streaming manifest with counts, IDs and checksum. Validate
  it with a representative run.

### Step 6: Stateful suite (P4-04, P4-05)
- Add a machine-readable **pattern registry** with predicates for the six patterns
  (data, schema, partition, format, historical, maintenance) plus the mixed patterns.
  Report which generated histories satisfy each predicate.
- Re-audit all 44 curated interactions. Compile the ones the new adapters now unblock
  and disposition the rest.
- Expand bounded DFS over the reconciled adapters. Record the effective bounds
  (contract default: 6 semantic ops / 4 transitions), explored, admitted and pruned
  counts, and unmet goals. If the count explodes, stream it; never sample.

### Step 7: Dynamic suite (P4-06)
- Directed edges for all four directions, adjacent and skip, reverse, round trips, both
  mixed orders, and multi-transition paths within bounds × meaningful placements.
  Revalidate at every prefix.
- Keep retained vs fresh lanes, the multi-actor lane, and restart controls distinct.
- Representative real runs with state preservation checked by the existing oracles.

### Step 8: V4 experimental lane (P4-07)
- Same frozen main SHA. Expand the V4-R01 audit and the V4-R05 ledger to cover
  batches A–D at format 4, stable and main. Add helper-written cases per D-P4-4.
- Keep V4 outside every adopted-format denominator.
- **Done (branch `phase4/step8`, `docs/phase4/STEP8_V4.md`).** One V4 standing rule
  (A-P4-12) from the V4-R01 operation audit; 10 V4 variants (A-P4-13); V4-F02 and V4-F09
  helper-written cases; 84 runtime results on two stacks, 7 harness defects fixed
  (RL-0082..0088), 11 findings in V4-R05; Phase 4 exit 21/21; spec phase4-r19.

### Step 9: Final harness reliability and failure-attribution audit
**Status: DONE (2026-12-17)**: `HARNESS_RELIABILITY_AUDIT.md`, RL-0089–RL-0120, spec phase4-r20.
After Steps 5–8, before Phase 4.5. Harness QA, not formal evaluation: no performance
work, no coverage reduction, no scope expansion. Instructions (user):
`/Users/nuoyajiang/Workspace/next_instructions/final_audit_instructions.rtf`.
- **Six independent audits (subagents), isolated worktrees and stacks:** A adapters and
  parameter bindings; B fixtures and isolation; C correctness oracles; D stateful
  generation; E dynamic execution; F failure attribution and reporting. Shared-code
  changes go through the primary agent.
- **Risk-based runtime campaign** across all three suites and V1–V4, by distinct
  harness paths, starting from same-version baseline controls; follow-up rounds on
  unvalidated and defect-affected paths; configurable overnight budget. Not the full
  suites.
- **Mandatory failure attribution** for every unexpected failure (harness,
  infrastructure, fixture, capability assumption, expected unsupported, genuine
  incompatibility, genuine correctness failure, insufficient evidence), with the
  existing verdicts. No unexplained exception becomes FAIL_COMPATIBILITY; the listed
  preconditions (running artifacts, fixture, SQL, bindings, expectation, oracle,
  baseline, reproducibility) are checked first.
- **Evidence and replay** for every failure; unknown commits reconciled, never retried
  blindly; representative failures reproduced from exported plans.
- **Defect policy:** reproduce, root-cause, find shared paths, fix, regression test,
  rerun, regenerate plans, invalidate unreliable evidence. Expectations are never
  edited to make tests pass.
- **Attribution mechanism verified** with negative and mutation controls (malformed
  test, bad fixture, wrong expectation, infrastructure failure, expected rejection,
  reproducible incompatibility, unresolved commit): false passes and false failures.
- **Final completeness audit** of the adopted and V4 suites against the deck,
  contracts, inventory, bounds, decisions, capability registry, exports and ledgers.
- **Deliverable:** `HARNESS_RELIABILITY_AUDIT.md` plus machine-readable evidence, and
  the Phase 4 exit assessment; commit and freeze; stop at the Phase 4 exit.
- **Closing work (formerly Step 10, P4-09, P4-10), folded in 2026-12-17.** The audit
  already covers Step 10's mutation, failure and replay regressions (audit §7), the
  obligation-to-plan completeness check (§8) and the freeze. What remains is done as the
  audit's last part:
  - Regenerate the report, STATUS and the handover mirrors.
  - Write `PHASE4_ACCEPTANCE.md` gate by gate, in the same style as
    `PHASE3_ACCEPTANCE.md`, drawing on `reports/phase4_exit.json` and the audit.
  - Produce the Phase 4.5 handoff:
    - admitted counts by mode × configuration × transition × format × fixture complexity;
    - a seeded, stratified **~100-case fixed benchmark** across all three suites, for P01
      and P11;
    - the **atomic sweep order**: every ready atomic case, ranked by unlock value (how
      many pending Stateful and Dynamic tests its evidence cell unblocks), with ties broken
      deterministically.

### Step 10: Retired (2026-12-17)
Folded into Step 9 (see "Closing work" above); kept as a heading so older references
(WORKLOG) still resolve.

---

## 3. Phase 4.5: performance, without changing coverage

All cases in this phase come from the frozen Phase 4 manifest. Case IDs never change;
the execution policy is recorded separately.

**Two benchmarks (decided 2026-12-17).**
- The **fixed ~100-case benchmark** measures before and after: P01 runs it under today's
  execution method and P11 compares baseline with optimized.
- The **atomic sweep** is the scale benchmark. It runs the ready atomic cases (about 28,800)
  on the optimized path, in unlock-value order, so a partial sweep still opens the most
  tests. It is also the evidence run. Stateful and Dynamic histories wait on measured
  atomic evidence (D11: 0 of the 250 schema-evolution histories are ready today; the
  pending tests need 14,058 distinct Stateful cells and 18,179 Dynamic evidence keys). Its
  results are recorded with `capability-record`, admission is revalidated (IDs unchanged),
  and Stateful and Dynamic tests are then re-selected within the Phase 5 budget.

| Order | Item | Concrete plan against the current code |
|---|---|---|
| 1 | **P01 baseline** (PERF-01) | Run the ~100 selected cases isolation-first: 1 worker, a fresh JVM per invocation, as today. Add monotonic per-phase timers to the executor (Compose, attestation, Spark start, fixture, operation, transition, oracle, cleanup). Separate cold and warm runs, with repeats. Record the environment manifest (host, Docker VM limits, emulation on or off). |
| 2 | **P02 scheduling** | Add a scheduling key (client pin, server pin, Spark config, isolation policy, session lane, special fixtures) kept apart from case identity. Group fixed-release cases to minimise server swaps. Never reorder anything inside a case. |
| 3 | **P03 infrastructure reuse** | One long-lived Compose project per worker, with allocated ports (the pattern is already proven by the parallel `-f01`/`-v4` stacks). Each case gets its own namespace/warehouse prefix. Re-attest after any server swap. Exclusive environments for empty-volume, fault and catalog-global cases. Quarantine a worker on uncertain cleanup. |
| 4 | **P04 Spark session reuse** | Probably the biggest win, because each step now pays a JVM start under emulation. Generalise `retained_session.py` into a fixed-pin session server with a **proven reset contract** (namespace, temp views, caches, SQL conf). Retained, fresh, client-transition and multi-actor lanes keep their own lifecycles. No extra refreshes are added to hide stale-metadata bugs. |
| 5 | **P05 isolation** (PERF-04) | Contamination tests: case A leaves data, refs, conf and cached metadata behind, and case B must start clean. Run reordered and concurrently. Unresolved commits are quarantined, never cleaned up. |
| 6 | **P07 checkpoint/resume** (PERF-06) | A run manifest fingerprints the frozen inputs. A per-case store records PENDING / RUNNING / TERMINAL / RECOVERY_REQUIRED, with an atomic claim and an attempt ID. Resume works per whole case. Unknown commits go through the existing `reconcile_commit`. Kill tests at all four interruption points. |
| 7 | **P06 parallelism** (PERF-05) | A fixed pool of leased workers. Measure 1 → 2 → 4 workers (more only if the Docker VM has headroom) for throughput, p95, memory and failure rate. Choose the sustained optimum. The opening segments of the atomic sweep are the measured workload. |
| 8 | **P08/P09 caching & reporting** | Cache artifacts by digest (jars, images, builds), never verdicts. The report is derived from durable terminal records. |
| 9 | **P11 differential** (PERF-07) | The same 100 cases under baseline vs optimized policy, compared semantically: verdicts, rows, field IDs, snapshot/ref relations, physical representation, pins, provenance. Any unexplained difference blocks readiness, and the optimization responsible is disabled. |
| 10 | **Atomic sweep** | After P11 passes, run the ready atomic cases on the optimized path, in the handoff's unlock-value order. The run is resumable (P07). Record the results as measured evidence, revalidate admission for Stateful and Dynamic, and report the before and after counts of generated, admitted and executed tests. Failures follow the Step 9 attribution policy. A refused cell becomes an expected-negative step, or stays BLOCKED if the rejection is unregistered (D9). |
| 11 | **P10 estimate & freeze** (PERF-08) | Runtime from measured per-stratum throughput (including the sweep's) over the admitted counts *after* the sweep, giving central and conservative figures. Use cost-aware, coverage-guided selection to pick the Phase 5 Stateful and Dynamic sets within budget (D21). Freeze the Phase 5 configuration, including the D-P45-1 platform choice. |

---

## 4. How work is run and reported

- **Agents:** one per Phase 4 batch / Phase 4.5 workstream, each on its own branch and
  worktree with its own Compose project and port range. Merges are ff-only into
  `ai_main`, serialised by a lock. STATUS and reports are always regenerated, never
  hand-merged, and always against the primary checkout's artifacts (O4).
- **Shared-file owners:** the spec, `CapabilityKey` evidence schema, and ID
  allocation have one owner (the reconciliation step). Batches append to their own
  family files only.
- **Reporting:** each step ends by updating STATUS gate rows from evidence, a WORKLOG
  entry, and DECISIONS for anything decided. The final report follows guide §11: gate by
  gate, counts before and after, blockers, autonomous assumptions, and whether Phase 5
  can start.

## 5. Not doing

- No new engine, catalog product, or storage backend as an axis (D-P4-2 keeps MIG's
  source table as a fixture).
- No formal compatibility claims in Phase 4 or 4.5. No refreshing the frozen main SHA.
- No sampling of mandatory obligations, no merging histories by final state, and no
  trading coverage for runtime.
