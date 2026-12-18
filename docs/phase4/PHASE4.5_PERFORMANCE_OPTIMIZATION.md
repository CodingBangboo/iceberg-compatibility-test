# Phase 4.5 — Performance Optimization & Evaluation Readiness

**Project:** Apache Iceberg Spark client / catalog server compatibility testing framework  
**Status:** Implementation addendum for the approved v0.6 roadmap  
**Execution order:** Phase 4 (full suite implementation) → Phase 4.5 → Phase 5 (formal evaluation)

## 1. Mission and authority

Optimize the execution of the complete Atomic, Stateful, and Dynamic test suites before formal evaluation. The objective is to reduce wall-clock time and resource consumption without changing the meaning, coverage, correctness, or reproducibility of a test.

**Optimize execution, not coverage.** The v0.6 deck remains the scope authority. This addendum introduces an engineering stage, not a new compatibility scope. It does not replace the existing research package, workload-generation specification, or Phase 3 acceptance gates. Do not reinterpret the release dimensions, table formats, or scenario classifications.

Phase 4.5 begins after the Phase 4 suite implementation baseline is available. Benchmarking may begin earlier for engineering feedback, but early results are not the final readiness evidence. Phase 5 uses the frozen, validated execution configuration produced here.

### Non-negotiable invariants

- Preserve all mandatory coverage obligations, including both release mismatch directions, diagonals, V1–V4 obligations, curated and generated workloads, coexistence scenarios, and all four client/server binary transition directions.
- Preserve ordered operations, transition placements, parameter bindings, fixtures, expected outcomes, session semantics, and independent correctness oracles.
- Preserve the same persistent table and required history within a workload. A rollback changes the component binary, not the table format or persisted history.
- Never replace a real binary transition with a simulation, a restart of the same version, or a fresh table.
- Never convert unknown support into expected rejection or silently drop blocked obligations. A client-local rejection does not establish server compatibility.
- Keep case IDs stable under scheduling changes; record the execution configuration separately. Do not deduplicate distinct histories merely because their final logical states match.
- A benchmark pass, artifact attestation, or optimized execution smoke test is not a formal compatibility result.

## 2. Optimization backlog

| ID | Optimization | Priority | Required outcome |
|---|---|---|---|
| P01 | Representative benchmark | P0 | Measured baseline and optimized throughput for all three suites |
| P02 | Configuration-aware scheduling | P0 | Reduce redundant release configuration changes |
| P03 | Docker Compose reuse | P0 | Amortize safe infrastructure initialization |
| P04 | Spark session reuse | P0 | Reuse sessions only where session and isolation contracts permit |
| P05 | State isolation | P0 | Independent cases cannot observe or modify each other's state |
| P06 | Resource-aware parallel execution | P0 | Bounded independent workers, measured scaling and contention |
| P07 | Checkpoint and resume | P0 | Durable, idempotent result recording and safe recovery |
| P08 | Artifact caching | P1 | Reuse verified immutable images, JARs, resolution and builds |
| P09 | Incremental reporting | P1 | Durable per-case evidence and progressively generated summaries |
| P10 | Runtime estimation | P0 | Empirical estimate based on the actual admitted suite |
| P11 | Optimization correctness | P0 | Differential validation against an isolation-first baseline |

P0 items are readiness requirements. P1 items should be implemented where useful; any deferral must be explicit, with its impact recorded. No performance target is assumed before measuring the actual environment.

### Carried-in correctness work (Phase 4 Step 9, decision D23)

| ID | Work | Priority | Required outcome |
|---|---|---|---|
| C01 | Add an S3-capable Hadoop filesystem to the pinned Spark image | P0 | `hadoop-aws` plus its pinned AWS SDK, version-matched to the image's Hadoop 3.3.4, checksum-pinned like every other dependency (no floating tag), with s3a/s3 configuration for the client container. Then lift the two technical blocks: `MigOp.STAGING_MANIFEST_OPS` (RL-0116) and `StreamOp.TABLE_IO_OFFSET_STORE` (RL-0113). Rerun the affected tests: MIG.add_files_path/table/filter and the 1.10.x streaming reads, at least on the same-version baselines and the cross-version cells Step 9 measured. Regenerate the suites, and re-measure their capability cells |

C01 changes infrastructure, not grading. GLOBAL.NO_COMMIT_ON_REJECTION stays strict (D23).
If a rerun reproduces the `add_files` partial metadata commit for a reason other than
the environment, record it against the behavioural finding
`findings/B-01-add-files-partial-metadata-commit.md`. Keep the verdict
FAIL_UNSAFE_REJECTION. Do not reclassify it as an incompatibility or specification
violation without the evidence that finding lists.

## 3. Establish an isolation-first baseline (P01)

Use the existing Docker Compose stack and executor. Define a conservative reference execution policy: isolated case state, no cross-case session reuse unless already required by the case, one worker, explicit artifact attestation, and all normal assertions enabled. Do not redesign the framework merely to obtain a benchmark.

Select approximately 100 admitted representative cases (a proposed starting benchmark size, not a coverage limit). Use deterministic stratified selection and save the exact case IDs. Include:

- Atomic operations across release pairs, formats, and representative operation families.
- Curated and automatically generated stateful sequences with different lengths, history and physical-state requirements.
- Dynamic sequences covering client upgrade/rollback, server upgrade/rollback, mixed transitions, multiple placements, and retained versus fresh session lanes.
- Coexistence, negative controls, and failure/recovery scenarios where admitted; real V4 cases where executable.

Do not fabricate runnable cases for blocked strata. Record missing strata and the corresponding obligation IDs. Use a smaller pilot if necessary, then expand the benchmark to cover the required execution mechanisms.

Record cold and warm runs separately; repeat representative measurements enough to reveal variability. Use identical case sets, pins, fixture inputs, resource limits, and assertions for baseline and optimized comparisons. Record host CPU, available memory, disk, Docker configuration, concurrency, software versions, benchmark selection seed and commit.

Collect per-case and per-batch metrics:

- Queue wait, image/build/pin resolution, Compose startup, readiness/attestation, Spark startup, fixture preparation, operation execution, transition duration, oracle/verification, cleanup, evidence serialization.
- Wall time, throughput (completed cases/hour), p50/p95 case duration, peak CPU/RAM, disk usage and I/O, retries, infrastructure failures and resource contention.
- Counts by mode, release pairing/path, initial/current format, transition count and session lane.

Use monotonic clocks for durations. Distinguish overhead from actual execution and distinguish planned, admitted, attempted, terminal and successfully verified cases. An expected rejection is not a successful mutation. Preserve the existing verdict taxonomy.

## 4. Execution architecture and scheduling (P02–P06)

```mermaid
flowchart TD
    A[Frozen suite + pin lock + coverage ledger] --> B[Classify execution requirements]
    B --> C[Deterministic scheduler]
    C --> D[Compatible fixed-release batches]
    C --> E[Exclusive dynamic / coexistence / fault workloads]
    D --> F[Resource-bounded worker pools]
    E --> F
    F --> G[Existing executor and independent oracles]
    G --> H[Durable results + evidence + checkpoint]
    H --> I[Incremental reports and readiness metrics]
```

### 4.1 Configuration-aware batching (P02)

Group compatible fixed-release cases by effective client/server artifact pins and infrastructure requirements. Table format alone is not necessarily an infrastructure boundary, but incompatible format/session/fixture requirements must prevent reuse. Use a deterministic ordering within groups. Do not reorder operations or transitions inside a case.

A suggested scheduling key includes client pin(s), server pin, Spark/runtime configuration, catalog/backend and object-store configuration, isolation policy, session lane, special fixture requirements, and fault-injection requirements. Keep scheduling keys separate from semantic case identity.

For dynamic workloads, group only by compatible initial environment and lifecycle requirements. Each complete ordered transition path must still execute independently with its own preserved state. Before reusing a worker for a subsequent case, return it to the next case's verified initial environment; never inherit the previous case's final release or table history accidentally.

```python
# Illustrative interfaces; adapt to existing repository architecture.
for plan in frozen_admitted_plans:
    requirements = classify_execution_requirements(plan)
    queue.enqueue(plan, requirements, stable_schedule_key(plan))

while queue.has_pending():
    worker = pool.acquire_compatible_worker(queue.peek_requirements())
    plan = queue.claim(worker)
    try:
        worker.ensure_initial_environment(plan)
        worker.attest_effective_runtime(plan)
        worker.prepare_isolated_case_state(plan)
        result = existing_executor.execute(plan, worker)
        evidence_store.commit_terminal_result(plan.case_id, result)
    finally:
        worker.cleanup_or_quarantine()
        pool.release(worker)
```

The pseudocode omits fault handling and durable claim details; sections 5–6 define the required safety semantics. Do not bypass existing executor assertions for batching.

### 4.2 Infrastructure reuse (P03)

Reuse Docker Compose services across compatible cases when their lifecycle contracts allow it. Prefer amortizing object store, catalog database, and compatible catalog server initialization rather than starting a complete stack for each atomic test.

- Keep worker-specific Compose project names, ports, volumes, networks and credentials isolated as needed.
- Verify readiness and effective versions before use and after replacement. A tag or requested image name is not runtime attestation.
- Separate per-case catalog/warehouse state from shared infrastructure; never run destructive global cleanup against another worker's state.
- Cases requiring empty-volume negative controls, catalog-global mutations, backend replacement, fault injection or exclusive service access must obtain an appropriately isolated environment.
- Preserve the required catalog database and object-store volumes during a dynamic case; clean up only after its evidence is durable.
- Quarantine a worker after failed cleanup, uncertain side effects, incompatible configuration or failed attestation. Recreate it before reuse if necessary.

### 4.3 Spark session reuse (P04)

Reuse a Spark application/session only for compatible fixed-pin cases when a validated reset contract exists. Reset or isolate session/catalog configuration, current namespace, temporary views, caches, mutable SQL settings, actor-specific credentials and other state relevant to the test. A new SQL session may still share underlying Spark state; verify actual isolation rather than assuming it.

Respect required semantics:

| Lane | Rule |
|---|---|
| Fixed-release isolated atomic/stateful | Reuse only if reset and isolation are proven |
| Retained client during server transition | Same live Spark application must survive the replacement |
| Fresh-session control | Create the required fresh session/application; do not silently reuse |
| Client upgrade or rollback | Actually replace the client runtime and attest the requested new binary |
| Multiple live Spark actors | Preserve distinct live applications, pins and actor provenance |
| Fault injection / session-sensitive behavior | Dedicated lifecycle as specified by the case |

Session caching must never hide a stale-metadata bug. Preserve the planned refresh behavior and cache-related assertions; do not add an unconditional refresh to make an otherwise failing test pass.

### 4.4 State isolation and lifecycle (P05)

Assign each independent case a unique, traceable namespace/table/warehouse prefix and fixture state, or a dedicated backend when namespace isolation is insufficient. Use stable logical IDs and worker/attempt-specific physical resource names. Record their mapping in evidence. Ensure that test identity does not change merely because physical resource names differ.

Within a stateful or dynamic workload, retain the same logical table, UUID, required namespace properties, history, snapshots/refs and physical artifacts. Do not reset state at operation or binary-transition boundaries. Use existing independent metadata/storage oracles to validate preservation.

Add cross-case contamination tests: deliberately leave data, refs, configuration or cached metadata in case A and verify case B starts from its specified state. Run the same tests in different orders and concurrently. Cleanup must not remove another case's objects or evidence. Unresolved commit state must be quarantined rather than silently cleaned or reused.

### 4.5 Resource-aware parallelism (P06)

Parallelize independent cases, not dependent steps of a single history. Intentional concurrency within a test is controlled by that test's semantics and is not replaced by worker-level parallelism.

Start with one worker, then test 2, 4 and additional worker counts only where host capacity allows. Measure throughput, tail latency, memory pressure, CPU saturation, disk I/O and infrastructure failure rate. Choose a configurable worker limit based on measured sustained throughput, not maximum theoretical concurrency.

Use exclusive leases for shared mutable services and fault-injection resources. A worker must own all resources affected by its transitions or faults. Bound Spark driver/executor memory, container resources and concurrent startup/build activity. Apply backpressure when resources are exhausted. Record resource-related failures as infrastructure outcomes rather than Iceberg incompatibility.

A simple fixed-size pool with explicit leases is sufficient for this phase; distributed orchestration is optional and must not be introduced without a demonstrated need.

## 5. Durable checkpointing and resume (P07)

Freeze the plan manifest, canonical case IDs, spec revision, adapter/oracle revision, artifact lock, and execution-policy version before a run. Store their fingerprints in a run manifest. Reject incompatible resume attempts; create a new run or explicitly perform a validated migration instead.

Use durable case-level state such as PENDING, RUNNING, TERMINAL, and RECOVERY_REQUIRED. These are scheduling states, not replacement compatibility verdicts. Persist claims and attempt IDs atomically, with worker ownership and recovery information. Store logs, ordered steps, effective pins, assertions, request boundaries, and artifact references before committing a terminal result. Make result commits idempotent for a given case/attempt and keep an auditable attempt history.

On restart:

1. Validate the run manifest against the frozen inputs.
2. Verify durable terminal records and evidence; skip already completed cases unless an explicit rerun policy requests otherwise.
3. Recover abandoned claims. Determine whether an interrupted operation could have committed.
4. For unknown commit, use the existing reconciliation and failure-semantics contract. Never blindly retry an ambiguous mutation.
5. If safe continuation cannot be established, retain the failed attempt and quarantine the old resources. A deliberate fresh whole-case attempt must use isolated state and preserve the original evidence.
6. Continue outstanding cases without changing their ordered semantics or coverage obligations.

For the initial implementation, resume at whole-case granularity. Mid-workload resume is optional and requires independently validated state/transition recovery. Do not resume a partially mutated table merely because a step counter was saved.

Test process termination before execution, during a write, after evidence creation but before terminal commit, and after terminal commit. Demonstrate no lost or double-counted terminal cases, no blind retry of unknown commits, and no cross-case state contamination.

## 6. Caching and incremental reporting (P08–P09)

Cache verified immutable artifacts by content digest and relevant build inputs, not mutable tags. Include source commit, dependency lock, build configuration and platform in build-cache identity as applicable. Verify cached content against the artifact lock; fail closed on mismatches. Cache artifact resolution and builds, not compatibility verdicts or mutable table state. Preserve credential redaction in cache metadata and evidence.

Persist per-case results incrementally. Derive dashboards and reports from durable terminal records and the frozen coverage ledger rather than in-memory counters. Distinguish inventory, planned obligations, admitted cases, blocked/unknown obligations, attempts, terminal outcomes and verified coverage. Separate engineering benchmarks and controls from formal Phase 5 results. Make aggregation deterministic and idempotent; preserve failure evidence and attempt history.

Report per mode, release pair/path, format, operation family, and verdict using the existing taxonomy. Do not infer pair compatibility from a partial run or from an operation rejected locally. Any unfinished or unexecuted obligation remains visible.

## 7. Estimate full evaluation runtime (P10)

Use actual Phase 4 planner output rather than the raw Cartesian product as the executable denominator. Reconcile every obligation with the coverage ledger. Count distinct admitted plans, not only operation candidates, and distinguish them from blocked obligations and formal controls.

Stratify by suite, release configuration/path, workload length, transition count, session requirements and isolation cost. Estimate from measured batch throughput, preferably using the optimized worker configuration chosen in section 4.5.

For a simple serial baseline:

```text
T_serial ≈ sum_k(N_k × mean_case_time_k) + non_amortized_overhead
```

For independent optimized batches:

```text
T_estimated ≈ sum_k(N_k / measured_effective_throughput_k)
              + exclusive_setup_and_transition_overhead_not_already_measured
              + recovery/reporting_allowance
```

The second expression is a conservative sequential-strata model; use measured mixed-batch throughput or a resource-constrained scheduling simulation if strata overlap. Do not divide an already parallel throughput estimate by worker count again. Avoid double-counting setup and transition overhead already included in measured throughput.

Provide a central and conservative estimate based on measured variability, with assumptions about cache warmth, available resources, failures, retries and exclusive workloads. Clearly state uncertainty for unmeasured strata. Report whether the desired evaluation window is realistic; do not silently reduce mandatory coverage to fit a deadline.

## 8. Differential correctness validation (P11)

Execute the same frozen benchmark plans under the isolation-first baseline and optimized policies. Compare semantic outcomes, not raw timestamps, random physical paths or generated snapshot IDs. Canonicalize nondeterministic identifiers only through explicit mappings that preserve relationships and history; never normalize away a meaningful discrepancy.

Compare:

- Terminal verdict, expected error class, request boundary and failure attribution.
- Exact expected rows and schema/field-ID relationships; partition/spec and format evolution.
- Snapshot/ref/history relationships, table identity continuity and relevant physical delete/DV representation.
- Effective runtime pins, ordered transitions, session identity constraints and coexistence provenance.
- Independent oracle results, negative controls and mutation detection.
- Coverage ledger and canonical case IDs before and after scheduling changes.

Any unexplained semantic difference is a readiness blocker. Disable the implicated optimization or correct it, then rerun affected strata. Baseline and optimized failures may both be legitimate compatibility findings; matching failure alone does not prove correctness if either run lacks required evidence.

## 9. Phase 4.5 acceptance gates

| Gate | Acceptance evidence |
|---|---|
| PERF-01 Baseline benchmark | Saved stratified case manifest, environment manifest, timing breakdown and raw metrics for all executable required modes |
| PERF-02 Scheduling | Identical canonical case set and coverage ledger; reduced or justified configuration changes; no internal reordering |
| PERF-03 Infrastructure/session reuse | Real runtime attestation, reset validation, retained/fresh/multi-actor controls, measured startup savings or documented safe fallback |
| PERF-04 Isolation | Cross-case contamination and cleanup controls pass under reordered and parallel execution; dynamic state preservation verified |
| PERF-05 Parallel execution | Resource-bounded scaling measurements, exclusive resource leases and consistent semantic outcomes |
| PERF-06 Checkpoint/resume | Interruption/recovery tests pass; durable evidence, idempotent aggregation and unknown-commit handling demonstrated |
| PERF-07 Differential correctness | Frozen baseline and optimized cases compared; no unresolved semantic divergence; mandatory oracles and mutation controls preserved |
| PERF-08 Runtime/readiness | Actual admitted case counts, measured throughput, runtime estimate and frozen evaluation configuration; outstanding blockers explicit |

Additionally report P08 artifact caching and P09 incremental reporting implementation status and evidence. Mark each gate PASS, PARTIAL, BLOCKED or NOT_STARTED based on actual artifacts and tests; do not declare readiness from a checklist alone. If a particular optimization cannot safely be enabled, retain the conservative execution policy for affected cases and include its cost in the runtime estimate. Mandatory correctness and coverage requirements cannot be waived for performance.

## 10. Deliverables and suggested implementation order

Reuse existing CLI, schemas, repository layout and Compose architecture. The following are suggested logical deliverables, not mandatory filenames or new subsystems:

- Benchmark selection manifest, raw metrics and baseline/optimized benchmark report.
- Configuration-aware scheduler, isolation policies and worker resource configuration.
- Durable run manifest, checkpoint/result store and resume integration tests.
- Differential correctness report and contamination/negative-control evidence.
- Frozen Phase 5 evaluation configuration, admitted-plan census and runtime estimate.
- Updated status report with evidence links, actual gate states, limitations and deferred P1 work.

Recommended order: inspect current executor and benchmark → implement safe grouping and infrastructure reuse → validate session and state isolation → implement durable checkpointing → measure bounded parallelism → validate caching and reporting → differential benchmark → freeze evaluation configuration and publish readiness report. Incremental engineering runs are encouraged, but formal Phase 5 starts with a coherent frozen baseline.

## 11. Instructions to the coding agent

First inspect the current repository and identify existing implementations, contracts, and tests relevant to P01–P11. Reuse rather than duplicate them. Report missing requirements and implement only what is necessary for Phase 4.5. Follow the v0.6 deck and existing Phase 3/4 contracts when choosing interfaces. Do not expand compatibility scope, replace the generator, or modify semantic test plans to improve benchmark numbers.

After implementation, run the acceptance checks and provide evidence for PERF-01 through PERF-08, benchmark comparisons, actual admitted suite size, recommended worker configuration, estimated Phase 5 runtime and unresolved blockers. Keep status reporting synchronized with actual execution evidence. Do not claim formal compatibility findings or full evaluation completion from performance benchmarks.
