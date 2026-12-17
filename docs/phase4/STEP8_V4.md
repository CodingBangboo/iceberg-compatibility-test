# Phase 4 Step 8: the V4 experimental lane (P4-07)

Branch `phase4/step8`. Assumptions: **A-P4-12** (one V4 standing rule), **A-P4-13** (V4
operation variants). Ledger: RL-0080 to RL-0085 (see §6). Frozen main is unchanged:
`3c9c63e64aea7c51fc8d824cf27e14a312fccba6` (release `main-3c9c63e64aea`); the stable pins
are the Phase 3 pins. Nothing in this step resolved a newer commit.

**Result in one paragraph.** All three shared suites now carry a complete, fully specified
V4 experimental lane under one rule, extended with 10 V4-only operations (5 with adapters,
two of them helper-written). The offline audits find no implementation gap in the Atomic
and Dynamic V4 lanes; the Stateful lanes carry only the 9 curated interactions inherited
from Step 6 (RL-0072). 84 V4 test results (18 runs) were produced on two isolated stacks across all four release
configurations: 80 counted (10 of them the harness-defect results that were then fixed and
rerun), 2 mutation controls, 2 contaminated and excluded. They found **seven harness
defects** (RL-0082 to RL-0088, all fixed, regression-tested and rerun) and **eleven V4
findings**, five of them confirmed cross-version mechanisms. The Phase 4 exit check now
has 21 requirements (17 + 4 for P4-07); all are met. Spec frozen as **phase4-r19**.

## 1. What was wrong with the V4 lane before Step 8

Steps 5–7 generated the V4 and main lanes of all three suites, but under two rules that
disagreed for no reason in the evidence:

| Adapters | At format 4, before Step 8 | Consequence |
|---|---|---|
| Batch A (`DataPlaneAdapter`, 128 operations at V4) | `evidenced_formats = (1, 2, 3)`: no claim **and no probe standing** | 2,144 stable and 1,206 main atomic V4 cells, and every stateful/dynamic history through them, were permanent genuine unknowns: never probed, never pending |
| Batches B–E (144 operations) | their V1–V3 documentation claim ("documented Spark DDL") carried into V4 | 2,600 stable and 1,460 main atomic V4 cells ADMITTED on a claim no V4 evidence supports |

The guide is explicit that "stable format-4 support is not proof of main-only draft
capabilities", and the same is true of adopted-format documentation.

**The rule now (A-P4-12, RL-0080).** At the draft format no documentation claim applies,
for any family; only recorded evidence (`spec/capability`) can say SUPPORTED. Whether a V4
cell is a capability probe (atomic) or *pending atomic evidence* (stateful, dynamic) comes
from the **V4-R01 operation audit**, per operation and release configuration. No audit
entry means no standing. Format-independent operations and structural expected-negative
contracts are untouched. Adopted-lane counts are identical in all three suites
(verified after every regeneration).

## 2. V4-R01, expanded: the operation audit

`v4/V4-R01-operation-audit.json` (generator `scripts/v4_audit.py`, offline, executes
nothing) is part 2 of V4-R01. Part 1 (`v4/V4-R01-feature-audit.json`, Phase 3) audits the 14
features; part 2 applies it to every operation of the inventory and every V4 variant, in
each of the four release configurations:

* the operation's **V4 code path**, derived from the planner's own model of its atomic
  case at V4: read only, metadata-only commit, appending snapshot, snapshot that removes
  or rewrites rows, manifest rewrite, pointer move, table create, or a safe-rejection
  contract;
* the **features** that path exercises per configuration, with part 1's classification
  as corrected by execution (V4-F14 is live at 1.12.0 for leaf manifests);
* the **standing** (probe or not, with the reason);
* the **registered expected rejections** that reach the case at V4;
* the **static claim** the adapter made at V4 before Step 8, reconciled against measured
  evidence (`measured_at_v4`: `spec/capability` entries at format 4 and the mapped Phase 3
  slice cases);
* a **fixture-production hazard** flag where the atomic case's own fixture removes data
  files, which main's v4 producer refuses (29 operations; see §5 for what was measured).

## 3. V4 operation variants and helper-written cases (V4-R03, D-P4-4)

`spec/phase1/operations.json` is an imported, hash-checked copy of the research package
and is never edited. V4-only operations live in `v4/V4-operations.json` (A-P4-13): an
existing category (FORMAT), atomic cells only in their declared cell (format 4, or 3 for
the upgrade into V4), always in an experimental lane, and adapters outside family
discovery (`adapters/v4_variants.py`), so the Stateful search pool, and with it every
adopted history, is unchanged.

| Variant | Feature | Cell | How | Expected outcome (basis) |
|---|---|---|---|---|
| `FORMAT.v4_snapshot_timestamp_ahead` | V4-F02 | V4 | helper `snapshot-timestamp --offset-ms 1` (public API: `SnapshotParser`, `TableMetadata.Builder.setBranchSnapshot`, `TableOperations.commit`) | accepted everywhere (positive control); probe |
| `FORMAT.v4_snapshot_timestamp_behind` | V4-F02 | V4 | the same, `--offset-ms -1` | main client: client-local `ValidationException` (ER-FORMAT-V4-001, guard `TableMetadata.java` 1265); stable client through a main server: server-side 400 → `BadRequestException` (ER-FORMAT-V4-002, post-observation, source-grounded); stable/stable: no check exists, probe |
| `FORMAT.v4_manifest_layout` | V4-F05 / F14 / F08 | V4 | one Spark SQL append | graded: rows, every snapshot's file pointer exists; **observed, not graded**: the encoding of each level against V4-R01 |
| `FORMAT.v4_upgrade_3_4` | V4-F01 | V3 | `ALTER TABLE … SET TBLPROPERTIES ('format-version'='4')` (the existing upgrade adapter, bound 3 → 4) | probe; format evolution into the draft format, which no suite reached before (inventory: upgrade_1_2, upgrade_2_3 only) |
| `FORMAT.v4_geo_bounds` | V4-F09 | V4 | helper `geo-append`: geometry column via the schema API, two points via `Parquet.writeData` + `GenericParquetWriter`, `newAppend` | the points' bounding box (x/y little-endian doubles) as typed `content_stats` in main's root manifest, or in the legacy bound maps of a stable writer; read from object storage only (Spark 3.5 has no geometry type) |
| `FORMAT.v4_relative_location` | V4-F03 | V4 | disposition | BLOCKED_FIXTURE: no writer emits a relative path at any audited ref; no REST update unsets a location (javap) |
| `FORMAT.v4_column_files` | V4-F07 | V4 | disposition | BLOCKED_FIXTURE: `ColumnFile`/`ColumnFileStruct` are package-private on main; no writer (javap) |
| `FORMAT.v4_vector_type` | V4-F10 | V4 | disposition | KNOWN_UNSUPPORTED: specified, not implemented |
| `FORMAT.v4_constraints` | V4-F11 | V4 | disposition | KNOWN_UNSUPPORTED: specified, not implemented |
| `FORMAT.v4_write_default_expression` | V4-F12 | V4 | disposition | KNOWN_UNSUPPORTED: specified, not implemented; the only guard is in spark/v4.2, not this harness's Spark 3.5 runtime |

V4-F13 (equality deletes at V4, unresolved) needs no variant: `DELETE.equality_*` and
`MAINT.rewrite_delete_manifests` at V4 are probes, and their outcome is the measurement.
V4-F04/F06/F08 (main writes, stable reads) are the stable-client × main-server cells and
the Dynamic suite's client rollbacks from main.

The helper (`infra/fixture-helper/FixtureHelper.java`, v5) never grades. Its commands
run on the client container against the jars of the release under test, as the
operation itself (`FIXTURE-HELPER <command> …`, a `DataPlaneAdapter` route), and every
result records the helper source sha256 it was built from.


## 4. Generation and execution admission

Unchanged in principle (D20): generation never consults evidence; D11 gates execution.
A V4 step with standing and no measured record is BLOCKED_PENDING_ATOMIC_EVIDENCE and
names its atomic candidates (`pending-links.jsonl`). Candidate IDs do not depend on
evidence. Revalidation after `capability-record` admits what the evidence now supports.

### Suite counts, V4 lanes (generated coverage, not results)

`experimental_v4` = stable pairs at V4 (and the V3 → V4 upgrade variant);
`experimental_main` = every pair with the frozen main build, all formats.

| | Atomic V4 lane | Atomic main lane | Stateful V4 | Stateful main | Dynamic V4 | Dynamic main |
|---|---:|---:|---:|---:|---:|---:|
| obligations / candidates | 5,600 | 12,537 | 1,504 | 3,384 | 122,544 | 615,416 |
| fully specified, executable now (admitted) | 5,224 | 11,591 | 276 | 585 | 1,031 | 7,368 |
| fully specified, pending atomic evidence | (probes are the evidence) | | 872 | 1,991 | 121,349 | 604,974 |
| specified, blocked otherwise | 8 | 28 | 0 | 1 | 164 | 3,074 |
| no test: inapplicable / unsupported by the client / technically blocked | 192 / 96 / 80 | 747 / 81 / 90 | 68 / – / 16 | 159 / – / 36 | | |
| no test: needs another lane | | | 128 | 288 | | |
| **implementation gaps** | **0** | **0** | 144 (RL-0072, inherited) | 324 (RL-0072, inherited) | **0** | **0** |

Before Step 8 (same generators, Step 7 commit): Atomic V4 lane 2,144 genuine unknowns and
2,600 claim-admitted cells → 16 genuine unknowns (multi-argument transforms, no Spark 3.5
DDL) and 4,608 probes; Stateful V4 lane BLOCKED 788 → 4, pending 159 → 872; Dynamic V4
lane blocked 90,404 → 164, Dynamic main lane blocked 113,804 → 3,074. **Adopted-lane
counts are identical in all three suites** (Atomic 16,688; Stateful 4,512; Dynamic 360,960).

Two further suite fixes came from the runtime campaign: RL-0088 (the 543 admitted
main-lane Stateful tests had no case id and could never run; they now do) and the
measured V4 evidence (39 `spec/capability` entries at format 4), which admitted the
tests whose every step it covers.

### Coverage (`reports/v4_lane_coverage.json`, `scripts/v4_coverage.py`)

* **By operation:** every table operation of Batches A–E has a V4 cell in both lanes; with
  a registered test: A 124, B 75, C 45, D 30, E 27 (V4 lane); the rest have dispositions
  (no meaningful binding at V4, specified-not-implemented, client cannot express it).
* **By release configuration:** Dynamic main-lane V4 walks start at main/main 10,586,
  main/stable 43,674, stable/main 43,324 and stable/stable 57,962 (into main).
* **By workload pattern:** all six patterns (data, schema, partition, format evolution,
  historical state, maintenance) appear at V4 in both lanes, Stateful and Dynamic.
* **By transition direction (Dynamic V4 lane):** client upgrade 38,088, client rollback
  38,088, server upgrade 55,512, server rollback 55,512; every ordering class (single,
  both mixed orders, loop, repeated, partial reverse, the eight closed 4-walks), restart
  controls and the multi-actor lane.

### Exports

`atomic-suite export`, `stateful-suite export` and `dynamic-suite export` now take
`--lane`; the V4 and main lanes were exported in `plan-export/1`. No V4-only exporter exists.

| Export (`--lane experimental_v4 --lane experimental_main`) | Records | sha256 | Time |
|---|---:|---|---:|
| Atomic | 18,137 (16,815 executable, 36 specified-blocked, 1,286 no test with reason) | `136444050f5a73a04c3d36c8670e5563812f5c3cb0d5b1389e702aea6b8349c4` | 9 s |
| Stateful | 4,888 | `3f53c8a33e979168725629b633f55b43dc33d0970c118f369fdbac6450f62d18` | 6 s |
| Dynamic | 737,960 | `83129cfd5aefb0f22a0b2e69af0041410ff2175cd510a0e6f92cb9646dea5a50` | 29 min (25.6 GB, not kept) |

### Generation time and resources (this machine)

| Suite | Wall clock | Peak RSS |
|---|---:|---:|
| Atomic (34,825 obligations) | 8.2 s | 47 MB |
| Stateful (9,400 obligations, search included) | 272 s | 1,678 MB |
| Dynamic (1,098,920 candidates, 7 workers) | 99 s | 182 MB per worker |
| V4-R01 operation audit | < 5 s | — |
| V4 lane coverage report | 14 s | — |

## 5. Representative runtime validation

Bounded and risk-based, never the complete suites (instruction 5). Two isolated stacks:
`icebergcompat-s8` (REST on 8681, server 1.12.0) and `icebergcompat-s8m` (8691, frozen main
server), each attested by `doctor` at V4. Fresh `spark-sql` processes (D22 default). The
D20 flow throughout: run the atomic probes, `capability-record`, revalidate, then run the
Stateful and Dynamic tests whose evidence is now measured. The record is the V4-R05
ledger's `phase4_step8` section (`scripts/v4_ledger.py`, annotations in
`v4/V4-R05-step8-annotations.json`).

**Executed: 84 result files in 18 runs**: 80 counted, 2 mutation controls, 2 invalid
(contaminated, kept and excluded).

| Verdict (counted) | n |
|---|---:|
| PASS_SUPPORTED | 53 |
| PASS_EXPECTED_REJECTION | 2 |
| BLOCKED_FIXTURE | 18 |
| BLOCKED_CAPABILITY_UNKNOWN | 3 |
| INCONCLUSIVE_COMMIT | 2 |
| FAIL_COMPATIBILITY | 2 |

| By configuration | stable/stable 36 | stable/main 14 | main/stable 7 | main/main 23 |
|---|---|---|---|---|

Classification: measured behaviour 53, confirmed mechanism 14, expected unsupported 2,
harness defect 10 (each fixed and rerun), unresolved 1 (S8-F7). Mutation controls: 2 of 2 detected (atomic
main/main insert; dynamic client upgrade 1.12.0 → main), each at the mutated step.

**Paths exercised (instruction 5):**

| Target | Evidence |
|---|---|
| Legacy Avro manifests | 1.10.1 writes Avro list + Avro leaves at V4 (`FORMAT.v4_manifest_layout`) |
| Parquet leaf manifests | 1.12.0 writes Avro list + Parquet leaves; MAINT oracles read them through Spark's Parquet reader (RL-0084); `MAINT.rewrite_manifests` PASS on them |
| Main's root manifest | read independently: tracked-file rows with typed `content_stats`, no manifest list; typed geo bounds (V4-F09) graded |
| V4 fixtures, helper-written cases | V4-F02 ahead/behind (helper v4+), V4-F09 geo bounds (helper v6), V3 → V4 upgrade |
| Stateful schema / partition / format evolution | S1 partition evolution + MERGE across specs (1.12.0), S2 and S3 helper `unknown` column + promotion + bucket partitioning + insert (1.12.0 and main/main): all PASS; format evolution into V4 atomic on 4 configurations |
| Binary upgrades and rollbacks | D1 client 1.10.1 → 1.12.0 PASS; D2 client 1.12.0 → 1.10.1 FAIL_COMPATIBILITY (S8-F11); D3 client 1.12.0 → main PASS; D4 client main → 1.12.0 FAIL_COMPATIBILITY (S8-F10); D5 server 1.12.0 → main after a schema change PASS; D6 server main → 1.12.0 PASS |
| Unsupported-operation handling | main client V4-F02: PASS_EXPECTED_REJECTION (registered before the run); stable client through main server: 400, registered post-observation, then PASS_EXPECTED_REJECTION; 1.10.1 geometry write: safe rejection, unregistered → BLOCKED |
| Unknown-commit reconciliation | main client × 1.12.0 server INSERT: CommitStateUnknownException after a non-JSON 500; independent reconciliation UNKNOWN (S8-F7) |
| Independent physical and metadata assertions | catalog DB pointer, metadata.json, object listings, Avro and Parquet manifests and main's root manifest, read without the client under test |

**Findings (V4-R05; none enters an adopted denominator):**

| | Classification | Finding |
|---|---|---|
| S8-F1 | confirmed mechanism | A main client cannot commit V4 data through a stable 1.12.0 server: HTTP 500 "Cannot parse missing list: manifests" (the 500 itself violates REST.BAD_REQUEST_IS_400). A main client can still create a V4 table there and upgrade a V3 table to V4 (metadata-only commits) |
| S8-F2 | confirmed mechanism | V4-F02 is enforced only where main code applies the snapshot: stable 1.10.1 and 1.12.0 accept a child 1 ms before its parent; a main server refuses it with 400; a main client refuses it locally |
| S8-F3 | measured | Manifest layout per writer at V4 (Avro/Avro; Avro/Parquet; Parquet root), matching V4-R01 as corrected |
| S8-F4 | measured | 1.12.0 accepts and applies an equality delete at V4 (V4-F13, stable half) |
| S8-F5 | confirmed mechanism | On main at V4 the single-file fixture is refused ("Cannot remove data files in v4"): DELETE/UPDATE/MERGE cases end BLOCKED_FIXTURE before the operation, so the registered v4-producer rejections stay unexercised |
| S8-F6 | measured | Format evolution into V4 works for 1.10.1, 1.12.0 and main clients on 1.12.0 and main servers |
| S8-F7 | unresolved | Unknown-commit reconciliation of a two-commit step (CREATE then INSERT) returns UNKNOWN: the data commit did not apply, but the reconciler models one commit per step (handed to Step 9) |
| S8-F8 | measured | Geometry bounds: main writes typed geo bounds (V4-F09); 1.12.0 writes legacy bound maps; 1.10.1 cannot write geometry Parquet |
| S8-F9 | confirmed mechanism | `MAINT.rewrite_manifests` has no producible precondition on main at V4: the adaptive tree folds a small table into the root manifest |
| S8-F10 | confirmed mechanism | A V4 table written by main is unusable by stable 1.12.0 (its SnapshotParser rejects the snapshot): no read, no DROP. Corrects V4-R01 V4-F04 (`corrections_from_execution`) |
| S8-F11 | confirmed mechanism | A V4 table written by 1.12.0 (Parquet leaves) is unreadable by 1.10.1 ("Custom types are not yet supported"): two stable releases that both accept format 4 are not read-compatible at it. Explains Phase 3's BLOCKED V4 client rollback |

S8-F10 and S8-F11 are graded FAIL_COMPATIBILITY by the shared rule and recorded as
measured cross-version incompatibilities at a draft format. They are safe failures (no
mutation, no wrong data), and nothing here is a claim against an adopted format.

**Not run (bounded):** the complete V4 suites (Phase 5); retained-session and multi-actor
lanes at V4; transition tests through the V4 variants (they are atomic-only, A-P4-13);
the 1.10.2 and 1.11.0 servers at V4.

## 6. Harness defects found, fixed and regression-tested

| Ledger | Found by | Defect | Fix | Regression |
|---|---|---|---|---|
| RL-0080 | offline audit | two inconsistent V4 rules (Batch A no standing; B–E adopted-format claims at V4) | one rule + V4-R01 operation audit | `test_v4_lane.py` (11 tests) |
| RL-0081 | javap | T3 said V4-F02's rejection path needs non-public API; F09 had been called a blocker | helper `snapshot-timestamp`, `geo-append`; variants | `test_v4_lane.py` |
| RL-0082 | run (1.10.1 F02 case) | helper missed pretty-printed snapshot JSON; child kept the parent's id | one JSON function + `self-test` | `test_fixture_helper_rewrites_pretty_printed_snapshot_json` |
| RL-0083 | run (1.12.0 layout) | layout observation counted a dropped table's leftover files | diff against the fixture's captured listing | `test_manifest_layout_counts_only_objects_the_commit_wrote` |
| RL-0084 | run (MAINT at V4) | physical observer read Avro only: blind to 1.12.0's Parquet leaves and main's root manifest | Spark's Parquet reader in the client container; root trees flattened | 3 tests; live PASS on 1.12.0 and main |
| RL-0085 | run (main fixture) | fixture/root failures recorded generic lines, not the root cause | root causes from raw stderr (incl. bare exception lines) | 3 tests; live: "Cannot remove data files in v4" recorded |
| RL-0086 | run (1.10.1 geo) | helper committed in two steps, so a refusal left a mutation | one Iceberg transaction | live rerun: safe rejection |
| RL-0087 | run (1.12.0 × main roots) | the root's DROP ran in the client under test, which cannot load a main-written table: order-dependent isolation | catalog-row cleanup by the harness | `test_leftover_table_is_cleared_...`; live reruns PASS |
| RL-0088 | run (S3) | 543 admitted main-lane Stateful tests had no case id (stable-only pin source) | mint with `atomic_suite._pins` | `test_admitted_stateful_tests_with_the_main_build_get_a_case_id`; S3 PASS |

**Operator error, recorded and not counted:** a queued rerun on `icebergcompat-s8` started
while another case was still running on the same table `wg.t`; both results
(FAIL_UNSAFE_REJECTION, FAIL_CORRECTNESS) were contamination, are marked invalid in the
ledger and were rerun sequentially (both then PASS / correctly BLOCKED). It shows that
isolation inside one stack depends on strict sequencing: an input for Step 9 and Phase 4.5
P05.

## 7. Completion audit and the P4-07 determination

| Instruction 6 item | Where |
|---|---|
| Updated V4-R01 capability audit | `v4/V4-R01-operation-audit.json` (part 2, 352 operations incl. 10 variants × 4 configurations) and `v4/V4-R01-feature-audit.json` (`corrections_from_execution`: V4-F04 added) |
| Updated V4-R05 experimental ledger | `v4/V4-R05-experimental-ledger.json` → `phase4_step8` (suite coverage, feature ledger per the contract fields, 84 executed results, 11 findings); Phase 3 keys untouched |
| Complete exported suites | V4 and main lanes of all three suites, `plan-export/1` (§ Exports; checksums in the WORKLOG entry) |
| Counts | §4 table; `reports/*_completeness.json` `by_lane` |
| Coverage by operation, pattern, configuration, direction | `reports/v4_lane_coverage.json` |
| Representative execution | §5 and the ledger |
| Harness defects, fixes, regression evidence | §6; RL-0080 to RL-0088 |
| Generation time and resources | §4 |
| Offline completeness checks | `scripts/atomic_completeness.py`, `stateful_completeness.py`, `dynamic_completeness.py`, `step4_accounting.py`, `v4_audit.py --check`, `phase4_exit.py`: all current; 854 unit tests pass |

**Determination: P4-07 is satisfied for suite definition and representative validation.**

* Frozen artifacts: main `3c9c63e64aea…` and the Phase 3 stable pins, unchanged; attested
  at V4 on both stacks.
* Version-specific draft audit: V4-R01 extended to every operation and configuration,
  static claims reconciled against measured evidence (execution wins).
* Real format-4 obligations: complete V4 and main lanes in all three suites, generated
  independently of evidence; 10 V4 variants for the draft features without an operation.
* Separate ledger; V4 outside every adopted denominator (exit requirement V4-2).
* Stable/main paths included; no synthetic substitution.

**What this does not claim, and what remains:**

* Not empirical coverage. Executed coverage is the 80 counted cases of §5; most V4
  candidates wait for atomic evidence (Phase 4.5 selection, Phase 5 execution).
* Remaining gaps: the 9 curated interactions of RL-0072 (all lanes, inherited); the
  registered main v4-producer rejections for DELETE/UPDATE/MERGE cannot be reached
  through the current single-file fixture (S8-F5): a V4-specific fixture would be needed
  to exercise them; V4 variants are atomic-only.
* Open: S8-F7 (multi-commit reconciliation, Step 9); the S8-F2 hazard (a stable-written V4
  table with non-monotonic snapshots later handled by main) is untested; V4-F13's main
  half is unresolved (its fixture is unproducible on main, S8-F5).
