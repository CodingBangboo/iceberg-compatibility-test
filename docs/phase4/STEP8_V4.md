# Phase 4 Step 8: the V4 experimental lane (P4-07)

Branch `phase4/step8`. Assumptions: **A-P4-12** (one V4 standing rule), **A-P4-13** (V4
operation variants). Ledger: RL-0080 to RL-0085 (see §6). Frozen main is unchanged:
`3c9c63e64aea7c51fc8d824cf27e14a312fccba6` (release `main-3c9c63e64aea`); the stable pins
are the Phase 3 pins. Nothing in this step resolved a newer commit.

<!-- STEP8-NUMBERS: filled from the committed reports at the end of the step -->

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

<!-- STEP8-SUITES -->

## 5. Representative runtime validation

<!-- STEP8-RUNTIME -->

## 6. Harness defects found, fixed and regression-tested

<!-- STEP8-DEFECTS -->

## 7. Completion audit and the P4-07 determination

<!-- STEP8-DETERMINATION -->
