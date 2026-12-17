# Step 5 completion under D20: a complete, executor-consumable Atomic suite

D20 (user, 2026-12-16) asks Steps 5–7 to produce complete, fully specified tests, not
only obligation manifests. Missing measured evidence blocks execution admission, not
test generation. This note records how the Atomic suite was brought to that
definition, and what remains.

Branch `phase4/d20-generation-vs-admission`. Ledger RL-0058–RL-0067.

## Definition used by the audit

A fully specified atomic test has all of the following:

- version bindings with resolved pins;
- a fixture: root SQL, then setup steps with their SQL;
- the operation's SQL. Runtime identities appear as `{{placeholders}}` the executor binds from the validated fixture, or as a stated run-time computation;
- an expected outcome (success, expected rejection, or probe);
- the expected modelled state after a success;
- at least one specific assertion: an adapter oracle, the row model, a metadata or state oracle, or a safe-rejection check.

`scripts/atomic_completeness.py` checks this for every obligation from the export the executor consumes, and fails on any implementation gap. Its output is `reports/atomic_completeness.json`.

## Completeness audit after the gap closure (offline; nothing executed)

| | before D20 | after |
|---|---:|---:|
| obligations | 32,100 | 34,575 |
| **fully specified tests** | 28,575 | **32,150** |
| of which admitted for execution | 25,289 | **28,764** |
| of which specified but blocked | 3,286 | **3,386** |
| legitimately inapplicable (no test can exist) | 2,075 | 2,075 |
| unsupported by the pinned client (no test can be written) | 150 | 150 |
| no test: blocked fixture or unknown capability | 1,300 | 200 (technically blocked) |
| **implementation gaps** among them | 13 operations (10 of the 12 fixture-blocked, 3 of the 4 unknown) | **0** |

The new obligations come from three sources: the parameter map's extra bindings, the 13 new adapters, and the V4 cells that are no longer refused.

The 3,386 specified-but-blocked tests break down as:

| status | tests |
|---|---:|
| BLOCKED_CAPABILITY_UNKNOWN | 3,325 |
| NOT_APPLICABLE for the pair (`STREAM.upgrade_checkpoint`: no newer client) | 40 |
| BLOCKED_FIXTURE (`CAT.credentials`: the fixture server vends no credentials) | 20 |
| BLOCKED_ARTIFACT | 1 |

The 3,325 unknowns are in the V4 and main-build lanes, where adapters have no evidenced claim.

One SQL is computed at run time: `SNAP.rollback_time`'s instant, the midpoint between two snapshot timestamps.

No test can exist for these:

| category | operations | reason |
|---|---|---|
| inapplicable | 42 | below a fixture's format floor, a format-defined variant at another format, or a path the inventory scopes out |
| unsupported by the client | `FORMAT.v3_geo`, `v3_timestamp_ns`, `v3_variant` | Spark 3.5 has no such type |
| technically blocked | `FORMAT.v3_encryption` | no KMS in the stack |
| technically blocked | `CAT.credential_expiry` | nothing is vended |
| technically blocked | `FORMAT.v3_multi_transform` | no Spark 3.5 syntax for a multi-argument transform |

## What changed

1. **Generation is separate from admission.**
   - `atomic_suite.specify()` rebuilds any test, admitted or not.
   - `materialize()` is `specify()` followed by admission, and raises `NotAdmitted` for a blocked test.
   - An obligation with no test raises `NoTest` and exports its reason.
2. **Standalone export (`plan-export/1`, `planner/export.py`).** It is shared by all three suites:
   - `iceberg-compat atomic-suite export`;
   - `iceberg-compat plan --export` for stateful and dynamic plans, including transition instructions and pending-evidence links.

   Records are canonical JSON with a sha256 over the stream.
3. **D20 items 1–3 (RL-0062).**
   - A `BLOCKED_PENDING_ATOMIC_EVIDENCE` step and plan status. Admission keeps modelling the success path, so every pending step is named.
   - Each pending step links to the atomic candidate IDs that would supply its evidence.
   - `iceberg-compat revalidate` and `atomic-suite revalidate` re-decide admission under current evidence. They refuse a changed candidate set.
4. **Implementation gaps closed (RL-0058).** 13 adapters:
   - 6 nested-schema operations, on a spec-faithful auxiliary `nested` table;
   - 2 identifier operations, on a typed-key auxiliary table. `SCHEMA.identifier_float` is a safe negative with ER-SCHEMA-007.
   - 4 V3 probes: default read, default write, row lineage, and `unknown`;
   - `TYPE.uuid`.

   The pinned Java fixture helper gained `add-column`, which adds a uuid or unknown column through the Iceberg API of the release under test. Its compile cache is now keyed on the source too (RL-0064).
5. **Inherited restrictions removed.**
   - `PART.create_*` no longer refuses V4 (RL-0060).
   - The V3 cells of `DELETE.position_read` and `DELETE.position_sequence` use a spec-valid inherited fixture (RL-0059): a position delete written at V2, then an explicit V2 → V3 upgrade. The binding records this as `inherited_from: 2`.
6. **Parameter map resolved against the specification (RL-0063).**
   - Every parameter key of every binding is classified into one of 8 classes, with none unclassified (`spec/reconciliation/parameter_map.json`).
   - Ten operations are expanded along spec-grounded domains:
     - partition-transform source types, with the Appendix B hash verified against the spec's own test vectors;
     - every downgrade target;
     - all four combinations of sort direction and null order;
     - `PART.add_bucket` on a string source as well as an int one.
   - Expected-rejection entries can now be scoped to a binding. ER-FORMAT-003 covers the V3 → V1 skip downgrade.
   - The Step 4 sense of the "declared-parameter map" item was curated parameters that adapters cannot bind. The curated load now shows no `PARAMETERS_NOT_BINDABLE` blocker.
7. **The audit is a regression check.** `scripts/atomic_completeness.py --check` and `tests/unit/test_d20_step5.py`.

## Validation runs (limited, per D20)

Isolated stack `icebergcompat-d20`, server 1.12.0, client 1.12.0. The cases were selected from the regenerated manifest.

**run-d20-validate (40 cases):** 36 PASS_SUPPORTED, 2 PASS_EXPECTED_REJECTION, 2 BLOCKED_CAPABILITY_UNKNOWN.
- **New adapters:** all 6 nested operations, `identifier_composite`, and `TYPE.uuid` (probe) passed as supported. `identifier_float` was an expected rejection, matching ER-SCHEMA-007.
- **Restored cells:**
  - `DELETE.position_read` and `DELETE.position_sequence` at V3 with the inherited fixture: PASS_SUPPORTED.
  - `FORMAT.format_downgrade` V3 → V1: PASS_EXPECTED_REJECTION, matching ER-FORMAT-003.
- **Parameter-map bindings:**
  - all 23 typed `PART.create_*` bindings: PASS_SUPPORTED, so the bucket, truncate and time partition paths matched the modelled values;
  - `PART.add_bucket` on a string source: PASS_SUPPORTED;
  - the second `SORT.null_order` binding: PASS_SUPPORTED.
- **V3 probes:**
  - `FORMAT.v3_row_lineage` and `FORMAT.v3_unknown`: PASS_SUPPORTED.
  - `FORMAT.v3_default_read` and `FORMAT.v3_default_write`: BLOCKED. The client rejected `ADD COLUMN c INT DEFAULT 7` with `UnsupportedOperationException: Cannot add column c since setting default values in Spark is currently unsupported`. The request was observed at the server, and there was no forbidden mutation. With nothing registered before the run, this correctly stays BLOCKED, not an expected rejection.

**run-d20-mutation:** 4 cases with deliberately wrong expectations: `SCHEMA.add_nested`, `PART.create_bucket` (decimal), `TYPE.nested_null`, and `DELETE.position_read` at V3 (inherited). All 4 were FAIL_CORRECTNESS, so 4/4 detected.

These runs only verify that the implementation works. They are not suite results, and the full Atomic suite was not executed.

## Still open

- **RL-0066:** the `position_deleted` fixture used by `META.position_deletes`, `META.files`, `META.all_delete_files`, `MAINT.rewrite_position_deletes` and `MAINT.rewrite_position_filter` accepts a deletion vector. Their V3 cells therefore exercise DVs under that fixture name. This is pre-existing and labelled.
- **RL-0067:** `PART.create_identity` on timestamp and timestamptz sources is not generated, because its partition path is not modelled.
- **V4 cells of the new data-plane adapters are specified but blocked.** Those adapters evidence V1–V3 only, by the extensibility rule. V4 belongs to Step 8.
- **Default values in Iceberg's Spark 3.5 integration are rejected, as measured on 1.12.0.** Registering this as an expected rejection needs a source-guard citation first. Registering it from the observation would be post-observation and must be labelled so.
