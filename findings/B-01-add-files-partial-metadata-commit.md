# B-01 — `add_files` commits a name-mapping property before importing; a failed import leaves it

**Type:** behavioural finding (observation). **Not** a confirmed cross-version
incompatibility. **Not** a confirmed Iceberg specification violation. Decision D23
(user, 2026-12-17). Ledger: RL-E-014, RL-0116.

## What was observed

`CALL system.add_files(...)` failed during the import, and the target table's catalog
pointer had nonetheless moved: one new metadata file, no new snapshot, and a new table
property `schema.name-mapping.default`. Visible rows were unchanged.

| Run | Client × server | Format | Operation | Import failure | Verdict |
|---|---|---|---|---|---|
| `run-p4e-smoke-blocked`, `run-p4e-smoke-blocked2` | 1.12.0 × 1.12.0 | V2 | MIG.add_files_filter | `No FileSystem for scheme "s3"` | FAIL_UNSAFE_REJECTION |
| `s9-r1c-atomic-1101` (CASE.AT.c9d6eb715eeb89ba3a1c) | 1.10.1 × 1.10.1 | V3 | MIG.add_files_path | `Failed to get file system for path: s3://…/stage-…-manifest.avro` | FAIL_UNSAFE_REJECTION |

The verdict comes from the strict GLOBAL.NO_COMMIT_ON_REJECTION rule, which D23 keeps.

## Mechanism (source)

`AddFilesProcedure` (apache-iceberg 1.10.1 and 1.12.0) calls
`ensureNameMappingPresent(table)`, which commits the property in its own transaction
before the import starts. `SparkTableUtil` then writes the import manifests with
`new HadoopFileIO(conf)` (1.10.1 line 372, 1.12.0 line 370). If that write, or anything
after it, fails, the first commit stays.

## Why it is not classified further (D23)

- **Not version skew.** The behaviour is the same at both pinned ends: client-side
  ordering in the procedure, not an interaction between releases.
- **No established specification clause.** No clause of the table spec or of an
  adopted contract (REST OpenAPI) has been identified that forbids this additive
  property commit. The harness's own rule forbids it, and the verdict follows that rule.
- **Every observation so far was triggered by our environment.** The pinned Spark image
  has no S3 Hadoop filesystem (RL-0116). The import therefore never reached the
  behaviour `add_files` is meant to test.

## Evidence that would be needed to escalate it

1. After Phase 4.5 adds the S3 filesystem (work item C01), a run where the import fails
   for a reason that is **not** our environment, showing the same partial commit. An
   example is a deliberately invalid source file, with an attested stack and a
   same-version baseline.
2. The same procedure on the other pinned releases (1.10.2, 1.11.0, frozen main),
   to tell an invariant ordering from a version-specific one.
3. A cited clause (specification, procedure documentation, or adopted contract) that
   the commit contradicts, before any "specification violation" wording.

Until then, it is reported as this behavioural finding. Any future occurrence keeps its
FAIL_UNSAFE_REJECTION verdict, with this finding as its attribution.
