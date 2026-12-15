# Worklog

Append-only. One entry per slice, newest last. Written so that work can resume from
these files alone if conversational context is lost.

Conventions: **ASSUMED** marks a documented assumption made to keep moving; every one
is also listed in `DECISIONS_NEEDED.md` for review. **MEASURED** marks something
verified by running it.

---

## 2026-12-15 — Slice 0: Quickstart gate, pin resolution, runnable stack

**Done.** Commits `b7bf279`, `2da2325` on `ai_main`.

- Ran and inspected the official Spark Quickstart (the mandated Phase 3 first action).
- Resolved all 8 release pins; built 4 catalog servers from release tags.
- Attested 4 client x server combinations (both diagonals, both mismatch directions).
- Added the derived status page.

**MEASURED, load-bearing for later work:**
- `databricks/docker-spark-iceberg` compose is stale; `minio/minio` and `minio/mc` are
  gone from Docker Hub. Authority is `apache/iceberg @ site/docs/spark-quickstart.md`,
  which uses RustFS.
- `tabulario/spark-iceberg` bakes in Iceberg 1.8.1 (below the 1.10.1 floor) — unusable
  as the client actor.
- Fixture default backend is sqlite in `/tmp` with no volume; recreating the container
  loses all catalog state while leaving warehouse files orphaned.
- `apache/iceberg-rest-fixture` publishes tags only up to 1.10.1, and ships only
  sqlite-jdbc, so Postgres required images we build ourselves.
- All four stable releases declare `SUPPORTED_TABLE_FORMAT_VERSION = 4` and really do
  create format-version=4 tables. V4 is not main-gated.
- Spark's `to_json` omits null fields unless `ignoreNullFields=false`; a missing key is
  not a null value. Caught by the oracle on the first attestation run.

**Corrected during review:** gate 7 is a Phase 3 gate covering eight representative
behaviours, not the 342-operation inventory (that expansion is Phase 4). An earlier
claim of mine said otherwise and was wrong.

**Next:** gate 3 (persistence, in full).
