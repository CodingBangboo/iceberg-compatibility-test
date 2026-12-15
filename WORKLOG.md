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

---

## 2026-12-15 — Slice 1: gate 3 (persistence) + independent oracles

**Done.** Gates 2 and 3 now met.

- `oracles/catalog.py` — catalog read over REST (namespace properties, table pointer,
  snapshot ids and parent chain), independent of Spark.
- `oracles/storage.py` — warehouse listing with pagination, and table metadata JSON
  parsed straight from object storage. Independent of both Spark and Iceberg.
- `services/state.py` — `capture` reads three independent sources (catalog DB, catalog
  REST, object storage); `compare` runs 16 identity / history / reachability checks.
- `services/redact.py` — credential redaction, applied at capture time.
- `services/compose.py` — project-scoped lifecycle; `remove_volume` refuses any volume
  not prefixed with the project name.
- `runner/persistence.py` + `iceberg-compat gate3`.
- `runner/transitions.py` + `infra/compose/spark/retained_session.py` — transition
  machinery and the retained-session driver (written, NOT yet exercised).

**MEASURED:**
- Gate 3 passes on client/server 1.10.1 and 1.12.0: 16 checks before mutation, rows
  intact, post-restart write appends exactly one snapshot, history preserved.
- Negative control works for the right reason: Postgres `system_identifier` changes
  (7719398317517500452 -> 7719399907474595877) and the catalog 404s. 13 checks fail.
  Warehouse objects survive, so the failure mode is precisely orphaning.
- Gate 2 re-run on all 4 combinations WITH the metadata oracle; `format-version` and
  table UUID agree between catalog REST and the storage-parsed metadata file.
- Spark reserves `owner` as a namespace property and refuses to set it, so
  `fixtures.json`'s "namespace" recipe is not executable as written (Q1 / A2).
- A redaction ordering bug was caught by its own test: with the generic `key: value`
  pattern first, "Authorization: Bearer <token>" masked only the word "Bearer" and left
  the token in plain text. Specific patterns must precede generic ones.

**Next:** the Phase 3 workload-generation addendum (`docs/PHASE3_WORKLOAD_GENERATION_IMPLEMENTATION.md`).
Gap analysis: the planner it specifies does not exist at all.
