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

---

## 2026-12-15 — Slice 2: the planner (workload-generation addendum)

**Done.** `docs/PHASE3_WORKLOAD_GENERATION_IMPLEMENTATION.md` required a planner that
did not exist. Built it; WG-01..WG-11, WG-14, WG-15 pass (64 tests). WG-12/WG-13 need
the executor wiring and are NOT yet claimed.

New `planner/` package:
- `state.py` — frozen copy-on-write abstract state. Symbolic snapshot tokens and a
  logical table id; runtime UUIDs/ids are never guessed.
- `operations.py` — adapter protocol with the three concepts kept separate
  (structural applicability / version capability / expected effect). 14 adapters
  covering all eight Gate 7 behaviours, mapped to REAL inventory IDs.
- `workloads.py` — policy, bounded DFS from both empty and seeded roots, curated
  loader, union on exact semantic identity.
- `releases.py` — configuration grid, four-direction edge graph, bounded walks with
  NO visited set, placement vectors, schedule compilation.
- `admission.py` — stepwise revalidation after binding; blocked prefix propagates.
- `ledger.py` — candidate vs case identity, coverage counters.
- `plan.py` + `iceberg-compat plan`.

**MEASURED (plan run, 2x2 execution subset, 3 ops / 1 transition):**
- 342 inventory operations visible: 14 READY, 328 NO_ADAPTER.
- Census registered before gating: 64 configuration cells, 96 directed edges.
- 1,104 obligations: 256 atomic, 80 stateful, 768 dynamic.
- All four formats bound evenly (276 each); all four directions present (192 each).
- Provenance: 224 atomic, 256 curated, 848 search.
- 604 admitted with case IDs, 16 admitted-with-expected-negative, 260 blocked.
- Blocked reasons are honest: unknown capability for `WRITE.conditional_overwrite`
  and `MAINT.rewrite_binpack` (gap G02), and V4 draft feature support unaudited.
- Curated lane: 5 of 44 declared interactions compile; 39 retained with explicit
  NO_ADAPTER reasons.
- executed = 0.

**Bugs caught by the WG tests themselves:**
- Workloads lost which root they were generated from, so seeded-root sequences were
  replayed from an empty catalog ("table does not exist" x364). Root is now part of
  the workload identity.
- `DeleteRowsCow` overrode `capability()` wholesale, so `DeleteRowsMor` inherited an
  unconditional SUPPORTED and bypassed the V2 format floor. `capability()` is now a
  template method enforcing the floor; subclasses override `declare_capability`.
- `union()` sorted by hash and truncation dropped every curated workload.

**Next:** WG-12 / WG-13 — execute generated plans through the Compose executor.

---

## 2026-12-15 — Slice 3: WG-12 / WG-13, generated plans executed for real

**Done.** `runner/execute.py` runs generated plans against the live stack using the
same adapters that generated them, so there is no second hand-written path.

**MEASURED — all four modes executed (client 1.10.1 / server 1.10.1, V2):**

| Plan | Provenance | Result |
|---|---|---|
| atomic `WRITE.insert_values` | curated | PASS_SUPPORTED, rows 5/5 |
| stateful `SCHEMA.rename_top -> READ.scan` | curated | PASS_SUPPORTED, rows 4/4 |
| stateful `DELETE.row_mor -> FORMAT.upgrade_2_3 -> READ.scan` | search | PASS_SUPPORTED, rows 2/2 |
| dynamic, same workload + server upgrade at boundary 1 | search | PASS_SUPPORTED |

The dynamic plan performed a real `server_upgrade[1.10.1^1.12.0]` mid-workload:
container replaced, both named volumes preserved, client process unchanged, **16/16
durability checks passed before the suffix ran**, and the subsequent format upgrade
and read both succeeded on the retained table. State was retained, not recreated.

**WG-13 mutation test:** injecting `v=11` where the table holds `v=10` produced
`FAIL_CORRECTNESS` and the two following steps were correctly marked `NOT_RUN` — the
blocked-prefix rule working on a real run, not just in a unit test.

**Bug caught while verifying, worth recording:** the first WG-12 run reported
`rows 0/0 match=True` for every post-delete step. The seeded fixture inserted a single
`p='b'` row, which `DELETE.row_mor` removed, so the whole suffix asserted an empty
table against an empty table — green and meaningless. The seeded root now uses the
real `base` fixture (four rows, two commits, two partition values, one NULL), so a
delete leaves rows behind. Three guard tests added so this cannot regress.

**Next:** gate 5 (execute the extension lanes), gate 6 (two live Spark actors),
gates 7-9, clean-machine replay for WG-14.

---

## 2026-12-15 — Slice 4: gate 5 (upgrade extensions) MET

`runner/extensions.py` + `iceberg-compat gate5`. Ten generated paths executed on the
real stack, reported as a separate lane that does not feed core acceptance.

| Path | Directions | Placement | Result |
|---|---|---|---|
| client_upgrade_b1 | client_upgrade | (1,) | PASS |
| client_upgrade_b2 | client_upgrade | (2,) | PASS |
| client_rollback_b1 | client_rollback | (1,) | PASS |
| server_rollback_b1 | server_rollback | (1,) | PASS |
| server_roundtrip_write | SU then SR | (1,2) | PASS |
| server_roundtrip_nowrite | SU then SR | (1,1) same-boundary control | PASS |
| mixed_server_first | SU then CU | (1,2) | PASS |
| mixed_client_first | CU then SU | (1,2) | PASS |
| format_upgrade_then_server_rollback | server_rollback | (2,) | PASS |
| format_upgrade_then_client_rollback | client_rollback | (2,) | PASS |

**MEASURED:** all four directions executed; volumes preserved and intermediate state
validated (durability compare) at every one of the 14 transitions; no rollback used a
database restore.

**Two weaknesses found while verifying the first run, both fixed:**
1. Client transitions recorded the pin change but never attested the *effective*
   runtime, so a client "upgrade" that silently reused the old jars would have passed.
   Now the reported runtime is checked against the requested pin and a mismatch is
   FAIL_CORRECTNESS. Observed: 1.10.1->1.12.0 reports 1.12.0, 1.12.0->1.10.1 reports
   1.10.1, in all six client transitions.
2. The original workload never changed format, so "a rollback must preserve the current
   format" was only unit-tested. Added two format-evolving paths with the transition
   placed AFTER the explicit V2->V3 upgrade. Observed: metadata still reports
   `format-version: 3` after rolling the server back to 1.10.1 and after rolling the
   client back to 1.10.1, and the older binary read all 5 rows.

**Not a general compatibility claim.** These are single executed cases on the oldest
and newest pins at V2/V3, not the full matrix.

**Next:** gate 6 (two live Spark actors on one table), then gates 7-9.

---

## 2026-12-15 — Slice 5: gate 6 (Spark cross-version interactions) MET

`runner/interactions.py` + `iceberg-compat gate6`. Three lanes, all passing.

| Lane | Detail | Result |
|---|---|---|
| static_history old->new | producer 1.10.1, target 1.12.0 | PASS, rows 2/2, 3/3, 3/3 |
| static_history new->old | producer 1.12.0, target 1.10.1 | PASS, rows 2/2, 3/3, 3/3 |
| coexistence | two SIMULTANEOUSLY live sessions, 1.10.1 and 1.12.0 | PASS |

**MEASURED coexistence — this is the part that needed the retained-session driver:**
- Two distinct Spark applications: `local-1797318848553` (1.10.1) and
  `local-1797318848841` (1.12.0), started ~288ms apart and both alive together.
- Actor A parked at a named barrier while actor B read A's rows and appended its own;
  A's process stayed alive throughout (`a_alive_while_b_acts`,
  `a_still_alive_after_b_finished` both true).
- A then refreshed and saw B's row: 3/3 match. That could only happen with B's write
  landing while A was live.
- Actor provenance (`actor`, `actor_release`) recorded on every observation.
- **0 transitions recorded.** Alternation is not a binary replacement: the server pin
  and all stored state were untouched, and `server_container_unchanged` is true in the
  sequential lanes.
- No second engine: both actors are Spark.

`retained_session.py` is now exercised for the first time, with named barriers added so
two sessions can interleave. A single shared barrier could not have sequenced them.

**Test hygiene fix:** my first interaction tests hard-coded a run-id path, which would
have broken on the next run. They now locate the newest matching artifact and skip when
no run exists, and assert that no comparison is a vacuous 0/0.

**Next:** gates 7-9.

---

## 2026-12-15 — Slice 6: gate 4 (server-only upgrade) MET

`runner/server_upgrade.py` + `iceberg-compat gate4`. Both session lanes pass with the
client pin held constant throughout.

**Retained lane — this is the one that answers mission 2:**
- `same_session_spanned_upgrade: True`. The same Spark application (id ...364366188)
  was alive before the server was replaced and continued afterwards; the Spark
  container was never touched.
- 16/16 durability checks passed BEFORE the session mutated anything.
- Historical snapshot read through a tag created pre-upgrade: 2/2 rows, i.e. the
  tagged state still shows what it showed when tagged.
- Uniquely marked append after the upgrade: 4/4 rows.
- The tag still shows 2 rows after that append, so the new write did not disturb
  history.

**Fresh lane** passes separately as the linked control, as the gate requires.

**MEASURED finding, recorded as Q2 — the REST fixture rejects metadata-table and
ref-suffix identifiers.** My first attempt read the tag as `table.tag_<name>` and got
0 rows. Investigating:

```
SELECT ... FROM gate4.t VERSION AS OF 'pre_upgrade'   -> 2 rows (works)
SELECT ... FROM gate4.t.tag_pre_upgrade               -> BadRequestException
SELECT ... FROM gate4.t.refs                          -> BadRequestException
     Malformed request: {"message":"Suspicious Path Character"}
```

Jetty inside the Apache REST fixture rejects the identifier at the HTTP layer before
Iceberg parses it, and the client then cannot parse the error body either ("Cannot
parse missing field: error"). This plausibly blocks the whole `META.*` family (16
inventory operations) and all `tag_`/`branch_` suffix addressing against this catalog.

Not worked around: gate 4 and the planner's `READ.snapshot_id_sql` adapter now use
`VERSION AS OF`, which is the documented form. Whether this is a fixture limitation or
a broader one is exactly what Q2 asks to decide -- the handover already warns the
Apache fixture "is a test implementation, not a proxy for all commercial catalogs".

**Next:** gate 7 (eight representative behaviours + mutation test).

---

## 2026-12-15 — Slice 7: gate 7 (operation granularity) MET

`runner/granularity.py` + `iceberg-compat gate7`. All eight representative behaviours
pass with assertions targeted at what is specific to each, not a generic row count.

| Behaviour | Operation ID | Targeted assertion |
|---|---|---|
| append | WRITE.insert_values | exactly one new snapshot, operation=append, parent = previous current |
| conditional overwrite | WRITE.conditional_overwrite | only predicate-matching rows replaced |
| MERGE duplicate rejection | MERGE.duplicate_source | rejected, NO new snapshot, metadata pointer unchanged |
| nested schema rename | SCHEMA.rename_nested | nested field **id** preserved, read from storage |
| partition evolution | PART.add_identity | new spec id, old spec retained, transform not a column |
| branch/tag time travel | REF.tag_create | tagged state unchanged by a later write |
| delete semantics | DELETE.row_mor | rows gone AND a real position delete written |
| maintenance | MAINT.rewrite_binpack | exact row multiset preserved, UUID preserved |

All eight map to real inventory `operation_id`s and their reserved `test_id`s, verified
against `spec/phase1/operations.json`.

**Mutation tests both detect their specific assertion:**
- wrong expected row -> FAIL_CORRECTNESS via `exact_rows`
- mutated field-ID expectation -> FAIL_CORRECTNESS via `nested_field_id_preserved`

**Three bugs of mine, found by running it:**

1. **Nested rename syntax.** `RENAME COLUMN s.b TO s.label` is a PARSE_SYNTAX_ERROR;
   the target must be the bare new name, `TO label`.
2. **A false positive in my own mutation test.** It counted *any* failure as detection,
   so the field-ID mutation "passed" purely because the rename statement was broken by
   bug 1. A mutation now counts as detected only when exactly the targeted assertion
   fails and the others still pass.
3. **A wrong assertion about deletes, not an Iceberg defect.** MEASURED: a plain
   `INSERT ... VALUES` with four rows writes **four data files**, one per row. So
   `DELETE WHERE id = 1` matched a whole file and Iceberg satisfied it by dropping the
   file -- `deleted-data-files=1`, `total-position-deletes=0` -- regardless of
   `write.delete.mode=merge-on-read`. That is correct and more efficient behaviour, and
   it is a different operation (`DELETE.metadata_partition`). Forcing one data file
   with a `COALESCE(1)` hint makes the same delete produce a genuine merge-on-read
   delete: `added-position-deletes=1`, no data files removed.

Finding 3 generalises: **whether a DELETE becomes a metadata delete or a merge-on-read
delete depends on data-file layout, not only on the write mode property.** Gate 8 will
need the same control.

Gate 8 moved to partial: V2 position deletes are now proven. Equality deletes and V3
deletion vectors remain unproven.

**Next:** gate 8 (equality deletes, V3 deletion vectors), then gate 9.

---

## 2026-12-15 — Slice 8: gate 8 (physical state coverage) MET

`runner/physical.py` + `iceberg-compat gate8`. Representation is proven from **object
storage**, which is client-independent, rather than from metadata tables -- see the Q2
correction below for why that choice matters.

| Case | Representation | Evidence | Result |
|---|---|---|---|
| position_delete_v2 | position delete | `...-deletes.parquet`, data file not rewritten, summary counts > 0 | PASS |
| deletion_vector_v3 | deletion vector | `...-deletes.puffin`, NO new position delete parquet | PASS |
| equality_delete | equality delete | Spark produced position deletes instead | BLOCKED_FIXTURE |

**MEASURED, the clean V2-vs-V3 contrast:**
```
V2 merge-on-read delete -> 00000-2-...-00001-deletes.parquet
V3 merge-on-read delete -> 00000-5-...-00001-deletes.puffin
```
That is CAP-V3-POSITION observed directly: V3 prohibits new position delete files and
uses Puffin deletion vectors instead. The file extension is the proof, and no client
sits between us and it.

Equality deletes are blocked individually with evidence, which the gate explicitly
permits ("Block unresolved fixture capabilities, not the entire core prototype").
Gap G07 moves to partially closed: the absence of a Spark equality-delete producer is
now confirmed rather than assumed.

## CORRECTION — Q2 was too broad, and the real finding is bigger

Yesterday I recorded Q2 as "the REST fixture rejects metadata-table identifiers". That
framing is **withdrawn**. Re-testing across the matrix shows it is a client x server
interaction, not a fixture property:

| server | client 1.10.1 | client 1.12.0 |
|---|---|---|
| 1.10.1 | OK | OK |
| 1.12.0 | **REJECTED** | OK |

Rejection is `Malformed request: {"message":"Suspicious Path Character"}`, returned **by
the server**, so it is server-observed evidence rather than a client-local rejection.
Verified on the failing cell that ordinary operations are unaffected: client 1.10.1
against server 1.12.0 created a table, inserted two rows and read back `count(*) = 2`.
Only metadata-table access fails.

This is an **old client + new server** incompatibility -- deck scenario 1, mission 1 --
scoped to metadata-table addressing, and it is the first genuine compatibility finding
of the project. It is NOT yet classified as FAIL_COMPATIBILITY: the mechanism is
unconfirmed (likely path encoding meeting a newer bundled Jetty) and it has not been
reproduced against a non-fixture catalog. Both are recorded in Q2 as what must be
decided.

Process note: I nearly shipped the wrong finding. It only surfaced because gate 8 needed
metadata tables and I re-tested on a different client.

**Next:** gate 9 (failure semantics), then gate 10 / clean-machine replay.

---

## 2026-12-15 — Slice 9: gate 9 (failure semantics) MET

`runner/failures.py` + `iceberg-compat gate9`. Six cases, every write carrying a
deterministic unique marker.

| Case | Result | Key evidence |
|---|---|---|
| non-conflicting concurrent appends | PASS | both markers retained, exact final rows |
| conflicting concurrent writes | PASS | allowed serial outcome, no lost update, no snapshot cascade |
| known pre-commit failure | PASS_EXPECTED_REJECTION | no new snapshot, pointer unchanged, reconciled **ABORTED** |
| response loss after commit | PASS | reconciled **COMMITTED**, no duplicate marker |
| infrastructure failure | INCONCLUSIVE_INFRA | classified as infra, NOT as FAIL_COMPATIBILITY |
| intentionally wrong data | PASS | wrong value, null-vs-string, missing and duplicate rows all detected |

`reconcile_commit` decides COMMITTED / ABORTED / UNKNOWN from the catalog and committed
state, never from the client's report -- that report is precisely what is missing when
a response is lost. No retry or cleanup is attempted before reconciling.

**Three bugs of mine, each instructive:**

1. **`Popen.wait()` deadlock.** With `stdout=PIPE, stderr=PIPE`, Spark fills the 64 KiB
   pipe buffer, the child blocks writing, and `wait()` never returns. Two runs sat at
   600s and 900s before I diagnosed it. The manual probe used a shell redirect, which is
   why it finished in 30s and misled me. Output now goes to a file.
2. **Concurrent spark-sql corrupts a shared Derby metastore.** `spark-sql` enables Hive
   support by default and creates `metastore_db` in the container working directory. Two
   CONCURRENT sessions collided and left a stale lock that broke *every* subsequent
   session in the container, with Derby stack traces that point nowhere near the cause.
   Fixed globally by adding `spark.sql.catalogImplementation=in-memory` to
   `catalog_conf()` -- nothing here needs a Hive metastore, the REST catalog is the
   catalog. This affects every runner, not just gate 9.
3. **A timer was the wrong mechanism for "response loss".** With Derby gone the insert
   finished before the 15s sleep, so the client *did* observe its outcome and the
   scenario silently never happened. My own assertion caught it. The kill is now
   event-driven: poll the catalog until the commit is observed **server-side**, then kill
   the client -- and also `pkill` inside the container, because killing the local
   `docker exec` leaves the in-container JVM running and the response would not be lost
   at all.

Finding 2 is worth remembering: a stale Derby lock presents as unrelated catalog errors.

**Next:** gate 10 -- clean-machine replay is the last outstanding item.

---

## 2026-12-15 — Slice 10: gate 10 (reproducibility) MET — all ten Phase 3 gates now pass

`runner/replay.py` + `iceberg-compat gate10` / `iceberg-compat replay`.

A reproduction manifest captures exact pins (client jars with sha512, server image and
**source commit**, all supporting infrastructure), the deterministic fixture, the
ordered plan, the oracle, and a case-level replay command. Replay rebuilds the case in
an **isolated Compose project** -- its own containers, network and named volumes -- and
must reach the same verdict.

**A deliberately FAILING case was replayed**, not a passing one. Reproducing a pass is
weak evidence; a case that passes for the wrong reason still passes. The manifest
records `v=11` where the table holds `v=10`.

```
ok  lockfile_unchanged        ok  fixture_reproduced
ok  client_jars_verified      ok  oracle_comparison
ok  isolated_stack_healthy    ok  verdict_reproduced
original verdict : FAIL_CORRECTNESS
replayed verdict : FAIL_CORRECTNESS   => REPRODUCED
```

Replay refuses to run if the lockfile hash has drifted or a client jar fails its
checksum -- replaying against different pins would not be a reproduction. The manifest
contains no credentials (verified) and the isolated project is torn down afterwards.

**Honest caveat, recorded in every manifest rather than glossed:** "clean machine" here
means an isolated project with nothing inherited, not a different physical host. That
part of the gate remains simulated.

## Phase 3 acceptance gates: 10 / 10

| Gate | Status |
|---|---|
| 1 Spec validation | met |
| 2 Version independence | met |
| 3 Persistence | met |
| 4 Server-only upgrade | met |
| 5 Upgrade extensions | met |
| 6 Cross-version interactions | met |
| 7 Operation granularity | met |
| 8 Physical state coverage | met |
| 9 Failure semantics | met |
| 10 Reproducibility | met |

Still open and NOT part of the ten: the real V4 experimental lane (partially
executable; main-only features blocked) and the synthetic extensibility test.

**Next:** the synthetic future-format extensibility test, which is the last separately
mandatory Phase 3 item.

---

## 2026-12-15 — Slice 11: synthetic future-format extensibility MET

`runner/extensibility.py` + `iceberg-compat extensibility`. Pure planner test, no
containers. All seven checks pass.

| Check | Result |
|---|---|
| registry entry parsed | PASS |
| unknown capability stays blocked | PASS |
| planned with mock capability | PASS |
| fixture builder + validator seams | PASS |
| adopted denominators unchanged | PASS (1/2/3/4 all 224 -> 224) |
| reported in its own experimental lane | PASS (adopted 672, v4 224, synthetic 224) |
| core unmodified | PASS (no core module mentions format 99) |

The structural claim is narrow and that is deliberate: **adding a format is data plus
adapters, never a core edit.** It is explicitly not evidence that Iceberg supports any
future format, and it does not substitute for the real V4 lane.

**Two real design gaps this test exposed and fixed:**

1. **`CapabilityEvidence` was keyed only by `operation_id`.** The handover specifies
   `CapabilityKey = {operation_id, actor_pin, server_pin, format, ...}`. It is now a
   proper key with "any" wildcards and most-specific-wins, which is what lets a new
   format supply mock capability without touching the planner -- and also lets a real
   finding be scoped to one client x server cell, which Q2 will need.
2. **Adapters were claiming `SUPPORTED` unconditionally.** `InsertValues` said "append
   is supported on all in-scope formats" and therefore vouched for format 99, which
   nobody has ever tested. Adapters now declare `evidenced_formats`; outside that range
   the claim does not apply and the decision falls back to the ledger, i.e. UNKNOWN.
   An adapter can no longer vouch for a format it has never seen.

Gap 2 is the more serious one: without it, every future format would have been born
"supported" by default. The synthetic test existing is what caught it.

**Follow-up, same slice — two self-inflicted problems:**

1. The `core_unmodified` check was a bare substring match for `"99"` across core
   modules *including* `reports/status.py`. It failed on a prose status label that
   merely described this test. A reporter describing a test in English is not
   format-awareness. The check now scopes to planning and execution **logic**
   (`planner/*`, `runner/execute.py`) and additionally asserts the synthetic id is
   absent from the shipped registry, proving it arrived from outside.

2. **I pushed a commit with two failing tests.** I piped `scripts/check.sh` into
   `tail -3`, which discards the script's exit code -- the pipeline reports tail's
   status -- and then ran `git commit` on the next line regardless. The gate was
   decorative. Fixed forward rather than rewritten, and a note in `check.sh` records
   that it must be invoked as `scripts/check.sh && git commit ...`.

---

## 2026-12-15 — Slice 12: status audit after review questions

Three questions were put to the status page. Answering them honestly split into
bookkeeping, one real gap, and one substantive item.

**Stale labels (my fault, now corrected):**
- **Gate 1** was "largely met". The requirement that a duplicate id, unknown fixture
  or missing source must FAIL validation is in fact enforced -- verified by corrupting
  a temp copy of the package: all three exit non-zero. What was missing was only a
  regression test proving it. Added (`tests/unit/test_spec_validation_negative.py`,
  5 tests). Gate 1 is **met**.
- **WG-13** said unknown-commit reconciliation was unexercised. Gate 9 exercises
  exactly that. Now PASS.
- **WG-14** said clean-machine replay was not demonstrated. Gate 10 does it. Now PASS,
  with the host caveat retained.
- **G01 / G09** were "largely closed" with no actual outstanding work; both are now
  "closed pending review".

**One real gap, found by the question and fixed:** catalog DB schema was *captured*
since slice 1 but never *compared*. `public_schema_tables` was absent from the identity
checks, so a schema migration across a server upgrade would have passed unnoticed. It
is now a durability check, which is what G03 actually asked for.

**One substantive item, now partly closed:** the V4 lane was reachable but essentially
unexercised -- no gate had run a single format-4 case. Gate 7 now runs at V4:

```
all eight representative behaviours PASS on a real format-version=4 table
(client 1.12.0 / server 1.12.0), delete writing ...-deletes.puffin
```

That is the stable-release V4 lane genuinely executed, reported separately from
adopted V1-V3 acceptance. Still blocked and unchanged: the three main-only draft
features and the V4-R01 audit, both of which need the pinned-main build that ADR-0004
deliberately deferred.

---

## Slice: catalog controls, attribution, and reproducibility (2026-12-16)

Prompted by one observation from the user: *"you could have open two containers and
connect them to the same postgres."* That sentence invalidated three separate
"blocked, needs hardware we don't have" records. All three were wrong in the same
way — a missing *process* recorded as a missing *machine*.

**T1a — a second REST catalog.** Lakekeeper (Rust/axum) now runs digest-pinned on the
same Postgres under the `control` Compose profile, alongside a second Apache fixture
release (`rest-b`) on the same database and warehouse. The second fixture removes the
server-replacement confound that every sequential cross-version cell necessarily
carries; the second *implementation* separates an Iceberg protocol defect from a
property of the Apache test fixture, which the JDBC control structurally could not do.

Result: F-01's verdict is unchanged (`FAIL_COMPATIBILITY` — the cell genuinely fails)
but its **attribution** is now the fixture's embedded Jetty, not the REST protocol.
Verdict and attribution are separate fields, with a guard asserting that blaming the
fixture never yields a pass.

**U3 — "clean-machine replay".** One label over three questions. Split into
reconstruction from committed state (closed: audited by `iceberg-compat provenance`,
then proved by a real `--no-cache` rebuild, repeated against a genuinely empty Gradle
dependency cache), CPU-architecture independence (closed: a
native arm64 lane reproduced gate 8 across 22 assertions), and kernel/daemon/hardware
(genuinely needs a second machine, and the least likely of the three to change an
Iceberg verdict).

### Defects this slice found, mostly our own

- **Floating base images in our own Dockerfiles.** The no-floating-tags rule was
  enforced on the lockfile but not on the `FROM` lines that decide which JDK a catalog
  server is built with and runs on. Now index-digest pinned, with a guard.
- **The rebuild check was not rebuilding.** First version omitted `--no-cache`:
  18 seconds, git fetch and Gradle both `CACHED`, reported PASS with an identical jar
  digest. The identical digest looked like the strongest evidence and was the clearest
  symptom.
- **`resolve` silently produced a less-resolved lockfile** when `--v4-commit` was
  omitted — pinned-main artifacts vanished and the V4 lane reverted to
  `BLOCKED_ARTIFACT`. It now reads the frozen SHA back from `built-images.json`.
- **`available_platforms` was truncated at the first match**, so multi-arch images
  looked single-arch. A conclusion drawn from that bad data ("Lakekeeper is amd64
  only") was repeated for two commits before being rechecked.
- Two label/number mismatches: the status page printed "{met} largely met" while
  counting strictly `"met"`, and a hand-maintained test count that has drifted three
  times is now deleted rather than updated.

Unchanged theme: every harness defect found was a check that passed without checking
anything, and all were caught by assertions rather than review.

---

## Phase 3 closed — gate 10 scope narrowed (2026-12-15)

User decision D8: gate 10's "clean machine" does not require varying the kernel, Docker
daemon or physical hardware, which are not Iceberg or catalog-server variables. U3c is
withdrawn as out of scope rather than left `BLOCKED_TECHNICAL`. Gate 10 and WG-14 move
to met/PASS; STATUS.md now reads 10/10 gates, 16/16 WG, Phase 3 COMPLETE.

**Not measured, and stated as such:** no new run. The failing-case replay still ran in
an isolated Compose project on this host, not from a fresh clone on another machine.


---

## F-01 scope review: all 16 `META.*` operations executed (2026-12-16)

Review issue 3: F-01 was titled "every metadata table is rejected" and scoped to "the
`META.*` family", but only six of the inventory's sixteen `META.*` operations had been
tested. Required correction: restrict the verdict to the six, unless the others are
tested or shown equivalent. They were tested rather than argued.

**Done.** `runner/metadata_tables.py` now carries an `OPERATIONS` catalogue matching
the inventory exactly (a test asserts the 16-way equality) and executes every one,
in its own client process, on the same four cells and the three controls (JDBC,
two concurrent fixture releases, Lakekeeper). Fixture state where a table needs it: a
merge-on-read DELETE (position-delete file, format 2) for `position_deletes` and
`all_delete_files`, a tag and a branch for `refs`, partitioning by `p` for
`partitions`, a format-1 table for `files_v1`. `metadata_time_travel` runs
`VERSION AS OF` on `files` and `manifests`, using a snapshot id read from object storage.
`metadata_df` runs `spark.table` and `DataFrameReader.load` via spark-submit. The scope
in the classification is now computed from per-operation outcomes
(`operation_scope`). An operation not run, failing for another cause, or failing a
control is excluded and named. `q2` gained `--control-catalog-port` so an isolated
project never reads another stack's Lakekeeper.

**MEASURED** (isolated project `icebergcompat-f01`, run-20261216, full rerun):
- 1.10.1→1.10.1, 1.12.0→1.12.0, 1.12.0 client→1.10.1 server: **16/16 OK**.
- 1.10.1 client→1.12.0 server: **16/16 fail**, every one with `Suspicious Path
  Character`. Ordinary operations and the fixture state succeed on that cell.
- JDBC control (client 1.10.1, no REST) 16/16 OK; Lakekeeper (client 1.10.1, `%1F`)
  16/16 OK; concurrent `rest`/`rest-b` still disagree on the same table.
- Fixtures were non-vacuous on every cell: storage shows `total-position-deletes=1`,
  refs `{main, before_delete, audit_branch}`, v1 table at format-version 1. On a
  control, `files VERSION AS OF` the first snapshot returns 1 file against 3 current.
- The DataFrame and time-travel forms take the same `SparkCatalog.loadTable` →
  `RESTSessionCatalog.loadTable` path. The DataFrame failure names the request:
  `GET /v1/namespaces/q2%1F<t>/tables/snapshots?snapshots=all` → 400.

**Harness defect found by its own result.** The first 16-operation run classified
`META.metadata_df` as "failed for another cause", which narrowed the computed scope to
15. The cause was ours: spark-submit prints the PySpark traceback (with the Java
message) on stdout, and `_outcome` scanned only stderr. Fixed (both streams), pinned
by a regression test, and the evidence regenerated by a second full run rather than
patched.

**F-01 scope now:** `FAIL_COMPATIBILITY` for the 16 inventory `META.*` operations,
each executed, on client 1.10.1 × server 1.12.0, Spark client, format 2 (format 1 for
`files_v1`). Attribution unchanged (the Apache fixture's Jetty). Not claimed: other
engines, other format versions, `tag_`/`branch_` suffix identifiers (not `META.*`).

**Not changed:** STATUS.md. Nothing it derives from moved. (Regenerated inside a fresh
worktree it loses the attested-combination table, because `artifacts/` is gitignored.
That copy was discarded, not committed.)

---

## V4 verdict classification, reconciliation and DELETE (2026-12-16) — D9

Prompted by four review issues, all confirmed. One root cause behind three of them:
`v4_slice` turned every rejection into `BLOCKED_CAPABILITY_UNKNOWN`, and
`findings/README.md` had written that rule down. The Phase 2 spec defines
`PASS_EXPECTED_REJECTION`, `FAIL_UNSAFE_REJECTION` and `INCONCLUSIVE_COMMIT` for exactly
these cases. Policy: `DECISIONS.md` D9 and `adr/0007-v4-verdict-classification.md`.
Code: `runner/v4_verdicts.py`, `v4/V4-expected-rejections.json`,
`runner/rest_contract_probe.py`.

**MEASURED**, full slice run `run-v4slice-d9d`. Isolated project `icebergcompat-v4`,
registry committed at HEAD before the run, sha256 recorded in the ledger:

| case | old | new |
|---|---|---|
| `V4.ATOMIC.cmain…__s1.12.0` | BLOCKED | `FAIL_COMPATIBILITY`: commit reconciled ABORTED; REST.BAD_REQUEST_IS_400 |
| `V4.CLIENT_UPGRADE.s1.12.0.1.12.0_to_main…` | BLOCKED | `FAIL_COMPATIBILITY`: same, on the write step |
| `V4.CLIENT_ROLLBACK.s1.12.0.main…_to_1.12.0` | BLOCKED | `FAIL_COMPATIBILITY`: same, on the named setup step; transition NOT_RUN |
| `V4.CLIENT_ROLLBACK.s1.12.0.1.12.0_to_1.10.1` | BLOCKED | BLOCKED, now tagged `EXPLICIT_UNSUPPORTED_NOT_PREDECLARED`; no contract violated (spec.md lines 29, 31, 1544) |
| `V4.STATEFUL.cmain…__smain…` | BLOCKED, DELETE NOT_RUN | BLOCKED: UPDATE is `PASS_EXPECTED_REJECTION` (V4-X01); DELETE now runs and is rejected, unpredicted so BLOCKED |
| `V4.DELETE_{COPY_ON_WRITE,MERGE_ON_READ,METADATA_ONLY}` main/main | did not exist | `PASS_EXPECTED_REJECTION` ×3 (V4-X02/X03), nothing committed |
| same three, stable 1.12.0 | did not exist | `PASS_SUPPORTED` ×3; paths verified from storage |

- **Reconciliation** of the three unknown commits: catalog DB row, REST view,
  metadata.json and object listing all agree. Nothing committed. Each left 2 data files
  + 1 `root-*.parquet` as orphans.
- **The 500 is the fixture's, and it predates V4.** The client-free probe gets **500
  HTML** for an *unknown update action* from fixtures 1.10.1, 1.12.0 and main. The
  OpenAPI says servers "are required to fail with a 400". Mechanism from source:
  `RESTCatalogServlet` parses the body outside the exception mapping. Lakekeeper
  answers 422 (also not 400, but a clean 4xx).
- **MoR DELETE on main is refused too**, contradicting the working hypothesis. The
  source said so (`addDeleteFile` throws), the prediction was registered first, and the
  run confirmed it. The Puffin DV is written to storage before the refusal and stays
  behind as an orphan.
- **1.10.1 writes to a table it cannot read; the write is safe.** Its INSERT commits
  an Avro leaf manifest beside 1.12.0's Parquet one. Both the creator (1.12.0) and
  pinned main read back all 4 rows exactly, and every snapshot pointer file exists.
  The write step is `PASS_SUPPORTED`. A damaging write would have been
  `FAIL_CORRECTNESS`.
- **V4-R01 correction:** V4-F12's guard exists only in `spark/v4.2`, not in the Spark
  3.5 runtime this harness runs, so it is not an expected rejection here.

**Harness defects found in this slice, all in my own new code.** The two defective runs
are kept in their run dirs as evidence:

1. A post-transition `INSERT` and its `SELECT` were graded as one step. 1.10.1's
   *committed* write therefore read as `FAIL_UNSAFE_REJECTION`. Caught from the
   reconciliation evidence (a new snapshot), not from review.
2. The DELETE layout check counted the whole table prefix. `DROP TABLE` without PURGE
   leaves earlier files there, so a second run on the same warehouse gave six
   `BLOCKED_FIXTURE`s.
3. The client's own "Cannot parse missing field: error" (about the server's HTML body)
   nearly matched the server-parse-failure pattern. The matcher is anchored to the
   server's quoted message, with a negative test.

A third full run (`run-v4slice-d9c`) was stopped partway, not because it was defective,
but to add three checks a review asked for before the final run: (a) the creator and
pinned main read back every row after 1.10.1's write, and snapshot pointer files must
exist, or the step is FAIL_CORRECTNESS; (b) each no-mutation verdict lists its orphans
with the clause permitting them; (c) the REST contract records why its verdict is
FAIL_COMPATIBILITY and not FAIL_UNSAFE_REJECTION.

**Provenance note.** The ledger's `expectation_registry.git_head_at_run_start` is
`0583037`, the pre-rebase SHA of the commit now on `ai_main` as `3278f15` ("Verify a write
by a client that cannot read back..."). The branch was rebased onto the F-01 merge before
the fast-forward. The registry content is the binding: its sha256 `d641ef01…` is recorded
in the ledger and matches `v4/V4-expected-rejections.json` as committed in `67212d1`,
unchanged since.

**Not done, stated as such:** the fixture's 500-for-bad-request is broader than V4, but
no adopted-lane (V1-V3) case is graded on it here. The gate-level `execute.py` folds
supported + expected-rejection steps into PASS_SUPPORTED. That is a different choice
from V4's, but a different code path with a different root cause, so it was left
unchanged and is noted in ADR-0007.

---

## Phase 4 Step 1 — Reconciliation, gate P4-01 (2026-12-16)

Branch `phase4/step1-3`. Plan: `docs/phase4/PLAN.md` Step 1. Artifacts:
`spec/reconciliation/` (crosswalk, correction ledger RL-0001..RL-0020, curated audit,
spec freeze). Decision D10, ADR-0008, labelled assumptions A-P4-1..6 in DECISIONS.md.

**O1 — one classifier.** `execute.py` grades every operation with
`v4_verdicts.classify_step` and every case with `fold`, with the planner's claim as an
input (`claimed=`). Auditing it found five divergences, not the two ADR-0007 disclosed.
(1) A mix of supported and expected-rejection steps folded to PASS_SUPPORTED. (2) An
expected rejection that succeeded was FAIL_COMPATIBILITY. (3) **Any** rejection of a
negative step was PASS_EXPECTED_REJECTION, with no registered type or message. (4)
No-mutation was checked on rows only. (5) A partial case could fold to a pass. Each is
pinned by a test against the real `execute_plan` (I/O faked). No committed V4 case
changes verdict under the new fold (checked all 22).

**Registry generalised.** `spec/expected_rejections/<family>.json` follows the V4 rules,
and the loader also rejects operations not in the inventory or in the wrong family.
First entry ER-MERGE-001 (MERGE duplicate source). Its type and message come from the
pinned Spark runtime, not from an observation: Spark v3.5.10 `MergeRowsExec.scala` 157-164
→ `QueryExecutionErrors.mergeCardinalityViolationError` (2701-2705) →
`SparkRuntimeException [MERGE_CARDINALITY_VIOLATION]`, confirmed by `javap` on the
jars in the pinned image. The guard is client-local and says nothing about the server.
**Not registered:** MoR DELETE on V1. The string "Cannot write delete files in a v1 table"
exists in `ManifestFiles`, but whether Spark reaches it or falls back to copy-on-write is
unknown (RL-0014, Batch A).

**O2 — REST 400 on V1–V3. MEASURED** (run `run-p4-rest400`, isolated project
`icebergcompat-p4`, ports 8481-8483, `down -v` after): 36/36 cases FAIL_COMPATIBILITY.
That is 4 stable fixtures × V1/V2/V3 × {client-free unknown update, client-free wrong
field type, Spark-anchored}. Every case is HTTP 500 `text/html`, the commit reconciled
ABORTED from the catalog DB + metadata.json + listing, with 0 orphans. All 12
Spark-written tables read back their 3 rows unchanged. Finding F-P4-01.
**Corrected premise (RL-0003):** "version skew is what makes a client send an unparseable
body" does not hold among the stable pins. `javap` over the pinned jars shows the request
wire format (update/requirement/snapshot/statistics/spec/sort/ref parsers) identical
across 1.10.1–1.12.0 apart from compiler-level changes. So the Spark-level case is
Spark-anchored, and its invalid request is labelled client-free. No Spark-SQL route to
the defect exists on the stable pins.

**O3 — report reads the V4 ledger** into its own section (22 cases, never a pass, never in
the adopted matrix). Regenerating the report exposed **RL-0010**: pin attestations were
counted as executed PASS cases in the adopted compatibility matrix. They are now their
own population. The committed `reports/` predates several later runs, so the regenerated
populations differ for that reason too.

**O4 — status refuses incomplete evidence** (exit 2, nothing written) and takes
`--artifacts` / `$ICEBERG_COMPAT_ARTIFACTS`. In a worktree without the env var, 7 status
tests now fail loudly. Before, they passed while the page silently lost rows.

**Curated re-audit (RL-0009).** All 44 were re-checked against their intent. Three of
Phase 3's five "compiled" interactions did not express it: `delete_append` and
`import_rename` were compiled from the base root although they declare
position_deleted/imported fixtures, and `append_nonconflicting` (family `concurrent`)
was compiled as one insert. The loader also ignored declared parameters. Now 2 compile
faithfully and 42 are retained with every blocker listed (39 missing adapter, 29
unmodelled fixture, 8 need another lane, 2 unbindable parameters), each with an owner.
Nothing was dropped. The WG-12 curated execution `SCHEMA.rename_top → READ.scan` is not
relabelled (it is a valid stateful run with search provenance), but it never covered
imported files.

**Handover.** `validate_package.py` PASS: 23 mirrors byte-equal, package unedited. Phase 4
canonical files are indexed by the spec freeze (A-P4-5).

**Counts before → after:** curated compiled 5 → 2 (retained 39 → 42); adopted expected
rejections 0 → 1 (V4 unchanged at 3); graded adopted REST-contract cases 0 → 36;
inventory 342 / READY 14 / NO_ADAPTER 328 unchanged; census unchanged.

**Not done, stated as such:** gate 7's MERGE evidence is not relabelled (RL-0005).
RL-0014 (format-floor expectations) is open for Batch A. RL-0019 (MIG's session-catalog
fixture producer) is flagged, not resolved.

---

## Phase 4 Step 2 — All 16 client × server pairs attested at V2 (2026-12-16)

**MEASURED** (run `run-p4-attest16`; isolated Compose project `icebergcompat-p4`, REST on
8481, one fresh stack per server image, `down -v` after; the `icebergcompat` stack was
not touched). This used existing commands only: `render-env` + `docker compose up` +
`doctor --format 2`, for each of the 4 servers × 4 clients.

- **16/16 attested.** Every record shows jar checksums matching the lock, `/v1/config` 200,
  effective client runtime equal to the requested pin, base smoke 4/4 rows matching, and
  the independent metadata oracle passing. The running server image id equals
  `infra/server/built-images.json` for all 16.
- The 4 Phase 3 corner pairs were re-attested in the same run. STATUS lists each pair
  once, with its record count, against the 16-pair census denominator (RL-0013).
- **Census recomputed from the lock** (`census_from_lock`): 16 pairs, 64
  configuration-format cells, 96 directed edges (24 per direction; 48 adjacent, 48 skip),
  384 edge-format cells. Pinned main adds 9 experimental pairs, reported separately.
  The guard test is `tests/unit/test_census.py`, cross-checked against
  `workload_transition_contract.json`.

**What this is not:** an attestation proves a pin resolves, starts and round-trips a smoke
row. It is not a compatibility result, and since RL-0010 the report no longer counts it as
one. Per A-P4-3, only the 4 corner pairs are executed in Phase 4; the other 12 are
attested and planned.

---

## Phase 4 Step 3 — Adapter families, discovered; capability evidence files (2026-12-16)

`planner/operations.py` → `adapters/base.py` (vocabulary and base classes, verbatim) +
`adapters/families/<family>.py` (11 modules for the 14 adapters, verbatim, each with
`FAMILY` and `ADAPTERS`) + `adapters/registry.py` (discovery, which refuses a malformed
module, a duplicate id or an adapter filed under the wrong family). `planner/operations.py`
re-exports every name. `spec/capability/<family>.json` exists for all 21 categories, keyed
by `CapabilityKey`, with `entries: []`, loaded by `adapters/capability.py` under the
A-P4-1 rules (SUPPORTED only from a measured run; no explicit UNKNOWN). Not wired into
admission: that is Step 4.

**Pure move, MEASURED** (`scripts/step3_snapshot.py`, proof in
`docs/phase4/STEP3_PURE_MOVE.md`). The snapshot was taken twice at `8e7f3bc` and is
byte-identical, so it is deterministic. Readiness (14 READY / 328 NO_ADAPTER), both
`plan` ledgers and obligation sets (CLI defaults, with and without `--full-atomic`),
representative plans, curated compilation and test ids are all byte-identical after the
split. All 348 existing tests pass, none edited. The one difference: `PHASE3_ADAPTERS`
iterates in canonical `operation_id` order (RL-0022), with the same set and metadata,
and no output depends on it.

Spec re-frozen as `phase4-r2` (adds `spec/capability/`, RL-0021/0022); `phase4-r1` stays
in the history.

**For the Step 4 batches:** add `adapters/families/<family>.py` (or extend the
existing module for your category) and fill `spec/capability/<family>.json` and
`spec/expected_rejections/<family>.json`. No shared file needs editing, apart from
re-freezing the spec at merge. In a worktree, export
`ICEBERG_COMPAT_ARTIFACTS=<primary>/artifacts` or `scripts/check.sh` fails by design (O4).

---

## Phase 4 Step 4, Batch A first deliverable: capability evidence wired into planning (2026-12-16) — D11

Branch `phase4/batch-a-wiring`, from `ai_main` @ 3e001a5. One shared change, made
once so the five batches never edit `plan.py`/`cli.py` for it. No adapter was added or
edited. No Docker was used.

**Wiring.** `planner.load_inputs` loads `spec/capability/` through
`adapters/capability.load_with_provenance`. `plan.generate`, `representative_plans`,
`iceberg-compat plan` / `execute` / `gate5`, `extensions.run` and the extensibility
check all plan from it (extensibility copies it and adds its synthetic entries). A
malformed file, unparseable JSON, a non-object entry or a missing directory raises
`CapabilityFileError`. Inputs built by hand without evidence are refused rather than
planned as empty. Every coverage ledger and execution result records
`capability_evidence`: the path, sha256 and entry count per file, a combined sha256,
the policy, its tiers and the precedence rule. Execution results also record git HEAD
and `committed_at_head`, in the same style as `expectation_registry`. `execute`
results also record `mutation_test`.

**Precedence and policy (D11, user decision; refines A-P4-1).**
`adapters/capability.resolve` is used by both admission and the executor:
(1) the format floor wins; (2) a recorded KNOWN_UNSUPPORTED / BLOCKED_* beats an
adapter claim; (3) a recorded SUPPORTED replaces an adapter SUPPORTED claim but never
overrides a binding-specific refusal; (4) with no entry, the observe tier keeps the
claim and the measured tier makes any non-measured SUPPORTED UNKNOWN; (5) UNKNOWN never
becomes an expected rejection. `--capability-policy observe` is the default.
`measured` (atomic = observe, stateful/dynamic = measured) is implemented, tested and
off until Step 5. Rule (2) closes a latent defect, RL-0024: most Phase 3 adapters
claim SUPPORTED without consulting evidence, so a recorded limitation would have been
ignored.

**What the measured policy would drop today, MEASURED** with empty files at 3e001a5 +
this branch. At the `plan` CLI defaults, 4896 obligations are admitted under
`observe` and 16 under `measured`. That drops 4880: all 56 stateful and 4824 of the
dynamic ones. The 16 admitted atomic are unchanged, and `--full-atomic` gives the same
counts. Representative plans (2 configurations × V1–V3) fall from 21 to 9: 6 atomic
plus 3 V1 sequences made only of format-floor safe negatives (`DELETE.row_mor`). Under
D11 this is not applied yet.

**Recorder.** `iceberg-compat capability-record --run <id> [--artifacts DIR]
[--dry-run]` (`adapters/capability_recorder.py`) writes **SUPPORTED only**, keyed
op × client × server × format, with `basis: measured` and `run:
artifacts/<id>/execution/<file>` plus its sha256. It writes only from an atomic case
that meets all of these:

- exactly one operation step;
- case and step `PASS_SUPPORTED`, with the data oracle matched;
- root prepared, and the request seen at the catalog;
- `mutation_test: false`;
- expected-rejection registry and capability evidence both committed at HEAD.

Anything else is skipped with a stated reason. That includes every rejection, and a
client-local one in particular, and Phase 3 artifacts, which lack this provenance.
The recorder refuses, writing nothing, to record over a conflicting entry, whether it
has the same key or a broader one. It is idempotent and deterministic, and it restores
the files if the result fails `capability.load`. KNOWN_UNSUPPORTED recording is
deliberately not automated: it needs a reviewed basis (D9).

**No behaviour change with empty evidence, MEASURED** (`scripts/step3_snapshot.py` on
`ai_main` 3e001a5 and on this branch):

| Snapshot file | 3e001a5 sha256 | this branch |
|---|---|---|
| `readiness.json` | `0a1da7c2f68ede76` | identical |
| `obligations_default.jsonl` | `5fc988a87cff03cd` | identical |
| `obligations_full_atomic.jsonl` | `60c136fc89985234` | identical |
| `representative.json` | `cd017a7ac2d44a4b` | identical |
| `curated.json` | `f7151a4fd70dbcd3` | identical |
| `adapters.json` | `16c27652268de485` | identical |
| `ledger_default.json` | `d9ca1a0c17c99c75` | `2150df4a99bc6eff`: only `capability_evidence` added |
| `ledger_full_atomic.json` | `017ed37214d836ad` | `83ce5a913ccd8138`: only `capability_evidence` added |
| `test_ids.txt` | `1fd41ca36cf82f45` | `88795c47f4b12097`: +62 ids, all in `test_capability_wiring.py`, none removed |

For both ledgers the comparison was done by loading both JSON files and diffing the
keys. Top-level keys added: `capability_evidence` only. Removed: none. Changed: none.
With that key deleted, the branch ledger re-serialised exactly as the snapshot does
(`indent=1, sort_keys=True`) is **byte-identical** to the 3e001a5 file. The added
field records 21 files, 0 entries, policy `observe`.

**Tests.** 62 new tests in `tests/unit/test_capability_wiring.py` cover loading,
precedence rules 1–5, both policies, the executor, the recorder and the CLI. The
precedence tests were mutation-checked: disabling each of rules 1, 2 and the
measured-tier check makes at least one test fail. 422 pass, 9 skipped, the same skips
as before (no gate 6 run recorded). No existing assertion was changed; one stale
docstring in `test_adapter_families.py` was clarified.

Spec re-frozen as `phase4-r3`, because the correction ledger gained RL-0023 and
RL-0024. `spec/capability/` is unchanged.

**For the other batches.** Fill `spec/capability/<family>.json` with
`capability-record` from your own `execute` runs on committed HEADs, then re-freeze.
Do not wire evidence again. A recorded KNOWN_UNSUPPORTED / BLOCKED_* now overrides your
adapter's documentation claim. Under D11, your stateful/dynamic plans will need
measured entries from Step 5. `execute_plan` takes `capability_tier=`; pass the
admission tier (`entry["capability_tier"]`) if you call it directly.

---

## Phase 4 Step 4 — request-boundary fix merged once; D12 (2026-12-16)

**RL-0025.** `execute.py` decided "request observed at the server" from the line
count of `docker logs --tail 400` before and after each step. Once the REST log passed
400 lines both counts were 400, so every step read as client-local. Since O1 that
mislabelled every rejection as "not evidence about server behaviour", and the capability
recorder refused every probe. Batches A, B and C each measured it independently
(Batch C: a 12,239-line log, 0 lines added) and each patched it on their branch. It is
now merged once: count the whole log (`REQUEST_LOG_TAIL = "all"`). The regression test
fails against the old 400-line window and passes with the fix. The batches drop their
copies on rebase.

**D12 (user).** Phase 4 validates adapters and does not run the suites. That means one live
execution per adapter on 1.12.0 × 1.12.0 at V2 (V1/V3 only where behaviour depends on
the format), controls, and one mutation test per family. Corner pairs and format sweeps
are Phase 5. Supersedes A-P4-3, and the V1/V3 question goes the same way (deferred).
Batches A, B and C were told mid-run. Results already produced are kept. Spec
re-frozen as `phase4-r4`.

---

## Phase 4 Step 4 — D13: UNKNOWN operations as atomic capability probes (2026-12-16)

User decision. Batches A and D each hit the same wall: an adapter that defers to the
evidence ledger (`WRITE.conditional_overwrite`, `MAINT.rewrite_binpack`) could never
run, so it could never earn the measured evidence it needed in order to run. Atomic
obligations now use a `probe` tier. An UNKNOWN step runs only if it is the last
operation, the format is inside the adapter's `evidenced_formats`, and a success model
exists. It is graded with no prior claim: PASS_SUPPORTED if the oracle agrees,
FAIL_CORRECTNESS on wrong data, and BLOCKED_CAPABILITY_UNKNOWN on an unregistered
rejection (never an expected rejection, never FAIL_COMPATIBILITY).

**MEASURED:** 440 tests pass. The 8 new tests in `test_atomic_probe.py` were checked:
disabling probes fails the 3 positive ones, and the 5 "must not probe" ones still pass.
At the `plan` CLI defaults, admitted counts are unchanged (3,864 of 7,544, every mode ×
status bucket identical). The synthetic-format extensibility guard first failed because
it saw format 99 admitted as a probe. The rule was narrowed to the adapter's evidenced
formats; the guard was not edited. Three wiring tests that pinned the old tier map were
updated to the D13 map. Spec re-frozen as `phase4-r5`.

**Incident, recorded:** Batch C ran a host-wide `pkill -f "iceberg-compat execute"` while
stopping its own reruns. That can kill other batches' runs, and A's earlier unexplained
death at operation 9 may be this. A and B were asked to check for killed cases and
rerun them, without counting a killed case as a verdict. C now stops only its own PIDs.

---

## Phase 4 Step 4 — Batch C merged: SNAP, REF, META (2026-12-16)

Full write-up: `docs/phase4/batches/batch-c.md`. Ledger: `spec/reconciliation/batches/batch-c-ledger.json`
(RL-C-001..011), summarised as RL-0028.

**MEASURED, under D14:** 46/46 operations have adapters (was 1). 44 have a passing live run
on 1.12.0 × 1.12.0 at V2; `META.position_deletes` and `META.all_delete_files` have
unit-tested oracles only, after a spark-sql timeout aborted their run (RL-0029, open).
7 expected rejections (ER-REF-001..004, ER-SNAP-001..003) were committed before any run
and all 7 matched live with no forbidden mutation. `--mutate` detected 3/3. On client
1.10.1 × server 1.12.0: SNAP and REF pass, and 12 META reads fail with `Suspicious Path
Character`, so F-01 reproduces as a control. Measured capability entries: 8.

**Merge review.** The shared-code changes are opt-in and can only make a verdict stricter.
C's executor hooks (`prepare_runtime`, `run_statements`, `verify_runtime`) and
`execute --operation` become the standard; A, D and E port onto them. Three shared-test
edits were reviewed and none weakens its property. Curated audit regenerated
(NO_ADAPTER blockers 39 → 37; still 2 compiled, 42 retained). The STATUS adapter count is
now derived from the registry: 59 of 342. Spec re-frozen as `phase4-r6`.

**Incident:** C's host-wide `pkill` killed one of A's runs (no verdict lost; see the
D13 entry).

---

## Phase 4 Step 4 — Batch B merged: SCHEMA, TYPE, PART, SORT, FORMAT; D15–D17 (2026-12-16)

Write-up: `docs/phase4/batches/batch-b.md`. Ledgers: `spec/reconciliation/batches/batch-b-ledger.json`
(RL-B-001..010) and `batch-b-dispositions.json`, summarised as RL-0030.

**MEASURED, under D14:** 60 of 81 operations have adapters (was 3), and the other 21 have
evidence-backed dispositions. 35 ran live and passed on 1.12.0 × 1.12.0 at V2, including
5 registered expected rejections. All 5 cross-version cases on 1.10.1 × 1.12.0 pass. 34
measured capability entries. New independent oracle: `oracles/metadata_facts.py`. It
reads metadata.json through the JDBC catalog row and checks field ids, specs, sort orders,
format and partition paths without Iceberg. Phase 3 defect found: `FORMAT.upgrade_2_3`
upgraded V1 tables to V2 under the 2→3 id (RL-B-001, fixed).

**User decisions D15–D17.** D15: a bracketed Spark error class may be an expected
rejection's type; the loader enforces the form and a source-guard basis. D16: the real
DataFrame `conditional_overwrite` adapter replaces the emulation at the Batch A merge.
D17: high-branching families stay out of the generated-history search via an explicit
flag as a stopgap, with coverage-guided search in Step 6.

Curated audit regenerated: 4 compiled, 40 retained. Spec re-frozen as `phase4-r7`.

---

## Phase 4 Step 4 — Batch E merged: VIEW, STREAM, MIG, CAT; D17 implemented (2026-12-16)

Write-up: `docs/phase4/batches/batch-e.md`. Ledger: `spec/reconciliation/batches/batch-e-ledger.json`
(RL-E-001..014), summarised as RL-0032.

**MEASURED, under D14:** 41 adapters plus 4 evidence-backed dispositions, covering all 45
operations (was 0). Live smoke on server 1.12.0 at V2:
- passes: CAT.purge_owner and MIG.snapshot on client 1.12.0; VIEW.create,
  STREAM.write_append and MIG.snapshot on client 1.10.1;
- CAT.credentials is BLOCKED_FIXTURE, because the fixture vends no credentials;
- CAT.config_defaults on client 1.10.1 fails with `Suspicious Path Character`. Lakekeeper
  serves the same statements correctly, so this is F-01 beyond META (finding F-P4-03,
  extending F-01);
- MIG.add_files_filter is FAIL_UNSAFE_REJECTION: `add_files` commits a name-mapping
  property before its import fails. The user decided the verdict stands (finding
  F-P4-02).

**D17 implemented (RL-0033).** E had kept its adapters out of the stateful search by
returning no arguments, which also left `execute --operation` with nothing to run. They
now set an explicit `search_excluded` flag, bind their default arguments again, and the
coverage ledger reports the exclusion as a declared bound.

Spec re-frozen as `phase4-r8`.

---

## Phase 4 Step 4 — Batch D merged: MAINT, CDC (2026-12-16)

Write-up: `docs/phase4/batches/batch-d.md`. Ledger: `spec/reconciliation/batches/batch-d-ledger.json`
(RL-D-001..013), summarised as RL-0035.

**MEASURED, under D14:** 30/30 operations have adapters (was 1), graded on rows **and**
physical evidence: catalog pointer, metadata.json, Avro manifests, timestamped object
listing, Puffin footers. Two safe negatives had their expected rejections committed
before any run. Live smoke on server 1.12.0 at V2: 7 of 8 pass, including
`rewrite_binpack` as a D13 probe. `CDC.changelog` on client 1.10.1 fails with
`Suspicious Path Character`, added to F-P4-03 as signature-only (not controlled).

**Changed at merge (RL-0034).** D bounded the search by declaring a second maintenance
step NOT_APPLICABLE. That is false (expire-then-rewrite is valid) and would have blocked
curated and dynamic histories. It is now a search-only budget,
`Policy.max_steps_per_family` (MAINT 1, CDC 1), reported in the coverage ledger.
`policy_version` → `phase4-d17-1`. D's test that pinned the false rule was replaced by two
tests: the step is applicable, and the search still takes at most one.

**Open (RL-0036):** a Jetty 400 is mislabelled "client-local", because Jetty rejects the
request before the REST application logs it. Verdict unaffected; fix after the A merge.

---

## Phase 4 Step 4 — Batch A merged: TABLE, NS, WRITE, READ, DELETE, UPDATE, MERGE (2026-12-16)

Write-up: `docs/phase4/batches/batch-a.md`. Ledger: `spec/reconciliation/batches/batch-a-ledger.json`
(RL-A-001..015), summarised as RL-0040.

**MEASURED, under D14:** 138 adapters on one parameterised `DataPlaneAdapter`, plus 2
NOT_APPLICABLE (was 9 adapters). 40 ran live on 1.12.0 × 1.12.0 at V2. All 7
cross-version cases on 1.10.1 × 1.12.0 pass. 26 measured capability entries. 11 expected
rejections, including ER-DELETE-001, which settles RL-0014: a MoR DELETE on V1 is refused
with "Deletes are supported in V2 and above".

**How it was merged.** A branched before C, B, E and D, so its eight commits each
conflicted on rebase. Instead, its own files (none touched by other merges since its base)
were taken onto `ai_main`, and the shared changes were integrated by hand:
- **RL-0037:** `read.py` used Python 3.12-only f-string syntax. The project requires
  ≥ 3.11, so the module failed to import. Fixed; every module now compiles under 3.11.
- **RL-0038:** one executor hook vocabulary. A's hooks are reached through a shim in its
  adapter. The executor gains only `observe_success` (A's read-back-replacing oracle) and
  A's rejection baseline.
- **RL-0039 (D16):** the real DataFrame `conditional_overwrite` is registered, and the
  emulation moves to a test-only fixture.
- `execute --operation`: A's richer implementation replaces C's (declared roots and
  bindings, probes only, `[NO PLAN]` reporting).
- A's adapters carry the D17 search flag. Curated audit: 6 compiled, 38 retained.

---

## Phase 4 Step 4 — executor fixes RL-0029 (timeouts) and RL-0036 (Jetty 400 attribution) (2026-12-16)

**RL-0029.** A spark-sql call that outlived its 420 s timeout raised `TimeoutExpired`
straight out of `execute_plan` and aborted the whole run. Batch C lost
`META.all_delete_files` this way. Now a timed-out step is `INCONCLUSIVE_INFRA` and
its dependent suffix is NOT_RUN. The commit state at the timeout is recorded but not
graded, because only the `docker exec` client is killed and the in-container process may
still commit. `cmd_execute` also guards each case, so a timeout fails only that case.

**RL-0036.** A Jetty-level 400 (`Suspicious Path Character`) is rejected before the REST
application logs anything, so the log-based check called it "client-local, NOT evidence
about server behaviour". Now, when the client's error carries the server's HTTP answer
(`Malformed request:`, `Service failed: NNN`, `Service unavailable:`, `Not authorized:`,
`Forbidden:`), the request counts as observed at the server. Verdicts are unchanged; only
the label is corrected.

**Tests:** four regressions in `test_execute_grading.py`. With the fixes stashed, the three
positive ones fail, and the guard (a genuinely client-local rejection keeps its label)
passes either way. Spec re-frozen as `phase4-r11`.

---

## Phase 4 Step 4 — complete under D14: accounting and summary (2026-12-16)

Summary: `docs/phase4/STEP4_SUMMARY.md`. Accounting: `spec/reconciliation/step4_accounting.json`,
generated by `scripts/step4_accounting.py` from the live registry, the code-declared
dispositions, the batch disposition files, and the capability and expected-rejection
files. A test keeps it current and complete.

**MEASURED:** 342/342 operations accounted for, each with exactly one adapter or
evidence-backed disposition:

| | before | after |
|---|---|---|
| ADAPTER | 14 | 315 |
| BLOCKED_FIXTURE | — | 12 |
| NOT_APPLICABLE | — | 5 |
| UNKNOWN | — | 4 |
| KNOWN_UNSUPPORTED | — | 3 |
| NO_ADAPTER | 328 | 3 |

About 141 adapters have run live at least once. 79 measured SUPPORTED cells cover 71
operations, and there are 34 registered expected rejections. 171 adapters are excluded
from the generated-history search under D17. P4-02 is met for traceability and partial
for implementation (3 NO_ADAPTER, 12 BLOCKED_FIXTURE, all harness work). P4-08 is met as
scoped by D14. Open items for Step 5 are listed in the summary. Spec re-frozen as
`phase4-r12`.

---

## Harness gaps after Step 4: row oracle and schema_merge (2026-12-16)

Branch `phase4/harness-gaps` (own worktree; `ai_main` untouched). Scope narrowed by the
user mid-task: the fixture recipes are **deferred to Step 6**; only the row oracle and
the schema_merge adapters are done here.

**Row oracle (RL-B-007).** `services/attest.compare_rows` hashed each value, so a struct,
list or map read back through `to_json` raised `TypeError`. Values now get a typed
canonical form (`canonical_value`): null, empty and missing are three different things
at every depth; lists are ordered and duplicates count; structs and maps compare by key;
`True` is not `1` and `"1"` is not `1`. Numbers still compare by value, because JSON
keeps no int/float distinction. The mismatch report returns the original rows. Tests:
`tests/unit/test_nested_row_oracle.py` (23). Each container kind has a wrong-nested-value
negative control, and the file fails to import against the old code.

**schema_merge (3 NO_ADAPTER -> adapters).** `SCHEMA.schema_merge_add`, `_missing` and
`_disabled` run on the existing DataFrame route (`run_statements` ->
`_dataplane.run_pyspark`). The `write.spark.accept-any-schema` property is a fixture: it
is produced and then validated from metadata.json before use, and an invalid fixture is
BLOCKED_FIXTURE. The capability claim cites the Iceberg docs verbatim at
`apache-iceberg-1.10.1` (`docs/docs/spark-writes.md` 355-379, read from GitHub).
`_disabled` is a structural negative, graded only through **ER-SCHEMA-006**, registered
pre-observation from Spark v3.5.10. In `ResolveOutputRelation`,
`TableOutputResolver.resolveOutputColumns` runs its arity check (lines 50-52) before the
by-name reorder, so the error is `[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]`,
not `EXTRA_COLUMNS`. The new adapters are `search_excluded` (D18: the search budget is
unchanged). Tests: `tests/unit/test_schema_merge.py` (16), which grade through the real
`execute_plan` with only I/O faked. They cover a registered rejection, a wrong error, a
disabled write that succeeds (never a pass), a wrong new field id (FAIL), old rows not
NULL (FAIL), and a property that did not take (BLOCKED_FIXTURE).
Accounting: ADAPTER 315 -> 318, NO_ADAPTER 3 -> 0. Spec re-frozen as `phase4-r13`.

**NOT MEASURED:** no live run. The PySpark programs have been compiled as Python but not
executed on Spark, so the first live run of these three adapters is still owed.

**Deferred to Step 6: fixture recipes.** Design findings from the investigation, so they
are not rediscovered:
- Batches A, C and D each built a private fixture under the same name, with different
  constants (three different `tagged` recipes). A target adapter on a planner-level root
  would build its own fixture again on top of the root's.
- The model keeps current rows only. A ref read after an intermediate step (for example
  INT.tag_schema: a rename, then a tag read using the snapshot schema) needs rows and
  schema per snapshot. Batch C's `rows_at` is the precedent.
- `imported`: the pinned Spark image has no S3 filesystem (Batch E, MEASURED), so
  imported files sit on the client's local disk. Reading them needs `ResolvingFileIO`,
  which the executor's client configuration does not use. A candidate route is the Java
  fixture helper writing to S3, or a user decision on client configuration.
- `nested` field ids: plan to follow Iceberg's `AssignFreshIds` order (every field of a
  struct first, then its children). This is from source reading and has not been measured.
- `cmd_execute` runs a case even when `prepare_root` reports `prepared: False`. That is
  harmless for the base root, but a fixture root must become BLOCKED_FIXTURE.
- Likely genuine blockers: INT.partition_overwrite (needs per-row partition-spec
  tracking), INT.branch_expiration (Batch D's token model cannot represent a branch-only
  snapshot), INT.delete_manifest_filter (the declared `position_deleted` fixture has no
  second partition with deletes, which the target's assertion needs).
- Found by code reading (not run), not fixed: INT.schema_rename_read compiles today, but its target
  `READ.metadata_projection` builds its own `evolved_schema` fixture, which renames
  `v -> value` again after the history already did. The curated fidelity check does not
  catch a target fixture that conflicts with the history.

---

## Step 6 search: every adapter eligible, coverage-guided under a budget; D19 (2026-12-16)

Branch `phase4/stateful-coverage` (own worktree; `ai_main` untouched). Write-up:
`docs/phase4/STEP6_SEARCH.md`. Decision D19 supersedes D17/D18. Ledger RL-0044..RL-0050.

**User decision D19.** Limiting the number of generated histories is approved;
excluding operation types is not. All 318 adapters are eligible; growth is bounded by
budgets, prioritisation and justified pruning; follow-up targets 30-60 s per root x
format, a 15-minute hard timeout, a calibrated deterministic budget, priority to
operation diversity, the six patterns and meaningful interactions, and explored vs
selected coverage.

**Review of the 171 excluded adapters (MEASURED, model audit over 6,458 reachable
states).** 24 Batch A models raised after a column rename; the rest are bound to the
base columns and to fixture preconditions. Batch E's operations act on their own
objects (valid anywhere the table exists) except VIEW and STREAM.write_append.
Replaced the flag with per-state model contracts (`adapters/contracts.py`, 8 classes)
and successor limitations (2 classes). Model defects fixed: MERGE NOT MATCHED
(RL-0046), multi-spec overwrite (RL-0047), partition fixtures vs Batch B's evolution
state (RL-0048), the Phase 3 ref read (RL-0049). No contract prunes any adapter at its
atomic root. The curated loader applies the contracts: INT.schema_rename_read is no
longer compiled, which closes the defect recorded just above.

**Search (MEASURED).** `planner/coverage_search.py` plus pattern predicates over
model-derived step classes (`planner/patterns.py`). At 50 selected workloads per
format: base root 47-50 s per format (history budget 6,500), empty root 5.7 s
(saturated, searched once since it is the same state for every format), 204 s in
total, 0 model errors, hard timeout not hit. Explored: 308-309 of 318 operations
per format, all 6 patterns, 312-321 family interactions; selected (50): 209-212
operations, all 6 patterns. `scripts/search_coverage.py --check` reproduces the
record exactly (deterministic budgets).

**Tests.** New: `test_d19_model_contracts.py` (14), `test_search_bound.py` rewritten
(9). The D17-pinning tests in batches A, D and E were replaced with D19 ones. The
slow suite now takes 36 s.

**NOT MEASURED.** No live run of a generated multi-step history mixing the newly
eligible adapters; their contracts are checked against the model only. The first
live runs are Step 6/Phase 5 work.

**Open (RL-0050).** Unexplored coverage with causes: SCHEMA_BINDING after any schema
evolution, BASE_ROOT_ONLY/ROWS_AT_SNAPSHOT (no rows per snapshot), PARTITION_LAYOUT,
STORAGE_PREFIX and REPLACE_RESETS leaves, 8 operations never explored (7 with no
binding in any reached state, MAINT.rewrite_hilbert structurally UNKNOWN).

Spec re-frozen as `phase4-r14`.

## Phase 4 Step 5: the full Atomic suite, gate P4-03 (2026-12-17)

Branch `phase4/step5` (own worktree; own stack `icebergcompat-s5` on port 8611; the main
checkout is untouched). Write-up: `docs/phase4/STEP5_ATOMIC.md`. Assumptions A-P4-7..10.
Ledger RL-0051..RL-0057. Spec re-frozen as `phase4-r15`.

**Generator.** `planner/atomic_suite.py` with `iceberg-compat atomic-suite
generate|verify|select|run`. It registers every obligation before admission:

- 16 stable pairs plus the 9 frozen-main pairs;
- V1-V4, with N/A for the 28 format-independent operations (`BaseAdapter.format_independent`);
- all 342 operations (318 adapters plus 24 dispositions);
- fixture recipes (`planner/atomic_recipes.py`, copied from Batch B; a test guards drift);
- every binding.

Each obligation is then admitted under `--capability-policy measured`. The output is a
deterministic JSONL stream: 32,100 lines, sha256 `983d8df6...`, about 2.5 s to
generate. The summary is committed as `reports/atomic_suite.json`.

- Adopted lane: 15,520 obligations, 13,703 admitted.
- Experimental V4: 5,024 obligations, 2,488 admitted.
- Experimental main: 11,556 obligations, 9,098 admitted.

All 318 adapters are admitted somewhere in the adopted lane. `materialize` rebuilds a
case from the spec and refuses a stale line. Case IDs of unaffected cells stayed
identical across the two regenerations.

**MEASURED: representative validation.** 21 cases, one per family, on server 1.12.0
with clients 1.12.0 and 1.10.1, across V1-V3 and N/A. Then post-fix re-runs and a
mutation run.

- Result: 10 PASS_SUPPORTED, 6 PASS_EXPECTED_REJECTION, 2 FAIL_COMPATIBILITY.
- Five harness defects, all fixed with regression tests (failing records kept):
  - RL-0051: SHOW TABLES prints bare names;
  - RL-0052: cells below a fixture's format floor were planned as negatives;
  - RL-0054: MIG fixture file layout;
  - RL-0056: MIG fixture polluted by an earlier run's objects;
  - RL-0057: TABLE.list counted a view.
- After the fixes, all four affected cases PASS_SUPPORTED.
- Mutation run: 2/2 detected.
- Findings:
  - CDC.net_changes on client 1.10.1 matches the F-P4-03 signature (added to that finding);
  - STREAM.read_start on client 1.10.1 fails client-local: candidate F-P4-04, attribution
    open until the 1.10.1 diagonal and an s3:// checkpoint control are run (RL-0055).

**NOT MEASURED.** The rest of the 32,100 obligations (Phase 5, D14). Other server
releases. The STREAM controls.

**Limitation.** Every adapter declares one atomic binding, so the binding axis has
width 1. Parameter variation lives in the inventory variant IDs. Widening it is the
Step 4 open item "declared-parameter map".

## D20: Step 5 completed as an executor-consumable Atomic suite (2026-12-16)

Branch `phase4/d20-generation-vs-admission`. Write-up: `docs/phase4/STEP5_D20_COMPLETION.md`.
Decision D20; ledger RL-0058–RL-0067.

**Offline (MEASURED by `scripts/atomic_completeness.py`):**
- 34,575 obligations; 32,150 are fully specified tests.
- Of those tests, 28,764 are admitted and 3,386 are specified but blocked.
- Of the obligations with no test: 2,075 are inapplicable, 150 are unsupported by the client, and 200 are technically blocked.
- 0 implementation gaps.

**Live, limited (server 1.12.0 × client 1.12.0, stack `icebergcompat-d20`):**
- run-d20-validate: 36 PASS_SUPPORTED, 2 PASS_EXPECTED_REJECTION, 2 BLOCKED. The BLOCKED pair is the default-value probes; Iceberg's Spark 3.5 integration rejects DEFAULT.
- run-d20-mutation: 4 of 4 wrong expectations detected.

**Not run:** the full Atomic suite (Phase 5), slow tests, `scripts/check.sh`, STATUS.md.

**Process defect found (RL-0065).** Tests run from a worktree imported the main checkout's package. Worktree runs must use `PYTHONPATH=src`; a test now guards this.

## Step 6: the complete Stateful suite (2026-12-17)

Branch `phase4/step6`. Write-up: `docs/phase4/STEP6_STATEFUL.md`. Ledger RL-0068–RL-0073; assumption A-P4-11.

**Offline (MEASURED by `scripts/stateful_completeness.py`):**
- 9,400 obligations; 7,260 are fully specified tests.
- Of those tests: 1,036 admitted, 4,437 pending atomic evidence, 1,787 blocked otherwise.
- Of the obligations with no test: 340 inapplicable, 800 other lane, 100 technically blocked.
- 900 implementation gaps: 9 curated interactions (RL-0072, OPEN).
- Generation took 289 s, peak RSS 1.7 GB.

**Live, bounded (server 1.12.0 × client 1.12.0, stack `icebergcompat-s6`):**
- 87 atomic unblocking cases were run; 84 measured SUPPORTED entries were recorded.
- Revalidation admitted every selected test.
- 15 stateful tests ran across two selections. They found three harness defects (RL-0069, RL-0070, RL-0073), all fixed with regression tests.
- Mutation: 6 of 6 detected. One first timed out under host load (INCONCLUSIVE_INFRA, correctly) and was detected on rerun.

**Not run:** the full suite, cross-version and V4/main stateful runs, slow tests, `scripts/check.sh`, STATUS.md.

**Next:** Step 7 (handed to the `step-7` session); Step 8; Step 9, the final audit.

## Step 7: the Dynamic suite and the Phase 4 exit (2026-12-17)

Branch `phase4/step7`. Write-up: `docs/phase4/STEP7_DYNAMIC.md`. Decisions: D21 (bounds,
candidate pool for Phase 4.5) and D22 (pooled Spark applications: explored, then
deferred to Phase 4.5). Ledger RL-0074–RL-0079. Spec frozen as `phase4-r18`.

**Offline (MEASURED by `scripts/dynamic_completeness.py`):**
- 1,098,920 dynamic candidates, all fully specified; 0 implementation gaps.
- Of those: 12,538 admitted, 880,248 pending atomic evidence, 206,134 blocked otherwise.
- All 200 edges appear at every format; every direction, ordering, placement, session
  lane, restart control and the multi-actor lane are present.
- Generation took 95 s on 7 workers.

**Phase 4 exit (`scripts/phase4_exit.py`):** 17 of 17 requirements met. The suites are
frozen in `spec/reconciliation/suite-freeze.json`.

**Live, bounded (`icebergcompat-s7`, fresh processes):**
- 4 atomic unblocking probes, all recorded.
- 17 dynamic tests: 9 PASS_SUPPORTED, 4 PASS_EXPECTED_REJECTION, 3 correctly BLOCKED
  (unregistered default-value rejection), 1 BLOCKED_FIXTURE (RL-0078, fixed).
- Mutation: 2 of 2 detected.
- Harness defects fixed:
  - RL-0075: main runtime attestation;
  - RL-0076: the retained, multi-actor and restart lanes, and boundary 0;
  - RL-0078: delete fixtures below V2.
- Pool non-equivalence (RL-0079) left open for Phase 4.5.

**Not run:** the full suite (Phase 5), a T1 interior-placement test on the final suite,
slow tests, `scripts/check.sh`, STATUS.md.

**Next:** Step 8 (the `step-8` session), Step 9 (final audit), Step 10.

## Step 8: the V4 experimental lane, P4-07 (2026-12-17)

Branch `phase4/step8`. Write-up: `docs/phase4/STEP8_V4.md`. Assumptions A-P4-12 (one V4
standing rule) and A-P4-13 (V4 operation variants). Ledger RL-0080–RL-0088. Spec frozen as
`phase4-r19`. Frozen main unchanged (`3c9c63e64aea…`).

**Offline (MEASURED):**
- RL-0080: Batch A had no V4 standing (permanent unknowns), Batches B–E carried V1–V3
  documentation claims into V4. One rule now: no documentation claim at V4; probe /
  pending standing from `v4/V4-R01-operation-audit.json` (`scripts/v4_audit.py`).
  Adopted-lane counts identical in all three suites.
- 10 V4 variants (`v4/V4-operations.json`): F02 ahead/behind (helper), manifest layout,
  V3 → V4 upgrade, F09 geo bounds (helper); F03/F07 BLOCKED_FIXTURE, F10/F11/F12
  KNOWN_UNSUPPORTED (specified, not implemented). Atomic-only, never adopted.
- Expected rejections: ER-DELETE/UPDATE/MERGE-V4-* (main v4 producer guards), ER-FORMAT-V4-001
  (pre-observation) and -002 (post-observation, source-grounded). All javap-verified.
- Completeness: Atomic and Dynamic 0 implementation gaps; Stateful only RL-0072's 9
  curated interactions (inherited). Phase 4 exit 21/21 (4 new P4-07 requirements).
- Exports (plan-export/1, `--lane experimental_v4 --lane experimental_main`): atomic 18,137
  records sha256 `136444050f5a73a0…`; stateful 4,888 records `3f53c8a33e979168…`; dynamic
  737,960 records `83129cfd5aefb0f2…` (29 min, 25.6 GB uncompressed; deleted after checksumming, reproducible with `dynamic-suite export --lane …`).

**Live, bounded (`icebergcompat-s8` 1.12.0, `icebergcompat-s8m` main; fresh processes):**
- 84 results in 18 runs; 80 counted: 53 PASS_SUPPORTED, 2 PASS_EXPECTED_REJECTION, 18
  BLOCKED_FIXTURE, 3 BLOCKED_CAPABILITY_UNKNOWN, 2 INCONCLUSIVE_COMMIT, 2
  FAIL_COMPATIBILITY. Mutation 2/2 detected. 39 V4 capability entries recorded.
- Stateful S1–S3 and Dynamic D1, D3, D5, D6 PASS; D2 (1.12.0 → 1.10.1) and D4
  (main → 1.12.0) FAIL_COMPATIBILITY, attributed (S8-F11, S8-F10).
- Harness defects fixed: RL-0082 (helper JSON), RL-0083 (layout observation), RL-0084
  (Parquet and root manifests unreadable by the observer), RL-0085 (root causes lost),
  RL-0086 (non-atomic helper), RL-0087 (order-dependent root cleanup), RL-0088 (no case
  id for admitted main-lane stateful tests).
- Operator error: one concurrent pair of cases on one stack; both marked invalid and rerun.

**Not run:** the complete V4 suites (Phase 5), retained / multi-actor lanes at V4,
servers 1.10.2 / 1.11.0 at V4, STATUS.md and the aggregate report (Step 10).

**Next:** Step 9, the final harness reliability and failure-attribution audit
(`final-audit` session). Inputs from this step: S8-F7 (multi-commit reconciliation),
same-stack isolation (operator error above), S8-F5 (V4 fixture for removing operations).

## Step 9: final harness reliability and failure-attribution audit (2026-12-17)

Branch `phase4/final-audit`. Report: `HARNESS_RELIABILITY_AUDIT.md`. Evidence:
`reports/step9/` (harness_reliability_audit.json, findings.json, annotations.json,
removed_capability_entries.json). Campaign scripts and selections:
`docs/phase4/step9_campaign/`. Ledger RL-0089–RL-0120. Spec frozen as `phase4-r20`.

**Static (six auditor subagents A–F, read-only):** 67 findings (1 critical, 12 high,
30 medium, 24 low): 44 fixed, 3 partly fixed, 20 open and documented (16 low).

**Runtime (MEASURED, three isolated stacks fa1/fa2/fa3, budget set by the user, done 20:30):**
- 132 results in 30 runs: 119 counted, 7 controls, 6 excluded (harness defect).
- 8 live attribution controls plus a transition mutation, all attributed as intended.
- S8-F11 reproduced from the exported plan. S8-F7 re-graded per statement: the INSERT
  reconciled ABORTED, and the step is FAIL_COMPATIBILITY via REST.BAD_REQUEST_IS_400.
- Found live: RL-0099 (V1 void-field naming), RL-0113 (1.10.x streaming checkpoint),
  RL-0116 (`add_files` staging manifests), RL-0119 (regression of RL-0101), RL-0120
  (V3 deletion vectors are not rewrite targets). Each was attributed with same-version
  baselines and the source.

**Fixed (highlights):**
- RL-0090: server transitions are now attested (critical: a failed replacement used to
  pass).
- RL-0091: one runner per stack.
- RL-0092 and RL-0104: environment failures and documentation claims never give
  FAIL_COMPATIBILITY.
- RL-0093: vacuous or misattributed oracle reads.
- RL-0096 and RL-0115: stateful format labels and pattern credit.
- RL-0101: per-statement reconciliation.
- RL-0102: lane separation in the report.
- RL-0106: evidence and replay data.

**Evidence:**
- 2 contaminated results invalidated.
- 35 capability entries removed (1 mis-attributed, 34 lost).
- 87 scratch-only evidence files copied into `artifacts/`.

**Regenerated:** all three suites, completeness, accounting, V4 audit/coverage/ledger.
Phase 4 exit 21/21. 955 unit tests pass.

**Not run:** round 4 (re-measuring the 34 lost cells, cut by budget); 1.10.2/1.11.0
baselines; main/main and stable/main atomic cells (Step 8 covered them at V4).

**Next:** Phase 4.5. Inputs:
- hadoop-aws in the Spark image (RL-0113, RL-0116);
- re-measure the 34 cells;
- register the unregistered expected negatives;
- RL-E-014 (user decision);
- the open medium findings (B-04, C-04, C-05, D-05, E-05, E-06).

## Phase 4.5 (started 2026-12-17)

Branch `phase45/p01-baseline`. Decisions D23 (C01) and D24 (budget selection, 1,000 first).

**Built:**
- P01 instrumentation: exclusive per-phase timers and client-call/JVM counters
  (`runner/timing.py`); seeded stratified fixed benchmark (99 cases; 2 strata MISSING,
  none fabricated) and admitted census (`bench select`, `bench census`).
- P02 scheduling key and server-aware whole-case order (benchmark: 77 -> 9 server
  changes); P07 checkpoint store with resume, quarantine-before-requeue and kill tests at
  all four points; multi-worker runs sharing one store (one stack per worker).
- C01: pinned hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 on every client; RL-0113
  and RL-0116 lifted; suites regenerated (atomic admitted 31,695 -> 32,214); live rerun
  of 35 cases: RL-0122/0123 resolved, RL-0124 open (1.10.x lacks
  SupportsTriggerAvailableNow, so STREAM.read_rate's rate limit is ignored under
  AvailableNow; needs a reviewed basis before relabelling, D9).
- D24 budget selection (`bench plan-budget`): budget 1,000 = 850 + 150 reserve, T1
  782/782, T2 1,212/2,061, T3 1,843/10,114; 526 stage-1 atomic cases.

**Measured (pilot):** a trivial fresh spark-sql call costs ~10 s on every client
release (amd64 emulation); atomic cases 50-90 s.

**Running:** `p45-b1000-stage1` from the frozen run worktree at 2b2b678, two workers
(stacks icebergcompat-p45b, icebergcompat-p45a), conservative policy (fresh JVM per
call), scheduled order; started 22:22 (worker 1 joined 22:52).

**Pending:** rerun the pre-fix add_files_filter 1.10.1 x 1.12.0 case (invalid, RL-0123);
v4_ledger.py regeneration (needs the Step 8 run artifacts); stage 2 after
capability-record; P04 pooled-session validation and P11 differential.

**Overnight 2026-12-18 (no user available; decisions in
`docs/phase4/PHASE45_AUTONOMOUS_DECISIONS.md`):**
- Stage-1 triage at 257/526 terminal: 8 INCONCLUSIVE_COMMIT = RL-0125 (table untouched);
  2 FAIL_CORRECTNESS = RL-0126; 1 FAIL_CORRECTNESS = RL-0128 (new: the streaming driver
  ignored an awaitTermination timeout after a ~587 s JVM stall and reported success).
  BLOCKED_FIXTURE results are honest (deletion vectors at V3/V4, RL-0120 mechanism; main x
  1.11.0 V4 REST 500). All defect-affected results are listed in
  `spec/reconciliation/invalidated_results.json`, matched by signature (A-45-6), and are
  skipped by the capability recorder.
- P04/P11 pool validation found three pool defects. RL-0127: optimizer hints stripped.
  RL-0129: session_server dropped every non-JSON row, so `BATCHC_ROW` marker rows and text
  rows vanished; it now renders with HiveResult.hiveResultString like spark-sql. RL-0131:
  the per-call reset failed every time, so the pool was a one-JVM-per-call pool, slower
  than spark-sql (2,508 s against 2,122 s for 24 cases; underlying work 1,932 -> 845 s).
  RL-0130: a catalog read timeout crashed a case. Its cause is a behavioural observation:
  1.12.0 retries main's V4 metadata instead of answering.
  `bench diff` (P11) is the admission test for the pool (A-45-5).
- RL-0124 decided autonomously (A-45-3): STREAM.read_rate KNOWN_UNSUPPORTED on 1.10.1 /
  1.10.2 clients, with the bytecode basis.
- Pool admitted after a 24/24 identical differential with real reuse (A-45-11). Stage 1
  stopped at 326/526 on the conservative policy; the remaining 200 ran as
  `p45-b1000-stage1b`, pooled, on fixed code (A-45-12): about 4x faster per atomic case.
  Three more defects came out of it:
  - RL-0132: pooled stderr lacked spark-sql's `Failed in [statement]` line;
  - RL-0133: a rejected statement was charged with its step's earlier committed
    statements (fresh and pooled alike);
  - 9 OOM kills of client JVMs in the Docker VM (A-45-16). No verdict was misattributed,
    and the INCONCLUSIVE_INFRA cases are rerun.
- **1,000 tier, stage 1 closed 03:10.** Superseded and invalidated results excluded
  (`sweep/tier_summary.py`): 526 atomic cases with a valid verdict:

  | Verdict | Count |
  |---|---|
  | PASS_SUPPORTED | 450 |
  | PASS_EXPECTED_REJECTION | 23 |
  | BLOCKED_CAPABILITY_UNKNOWN | 38 |
  | BLOCKED_FIXTURE | 13 |
  | FAIL_CORRECTNESS | 1 (STREAM.read_rate 1.10.1 x 1.10.2, RL-0124) |
  | INCONCLUSIVE_INFRA | 1, plus 2 being rerun |

  Capability recorded: 438 SUPPORTED entries. Suites regenerated; spec `phase4-r23`;
  frozen-r3.
- Stage 2: 358 admitted Stateful/Dynamic picks (T1 734/734 coverable, T2 1,146/1,734);
  started 03:13 on 2 workers, pooled with 1 app per worker (A-45-16). Rerun-2 (4 cases)
  runs first on worker 1.
- Stage 2 stopped at 71 for RL-0135/RL-0136 and continued as `p45-b1000-stage2b` on
  fixed code with 3 workers (A-45-19). More defects came out of it, each reproduced,
  fixed, tested and verified live: RL-0138, RL-0139, RL-0140, RL-0141. RL-0137 and
  RL-0142 are recorded open for review. Reruns 3 and 4 used fixed code.
- **1,000 tier closed 07:46:** 925 attempts spent; 887 cases with a valid verdict:

  | Suite | Valid verdicts | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | Other |
  |---|---|---|---|---|
  | Atomic | 527 | 451 | 23 | 39 BCU, 13 BF, 1 FAIL_CORRECTNESS (RL-0124) |
  | Stateful | 38 | 28 | 3 | 4 BCU, 2 BF, 1 FAIL_COMPATIBILITY (RL-0137) |
  | Dynamic | 322 | 166 | 75 | 29 BCU, 38 BF, 7 FAIL_COMPATIBILITY (RL-0137), 7 INCONCLUSIVE_INFRA (RL-0142) |

  BCU is BLOCKED_CAPABILITY_UNKNOWN; BF is BLOCKED_FIXTURE.
- **3,000 continuation started 07:49** (`bench plan-continue`): 1,625 new within the
  cap, 1,061 new stage-1 atomic probes on 3 workers. Report for the user:
  `docs/phase4/PHASE45_OVERNIGHT_REPORT.md`.
- **3,000 tier, stage 1 closed 10:57** (`p45-b3000-stage1`, 1,061 atomic; 2 workers after
  A-45-20): 895 PASS_SUPPORTED, 57 PASS_EXPECTED_REJECTION, 51 BLOCKED_CAPABILITY_UNKNOWN,
  58 BLOCKED_FIXTURE, no FAIL or INCONCLUSIVE. Two unfinished cases (an OOM crash and an
  abandoned claim) were recovered with `--recover` and passed. Capability recorded (873);
  suites regenerated; spec `phase4-r24`; frozen-r4.
- **3,000 tier, stage 2 started 11:28** (`p45-b3000-stage2`): 430 admitted picks covering
  every coverable T1 (732) and T2 (1,827) goal; 1,988 attempts spent before it.
- **3,000 tier closed 20:20.** Stage 2 (430 picks) finished 19:25. RL-0143 (filtered
  rewrite oracle) and RL-0144 (READ.case_sensitive model) were fixed, each with 10 reruns.
  Cumulative: 2,438 attempts; 2,378 cases with a valid verdict:

  | Suite | Cases | PASS_SUPPORTED | PASS_EXPECTED_REJECTION | Other |
  |---|---|---|---|---|
  | Atomic | 1,588 | 1,346 | 80 | |
  | Stateful | 139 | 103 | 15 | |
  | Dynamic | 651 | 378 | 103 | 14 FAIL_COMPATIBILITY, 16 INCONCLUSIVE_INFRA (RL-0137 / RL-0142) |

  Summary in `docs/phase4/PHASE45_OVERNIGHT_REPORT.md`.
- **5,000 tier started 22:35** (A-45-22): `bench plan-continue --budget 5000` over all 12
  executed runs: 1,812 new within the cap (5,000 - 750 reserve - 2,438 spent); stage 1 is
  982 new atomic probes (`p45-b5000-stage1`, frozen-r4, 2 pooled workers, 1 app each).
- **5,000 tier, stage 1 closed 03:08** (`p45-b5000-stage1`, 982 atomic, 2 workers): 856
  PASS_SUPPORTED, 50 PASS_EXPECTED_REJECTION, 43 BLOCKED_CAPABILITY_UNKNOWN, 33
  BLOCKED_FIXTURE, no FAIL or INCONCLUSIVE. One OOM kill (01:13, p45b) during a case that
  passed with the data oracle agreeing (pooled app relaunched). Capability recorded (829);
  suites regenerated; spec `phase4-r26`; frozen-r5.
- **5,000 tier, stage 2 started 03:40** (`p45-b5000-stage2`, 3 workers, A-45-21): 660
  admitted picks (138 stateful, 522 dynamic) covering every coverable T1 (754) and T2
  (1,890) goal, within a cap of 1,080.
- Stage 2 triage so far (A-45-23: keep running, rerun matches on fixed code at close):
  RL-0145 (partitioning MAINT recipe left the model's default spec at 0) and RL-0146
  (rewrite oracle expected every file rewritten; Iceberg rewrites only partition groups
  reaching min-input-files; replay over all 116 recorded rewrite steps agrees) fixed with
  tests. Known open rows recurring: RL-0137, RL-0124 (dynamic STREAM.read_rate on 1.10.x),
  RL-0142 (new variant: 1.10.1 cannot read the V3 `unknown` type after a client
  rollback). OOM kill 05:23 (p45a) during a case that passed with every oracle checked.
- **5,000 tier closed 12-20 01:50.** Stage 2 (660 picks) finished 01:08; 15 RL-0145/RL-0146
  results invalidated by signature and rerun as `p45-b5000-rerun7` on fixed code: 15/15
  PASS_SUPPORTED. Cumulative: 4,095 of 5,000 attempts; 4,020 cases with a valid verdict
  (atomic 2,570, stateful 277, dynamic 1,173): 3,093 PASS_SUPPORTED, 306
  PASS_EXPECTED_REJECTION, 275 BLOCKED_CAPABILITY_UNKNOWN, 291 BLOCKED_FIXTURE, 30 FAIL
  (RL-0124, RL-0137, RL-0142), 25 INCONCLUSIVE_INFRA (RL-0142). Spec `phase4-r27`. Report
  section 2c.
- **7,500 tier started 12-20 17:25** (A-45-24, your choice over 7,000 for full coverage):
  the first plan picked 2,051 new (1,258 atomic). Stage 1 (`p45-b7500-stage1`, 2 workers)
  was **stopped at 17:30 after 20 results** (A-45-25): RL-0148, the continuation plan
  counted measured-but-not-admitting prerequisite cells as satisfied (228 of 793
  projected picks on blocked cells, 85 on RL-0149 cells), so 351 probes served picks that
  could never run; RL-0147, 63 recordable atomic passes in stage-2 and rerun runs were
  never recorded. Planner fixed with a test; capability recorded from every run;
  regenerate, freeze `phase4-r28` / frozen-r6, re-plan. RL-0149 (namespace and listing
  requests leave no REST log line, so the request check never sees them) left open for
  your decision.
- **7,500 tier, 12-20 18:05 to 12-21 00:20.** Re-planned (A-45-25/26): 2,258 new (1,130
  atomic as `p45-b7500-stage1b`, 2 workers; 142 already-admitted picks as stage 2a on p45c).
  RL-0150 (V3 row-lineage oracle crashed below V3) stopped stage 2a after 4 crashes; it
  reran as `p45-b7500-stage2a2` on the fix (A-45-27). By 00:05: stage 1b 597/1,130, stage
  2a2 77/142. Triage (A-45-28): RL-0151 (orphan default-cutoff race with 3-day-old
  leftover files), RL-0152 (tag read oracle dropped the root's own row 5), both fixed with
  tests and rerun at once (rerun-8); 4 RL-0137 V3+ variants; RL-0124 and RL-0142 recur.
  OOM kills 18:49, 22:42, 23:42 (p45b).
- **7,500 tier, 12-21 00:20 to 16:10 (snapshot, still running).** Stage 1b closed 06:01
  (1,130: 969 PASS_SUPPORTED, 64 PER, 47 BCU, 43 BF, 4 FAIL_CORRECTNESS, 3
  INCONCLUSIVE_INFRA; RL-0151 ×3 and RL-0153 ×2 invalidated and rerun as rerun-9 and in
  stage 2a3, all PASS_SUPPORTED; RL-0124 ×1). RL-0153 (object listing retries) fixed;
  OOM kill of p45a's object store at 03:26, concurrency capped at 2 workers (A-45-31).
  Capability recorded from every run (recorder now locates evidence written through
  another worktree), spec `phase4-r36`, frozen-r7; stage 2 plan 930 picks (T1 760/760, T2
  1,931/1,931, T3 8,526/8,526). Stage 2a3 (50) done 09:06. RL-0154 (drop_readd schema
  reuse) fixed, `phase4-r37`; stage 2 relaunched as `p45-b7500-stage2b` (912) at 09:20,
  141 done at 16:07, about 21/h. Tier so far: 1,465 attempts, 1,451 cases with a valid
  verdict; cumulative 5,555 attempts, 5,471 cases. Your decisions: RL-0137 left as it is;
  RL-0149 fixed after the tier. Report section 2d.
- 12-21 16:10-23:40, 7,500 tier (report section 2e). Speed-up: 74,965 leftover objects
  purged, Docker VM 10.69 GB, third worker. RL-0155 (worker graded an OOM-killed object
  store; 114 results invalidated, fixed, rerun in `p45-b7500-stage2c`, spec `phase4-r38`).
  RL-0149 fixed on your instruction (catalog-db statement log as a second request
  channel): rl149a 75/75 PASS_SUPPORTED, rl149b 146 PASS_SUPPORTED + 4 BF. Operation floor
  (24 namespace/catalog/table/view ops, option B): floor stage 1 244 done, 0 FAIL; spec
  `phase4-r41`, frozen-r9; floor stage 2 (116) running, 27 picks not admitted and not
  executed. Paused 22:00-22:32 at your request. Tier so far: 2,279 attempts, 2,107 cases
  with a valid verdict; cumulative 6,369 attempts, 6,127 cases. No new Iceberg
  incompatibility since 16:10 (repeats of RL-0124, RL-0137, RL-0142 only).
- 12-22 11:00, **7,500 tier closed** (report section 2f). Floor stage 2 done 00:12 (116:
  115 PASS_SUPPORTED, 1 BF). A `/private/tmp` cleanup at 00:00 deleted 156 evidence files
  of `p45-b1000-stage1` and unchanged worktree files (A-45-39; worktrees, jars and
  artifacts links restored; scratchpad backed up to `~/Workspace/p45-scratch-backup-20261222`).
  RL-0156 (UPDATE.cow/mor model hard-coded v = 21) fixed, spec `phase4-r42`; stage 2c's
  remainder ran as `p45-b7500-stage2d` (317) on fixed code, done 10:46 (A-45-40). RL-0149
  marked RESOLVED. Tier: 2,957 attempts, 2,769 cases with a valid verdict (2,030
  PASS_SUPPORTED, 236 PASS_EXPECTED_REJECTION, 194 BCU, 259 BF, 41 FAIL, 9 INCONCLUSIVE_INFRA;
  every FAIL/INCONCLUSIVE is RL-0124, RL-0137 or RL-0142). Cumulative: 7,047 of 7,500
  attempts, 6,789 cases with a valid verdict.
