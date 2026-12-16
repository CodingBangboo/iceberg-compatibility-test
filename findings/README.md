# Findings

Observations about **Iceberg**, produced by executing this framework. Distinct from
`STATUS.md`, which reports on the framework itself.

Finding one of these is the framework working correctly. A compatibility failure here
is never a framework failure, and is never suppressed to make a gate pass.

Every finding states its controls. An observation without a control that isolates the
variable is recorded as an observation, not a finding.

## Classification discipline

Four things produce superficially similar symptoms and are kept apart:

| | What it means | How it is recorded |
|---|---|---|
| **Genuine incompatibility** | A version combination that should work does not | `FAIL_COMPATIBILITY`, scoped to the affected cells |
| **Expected unsupported behaviour** | The feature is not implemented in that release | `BLOCKED_CAPABILITY_UNKNOWN` with the exception text |
| **Fixture limitation** | Our test fixture cannot express the case | `BLOCKED_FIXTURE`, see `PACKAGE_CORRECTIONS.md` |
| **Harness defect** | Our code is wrong | Fixed, and the fix is noted in the finding that exposed it |

**V4 is an unadopted draft format.** `format/spec.md` line 29: "Version 4 is under
active development and has not been formally adopted." Two releases behaving
differently at format 4 is the expected condition of a format under development, not a
defect. V4 findings are therefore recorded for their information value and are
deliberately **not** escalated to `FAIL_COMPATIBILITY` merely because releases differ.

---

# V4 experimental lane

Source: `v4/V4-R05-experimental-ledger.json`. Frozen main commit
`3c9c63e64aea7c51fc8d824cf27e14a312fccba6`.

## F-V4-01 — At format 4, 1.12.0 writes Parquet leaf manifests; 1.10.1 writes Avro

**Type:** measured behavioural difference between two stable releases.
**Not** a compatibility failure.

Read directly from object storage, independently of any Iceberg client:

| writer, at `format-version=4` | snapshot pointer field | pointer file | leaf manifests |
|---|---|---|---|
| client 1.10.1 | `manifest-list` | `snap-*.avro` | `*-m0.avro` |
| client 1.12.0 | `manifest-list` | `snap-*.avro` | **`*-m0.parquet`** |
| pinned main | `root-manifest` | `root-*.parquet` | folded into the root tree |

**This corrects our own V4-R01 audit.** That audit concluded from source that
`MIN_FORMAT_VERSION_PARQUET_MANIFESTS` is a dead forward declaration at 1.12.0 and that
"nothing in 1.12.0 ever writes a Parquet-format manifest". Execution shows the constant
is live at 1.12.0 for the **leaf** layer. What is genuinely absent from the stable tags
is the root-manifest tree, which needs `RootManifestProducer`.

The audit flagged this exact risk about itself — "a feature I called not implemented or
main-only could be reachable through a code path I did not inspect" — and it was right
to. The correction is recorded in the audit file under `corrections_from_execution`;
the original text is left unedited so the correction stays visible.

**Why it is observable at all:** the manifest layer has two levels, and the releases
differ on them independently. Collapsing them into a single extension set initially made
1.12.0 look like it "contradicted" the audit, when it contradicted the audit about only
one of the two levels.

---

## F-V4-02 — A client rollback at format 4 makes previously written data unreadable

**Type:** genuine backward incompatibility, scoped to format 4 across the
1.10.1 ↔ 1.12.0 boundary. **Controlled.**

Client 1.10.1 cannot read a `format-version=4` table that client 1.12.0 wrote:

```
java.lang.UnsupportedOperationException: Custom types are not yet supported
```

The server is held constant at 1.12.0 throughout, and the server process is asserted
unchanged, so this is a client-axis finding.

### The controls, which are what make this a finding

| case | writer | reader | result |
|---|---|---|---|
| atomic | 1.10.1 | 1.10.1 | **PASS** |
| atomic | 1.12.0 | 1.12.0 | **PASS** |
| client **upgrade** | 1.10.1 | 1.12.0 | **PASS** — new client reads old data |
| client **rollback** | 1.12.0 | 1.10.1 | **FAILS** |

Both same-version baselines pass, so neither client is broken at format 4 on its own.
Forward compatibility holds. Only the rollback direction fails, and the single varying
factor is which client wrote the data.

### Mechanism: supported, not proven

F-V4-01 shows 1.12.0 writes Parquet leaf manifests where 1.10.1 writes Avro, and 1.10.1
predates that writer. That is a coherent explanation and the two observations were
produced by the same runs. It is **not proven**: we have not traced the exception to the
manifest reader, and "Custom types are not yet supported" could equally arise from a new
typed struct (`ContentStats`, `TrackedFile`) that 1.10.1's schema conversion cannot
represent. Confirming it would need either a Java-level trace or a 1.10.1 read of a
hand-built Avro-leaf v4 table written by 1.12.0.

### Scope, and what is not claimed

Scoped to format 4, which is **unadopted and under active development**. A draft format
offering no backward compatibility for data written by a newer client is a reasonable
property of a draft format, and this is recorded as an operational hazard rather than a
defect. It is **not** claimed for formats 1–3, and no V1–V3 obligation is affected.

---

## F-V4-03 — New client against old server at format 4 leaves the commit state unknown

**Type:** error-handling observation on a new-client/old-server cell.

The pinned-main client committing to a 1.12.0 server at format 4:

```
Service failed: 500: {"message":"java.lang.IllegalArgumentException:
                      Cannot parse missing list: manifests"}
org.apache.iceberg.exceptions.CommitStateUnknownException
Cannot determine whether the commit was successful or not, the underlying data
files may or may not be needed. Manual intervention via the Remove Orphan Files
Action can remove these files ...
```

The 1.12.0 server cannot parse the main client's v4 snapshot payload, which carries
`root-manifest` where the older server expects `manifests`/`manifest-list`.

**That the older server cannot understand the newer draft format is expected** — it has
no `RootManifestProducer` and no root-manifest reader, which F-V4-01 confirms physically.

**The interesting part is the failure mode, not the failure.** An unparseable request
surfaces as HTTP **500**, not a 4xx. Because 500 is treated as potentially transient, the
client raises `CommitStateUnknownException` rather than a clean failure: the caller
cannot tell whether the commit landed, and is advised to run orphan-file cleanup
manually. A deterministic parse failure is knowable at the server, so a 4xx would let the
client fail cleanly.

Recorded as an observation. Not escalated: the underlying incompatibility is expected for
an unadopted format, and we have not established whether the status code is deliberate.

---

## F-V4-04 — `UPDATE` is not implemented in the v4 write path on pinned main

**Type:** expected unsupported behaviour. **Not** a compatibility failure.

On pinned main, at `format-version=4`:

```
java.lang.UnsupportedOperationException: Cannot remove data files in v4
  ... ERROR ReplaceDataExec: Data source write support
      IcebergBatchWrite(table=..., format=PARQUET) is aborting
  ... Failed in [UPDATE ... SET extra = 'e' WHERE p = 'a']
```

Copy-on-write `UPDATE` replaces data files, and the v4 write path does not yet support
removing them. An explicit `UnsupportedOperationException` with a clear message is a
feature that has not landed yet, which is exactly what "under active development" means.

### What this says about the v4 write path on main

The step-wise sequence establishes where the boundary sits, rather than reporting one
opaque failure — and running the identical sequence on stable 1.12.0 supplies the
control:

| step at `format-version=4` | stable 1.12.0 | pinned main |
|---|---|---|
| `CREATE TABLE ... format-version=4` | OK | OK |
| `INSERT` (first commit) | OK | OK |
| `INSERT` (second commit) | OK | OK |
| `ALTER TABLE ADD COLUMN` | OK | OK |
| `UPDATE` | **OK** | **REJECTED** — `Cannot remove data files in v4` |
| `DELETE` | OK | NOT_RUN (depends on the step above) |

**The control is the point.** Stable 1.12.0 updates and deletes a format-4 table
without complaint, because it routes v4 commits through the legacy manifest-list
producer, which has supported file removal since v1. Main routes them through
`RootManifestProducer` (F-V4-01), and that new path cannot remove data files yet.

So the v4 write path on main is currently **less capable** than the legacy path it is
intended to replace. For in-development work that is unremarkable, and it is recorded
as a capability boundary rather than a regression — but it is a concrete, dated
statement about where the implementation stands, which is the kind of thing this lane
exists to produce.

### Harness defect this exposed

The first run reported only "the stateful format-4 sequence did not complete", because
the whole sequence went to one `spark-sql` invocation and `stderr[-1500:]` captured
twenty frames of `SparkSubmit` plumbing while discarding the cause at the top of the
stack. Two fixes: steps execute individually with steps after a failure recorded
`NOT_RUN` rather than failed, and exception **messages** are extracted instead of
tailing bytes.

---

# Earlier findings

## F-01 — Old client + new server: all 16 inventory `META.*` operations are rejected

**Verdict:** `FAIL_COMPATIBILITY`, scoped to the **16 `META.*` operations of the
phase-1 inventory, each executed**, on the client 1.10.1 × server 1.12.0 cell, with
Spark as the client and tables at format 2 (format 1 for `META.files_v1`).
**Mechanism proven.**
**Attribution:** the HTTP layer embedded in the Apache REST fixture build — **not** the
Iceberg REST protocol. Settled by a second, independent REST implementation (see
"Attribution" below). Investigation closed (`DECISIONS.md` D2, T1, T1a).
Evidence: `findings/Q2-metadata-table-rejection.json`. The scope there is computed
from the per-operation cells by `metadata_tables.operation_scope`, not written by hand.

> **Verdict and attribution are separate.** The verdict is about the cell: this
> client × server configuration genuinely fails, and learning what caused it does not
> make it pass. The attribution is about *generality*, and it is what limits how far
> the finding may be stated. An earlier revision of this entry left the attribution
> open; it is now resolved, and the scope below is correspondingly narrower.

> **Scope correction (review, 2026-12-16).** An earlier revision titled this entry
> "every metadata table is rejected" and scoped the verdict to "the `META.*` family",
> having tested only six of the inventory's sixteen `META.*` operations (`snapshots`,
> `history`, `manifests`, `files`, `refs`, `partitions`). A reviewer asked for the
> verdict to be restricted to the six unless the rest were tested. They were: the
> other ten were executed on the same four cells with the same controls, with fixture
> state where a table needs it. All sixteen fail only on the old-client/new-server
> cell, and all sixteen fail with the same `Suspicious Path Character` 400. The
> scope is now sixteen named operations, each with evidence, instead of a family
> claimed by analogy with the mechanism.

### What happens

Client 1.10.1 against server 1.12.0 cannot execute any of the sixteen inventory
`META.*` operations:

```
org.apache.iceberg.exceptions.BadRequestException:
  Malformed request: {"message":"Suspicious Path Character"}
  at org.apache.iceberg.rest.RESTSessionCatalog.loadTable(...)
```

The original note described `t.snapshots`; the first Q2 run found six tables failing;
this run executes every `META.*` operation the inventory lists:

| inventory operation | how it is executed |
|---|---|
| `META.history`, `META.snapshots`, `META.entries`, `META.files`, `META.manifests`, `META.partitions`, `META.refs`, `META.all_data_files`, `META.all_entries`, `META.all_manifests` | `SELECT count(*) FROM q2.t.<table>` on the format-2 table |
| `META.metadata_log` | the same, on `metadata_log_entries` (the Iceberg name for it) |
| `META.position_deletes`, `META.all_delete_files` | the same, after a merge-on-read `DELETE` wrote a position-delete file (object storage confirms `total-position-deletes=1`) |
| `META.files_v1` | `files` on a separate **format-1** table |
| `META.metadata_time_travel` | `files` and `manifests` `VERSION AS OF <first snapshot id>`; the id is read from object storage, not from a metadata table |
| `META.metadata_df` | DataFrame API, two forms: `spark.table('q2.t.snapshots')` and `spark.read.format('iceberg').load('q2.t.snapshots')`, via `spark-submit` |

`refs` runs with a tag and a branch besides `main`, and the table is partitioned by
`p`, so `partitions` reports two partitions rather than one unpartitioned row.

**The time-travel and DataFrame forms take the same path.** It was plausible that
they might not, so they were executed rather than assumed. Both resolve the
identifier through `SparkCatalog.loadTable` → `RESTSessionCatalog.loadTable` exactly
as the SQL form does, and the captured DataFrame failure names the request:
`GET /v1/namespaces/q2%1Ft_1_10_1_1_12_0/tables/snapshots?snapshots=all` → 400.

### Controls

| cell | `META.*` operations (16) |
|---|---|
| 1.10.1 → 1.10.1 (control) | all 16 OK |
| 1.12.0 → 1.12.0 (control) | all 16 OK |
| 1.12.0 client → 1.10.1 server | all 16 OK |
| **1.10.1 client → 1.12.0 server** | **all 16 fail, every one with `Suspicious Path Character`** |

Both same-version baselines are clean, so this is version skew, not a broken release.
Only the old-client/new-server direction fails. Ordinary operations on the failing cell
are verified unaffected — namespace create, table create, two inserts, the fixture's
tag, branch and merge-on-read delete, and a plain `count(*)` all succeed. Object
storage independently confirms 3 snapshots exist, so this is a read failure, not an
empty table.

### Mechanism — proven, by two independent discriminators

**1. The servers disagree about an identical request, with no Iceberg client involved.**
The same `curl`, varying only the namespace separator:

| request (curl only) | server 1.10.1 | server 1.12.0 |
|---|---|---|
| `…/namespaces/q2%1Ft/tables/snapshots` | 404 (JSON, Iceberg) | **400 (HTML, Jetty)** |
| `…/namespaces/q2%2Et/tables/snapshots` | 404 (JSON, Iceberg) | 404 (JSON, Iceberg) |
| `…/namespaces/q2/tables/t` (control) | 200 | 200 |

The 1.12.0 rejection body is an HTML error page, not an Iceberg JSON error:

```
HTTP ERROR 400 Suspicious Path Character
URI: /v1/namespaces/q2%1Ft_.../tables/snapshots
Powered by Jetty:// 12.1.13
```

So the request is rejected **in the HTTP server, before Iceberg handles it**.

**2. The client is not at fault.** Executing the same sixteen `META.*` operations
through a JDBC catalog — no REST server in the path — succeeds on client 1.10.1. Its metadata-table
support is sound; the failure is in the REST path layer.

### Why it happens

Spark passes `ns.tbl.snapshots` to the catalog as namespace `[ns, tbl]` with name
`snapshots`, so the metadata table travels as a **multi-level namespace**. The
separator between namespace levels is the whole story:

- `%1F` (ASCII unit separator) is the REST spec default, and what client 1.10.1 sends.
- Jetty 12.1.13, bundled in the 1.12.0 fixture, rejects `%1F` in a path as a suspicious
  character. The older fixture's Jetty does not.
- Server 1.12.0 advertises a mitigation at `/v1/config`:
  `overrides: {"namespace-separator": "%2E"}`. Server 1.10.1 advertises
  `overrides: {}`.
- A client that honours that override sends `%2E` and is accepted. Client 1.10.1
  predates the override and keeps sending `%1F`.

The negotiation mechanism exists and works — but only protects clients new enough to
implement it. That is precisely an old-client/new-server incompatibility.

### Two more controls, both run concurrently on one Postgres

Every cell in the table above is **sequential**: the server container is replaced
between measurements. That leaves a confound those cells cannot remove on their own —
something about the replacement, rather than the server build, could in principle
explain the difference. Both controls below close that gap, and neither needs extra
hardware: the second server and the second implementation share this stack's Postgres
and object store, started with `COMPOSE_PROFILES=control docker compose up -d`.

**3. Two Apache releases serving the same table at the same instant.** `rest` (1.12.0)
and `rest-b` (1.10.1) run simultaneously against one catalog database and one
warehouse. One client reads one table through both, with *nothing changing in between*
— no restart, no migration, same bytes:

| server, same table, same moment | `count(*)` | `t.snapshots` |
|---|---|---|
| `rest-b` → fixture 1.10.1 | 3 rows | **3 snapshots, OK** |
| `rest` → fixture 1.12.0 | 3 rows | **rejected** |

(Counts from the 2026-12-16 rerun, whose fixture adds a merge-on-read delete of one
row; the first run read 4 rows and 2 snapshots, with the same disagreement.)

Ordinary reads agree; only the metadata read disagrees. The difference can only be the
server binary that served it.

**4. A second, independent REST *implementation*.** This is the control the JDBC one
structurally could not be: a catalog with no HTTP layer cannot tell us how a different
HTTP layer behaves. Lakekeeper (Rust, axum/hyper — sharing no HTTP stack with the
fixture's Jetty) runs on the same Postgres server, on its own database, pinned by
digest like any other dependency.

It advertises **no** `namespace-separator` override, so client 1.10.1 sends it the
spec-default `%1F` — the same request the fixture rejected. Result: **all sixteen
`META.*` operations succeed.** The client-free `curl` probe agrees:

| `…/namespaces/q2%1Ft/tables/snapshots` | response |
|---|---|
| Apache fixture 1.10.1 (Jetty 11.0.26) | 404, Iceberg JSON |
| Apache fixture 1.12.0 (Jetty 12.1.13) | **400, Jetty HTML** |
| Lakekeeper 0.9.3 (axum/hyper) | 404, Iceberg JSON |

### Attribution

The 404 is not an accident — it is **load-bearing**. The client probes the
multi-level-namespace path, and a `NoSuchTable` 404 is how it learns to stop and build
the metadata table locally instead. Jetty 12.1.13 turns that 404 into a 400, which is
not "not found", so the client raises instead of falling back.

Two conformant servers on unrelated HTTP stacks return the 404. One does not. So:

- the rejection is a property of the **HTTP server embedded in the Apache REST fixture
  build**;
- it is **not** a property of the Iceberg REST protocol, and **not** the old client
  sending a malformed request — `%1F` is the spec's own default separator;
- it is still an **Iceberg defect**, because the fixture is an artifact Apache Iceberg
  publishes. It is simply not a protocol one.

**Blast radius:** any catalog whose HTTP layer rejects `%1F` in a path — Jetty ≥ 12.1
with default URI compliance. Catalogs on a different HTTP stack are unaffected, as
demonstrated.

### Scope, and what is not claimed

- Scoped to the sixteen `META.*` operations of the phase-1 inventory, each executed
  and named in the evidence's `scope`. Ordinary operations are **verified**
  unaffected. Nothing outside those sixteen is claimed, including other ways of
  addressing a table by suffix (`tag_`/`branch_` identifiers), which WORKLOG records
  failing the same way in gate 4 but which are not `META.*` operations.
- **Not** claimed for other engines (only Spark was the client) or other format
  versions (format 2 was executed; format 1 only for `META.files_v1`).
- **Not** claimed: that the Iceberg REST protocol is incompatible across these releases.
- **Not** claimed: that REST catalogs in general reject this request — one demonstrably
  does not.
- **Not** claimed: anything about Lakekeeper's own Iceberg compatibility. It is used
  here as a reference point for one request shape, nothing more, and it is registered
  as pinned infrastructure rather than as a version axis. The client × server census
  stays at 64 cells; a guard test asserts it.
- Not claimed for the reverse direction, which passes.

### Consequence for the harness

Gate 8 proves physical representation from **object storage** rather than from metadata
tables, which is client-independent and therefore unaffected by this finding.

### A harness defect this exposed

The first run of this investigation reported `INCONCLUSIVE_COMMIT` because the server
probe found no difference between the releases — it was addressing
`…/tables/{table}.snapshots`, which both servers answer 404, so the real request was
never being sent. Guessing the request shape instead of deriving it from the stack trace
produced a confident "no discrimination" result from an experiment that tested nothing.
Fixed by reading `RESTSessionCatalog.loadTable` off the captured trace and probing the
multi-level-namespace forms the client actually uses. The JDBC control failed in the
same run for a plainer reason — the Postgres driver is baked into the server image, not
the Spark client — and now ships on the client classpath, checksum-pinned.

The scope review exposed a second one of the same shape. On the first sixteen-operation
run, `META.metadata_df` was classified "failed for another cause", which would have
excluded it from the scope. The read had in fact been rejected with the same
`Suspicious Path Character` 400: `spark-submit` prints the PySpark traceback, and with
it the Java exception message, on **stdout**, while the classifier scanned only
stderr, which held just the client's "Unable to parse error response" warning. Both
streams are now scanned, a regression test pins it, and the evidence was regenerated
by a full rerun rather than patched.

## F-02 — All three delete representations are physically distinguishable

Proven from object storage, which no client can misreport:

| representation | format | artifact | data file rewritten? |
|---|---|---|---|
| position delete | 2 | `*-deletes.parquet` | no |
| deletion vector | 3 | `*-deletes.puffin`, and **no** new position delete file (confirms `CAP-V3-POSITION`) | no |
| equality delete | 2 | `eq-deletes-*.parquet`, manifest content `EQUALITY_DELETES` | no |

**Spark SQL can write only the first two.** Asked to `DELETE FROM t WHERE id = 1` it
plans a position delete or a copy-on-write rewrite, never an equality delete — measured
on a separate table and kept as a standing control. The equality delete is written by
the pinned Java fixture helper, which gate 8's own criterion contemplates.

A detail worth recording: **Spark applies an equality delete correctly even though it
cannot write one.** The read path and the write path have different capabilities, which
is only visible because the writer and the reader were separated.

## F-03 — Metadata-delete vs merge-on-read delete depends on file layout, not syntax

`INSERT ... VALUES` writes one file per row, so a delete matching every row in a file
becomes a whole-file metadata delete rather than a merge-on-read delete — the same SQL
produces a different physical outcome depending on how the data was written. The fixture
now forces a shared file so the intended path is exercised.

## F-04 — `main` packages the REST fixture differently from the release tags

`:iceberg-open-api:shadowJar` does not exist on main; the shadow plugin was dropped and
a `stageRESTFixtureRuntime` task stages a directory of jars consumed as `libs/*`. The
runtime base moved to Java 21 and `REST_PORT` became `CATALOG_REST_PORT`. Recorded in
`adr/0005-pinned-main-build.md`.
