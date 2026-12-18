# Findings

Observations about **Iceberg**, produced by executing this framework. Distinct from
`STATUS.md`, which reports on the framework itself.

Finding one of these is the framework working correctly. A compatibility failure here
is never a framework failure, and is never suppressed to make a gate pass.

Every finding states its controls. An observation without a control that isolates the
variable is recorded as an observation, not a finding.

## Classification discipline

Several things produce superficially similar symptoms and are kept apart. The
statuses are the Phase 2 ones (`SCENARIO_SPECIFICATION.md` §3,
`spec/phase2/correctness_verdicts.json`). The policy is decision D9 /
[ADR-0007](../adr/0007-v4-verdict-classification.md).

| | What it means | How it is recorded |
|---|---|---|
| **Genuine incompatibility** | A version combination that should work does not, or a documented *adopted* contract is violated | `FAIL_COMPATIBILITY`, scoped to the affected cells, with the contract cited |
| **Expected unsupported behaviour, pre-declared** | A rejection predicted **before execution** from an independent basis (spec text, a source guard at the frozen commit, a V4-R01 entry), registered in `v4/V4-expected-rejections.json`, matching type and message, and leaving no forbidden mutation | `PASS_EXPECTED_REJECTION`. Never counted as support |
| **Observed explicit "unsupported", not pre-declared** | An explicit `UnsupportedOperationException` nobody predicted | `BLOCKED_CAPABILITY_UNKNOWN` tagged `EXPLICIT_UNSUPPORTED_NOT_PREDECLARED`, with a candidate expectation. Never retroactively expected; a later run can grade against a newly registered entry |
| **Unknown capability** | Rejected for a reason no contract or expectation covers | `BLOCKED_CAPABILITY_UNKNOWN`, tagged `UNEXPLAINED_REJECTION` |
| **Unsafe rejection** | Rejected, yet committed state changed (pointer, snapshots, pre-existing objects, visible rows) | `FAIL_UNSAFE_REJECTION`, expected or not |
| **Unknown commit** | The client cannot tell whether the commit landed | `INCONCLUSIVE_COMMIT` until reconciled from the catalog DB, metadata.json and object storage; then classified on the reconciled outcome. Never `BLOCKED` |
| **Silently wrong result** | The operation reported success; an independent oracle disagrees | `FAIL_CORRECTNESS` |
| **Fixture limitation** | Our test fixture cannot express the case, or did not exercise what the case claims | `BLOCKED_FIXTURE`, see `PACKAGE_CORRECTIONS.md` |
| **Harness defect** | Our code is wrong | Fixed, and the fix is noted in the finding that exposed it |

**V4 is an unadopted draft format.** `format/spec.md` line 29: "Version 4 is under
active development and has not been formally adopted." Two releases behaving
differently at format 4 is the expected condition of a format under development, not a
defect, and differences between releases are not escalated to `FAIL_COMPATIBILITY` on
that basis alone. **But draft status covers only what the draft defines.** It does not
suspend an adopted contract that the V4 case also touches, such as the REST OpenAPI. A
violated adopted contract is a `FAIL_*` verdict even in the V4 ledger. (An earlier
revision of this table recorded expected unsupported behaviour as
`BLOCKED_CAPABILITY_UNKNOWN` and excused every V4 failure as draft behaviour. D9
corrected both.)

---

# Phase 4 findings

## F-P4-01 — The REST fixture's 500-for-bad-request, graded on adopted formats V1–V3

**Verdict:** `FAIL_COMPATIBILITY`, contract `REST.BAD_REQUEST_IS_400`, on **36 of 36**
adopted-format cases: 4 stable fixture releases (1.10.1, 1.10.2, 1.11.0, 1.12.0) × V1,
V2, V3 × 3 cases. **Attribution:** the Apache REST fixture's request handling
(`RESTCatalogServlet` parses the body outside the exception mapping), as in F-V4-03.
It is a server conformance defect of the fixture, not an Iceberg table-format result
and not version skew. Phase 4 open item O2; ledger RL-0002, RL-0003.

**Measured** with `iceberg-compat rest-contract` (run `run-p4-rest400`, isolated
project `icebergcompat-p4`, one fresh stack per server, client = server release):

| case (per server × format) | request | answer, all 12 | committed |
|---|---|---|---|
| `client_free.unknown_update` | `updateTable` with action `no-such-update` | 500 `text/html`, title `UnsupportedOperationException: Cannot convert metadata update action to json: no-such-update` | ABORTED, 0 orphans |
| `client_free.wrong_field_type` | `add-snapshot` with `snapshot-id: "x"` | 500 `text/html`, title `IllegalArgumentException: Cannot parse to a long value: snapshot-id` | ABORTED, 0 orphans |
| `spark_anchored.unknown_update` | the same `unknown_update`, against a table Spark created and populated (3 rows, 2 commits) | 500 `text/html` | ABORTED, 0 orphans; Spark reads the same 3 rows afterwards |

Every answer violates two clauses of the adopted OpenAPI: the status is not 400 ("required
to fail with a 400 ... if any unknown updates or requirements are received"), and the body
is not an `IcebergErrorResponse`. "No commit" is decided from the catalog DB row,
metadata.json and an object listing, never from the server under test.

**What is not claimed.** The Spark-anchored case's invalid request is sent client-free.
No stable Spark client sends a body another stable server cannot parse: the request
wire format (update, requirement, snapshot, statistics, spec, sort-order and ref parsers)
is identical across 1.10.1–1.12.0 apart from compiler-level changes, measured with
`javap` on the pinned jars (RL-0003). So no Spark-SQL operation reaches this defect on the
stable pins. A real client reaches it only through pinned main at format 4 (F-V4-03).
The verdict describes the fixture's error semantics on V1–V3 tables, and a client that
did send such a request would be told "commit state unknown" for a commit that cannot
have happened.

---

## F-P4-03 — F-01's Jetty path rejection reaches beyond `META.*`

F-01 was scoped to the 16 inventory `META.*` operations. Phase 4 smoke tests on client
1.10.1 × server 1.12.0, V2, found the same `Suspicious Path Character` rejection outside
that family:

| operation | batch | attribution | status |
|---|---|---|---|
| `CAT.config_defaults` (nested namespace) | E | **controlled**: the identical statements from client 1.10.1 succeed with exact rows against the Lakekeeper control (ADR-0006), so the cause is the Apache fixture's Jetty | `FAIL_COMPATIBILITY`, attributed to the fixture |
| `CDC.changelog` | D | **signature only**: `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}`; passes on 1.12.0 × 1.12.0, and MAINT passes on the failing cell. Request path not captured and not run against Lakekeeper, so the attribution is by signature, not controlled | `FAIL_COMPATIBILITY`; attribution provisional (RL-D-012) |
| `CDC.net_changes` | D (found in Step 5) | **signature only**: the same `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}` from `CALL system.create_changelog_view(..., net_changes => true)` on client 1.10.1 × server 1.12.0, **V1** (Step 5 representative atomic run `run-s5-representative`). No mutation (reconciliation: pointer unchanged, no new snapshot). Not run against Lakekeeper | `FAIL_COMPATIBILITY`; attribution provisional, by signature |

F-01's verdict and attribution are unchanged. Its *scope* grows: any operation whose
request path carries the 1.10.1 client's `%1F` namespace separator is exposed, not only
metadata tables. Client 1.12.0 also failed against Lakekeeper for `CAT.config_defaults`
(`No content to map`), which is recorded and not interpreted here. Batch E ledger RL-E-013.

---

## F-P4-04 (candidate, not interpreted): streaming read on client 1.10.1 cannot write its offset to a local checkpoint

`STREAM.read_start`, client 1.10.1 × server 1.12.0, V2 (Step 5 representative atomic
run, `run-s5-representative`): `FAIL_COMPATIBILITY` as graded. The client raised
`ValidationException: Invalid S3 URI, cannot determine scheme:
file:/tmp/p4e/stream/.../checkpoint/sources/0/offsets/0`; no mutation, ordinary server
log. Client-local: it is not server evidence. The same adapter passes on client 1.12.0
(Batch E). **Attribution open (RL-0055):** a client-release difference, or the harness's
choice of a local checkpoint next to an S3FileIO catalog? Controls still to run: the
1.10.1 × 1.10.1 diagonal and an `s3://` checkpoint.

---

## F-P4-02 — `add_files` commits a table property before a failed import

**Verdict:** `FAIL_UNSAFE_REJECTION` on `MIG.add_files_filter`, 1.12.0 × 1.12.0, V2,
measured twice (Batch E, RL-E-014). User decision (2026-12-16): the verdict stands under
the adopted `GLOBAL.NO_COMMIT_ON_REJECTION` rule.

**What happens.** `AddFilesProcedure` (lines 159 and 176–181, identical at 1.10.1 and
1.12.0) first commits `schema.name-mapping.default` and only then imports the files.
When the import failed, the catalog DB pointer had moved `00000 → 00001` with no new
snapshot and no data change.

**Caveats, stated with the verdict.** The import fails here because the pinned Spark
image has no Hadoop S3 filesystem (an environment limit, not version skew), and the
committed change is additive: one property, no rows. Neither caveat relaxes the rule.
A rejection that leaves the pointer moved is a forbidden mutation, and loosening the rule
for "harmless" property commits would weaken the guard for every operation. The
behaviour is client-side and present on both pinned ends.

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

## F-V4-02 — Client 1.10.1 refuses to read a format-4 table written by 1.12.0

**Verdict:** `BLOCKED_CAPABILITY_UNKNOWN` for the read, tagged
`EXPLICIT_UNSUPPORTED_NOT_PREDECLARED`. **No documented contract is violated, so this is
not a `FAIL_*`.** Ledger case `V4.CLIENT_ROLLBACK.s1.12.0.1.12.0_to_1.10.1`.

> **Corrected (D9).** Earlier revisions called this a "genuine backward
> incompatibility". The ledger said `BLOCKED_CAPABILITY_UNKNOWN` at the same time, so
> the two disagreed. Checked against the contract, "incompatibility" overstated it.
> The reasoning is below.

Client 1.10.1 reading a `format-version=4` table that client 1.12.0 wrote:

```
java.lang.UnsupportedOperationException: Custom types are not yet supported
```

The server is held at 1.12.0 throughout, and the server process is asserted unchanged,
so this is a client-axis observation.

### The controls

| case | writer | reader | result |
|---|---|---|---|
| atomic | 1.10.1 | 1.10.1 | **PASS** |
| atomic | 1.12.0 | 1.12.0 | **PASS** |
| client **upgrade** | 1.10.1 | 1.12.0 | **PASS**: the new client reads old data |
| client **rollback** | 1.12.0 | 1.10.1 | read **refused** explicitly; nothing mutated |

### Why it is not a FAIL

`format/spec.md` at the frozen spec commit `61fbae0` gives the only applicable rules:

- line 31: "The format version number is incremented when new features are added that
  will break forward-compatibility---that is, when older readers would not read newer
  table features correctly."
- line 1544 (`format-version`): "Implementations must throw an exception if a table's
  version is higher than the supported version."
- line 29: "Version 4 is under active development and has not been formally adopted."

1.10.1 declares `SUPPORTED_TABLE_FORMAT_VERSION = 4` (V4-R01, V4-F01). The version gate
therefore passes, and the spec offers **no** compatibility promise between two releases'
interpretations of the same unadopted version. The behaviour the forward-compatibility
rule exists to prevent is an older reader reading newer features *incorrectly*. That did
not happen: 1.10.1 threw an explicit `UnsupportedOperationException` and returned no
rows. The no-forbidden-mutation check passed. No contract is violated. Nothing predicted
the refusal before execution, so per D9 it is not an expected rejection either. It
stays `BLOCKED_CAPABILITY_UNKNOWN`, explicitly tagged.

### Data safety: 1.10.1 can *write* to the table it cannot read. Verified, not damaged.

An old client appending to a table it cannot read could corrupt the table, so this is
graded as a data-safety check, not left as a footnote. Rule (D9): if the table's
creator cannot read back **all** rows exactly, or the metadata is malformed, the
verdict is `FAIL_CORRECTNESS`, draft or not. Measured in `run-v4slice-d9d`, ledger step
`write_after_transition` of this case:

| check | result |
|---|---|
| did 1.10.1's `INSERT` commit? | **yes**: authoritative pointer moved, exactly one new snapshot (reconciled `COMMITTED`) |
| what it wrote | 2 data files, a `snap-*.avro` manifest list and an **Avro** leaf manifest, beside 1.12.0's **Parquet** leaf manifest: one table, mixed leaf encodings |
| every snapshot's pointer file exists in object storage | **yes** (both snapshots) |
| creator 1.12.0 reads back all 4 rows (2 old, 2 new) against the row oracle | **exact** |
| pinned main reads back all 4 rows | **exact** |
| 1.10.1 reads its own write | no: same `Custom types are not yet supported` as before the write; it could not read the table beforehand either |

Verdict for the write step: `PASS_SUPPORTED`. The write did not damage data, and the
table stays readable to the client that created it and to main. The case verdict
stays `BLOCKED_CAPABILITY_UNKNOWN`, from the refused read. The hazard is real as an
operational matter, because a client that cannot verify what it wrote should not be
writing, but no rule was broken and no data was harmed. Only the reader that has
**not** yet been tested against a mixed-encoding v4 table is 1.10.1 itself, and it
cannot read any 1.12.0-written v4 table regardless.

The first D9 run misgraded this step `FAIL_UNSAFE_REJECTION`, because the INSERT and its
SELECT ran as one step (F-V4-04, harness defect 3).

### Mechanism: supported, not proven

F-V4-01 shows 1.12.0 writes Parquet leaf manifests where 1.10.1 writes Avro. That is a
coherent explanation, but it is **not proven**: "Custom types are not yet supported"
could also come from a new typed struct (`ContentStats`, `TrackedFile`). Confirming it
would need a Java-level trace.

Scoped to format 4. Not claimed for formats 1–3.

---

## F-V4-03 — The Apache REST fixture answers an unparseable commit with 500, not 400

**Verdict:** `FAIL_COMPATIBILITY`, contract `REST.BAD_REQUEST_IS_400`. It affects three
V4 cases, each reconciled `ABORTED`. **Attribution:** the request handling of the
Apache REST fixture (`RESTCatalogServlet`), present in 1.10.1, 1.12.0 **and** pinned
main. It is not the draft table format.

> **Corrected (D9).** Earlier revisions recorded this as an "observation" and the three
> cases as `BLOCKED_CAPABILITY_UNKNOWN` with the commit state never reconciled. Both
> were wrong. BLOCKED means "not executed", and these executed. Draft status does not
> cover the REST OpenAPI, which is adopted.

### What happens

The pinned-main client commits a v4 snapshot (it carries `root-manifest` and no
`manifest-list`) to a 1.12.0 server:

```
org.apache.iceberg.exceptions.CommitStateUnknownException: Service failed: 500: {
"message":"java.lang.IllegalArgumentException: Cannot parse missing list: manifests",
WARN ErrorHandlers: Unable to parse error response
java.lang.IllegalArgumentException: Cannot parse missing field: error
```

The client follows the contract: a 500 on a commit means "state unknown", so it raises
`CommitStateUnknownException` and advises orphan cleanup. The server is the party in
breach.

### The contract (verified, not assumed)

`open-api/rest-catalog-open-api.yaml`, fetched at `apache-iceberg-1.12.0` (sha256
`be7273e5…`) and at the frozen main commit (sha256 `e245e0b1…`). The four clauses are
verbatim identical at both refs:

| clause | 1.12.0 line | text |
|---|---|---|
| bad request | 5894-5897 | 400 "could be caused by an unexpected request body format or other forms of request validation failure, such as invalid json" |
| `updateTable` | 1132-1133 | "Server implementations are **required** to fail with a 400 status code if any unknown updates or requirements are received" |
| `updateTable` 500 | 1181 | "An unknown server-side problem occurred; **the commit state is unknown**" |
| error body | 4911-4919 | `IcebergErrorResponse`: "JSON wrapper for all error responses (non-2xx)", `required: [error]` |

The same file also lists `manifest-list` as a **required** `Snapshot` field at both refs
(1.12.0 line 2965, main line 3030). So the main client's v4 payload does not conform to
the OpenAPI at its own commit either: the REST spec has not been extended for v4. That
explains *why* the request is invalid. It does not excuse how the server answers an
invalid request.

### Reconciliation of the three unknown commits

Each one was decided from the catalog DB row (the authoritative pointer, read from
Postgres rather than through the server under test), the REST view, the metadata.json
in object storage, and a full object listing. The client's report was not consulted.

| case | step | reconciled | orphans left in storage | verdict (old → new) |
|---|---|---|---|---|
| `V4.ATOMIC.cmain…__s1.12.0` | seed append | **ABORTED**: pointer and snapshot set unchanged | 2 data files, 1 `root-*.parquet` | BLOCKED → `FAIL_COMPATIBILITY` |
| `V4.CLIENT_UPGRADE.s1.12.0.1.12.0_to_main…` | write after transition | **ABORTED** | 2 data files, 1 root manifest | BLOCKED → `FAIL_COMPATIBILITY` |
| `V4.CLIENT_ROLLBACK.s1.12.0.main…_to_1.12.0` | setup append (transition NOT_RUN) | **ABORTED** | 2 data files, 1 root manifest | BLOCKED → `FAIL_COMPATIBILITY` (on the named setup operation) |

Nothing committed, so the 500's "state unknown" signal was false in every case.
Unreferenced files remain, which `GLOBAL.NO_COMMIT_ON_REJECTION` permits. Every such
step lists its orphans and the clause that allows them, and the ledger collects them
all under `orphans_after_rejection`. The
`CLIENT_ROLLBACK` case never reached its transition. Its verdict belongs to the setup
operation, as the spec requires, and the record says the transition was not exercised.
The same-version control (main/main atomic) passes.

### Client-free probe: the server alone, no Iceberg client

`runner/rest_contract_probe.py` sends three deterministic bodies to `updateTable` and
checks afterwards that nothing committed:

| body | fixture 1.10.1 | fixture 1.12.0 | fixture main | Lakekeeper 0.9.3 (control) |
|---|---|---|---|---|
| unknown update action | **500** HTML | **500** HTML | **500** HTML | 422 text/plain |
| v4 snapshot, no `manifest-list` | **500** HTML | **500** HTML | 400 JSON (`first-row-id is null`) | 422 text/plain |
| `snapshot-id` as a string | **500** HTML | **500** HTML | **500** HTML | 422 text/plain |
| state changed? | no | no | no | no |

- The "unknown update" row needs no V4 at all. The spec requires 400 in so many words,
  and **every Apache fixture release tested answers 500**, as a Jetty HTML page rather
  than an `IcebergErrorResponse`.
- **Mechanism, from source at `apache-iceberg-1.12.0`:** `RESTCatalogServlet.ServletRequestContext.from`
  deserialises the body *before* the `try` that maps exceptions through
  `RESTCatalogAdapter.EXCEPTION_ERROR_CODES`, where `IllegalArgumentException` maps to
  400. A parse failure therefore escapes to Jetty as a generic 500.
- Lakekeeper is not conformant either (422 instead of 400, plain text instead of
  `IcebergErrorResponse`). But it answers with a **4xx**, so a client fails cleanly and
  is never told the commit state is unknown. It is a reference point only; its 422 is
  recorded and not graded. Lakekeeper refuses `format-version=4` outright (400,
  `InvalidFormatVersion`), so it was probed at format 2
  (`v4/rest-contract-probe-lakekeeper.json`).

### Why `FAIL_COMPATIBILITY`, and not `FAIL_UNSAFE_REJECTION`

The spec defines `FAIL_UNSAFE_REJECTION` as "Rejection with forbidden committed
mutation, destructive cleanup or corruption" (`SCENARIO_SPECIFICATION.md` §3), and
`GLOBAL.NO_COMMIT_ON_REJECTION` says "relevant catalog pointer/refs unchanged;
unreferenced files may remain". Reconciliation measured exactly that: no committed
mutation, nothing removed, nothing corrupted, and orphans only. So the contract does
**not** support `FAIL_UNSAFE_REJECTION`. The harm is real but different: the server
answered with a status the adopted contract defines as "the commit state is unknown",
so a caller cannot learn the outcome without independent reconciliation. Naively
following the client's advice to clean up orphans would have been safe here only
because the commit did abort, and the caller cannot know that.

`FAIL_COMPATIBILITY` is graded on the **cell**. Both same-version baselines pass
(main/main, 1.12.0/1.12.0), and the skewed combination produces a contract-violating
response. As in F-01, learning that the defect lives in the fixture rather than in the
version pairing explains the failure. It does not make the cell pass, and it limits how
far the finding may be stated. The rationale and attribution are carried in the ledger
itself (`contract_violations[].verdict_rationale`, `.attribution`).

### Attribution: a fixture conformance defect, in every release probed

- **Present in every Apache fixture build tested: 1.10.1, 1.12.0 and pinned main.** The
  client-free probe above gets 500 for an unknown update action from all three. This is
  **not** version skew. Skew is only what makes a real client send a body the server
  cannot parse.
- **Layer:** `RESTCatalogServlet` (Apache REST fixture). The body is deserialised in
  `ServletRequestContext.from`, outside the `try` that maps `IllegalArgumentException`
  to 400, so a parse failure reaches Jetty as a generic 500 HTML page.
- **Not** the Iceberg REST protocol. The protocol requires the 400, and an independent
  implementation (Lakekeeper) answers with a 4xx.
- **Not** the draft table format. The unknown-update probe uses no V4 feature.
- **Still an Iceberg defect**, because Apache Iceberg publishes the fixture, as with
  F-01.
- **Blast radius:** any client of the Apache fixture that sends a body the fixture
  cannot parse: a newer client with new update types or fields, or a malformed request.
  Such a client gets "commit state unknown" instead of a clean failure.

### Scope, and what is not claimed

- The V4 ledger FAILs are scoped to the three cells where a main-client v4 commit
  reaches a 1.12.0 server.
- The fixture defect itself is **broader than V4**: any request body the fixture cannot
  parse gets a 500. No adopted-lane (V1-V3) case is graded on that basis here; doing so
  is left open and noted in WORKLOG.
- **Not** claimed: that the 1.12.0 server *should* understand a v4 root-manifest
  snapshot. It should not have to. The failure is the status code, not the refusal.

---

## F-V4-04 — On pinned main, the v4 write path refuses every file removal and every delete file

**Verdict:** `PASS_EXPECTED_REJECTION` for UPDATE and all three DELETE paths on main.
Each was predicted from source **before** the run (`v4/V4-expected-rejections.json`,
V4-X01..X03). Each was rejected with exactly the predicted type and message, and
**none of them mutated committed state**. This never counts as support. The stable
1.12.0 control is `PASS_SUPPORTED` on every path.

> **Corrected (D9).** DELETE was previously NOT_RUN on main, only because the stateful
> sequence chained it behind the failed UPDATE. It is now tested on its own, on a fresh
> table per path, and checked from object storage.

### The prediction, from source at the frozen commit

`core/src/main/java/org/apache/iceberg/RootManifestProducer.java` at `3c9c63e6`, which
`MergingSnapshotProducer` (lines 66-74) selects for every format-4 commit:

| method | lines | throws |
|---|---|---|
| `addDeleteFile`, `addDeleteFileAtSeq` | 78-79, 83-84 | `Cannot add new delete files in v4` |
| `deleteDataFile` (×2) | 88-89, 93-94 | `Cannot remove data files in v4` |
| `deleteByRowFilter`, `deletePartition` | 103-104, 111-112 | `Cannot remove data files in v4` |

This **contradicted the working hypothesis** that a merge-on-read DELETE "should write a
deletion vector without removing files". A DV is a delete *file*, and the v4 producer
refuses all of them. The registry recorded that prediction (V4-X03) before the run tested it.

### Measured: DELETE on a fresh format-4 table, three forced paths

Layout is forced as in gate 8. The row-level paths delete one row of one shared
four-row file (`COALESCE(1)`). The metadata path deletes every row of the second of two
files (finding F-03). Physical results come from the object listing and the committed
snapshot summary, not from the SQL return code.

| path (table property) | stable 1.12.0 (control) | pinned main |
|---|---|---|
| copy-on-write (`write.delete.mode=copy-on-write`, `id = 4`) | **PASS_SUPPORTED**: 1 file rewritten (`added-data-files=1`, `deleted-data-files=1`), no delete file, 3 rows | **PASS_EXPECTED_REJECTION** (V4-X02): `Cannot remove data files in v4`. Pointer and snapshots unchanged, rows unchanged. Orphan: the rewritten data file |
| merge-on-read (`write.delete.mode=merge-on-read`, `id = 4`) | **PASS_SUPPORTED**: 1 `*-deletes.puffin` DV (`added-dvs=1`), no data file touched, 3 rows | **PASS_EXPECTED_REJECTION** (V4-X03): `Cannot add new delete files in v4`. Nothing committed. Orphan: **the Puffin DV itself**, written before the commit was refused |
| metadata-only (`p = 'b'`, whole file) | **PASS_SUPPORTED**: `deleted-data-files=1`, nothing added, 2 rows | **PASS_EXPECTED_REJECTION** (V4-X02): `Cannot remove data files in v4`. Nothing committed, no orphans |

### Measured: the stateful sequence, steps now independent

`DELETE` depends only on the rows existing, so it no longer waits on `UPDATE`:

| step at `format-version=4` | stable 1.12.0 | pinned main |
|---|---|---|
| `CREATE TABLE ... format-version=4` | OK | OK |
| `INSERT` ×2 | OK | OK |
| `ALTER TABLE ADD COLUMN` | OK | OK |
| `UPDATE` (copy-on-write) | OK | **PASS_EXPECTED_REJECTION** (V4-X01): `Cannot remove data files in v4` |
| `DELETE WHERE id = 4` (default mode) | OK | **rejected**: `Cannot remove data files in v4`, `BLOCKED_CAPABILITY_UNKNOWN`, tagged `EXPLICIT_UNSUPPORTED_NOT_PREDECLARED` |
| final rows vs. independent model | match | match (the model applies only the steps that took effect) |

The stateful DELETE stays BLOCKED **on purpose**. In default mode, on this layout,
whether it becomes a whole-file metadata delete or a row-level delete depends on
layout (F-03), so no precise message could be predicted. Grading it as expected would
have been a guess. The dedicated probes above carry the precise expectations. V4-X01's
origin is disclosed as `post_observation`: the UPDATE rejection was first seen on
2026-12-15 and then grounded in the source guard. That earlier BLOCKED record is not
relabelled.

### What this says about the v4 write path on main

Stable 1.12.0 routes v4 commits through the legacy manifest-list producer, which has
supported file removal and delete files since v1/v2. Main routes them through
`RootManifestProducer` (F-V4-01), which today supports **appends only**. Every
row-level and file-level delete path is refused before commit, cleanly and without
corrupting the table, but leaves orphan files behind. That is a dated capability
boundary of in-development work, not a regression in an adopted format.

### Harness defects this exposed

1. The first run captured `stderr[-1500:]`, which was all SparkSubmit frames. Steps now
   run individually and exception *messages* are extracted.
2. Steps after any failure were recorded NOT_RUN, even when independent. They now declare
   their dependencies.
3. The first D9 run bundled a post-transition `INSERT` with its read-back `SELECT`. When
   1.10.1's INSERT committed and only its SELECT was refused (F-V4-02), the step was
   graded `FAIL_UNSAFE_REJECTION`. The reconciliation evidence (a new snapshot) exposed
   it. The write is now graded alone and verified by a known-capable reader, with a
   regression test.
4. The second D9 run graded all six DELETE probes `BLOCKED_FIXTURE`. `DROP TABLE`
   without PURGE leaves the previous run's files under the same location, and the
   layout check counted every data file in the prefix. It now diffs storage across the
   seed. The defective runs are kept as evidence rather than overwritten.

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

## Behavioural findings

Observations about Iceberg behaviour that are recorded but not classified as an
incompatibility or a specification violation without further evidence.

- [B-01](B-01-add-files-partial-metadata-commit.md): `add_files` commits
  `schema.name-mapping.default` before importing, so a failed import leaves that
  commit (D23). Graded FAIL_UNSAFE_REJECTION by the strict rule; not a confirmed
  cross-version incompatibility or spec violation.
