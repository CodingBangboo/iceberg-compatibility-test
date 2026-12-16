# Decision register

The durable record of decisions governing this project: who decided, when, why, and
what it affects. This file replaces the earlier `DECISIONS_NEEDED.md`, which framed
settled matters as open questions and went stale.

**Two things are tracked here and must never be conflated:**

| | |
|---|---|
| **User decisions** | What we are authorized to do. Only the user changes these. |
| **Technical evidence** | What we have measured. Only measurement changes these. |

An unresolved *technical* question never blocks a *decision* that has been made, and a
decision being approved never settles a technical question. Q2 showed why the two
columns are needed: the investigation was authorized (decision `APPROVED`) long before
the compatibility verdict was earned (evidence moved `INVESTIGATION_IN_PROGRESS` ->
`RESOLVED` only once the mechanism was proven), and one sub-question is still
`BLOCKED_TECHNICAL` under a decision that is fully settled.

## States

| State | Meaning |
|---|---|
| `OPEN_USER_DECISION` | Needs the user. Work that depends on it does not proceed. |
| `APPROVED` | Decided by the user. Proceed without further approval. |
| `SUPERSEDED` | Replaced by a later decision. Rationale preserved, never rewritten. |
| `INVESTIGATION_IN_PROGRESS` | Authorized and running; the technical answer is not in yet. |
| `BLOCKED_TECHNICAL` | A real technical obstacle, not a missing approval. |
| `RESOLVED` | Settled, with evidence. Closed. |

## Standing constraints (user, 2026-12-15)

These bound every decision below and are quoted rather than paraphrased:

- "Do not suppress a genuine compatibility failure simply to satisfy a Phase 3 gate.
  Our goal is to test Iceberg compatibility accurately, not to fix Iceberg itself or
  make every compatibility test pass."
- "Do not use floating `main` references during test execution."
- "If a build or individual capability is genuinely unavailable, retain the
  corresponding coverage obligations as BLOCKED with reproducible supporting evidence.
  Do not preemptively defer the main build, and do not treat BLOCKED as PASS."
- "Keep the finding unclassified or inconclusive until sufficient evidence is
  available. Distinguish genuine Iceberg compatibility failures from fixture
  limitations, harness defects, and expected unsupported behavior."
- "Do not confuse framework acceptance with Iceberg compatibility success."
- "Preserve historical ADR rationale and document the superseding decision rather than
  silently rewriting decision history."
- "Do not declare Phase 3 complete unless the required acceptance criteria are
  satisfied, or explicitly report which mandatory requirements remain unresolved."
- Ambiguity policy: make a documented assumption and proceed.
- Scope policy: everything, keep going until out of road.
- Do not reopen settled user decisions unless genuinely new evidence materially
  changes their premises.

---

# Decisions

## D1 — Q1: correct the `namespace` fixture recipe

| | |
|---|---|
| **State** | `APPROVED` → implemented |
| **Decided by** | User, 2026-12-15 |
| **Supersedes** | Assumption A2 (see D4) |

**User's words:** "Q1: APPROVED. Correct the invalid namespace fixture using
non-reserved properties where the intent is generic property testing. Preserve actual
ownership semantics where relevant. Audit all 29 dependent operation records."

**Evidence that forced it.** MEASURED on client 1.10.1: Spark reserves `owner` as a
namespace property and refuses to let a user set it —
`[UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY] owner is a reserved namespace property`.
The recipe was therefore unexecutable through our only client actor. Classified as a
**fixture limitation, not an Iceberg compatibility failure**: the rejection comes from
Spark's own validation, is identical on every client release tested, and is independent
of both version axes.

**Done.** `Create namespace n with owner=test` → `Create namespace n with purpose=test`,
applied atomically across source, handover mirror, imported `spec/` mirror,
`MACHINE_READABLE_INDEX.json` and `spec/PROVENANCE.json`. All three copies were verified
byte-identical *before* the edit so the correction could not mask a pre-existing
divergence. Full record: `PACKAGE_CORRECTIONS.md` C1.

**The 29-record audit, as instructed.** All 29 records with
`preconditions.fixture_id == "namespace"` were inspected individually. Every one uses
the namespace purely as a generic property carrier (`NS.*` lifecycle, `TABLE.create*`,
`PART.create*`, `FORMAT.create_v1/v2/v3`, `WRITE.df_create`, `CAT.config_defaults`,
`TYPE.case_collision`). **None** references ownership, principals, permissions or
credentials.

**The ownership carve-out, checked rather than assumed.** Two operations in the
inventory do concern ownership — `TABLE.purge` and `CAT.purge_owner` — but that is
*purge* ownership (whether client or server deletes the objects), an unrelated concept,
and both use `fixture_id = base`. So correcting this recipe removes no ownership
coverage: there was never any `owner`-property-semantics coverage to remove, and the
genuine ownership operations are untouched.

**Verified.** `validate_package.py` 14/14 PASS including byte-equality of all 23
mirrors; `import_spec.py --check` 23/23 match; operation ids bound to the fixture: 29
before, 29 after, identical ids; fixture count 37 before and after.

---

## D2 — Q2: old client + new server metadata-table rejection

| | |
|---|---|
| **Decision state** | `APPROVED` — investigation authorized, no further approval needed |
| **Evidence state** | `RESOLVED` — mechanism proven; one sub-question remains open |
| **Decided by** | User, 2026-12-15 |

**User's words:** "Q2: INVESTIGATION AUTHORIZED. Capture the actual request paths,
confirm the proposed mechanism, perform baseline controls, and attempt reproduction
against a non-fixture catalog. Keep the compatibility verdict appropriately scoped and
evidence-based. The technical finding remains under investigation, but no further user
approval is required to proceed."

**What is measured.** Metadata-table read (`t.snapshots`), same table:

| server | client 1.10.1 | client 1.12.0 |
|---|---|---|
| 1.10.1 | OK | OK |
| 1.12.0 | **REJECTED** | OK |

Rejection: `BadRequestException: Malformed request: {"message":"Suspicious Path
Character"}`, returned **by the server**, so it is server-observed evidence rather than
a client-local refusal. Verified on the failing cell that ordinary operations are
unaffected — namespace create, table create, two-row insert and `count(*) = 2` all
succeed. Only metadata-table addressing fails.

**An earlier framing of this was withdrawn.** It was first recorded as "the REST
fixture rejects metadata-table identifiers", which was over-broad: re-testing across the
matrix showed a client×server interaction, not a property of the fixture. The
correction is kept visible rather than edited away.

**Why the verdict was withheld until now.** On the evidence available at the time this
looked like FAIL_COMPATIBILITY for the `META.*` family, but the handover warns the
Apache fixture "is a test implementation, not a proxy for all commercial catalogs". If
it reproduced only against the fixture, it would be a fixture dependency rather than an
Iceberg protocol incompatibility, and asserting the stronger claim first would have
breached the standing constraint on distinguishing genuine failures from fixture
limitations.

**RESOLVED 2026-12-15**, attribution resolved **2026-12-16**. Verdict
`FAIL_COMPATIBILITY`, scoped to the **16 `META.*` operations of the phase-1
inventory, each executed**, on the client 1.10.1 × server 1.12.0 cell (Spark client,
format 2; format 1 for `META.files_v1`). Scope corrected 2026-12-16 after review — see
"Scope correction" below. Attributed to the Apache REST fixture's embedded HTTP layer, **not** to the Iceberg
REST protocol. Full write-up in `findings/README.md` F-01; evidence in
`findings/Q2-metadata-table-rejection.json`; architecture decision in ADR-0006.

Every required element was produced:

| required | result |
|---|---|
| request-path capture | taken from the captured `RESTSessionCatalog.loadTable` trace, not guessed |
| mechanism confirmation | proven — see below |
| same-version baseline controls | both clean, all 16 `META.*` operations OK (six in the first run) |
| both cross-version directions | only old-client/new-server fails |
| exception traces | captured per operation and access form |
| runtime attestation | effective client runtime checked against the requested pin on every cell |
| independent metadata verification | object storage confirms 2 snapshots, so it is a read failure not an empty table |
| non-fixture catalog reproduction | JDBC catalog, no REST: client 1.10.1 executes all 16 `META.*` operations fine |
| second REST *implementation* | added 2026-12-16: Lakekeeper 0.9.3 (Rust/axum) serves client 1.10.1 all 16 `META.*` operations over the identical `%1F` request. This is what resolved the attribution — see below |
| two server releases, no replacement between reads | added 2026-12-16: `rest` (1.12.0) and `rest-b` (1.10.1) run simultaneously on one Postgres and one warehouse; they disagree about the same table at the same instant while ordinary reads agree |

**Mechanism.** A metadata table travels as a multi-level namespace, and the separator
is the whole story. Client 1.10.1 sends `%1F`, the REST spec default. Jetty 12.1.13 in
the 1.12.0 fixture rejects `%1F` in a path as a suspicious character and returns an
HTML 400 *before Iceberg sees the request*; the older fixture's Jetty does not. Server
1.12.0 advertises the mitigation `overrides: {"namespace-separator": "%2E"}` at
`/v1/config`, which newer clients honour and 1.10.1 predates. Two independent
discriminators confirm this: an identical `curl` request is accepted by one server and
rejected by the other with no Iceberg client in the path, and the same client succeeds
through a non-REST catalog.

**The finding was also broader than first recorded**: all six metadata tables fail, not
just `snapshots`.

**Scope correction (review, 2026-12-16).** The verdict above was first scoped to "the
`META.*` family" and the finding titled "every metadata table is rejected", on evidence
from six of the sixteen `META.*` inventory operations. A reviewer required the verdict
to be restricted to the six verified tables unless the others were tested or shown
equivalent. They were tested: all sixteen were executed on the same four cells with the
same controls (JDBC, two concurrent fixture releases, Lakekeeper), with fixture state
where needed (merge-on-read delete for `position_deletes`/`all_delete_files`, a tag and
branch for `refs`, a format-1 table for `files_v1`). All sixteen fail only on client
1.10.1 × server 1.12.0, each with `Suspicious Path Character`, and pass on every other
cell and control. The scope is now computed from per-operation evidence
(`metadata_tables.operation_scope`), so an operation not executed, or not cleared by
its controls, cannot enter it.

**Attribution resolved (T1a, was open).** The concern recorded here was that the
rejection originates in Jetty and might be specific to the Apache test fixture's HTTP
stack, which the JDBC control could not settle because it removes REST entirely. A
second, independent REST implementation (Lakekeeper: Rust/axum) now runs on the same
Postgres under the `control` Compose profile and **serves the same old client the same
sixteen `META.*` operations over the same `%1F` request** (six when first run). The failure is therefore a property
of the fixture's embedded HTTP layer, not of the Iceberg REST protocol.

**The verdict did not change.** `FAIL_COMPATIBILITY` still stands for the cell: the
configuration under test genuinely fails, and learning the cause does not make it pass.
What changed is how far the finding may be generalised, which is now stated explicitly
and separately as `attribution` in the evidence file.

---

## D3 — Pinned-main build: required, not deferred

| | |
|---|---|
| **State** | `APPROVED AND REQUIRED` → built |
| **Decided by** | User, 2026-12-15 |
| **Supersedes** | ADR-0004 (deferral), by ADR-0005 |

**User's words:** "Pinned-main build: APPROVED AND REQUIRED. Resolve the latest
official Apache Iceberg main commit, freeze its SHA, audit V4 capabilities, and attempt
both client and server artifact builds. The previous main-build deferral decision has
been superseded."

**Done.** Frozen commit `3c9c63e64aea7c51fc8d824cf27e14a312fccba6`, which was verified
to equal `apache/iceberg` main HEAD at resolution time and is pinned as a SHA, never a
branch. Both artifact builds **succeeded**:

- catalog server image `iceberg-compat/iceberg-rest-fixture:main-3c9c63e64aea`,
- client jars `iceberg-spark-runtime-3.5_2.12` and `iceberg-aws-bundle`, sha256-attested.

**What the build taught us.** The first attempt failed in 22s: main packages the REST
fixture differently from the release tags. `:iceberg-open-api:shadowJar` does not exist
on main — the shadow plugin was dropped and a `stageRESTFixtureRuntime` Sync task stages
a *directory* of jars consumed as `libs/*`. The runtime base also moved to Java 21 and
`REST_PORT` was renamed `CATALOG_REST_PORT`. Recorded in `infra/mainbuild/Dockerfile`
so the next person does not rediscover it.

**Recorded caveat, not hidden.** Jar filenames carry a `.dirty` suffix. This is not an
uncommitted-change marker: the build checks out the exact commit and fails closed if
`git rev-parse HEAD` does not match the requested ref. Iceberg derives its version from
`git describe`, and the single-commit shallow fetch carries no tags, so the plugin
cannot describe the commit and marks the tree dirty. The short SHA is in every filename
and the full SHA in `BUILD_COMMIT`.

**Census protection.** The pinned-main artifacts are registered in the lockfile
*outside* `axes`. A fifth release on either axis would silently inflate the 64-cell
configuration and 96-edge transition censuses and mix a draft format into the adopted
denominators. Verified unchanged at 64.

---

## D4 — A2: non-reserved namespace properties

| | |
|---|---|
| **State** | `RESOLVED` (was an assumption; now matches the corrected package) |
| **Decided by** | User, 2026-12-15 |

**User's words:** "A2: APPROVED subject to preservation of the original testing intent."

The original intent is "a namespace carrying a user-set property survives a component
replacement". `purpose` demonstrates that identically to `owner`; the property under
test is the *survival of a user-set property*, not the particular key. Intent
preserved, and confirmed by the D1 audit that no dependent record tested ownership
semantics.

With the package corrected under D1, gate 3 is no longer deviating from the recipe — it
matches it. A2 is therefore retired as a live assumption rather than left standing.

---

## D5 — A1: gate 2 and the independent metadata oracle

| | |
|---|---|
| **State** | `RESOLVED` — the assumption's premise was already stale |
| **Decided by** | User asked for reconciliation, 2026-12-15 |

**User's words:** "A1: Reconcile this against the latest Gate 2 implementation
evidence. Your previous status report indicated that the independent metadata oracle had
already been integrated."

**Reconciled, and the user is right.** A1 said gate 2 was only "largely met" because
`doctor` inspected rows but not metadata. That premise no longer holds. Verified in the
attestation evidence for all four combinations: each record carries a `metadata_oracle`
block with `format_version_as_requested`, `has_snapshots` and `uuid_agrees_with_catalog`
all true, the table metadata JSON parsed from object storage independently of Spark, and
the storage-derived `table_uuid` cross-checked against the catalog's.

Gate 2 is correctly recorded as **met** on the status page: "4 combinations (both
diagonals + both mismatch directions) attested with rows AND independent metadata
oracle; no floating tags". A1 is closed; it should have been closed when the oracle was
wired in.

---

## D6 — ADR-0004 deferral of the V4 artifact build

| | |
|---|---|
| **State** | `SUPERSEDED` by D3 / ADR-0005 |

**Original rationale, preserved.** ADR-0004 recorded that the V4 artifact build would
be deferred and the gate held at `BLOCKED_ARTIFACT` with a reproducible build recipe,
which `v4_experimental_requirements.json#/acceptance/phase3` permits. That was a
defensible call for a first slice whose purpose was resolution and attestation.

**Why it no longer holds.** The user required the build. It was attempted and
succeeded, so the deferral's premise — that attempting it was not yet warranted — is
gone. ADR-0004 is not edited; ADR-0005 records the superseding decision and ADR-0004
is marked superseded with its reasoning intact.

---

## D7 — Phase 4 boundary

| | |
|---|---|
| **State** | `APPROVED` |
| **Decided by** | User, 2026-12-15 |

Phase 4 is the complete 342-operation test suite and is explicitly out of scope. Gate 7
is Phase 3, not Phase 4 — a correction the user made directly. The V4 slice is a
representative vertical slice, not an expansion toward Phase 4.

---

## D8 — Gate 10 "clean machine" excludes kernel, daemon and hardware

| | |
|---|---|
| **State** | `APPROVED` |
| **Decided by** | User, 2026-12-15 |

Gate 10's "replay one failed case on clean machine" does not require varying the
kernel, the Docker daemon or the physical hardware. None of them is an Iceberg or
catalog-server variable. This withdraws U3c (PHASE3_ACCEPTANCE.md §7) as out of scope
rather than blocked, so gate 10 and WG-14 are met and **Phase 3 is complete**.

What still holds: the failing-case replay ran in an isolated Compose project on this
host, not from a fresh clone on another machine. Reconstruction from committed state
(U3a) and CPU-architecture independence (U3b) were demonstrated separately.

Affects: gate 10, WG-14, U3c, the Phase 3 state in STATUS.md.

---

## D9 — V4 verdict classification: draft status no longer excuses every failure

| | |
|---|---|
| **State** | `APPROVED` → implemented |
| **Decided by** | User, 2026-12-16 (approved the review issues and this fix) |
| **Amends** | `findings/README.md` "Classification discipline"; ADR-0007 |

**What changed.** The V4 slice previously turned every rejection into
`BLOCKED_CAPABILITY_UNKNOWN`, and `findings/README.md` mapped "expected unsupported
behaviour" to that status. Both contradicted the Phase 2 verdict definitions. The
policy now follows `SCENARIO_SPECIFICATION.md` §3 (full rationale in ADR-0007):

- `PASS_EXPECTED_REJECTION` requires an entry in `v4/V4-expected-rejections.json`. It
  must have an independent basis and be committed before the run, the precise
  exception type and message must match, and no forbidden mutation may occur.
- An observed explicit "unsupported" that nobody predicted stays
  `BLOCKED_CAPABILITY_UNKNOWN`, tagged `EXPLICIT_UNSUPPORTED_NOT_PREDECLARED`. It is
  never retroactively expected.
- A rejection that mutated committed state is `FAIL_UNSAFE_REJECTION`.
- A `CommitStateUnknownException` is `INCONCLUSIVE_COMMIT` until it is reconciled from
  the catalog DB, metadata.json and object storage.
- A violated adopted contract (the REST OpenAPI) is `FAIL_COMPATIBILITY`, even at
  format 4.

**Not changed.** The V4 ledger stays separate and is never a pass. The gate-level
executor (`runner/execute.py`) did not share the root cause and is untouched.

**Affects.** F-V4-02, F-V4-03 and F-V4-04 in `findings/README.md`, and
`v4/V4-R05-experimental-ledger.json`. It also adds a correction to the V4-F12 entry of
`v4/V4-R01-feature-audit.json`.

---

# Open user decisions

**None.** Every question previously listed here has been answered.

# Unresolved technical evidence

Tracked separately from decisions, because none of these needs user approval — they
need measurement.

| # | Subject | State | What would settle it |
|---|---|---|---|
| T1 | Q2 metadata-table rejection mechanism and scope | `RESOLVED` | Mechanism proven (Jetty 12.1.13 rejects the `%1F` namespace separator); `FAIL_COMPATIBILITY` scoped to the 16 inventory `META.*` operations, each executed, on client 1.10.1 × server 1.12.0 (scope corrected 2026-12-16 from "the `META.*` family", which had been claimed on six). See findings F-01 |
| T1a | Whether F-01 reproduces against a REST catalog other than the Apache fixture | `RESOLVED` | It does **not**. Lakekeeper 0.9.3 (Rust/axum), digest-pinned under the `control` Compose profile on the same Postgres, serves client 1.10.1 all 16 `META.*` operations over the identical `%1F` path. Attribution: the Apache fixture's embedded Jetty, not the Iceberg REST protocol. See findings F-01 |
| T2 | V4-F13: whether v4 prohibits new equality deletes | `BLOCKED_TECHNICAL` | No stable tag enforces it and main's v4 writer never mentions equality deletes, but a precondition class outside the audit's scope could. Deliberately unclassified. |
| T3 | V4-F03/F07/F09 and V4-F02's rejection path | `BLOCKED_TECHNICAL` | The pinned Java fixture helper now exists (`infra/fixture-helper/`) and did not close these. F02 needs `TableMetadata.addSnapshot`, which is not public API; F03/F07/F09 have no public writer at any audited ref. Recorded rather than proxied with a weak test. |
| T4 | V4-F10 (vector type), V4-F11 (constraints) | `RESOLVED` — not a harness blocker | Specified in `format/spec.md` with no implementing code at any audited ref. A fact about Iceberg's development state, not a gap in our coverage, and explicitly **not** `BLOCKED_CAPABILITY_UNKNOWN`. |
| T5 | Equality-delete fixture (G07) | `RESOLVED` | The pinned Java fixture helper writes a genuine equality delete against the same checksum-attested client jars. Gate 8 now proves all three delete representations. Notable side observation: Spark *applies* an equality delete correctly although it cannot write one. |

---

# Working agreement

- Persist an approved user decision here **immediately**, with its rationale and
  affected requirements — not at the end of the session.
- After context compaction, reload in this order before continuing: the authoritative
  deck, the current implementation instructions, this register, and the latest
  acceptance status.
- Never reopen a settled user decision unless genuinely new evidence materially changes
  its premises. If that happens, add a new dated entry; do not rewrite the old one.
