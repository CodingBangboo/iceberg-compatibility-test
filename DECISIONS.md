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

## D10 — One verdict classifier for every suite (Phase 4 O1)

| | |
|---|---|
| **State** | `APPROVED` → implemented |
| **Decided by** | User, 2026-12-16: approved `docs/phase4/PLAN.md` Step 1, which assigns O1 ("make `execute.py` use the D9 classifier (or one shared module)") |
| **Amends** | D9 "Not changed" (gate-level `execute.py` untouched); ADR-0007 Consequences. Neither is edited |

`runner/execute.py`, and with it every Phase 4 suite, grades each operation with
`v4_verdicts.classify_step` and each case with `fold`. The planner's capability claim is
an input (`claimed=supported|rejection`), never a verdict. `PASS_EXPECTED_REJECTION` for
adopted formats comes only from `spec/expected_rejections/<family>.json`, committed at
HEAD when the run starts, under the D9 rules. Rejections are graded from the catalog DB
row, metadata.json and an object listing. A partial case never folds to a pass. Full
rationale: ADR-0008. Ledger: RL-0001, RL-0004, RL-0006, RL-0017.

Affects: `execute.py` verdicts from now on (Phase 3 artifacts are not relabelled), and
gate 7's MERGE evidence (RL-0005, recorded and not reopened).

---

## D11 — Measured-only admission starts at Step 5

| | |
|---|---|
| **State** | `APPROVED` → implemented (policy present, off by default) |
| **Decided by** | User, 2026-12-16 (option 2 of the question raised by the Step 4 wiring) |
| **Refines** | A-P4-1 (its meaning is unchanged; its row now points here) |

**Question.** A-P4-1 says Stateful/Dynamic admission uses only measured evidence, but
the Phase 3 adapters claim SUPPORTED from documentation. Applied today, with no
measured entries yet, the measured-only rule would drop 4880 of the 4896 admitted
obligations at the `iceberg-compat plan` defaults (all 56 stateful and 4824 dynamic;
the 16 admitted atomic stay), and the representative plans from 21 to 9. The 9 left
are the 6 atomic probes and 3 sequences made only of format-floor safe negatives
(`DELETE.row_mor` on V1).

**Decision.** Strict from Step 5. During Step 4 the default stays as it was: adapter
documentation claims may still admit plans while the batches measure. Stateful and
Dynamic admission becomes measured-only when those suites are generated (PLAN Steps
5–7). The measured tier is a recorded, tested policy setting, off by default:

- `--capability-policy observe` (default): every mode is in the observe tier.
- `--capability-policy measured`: atomic = observe (the capability probes),
  stateful/dynamic = measured (SUPPORTED only from an entry with `basis: measured`).

Precedence between an adapter claim and a `spec/capability/` entry
(`adapters/capability.resolve`): (1) the inventory format floor wins; (2) a recorded
KNOWN_UNSUPPORTED / BLOCKED_* entry beats an adapter claim; (3) a recorded SUPPORTED
replaces an adapter SUPPORTED claim, but never overrides an adapter's
binding-specific refusal; (4) with no entry the tier decides; (5) UNKNOWN never
becomes an expected rejection, and KNOWN_UNSUPPORTED from evidence never yields
`PASS_EXPECTED_REJECTION` (only `spec/expected_rejections/`, D9/D10).

Affects: every coverage ledger and execution result now records which evidence and
policy it used (`capability_evidence`). Step 5 must pass `--capability-policy measured`
(or flip `DEFAULT_POLICY`, recorded as a new entry) when generating the suites.
Ledger: RL-0023, RL-0024.

---

## D12 — Phase 4 validates adapters; it does not run the suites

| | |
|---|---|
| **State** | `APPROVED` |
| **Decided by** | User, 2026-12-16 |
| **Supersedes** | A-P4-3 (PLAN.md D-P4-3 default: every adapter on the 4 corner pairs × its applicable formats). **Itself superseded by D14** |

Running the suites is Phase 5's job. Phase 4 only proves that each adapter works:

- one live execution per adapter on **1.12.0 × 1.12.0 at V2**, plus V1/V3 only for
  operations whose behaviour depends on the format (format upgrades, format-floor
  negatives, MoR deletes and deletion vectors);
- a positive and a negative control per adapter;
- one mutation test per family.

Corner-pair sweeps, mismatch directions and V1/V3 format sweeps move to Phase 5.
Results already produced before this decision are kept as evidence, not discarded and
not extended.

**Consequence.** Measured capability evidence covers 1.12.0 × 1.12.0 only, so under D11
most cross-version Stateful/Dynamic plans stay UNKNOWN in Step 5 until Phase 5 measures
them. Step 5's admitted counts will be small; that is honest, not a defect.

Affects: Step 4 batches, A-P4-1 evidence coverage, Steps 5–7 admitted counts, the Phase
4.5 benchmark selection.

---

## D13 — UNKNOWN operations may run as atomic capability probes

| | |
|---|---|
| **State** | `APPROVED` → implemented |
| **Decided by** | User, 2026-12-16 |
| **Refines** | A-P4-1 / D-P4-1 ("atomic cases double as capability probes under an observe admission"), D11 |

Before this, an atomic case ran only if the adapter itself claimed support, so an
operation whose adapter defers to the evidence ledger (e.g. `MAINT.rewrite_binpack`,
`WRITE.conditional_overwrite`) could never earn measured evidence: it was blocked for
lack of evidence, and evidence came only from running it.

Now atomic obligations are admitted in a `probe` tier under every policy. A step whose
capability is UNKNOWN runs as a probe only if **all** hold: it is the last operation
of the schedule (nothing is built on an unverified effect); the table format is inside
the adapter's `evidenced_formats` (so a synthetic or unaudited format is never probed);
and the adapter has a success model to verify against. It is graded with **no prior
claim** (`classify_step(claimed=None)`):

- success and the independent oracle agrees → `PASS_SUPPORTED`, recordable as measured
  evidence by `capability-record`;
- success with wrong data → `FAIL_CORRECTNESS`;
- a rejection with no registered expectation → `BLOCKED_CAPABILITY_UNKNOWN`. Never
  `PASS_EXPECTED_REJECTION`, and never `FAIL_COMPATIBILITY`, since nothing was claimed.

BLOCKED_ARTIFACT, BLOCKED_FIXTURE and NO_ADAPTER are never probed. Stateful and Dynamic
admission are unchanged (D11: measured-only from Step 5). Ledger RL-0027.

---

## D14 — Step 4 writes adapters; suites belong to Steps 5–7 and Phase 5

| | |
|---|---|
| **State** | `APPROVED` |
| **Decided by** | User, 2026-12-16 |
| **Supersedes** | D12 (one live execution per adapter) and A-P4-3 |

Step 4 delivers adapters only: code, typed parameters, preconditions and effects,
independent oracles, fixture validation, unit tests with positive and negative
controls, one mutation test per family, and a **small live smoke test**: one or two
adapters per family pattern on 1.12.0 × 1.12.0 at V2. Generating the suites and their
representative validation are Steps 5–7. Running them is Phase 5.

**Why this is recorded as a correction.** The batch briefs asked for representative
live runs on the corner pairs (the D-P4-3 default), and D12 still kept one live run per
adapter. Both put Step 5's representative atomic validation into Step 4 and cost hours
of Spark runs under emulation. Live results already produced are kept as evidence, not
relabelled or extended.

**Consequence.** Most adapters reach Step 5 unit-tested but not yet run live. Their first
live run and their measured capability evidence (A-P4-1, D11, D13) come from Step 5's
representative atomic validation.

---

## D15 — A Spark error class may be an expected rejection's "type"

| | |
|---|---|
| **State** | `APPROVED` → implemented |
| **Decided by** | User, 2026-12-16 |
| **Amends** | D9 rule 1 ("the expected exception type AND message must both match") |

spark-sql prints an analysis- or parse-time rejection as `[ERROR_CLASS] message` with
no Java exception class, so under D9 a safe, predictable rejection such as
`[FIELDS_ALREADY_EXISTS]` could never be graded as expected. An entry in
`spec/expected_rejections/` may now give the bracketed Spark error class as its
`exception`. Everything else in D9 holds: the entry is committed before the run, the
error class and the exact message must both match, there must be no forbidden mutation,
and the basis must be `explicit_guard_in_source` naming where the error class is raised.
The loader accepts only a fully qualified Java class or a bracketed upper-case error
class. Raised by Batches A (RL-A-006) and B (RL-B-005). Ledger RL-0031.

---

## D16 — `WRITE.conditional_overwrite` is tested as the inventory defines it

| | |
|---|---|
| **State** | `APPROVED` → implemented at the Batch A merge (RL-0039) |
| **Decided by** | User, 2026-12-16 |

The inventory operation is the DataFrame `overwrite(condition)`, a single atomic commit.
The Phase 3 adapter emulated it with DELETE + INSERT, two commits (RL-A-004). The real
DataFrame adapter Batch A wrote is registered for `WRITE.conditional_overwrite`. The
emulation moves into the tests as a private, test-only adapter, so the probe and
WG-07/WG-10 tests keep an UNKNOWN-capability fixture.

---

## D17 — Bounding the stateful search: stopgap now, coverage-guided in Step 6

| | |
|---|---|
| **State** | `SUPERSEDED` by D19 (the exclusion flag and the per-family default cap are gone; the text below is kept as decided) |
| **Decided by** | User, 2026-12-16 |

Adapters grow the bounded search past enumeration (Batch B: 10.7k → 708k histories at
depth 4; Batch D: 7k → 534k). **Now:** high-branching families stay out of the
generated-history search, but keep their atomic and curated obligations. That covers
Batch E's VIEW/STREAM/MIG/CAT and the new Batch A data-plane adapters (RL-A-010, RL-E-003).
Exclusion is an explicit, recorded adapter flag. It no longer works by emptying
`parameter_domain`, which also starves `execute --operation` and atomic generation.
**Step 6:** coverage-guided search with a declared budget until every operation, pairwise
interaction and pattern predicate is covered, streamed and counted, as P4-05 requires.
The stopgap is a coverage bound and must be reported as one, never as full coverage.

---

## D18 — Keep the search budget as it is for now

| | |
|---|---|
| **State** | `SUPERSEDED` by D19 (the text below is kept as decided) |
| **Decided by** | User, 2026-12-16 |
| **Continues** | D17 (stopgap now; coverage-guided search in Step 6) |

The generated-history search keeps its current bounds until Step 6:

- **In the search (144 adapters):** schema, type, partition, sort and format evolution
  (60), snapshots, refs and metadata tables (46), maintenance and CDC (30, capped at one
  maintenance step per generated history), and the 8 Phase 3 data-plane operations. Their
  effects are modelled in the abstract table state, and they are the building blocks of
  the six required stateful patterns.
- **Excluded (171 adapters), via `search_excluded`:**
  - Batch E's VIEW/STREAM/MIG/CAT (41). The state model has no view, stream, import or
    catalog-config state, so orderings of these steps give indistinguishable histories.
  - Batch A's new data-plane variants (130). They multiply the search (measured: roughly
    10^4 → 10^8 histories at depth 4), were written for atomic probes rather than
    arbitrary search states (RL-0041), and are mostly variants of operations already in
    the search.

All excluded adapters keep their atomic and curated obligations. Every coverage ledger
reports the exclusion as a declared bound, never as full stateful coverage.

**Deferred, not decided (resolved by D20):** how Step 5 obtains measured evidence for D11's measured-only
admission. The options are few admitted plans, a full probe sweep at Phase 5 scale, or
targeted probes of the operations the curated and pattern histories use on the cells
chosen for Steps 6–7. Step 6 harness work: `schema_merge_*`, nested-value comparison in
the row oracle, and fixture recipes (after the slow-tests branch merges).

---

## D19 — Every adapter is eligible for the search; growth is bounded by budget, priority and justified pruning

| | |
|---|---|
| **State** | `APPROVED` → implemented (branch `phase4/stateful-coverage`) |
| **Decided by** | User, 2026-12-16 |
| **Supersedes** | D17, D18 (the blanket `search_excluded` flag and the MAINT/CDC one-step default) |

The decision, quoted:

> "We approve limiting the number of generated histories, but not arbitrarily
> excluding operation types from the search. Review the 171 excluded adapters. Make
> all adapters with valid state semantics eligible for coverage-guided exploration.
> Control combinatorial growth through search budgets, prioritization, and justified
> pruning rather than blanket adapter exclusions. Do not assume operation variants
> are compatibility-equivalent without evidence. Record genuine modeling limitations
> and unexplored coverage explicitly in the ledger."

Its follow-up, the same day, quoted:

> "For the coverage-guided history search, target 30–60 seconds per root-format
> combination, approximately 4–8 minutes total, with a configurable 15-minute hard
> timeout. Benchmark one root-format combination first and calibrate a deterministic
> exploration budget based on measured throughput. Do not require exhaustive
> adjacent-pair coverage. Prioritize operation diversity, the six mandatory workload
> patterns, and meaningful operation interactions. Also report coverage separately
> for explored histories and the final histories selected by max_workloads. Ensure
> that the search budget is proportionate to the number of workloads ultimately
> selected. Keep all 318 adapters eligible subject to valid state semantics."

**What it means in the code.**

- No adapter carries an exclusion flag; all 318 READY adapters are eligible.
- *Justified pruning* is per state, never per operation type: an adapter's
  `model_contract` says why its statements, fixture or oracle would not mean what its
  model predicts in that state, under a declared class
  (`adapters/contracts.py`). A step whose successor is not modelled may only end a
  history (`successor_limitation`). Every pruned step is counted by class and
  operation. No contract prunes any adapter at its atomic root.
- *Search*: coverage-guided (`planner/coverage_search.py`), steered by the six
  pattern predicates (`planner/patterns.py`, classified from model effects, not
  tags), then operation diversity, then meaningful interactions (an ordered family
  pair whose first step changed state), then operation-level interactions, which
  only spend leftover budget and are not a completion criterion.
- *Budget*: deterministic. Histories kept per root × format =
  `histories_per_selected` (130) × `max_workloads`; evaluations per root × format =
  `max_evaluations` (1.4M, a backstop calibrated to under about 60 s on the reference machine);
  saturation after 60 histories with no new goal; `hard_timeout_s` (900) as a
  wall-clock safety net, reported if hit. Exhaustive DFS remains as
  `search_mode="exhaustive"` for small explicit bounds.
- *Selection*: the plan keeps the `max_workloads` histories per format that cover
  the most goals, no longer the first N by identity hash. Coverage is reported for
  the explored and the selected histories separately.
- *Operation variants are not merged*: identity stays the exact sequence; nothing
  is deduplicated by final state or by family.

**Variants not taken.** Keeping the exclusion and lifting it adapter by adapter
(rejected by the decision); exhaustive enumeration (10^8 histories at depth 4,
RL-A-010); random sampling (non-deterministic, and the guide forbids silent
sampling of mandatory cases).

Ledger: RL-0044 (decision), RL-0045–RL-0049 (model defects found by the review),
RL-0050 (modelling limitations and unexplored coverage, OPEN). Record:
`spec/reconciliation/search_coverage.json`. Write-up: `docs/phase4/STEP6_SEARCH.md`.

---

## D20 — Generate complete suites; D11 gates execution, not generation

| | |
|---|---|
| **State** | `APPROVED` → implemented for Step 5 and for the planner's pending status, links, revalidation and export; Steps 6–7 build their complete suites on it |
| **Decided by** | User, 2026-12-16 |
| **Resolves** | D17's deferred question (how Step 5 obtains measured evidence for D11) |
| **Refines** | D11 (scope: execution admission only) |

The decision, quoted:

> "I want complete Atomic, Stateful, and Dynamic test suites generated in Steps 5, 6,
> and 7 respectively, within our approved coverage contracts and search bounds, not
> merely representative subsets.
>
> Separate test generation from execution admission.
>
> Missing measured capability evidence must not prevent candidate plans from being
> generated and registered. Instead, mark those plans as blocked pending atomic
> evidence.
>
> Keep D11 enforced for execution admission. Once the relevant atomic tests pass,
> revalidate and admit the corresponding stateful and dynamic plans.
>
> Do not restrict Step 6 or Step 7 generation to the few currently measured cells. We
> already have Phase 4.5 for performance optimization and Phase 5 for full-scale
> execution.
>
> Representative validation is acceptable for verifying the implementation, but it is
> not a substitute for complete suite generation in Phase 4."

Its clarification, the same day, quoted:

> "To clarify, I expect Steps 5–7 to produce complete, fully specified,
> executor-consumable Atomic, Stateful, and Dynamic test suites, not merely manifests
> of coverage obligations.
>
> Every candidate test should have concrete operation steps, version bindings,
> fixtures, parameters, correctness assertions, and transition instructions where
> applicable.
>
> Missing measured capability evidence should block execution admission, not test
> implementation or plan generation.
>
> By the end of Step 7, all three suites should be fully implemented within the
> approved coverage contracts and search bounds. Phase 4.5 optimizes their execution,
> and Phase 5 runs them."

**What it means.**

- *Generation* (Steps 5, 6, 7) covers every cell of the approved contracts: all
  stable pairs × V1–V4 and the frozen-main pairs, within the D19 search budget and
  model contracts. It never consults which cells have measured evidence.
- *Registration* gives every generated plan a `candidate_id`, admitted or not.
- *Execution admission* stays D11: a stateful or dynamic plan is admitted only when
  every operation step has a measured SUPPORTED record for that exact client × server
  × format. A plan whose only obstacle is missing measured evidence is registered as
  **blocked pending atomic evidence**, distinct from every other block (no adapter,
  unknown applicability or effect, fixture, artifact, known unsupported), and names
  the atomic obligations (Step 5 `candidate_id`s) whose passing would unblock it.
- *Revalidation*: after atomic results are recorded with `capability-record`,
  re-running admission over the registered suite admits the plans whose pending
  operations now have measured SUPPORTED records. Candidate IDs do not change; case
  IDs are minted then. A recorded failure or limitation moves the plan to the
  corresponding block instead.
- *Representative runs* verify the implementation only. They are never reported as
  suite coverage, and suite counts are never taken from them.
- The targeted-probe option of D17 is not needed for generation. Probing the atomic
  obligations that pending plans depend on is execution scheduling (Phase 4.5 / 5).

**Status against the code (ec7f88b, before D20 work).** The Atomic manifest registered
every obligation, but 3,525 of 32,100 had no test, materialisation refused blocked
tests, the binding axis had width 1, and missing measured evidence was the generic
`BLOCKED_CAPABILITY_UNKNOWN`. Step 5 gap closure (branch
`phase4/d20-generation-vs-admission`, write-up `docs/phase4/STEP5_D20_COMPLETION.md`)
addressed each; RL-0058–RL-0067.

**Agreed work (user, 2026-12-16).** Implemented (RL-0062): items 1–3 below, in
`planner/admission.py`, `planner/plan.py`, `planner/revalidate.py`, CLI `revalidate`.

1. *Pending status.* A distinct step and plan status for "blocked pending atomic
   evidence" (D11 measured-only, no measured SUPPORTED record for the exact cell), kept
   apart from `BLOCKED_CAPABILITY_UNKNOWN` for unknown applicability or effect.
2. *Unblocking links.* Each pending plan lists the Step 5 atomic `candidate_id`s
   whose recorded pass would admit it. Admission keeps modelling the success path
   through pending steps, so every pending operation is named, not only the first.
3. *Revalidation.* A command that re-runs admission over a registered suite after
   `capability-record`, admits the plans whose pending operations are now measured
   SUPPORTED (candidate IDs unchanged, case IDs minted), and moves plans whose evidence
   records a limitation to the corresponding block.

---

## D21 — Dynamic suite bounds: tiers on a reduced multi-transition pool; a candidate pool for Phase 4.5 selection

| | |
|---|---|
| **State** | `APPROVED` → implementing (branch `phase4/step7`) |
| **Decided by** | User, 2026-12-17 |
| **Refines** | `workload_transition_contract.json#/bounds` (status "proposed_initial_finite_contract_review_before_full_enumeration"); D20 for the Dynamic suite |

**Question put to the user.** Applied literally to the Step 6 pool (5,575 stateful
workloads × 25 start pairs × V1–V4), every walk of up to four transitions at every
placement gives ~120M plans (1-edge 192k, 2-edge 2.86M, 3-edge 22.5M, 4-edge 94.8M;
measured by enumeration, not formula). Admission costs ~0.3 ms per plan. Options:
contract tiers on the whole pool (~4.5M), **tiers on a smaller pool**, 1–2 edges only,
or count-only to 4.

**The decision, quoted.** Option chosen: "Tiers, smaller pool". Then:

> "Proceed with Option 2 for candidate suite generation.
>
> However, the final Dynamic Suite execution budget will likely be only a few thousand
> tests. Preserve the larger candidate pool and its coverage metadata so that Phase 4.5
> can perform deterministic, coverage-guided test selection based on measured
> execution costs.
>
> Distinguish generated, selected, admitted, and executed coverage. Do not claim
> exhaustive empirical coverage for unexecuted candidates."

**What it means in the code** (`planner/dynamic_suite.py`):

- *Workload pool*: every Step 6 Stateful test with a test (curated and selected search
  histories), at its own start pair and initial format. Nothing is re-searched.
- *Meaningful boundary* (agent's operationalisation of contract `bounds.placement`):
  after a completed operation and before the next. A non-empty root (base, typed or a
  recipe root, built by the starting binaries) counts as completed production, so
  boundary 0 is meaningful there. That is the curated seed shape: history by the old
  binary, transition, target by the new one. Never inside fixture-production steps,
  never after the last operation (nothing would consume the new binary).
- *Edges*: all four directions, adjacent and skip, over the stable releases and the
  frozen main build (`directed_edges`, 200 edges). A walk that touches main is in the
  `experimental_main` lane; a stable walk at V4 is in `experimental_v4`.
- *T1, complete*: every 1-edge walk × every meaningful boundary × every pool test.
- *Multi-transition pool*: all curated tests, plus, per start pair and format, the
  first selected search history satisfying each of the six pattern predicates.
- *T2*: every ordered 2-edge walk (mixed both orders, loops, repeated, partial reverse)
  × every pair of distinct boundaries; plus the same-boundary placement for mixed-order
  and direct-loop walks, as the contract's explicitly modelled no-write controls.
- *T3/T4*: closed walks (back to the start node) of adjacent edges. Length 3 has none
  (with adjacent edges, a closed walk is even); length 4 at every 4-combination of
  distinct boundaries.
- *Session lanes*: a plan whose transitions are all server transitions exists twice:
  `retained` (one client application spans the replacements) and `fresh`, its control.
- *Restart controls*: per pool test and boundary, a same-pin client and server restart
  (0 transitions). Every dynamic test references its restart and baseline controls.
- *Multi-actor lane*: per multi-transition-pool test, client edge and boundary, a second
  live Spark client at the target release runs the suffix while the first stays live,
  then the first reads.
- *Coverage metadata*: every candidate carries the features Phase 4.5 selects on
  (directions, ordering class, placement class, release lane, patterns, operations,
  format, session, tier). Summaries keep **generated**, **selected**, **admitted** and
  **executed** coverage apart. Nothing unexecuted is reported as empirical coverage.

**Measured size before implementation** (from the Step 6 manifest): T1 243,000; T2
479,600; T4 81,760; retained duplicates 228,100; restart controls 60,750;
multi-actor 18,200; about 1.11M plans. The ~300–500k estimate given in the question
missed the root boundary and the retained lane. The user was told the measured figure
before work went on.

---

## D22 — Reuse Spark applications for test execution now, not only in Phase 4.5

| | |
|---|---|
| **State** | `DEFERRED` to Phase 4.5 (user, 2026-12-17, same day): exploration only; the default stays a new `spark-sql` process per call |
| **Decided by** | User, 2026-12-17 |
| **Changes** | The standing choice recorded at the Step 6 handover ("the user decided NOT to optimise before Phase 4.5"); PLAN Phase 4.5 lever P04 (Spark session reuse) is brought forward for the per-call pool only |

The request, quoted:

> "everytime we run tests, it took a super long time. That's because no long-living
> spark session and need to restart jvm takes long time. Can you revolutionize a bit
> to see if we can improve? I saw one of the test already running like for 45 minutes"

**Measured before the change (run-s7-dynamic, fresh processes):** 16 tests took about 47
minutes; 1.3 to 10.2 minutes each, roughly 25 to 50 s per operation. Every operation,
read-back oracle, attestation and root preparation started its own `spark-sql` JVM.

**What it means in the code** (`runner/sql_pool.py`, `adapters/spark.run_sql`):

- every `spark.run_sql` call runs in a long-lived application for its exact classpath
  (`session_server.py`), keyed by client container, `--jars` and the catalog server's
  container id;
- the "new process per call" meaning is kept by contract:
  - the Iceberg catalog cache is disabled;
  - the session is reset after every call (runtime SQL conf, temp views, cached data,
    current catalog and namespace);
  - a server replacement or restart yields new applications (a new REST catalog client
    that fetches config from the new server);
  - a failed, timed-out or unresettable application is discarded, never retried (no
    double execution);
- unchanged:
  - the retained and multi-actor lanes keep their own default-caching applications;
  - adapter-specific runners and calls with extra conf keep their own processes;
  - a client restart control forces a new application;
- each test records its execution mode.

**Deferred, quoted (user, 2026-12-17):** "I think we can forget about the optimization
and just continue with original test method. Anyway that belongs to phase 4.5. I asked
you before just to let you explore a bit."

**State of the exploration, left for Phase 4.5 (P04):**

- The code stays, opt-in only (`--session-pool` on `dynamic-suite run` and
  `stateful-suite run`). Every Step 7 result was produced with fresh processes.
- Measured:
  - one short test (1 operation, 1 client transition) took 88 s pooled against 84 s
    fresh. A client transition starts a new application anyway.
  - `DY.5194448a3670cec7150c` ended BLOCKED_FIXTURE pooled: its `position_deleted`
    fixture's `INSERT ... COALESCE(1)` wrote 2 data files, so the DELETE removed a whole
    file. The same statements on a scratch table gave identical results fresh, pooled,
    after RESET, and with the catalog cache on, so that isolated case does not
    reproduce it. The same test with fresh processes (`run-s7-ab-fresh`) PASSED
    every step, so **the pool is not equivalent**: it changed a fixture's physical
    layout in some history the isolated case lacks (RL-0079, OPEN).
- Phase 4.5 must prove equivalence on a larger set before relying on it.

---

# Phase 4 labelled assumptions

Applied by the agent under guide section 1 ("choose the most defensible reversible
assumption, label it prominently"). A-P4-1..4 are the proposed defaults of
`docs/phase4/PLAN.md` §1. The user has not overridden them, and nothing found in Steps
1–3 makes any of them unworkable. Each is reversible, and none can justify
`PASS_SUPPORTED` without version-specific evidence.

| # | Assumption | Source | Affects | Reversal cost |
|---|---|---|---|---|
| A-P4-1 | **Capability evidence (D-P4-1), two tiers.** Atomic cases double as capability probes under an "observe" admission; their measured outcome becomes keyed `CapabilityEvidence` in `spec/capability/<family>.json` (Step 3 format). Stateful/Dynamic admission uses only that measured evidence. Source citations justify an expected rejection only through `spec/expected_rejections/`. UNKNOWN never becomes an expected rejection. **Refined by D11 (user, 2026-12-16):** the measured-only rule applies from Step 5; during Step 4 the default `observe` policy keeps adapter claims admissible | PLAN.md D-P4-1 default; D11 | G02; admission in Steps 5–7 | low: evidence files are per family |
| A-P4-2 | **Special surfaces (D-P4-2).** VIEW and CAT are in scope (REST endpoints, Spark SQL). STREAM is in scope through a small Structured Streaming driver on the same Spark client. MIG uses a Spark session-catalog parquet table as a **fixture producer**, never a system under test. Flagged in the ledger as a scope question (RL-0019) | PLAN.md D-P4-2 default | Batch E | medium: MIG adapters would be dispositioned instead |
| A-P4-3 | **SUPERSEDED by D12 (user, 2026-12-16).** Original text kept: **Live execution depth (D-P4-3).** Each adapter runs on the 4 corner pairs (1.10.1/1.12.0 diagonals and both mismatch directions) × its applicable formats, plus one mutation test per family. The other 12 pairs are planned and attested (now all 16 attested), not executed. Full execution is Phase 5 | PLAN.md D-P4-3 default | Steps 4–7 | low: more pairs can be run later |
| A-P4-4 | **Java fixture helper for V4 (D-P4-4).** Extend `infra/fixture-helper/` where only a public Java API call is needed (V4-F02 rejection path, F03, F07, F09 candidates). Anything that would need new Iceberg code stays BLOCKED with evidence | PLAN.md D-P4-4 default | Step 8, T3 | low |
| A-P4-5 | **Handover mirror of Phase 4 files.** The v0.6 package stays read-never-edit (PACKAGE_CORRECTIONS.md), and its 23 mirrors are verified unchanged. New Phase 4 canonical files under `spec/` (`expected_rejections/`, `reconciliation/`, `capability/`) are indexed with SHA-256 by `spec/reconciliation/spec-freeze.json` instead of being written into the package's handover. RL-0015 | guide §2 vs. repo convention | P4-01, P4-10 | low: copy them into the package handover if the user authorises a package edit |
| A-P4-6 | **REST 400 conformance verdict.** A server that answers a deliberately invalid request with 400 and an `IcebergErrorResponse` is graded `PASS_SUPPORTED` (the server supports the adopted error contract), not `PASS_EXPECTED_REJECTION`: the case tests the server's error semantics, not a table feature, and the request is invalid by construction. Never observed on the Apache fixture, which always answers 500 | agent, O2 | `rest-contract` cases | low |
| A-P4-7 | **Step 5 atomic suite scope.** The atomic manifest covers all 16 stable pairs × V1–V4 plus the 9 frozen-main pairs (stable/main, main/stable, main/main) × V1–V4 as a separate `experimental_main` lane; stable × V4 is the separate `experimental_v4` lane. Only stable × V1–V3 (and format-independent operations on stable pairs) is the `adopted` denominator. Generated under `--capability-policy measured` (D11); atomic cases are in the probe tier under either policy (D13) | guide 5.1/5.2; D11; D13 | P4-03 counts; Steps 7–8 reuse the lanes | low: a lane is a field on each line |
| A-P4-8 | **Format-independent operations.** An operation the requested table format does not reach is registered once per pair with `initial_format: null`, never counted as format coverage: NS.* (14), VIEW.* except VIEW.query (12; a view has its own metadata format, and VIEW.query reads the table's rows), CAT.config_defaults and CAT.pagination (catalog configuration and listing; their tables take the server default). Their fixture is materialised at V2. CAT operations on the base table stay per format | guide 5.1 ("N/A only for genuinely non-table operations"); view.py docstring | 700 of 32,100 obligations | low: one adapter attribute |
| A-P4-9 | **Representative atomic validation (Step 5).** One admitted case per family (21), drawn deterministically from the manifest (seed `phase4-step5`), on ONE stack with server 1.12.0 and clients 1.12.0 and 1.10.1 (the client release is a classpath, so one stack serves both directions of that server), across V1–V3 and N/A, preferring operations with no measured evidence. Plus re-runs after any defect fix and one mutation run. Other pairs are Phase 5 (D14) | D14; PLAN Step 5 ("validate it with a representative run") | P4-03 representative validation | low: `atomic-suite run --representative` with other `--server/--client` |
| A-P4-10 | **Manifest storage.** The JSONL manifest (~20 MB) is not committed; it is reproduced byte-for-byte by `iceberg-compat atomic-suite generate`. The committed record is `reports/atomic_suite.json` (counts, SHA-256, per-operation binding census, generator settings); a test fails when regeneration no longer matches it | guide 10 ("deterministic streaming generator with reproducible materialization, counts, IDs and checksums") | P4-03, P4-10 | low |
| A-P4-11 | **D11's measured-only rule governs support claims, not expected rejections.** In the measured tier a structural expected-negative step (its contract is a safe rejection, e.g. `TABLE.create_duplicate`) is resolved in the observe tier, identically in admission and execution (`admission.tier_for_step`). It is still graded only through the D9 registry: an unregistered rejection is BLOCKED, never a pass. Without this such steps would be "pending atomic evidence" that no atomic run can supply, because `capability-record` records SUPPORTED only | Step 6 (agent), from D9/D11/D20 | Stateful and dynamic admission of histories that end in, or contain, a safe negative | low: one function |
| A-P4-12 | **One V4 standing rule (P4-07, RL-0080).** At the draft format 4 no adopted-format documentation claim applies, for any family; only recorded evidence (`spec/capability`) can say SUPPORTED. Whether a V4 cell is a probe (atomic) or pending atomic evidence (stateful, dynamic) comes from the V4-R01 operation audit (`v4/V4-R01-operation-audit.json`, `scripts/v4_audit.py`), per operation and release configuration (stable/stable, stable/main, main/stable, main/main); no audit entry means no standing. Format-independent operations and structural expected-negative contracts are untouched. Replaces two inconsistent behaviours: Batches B–E carried their V1–V3 claim into V4, and Batch A had no standing at all | Step 8 (agent), from the guide's "stable format-4 support is not proof of main-only draft capabilities" and D11/D13/D20 | Every V4 cell of all three suites; no adopted-format cell (verified: adopted counts identical) | low: one rule in `BaseAdapter.capability` and `probe_admissible`; the audit is a generated file |
| A-P4-13 | **V4 operation variants (V4-R03) outside the imported inventory.** `spec/phase1/operations.json` is a hash-checked copy of the research package and is never edited, so V4-only operations are registered in `v4/V4-operations.json` under existing categories (FORMAT), with format-4 atomic cells only and adapters outside family discovery (`adapters/v4_variants.py`). They never create an adopted-format obligation or enter the Stateful search pool. Nine variants: two helper-written V4-F02 probes (D-P4-4), one physical manifest-layout assertion, six dispositions (F03, F07 BLOCKED_FIXTURE; F10, F11, F12 KNOWN_UNSUPPORTED as specified-not-implemented; F09 an implementation gap) | Step 8 (agent), V4-R03 ("extend active operation/fixture/oracle registries with V4-specific variants and stable IDs") | Atomic V4 and main lanes (+144 / +81 cells); no adopted cell | low: one registry file and one module; removing it restores the Step 7 atomic manifest exactly |

D-P45-1 (evaluation platform) belongs to Phase 4.5. Its default is recorded in PLAN.md
§1 and was not applied here.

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
| T2 | V4-F13: whether v4 prohibits new equality deletes | `BLOCKED_TECHNICAL` (Step 8: stable half MEASURED, 1.12.0 accepts and applies an equality delete at V4, S8-F4; main half still unreachable because the case's single-file fixture is refused on main at V4, S8-F5) | No stable tag enforces it and main's v4 writer never mentions equality deletes, but a precondition class outside the audit's scope could. Deliberately unclassified. |
| T3 | V4-F03/F07/F09 and V4-F02's rejection path | `PARTLY RESOLVED` (Step 8, 2026-12-17) | Original text: "The pinned Java fixture helper now exists (`infra/fixture-helper/`) and did not close these. F02 needs `TableMetadata.addSnapshot`, which is not public API; F03/F07/F09 have no public writer at any audited ref." **Corrected (RL-0081):** F02's rejection path IS reachable through public API (`SnapshotParser.fromJson`, `TableMetadata.buildFrom(base).setBranchSnapshot(child, "main")`, `TableOperations.commit` via `HasTableOperations`; javap on 1.10.1 and main); the helper's `snapshot-timestamp` command now drives `FORMAT.v4_snapshot_timestamp_ahead/_behind`. F03 and F07 stay BLOCKED (no public writer; `ColumnFile` package-private). F09 is reclassified from blocker to implementation gap: main ships public geometry Parquet writers (`v4/V4-operations.json`). |
| T4 | V4-F10 (vector type), V4-F11 (constraints) | `RESOLVED` — not a harness blocker (Step 8: registered as V4 variants `FORMAT.v4_vector_type`, `FORMAT.v4_constraints` with KNOWN_UNSUPPORTED dispositions, so they are counted obligations) | Specified in `format/spec.md` with no implementing code at any audited ref. A fact about Iceberg's development state, not a gap in our coverage, and explicitly **not** `BLOCKED_CAPABILITY_UNKNOWN`. |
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

## D23 — `add_files` partial metadata commit: keep the strict rule, fix the environment, record a behavioural finding

| | |
|---|---|
| **State** | `DECIDED` |
| **Decided by** | User, 2026-12-17 (closes the open question in RL-E-014, raised in Batch E and again in Step 9 / RL-0116) |
| **Changes** | Nothing in the grading rules. Adds a Phase 4.5 work item (C01) and the behavioural finding `findings/B-01-add-files-partial-metadata-commit.md` |

The decision, quoted:

> "Keep the strict no-commit-on-rejection rule. Do not introduce an exception for
> add_files. Fix the missing S3 dependency in Phase 4.5 and rerun the affected tests.
> Record the partial metadata commit as a separate behavioral finding, but do not
> classify it as a confirmed cross-version incompatibility or Iceberg specification
> violation without further evidence."

**What it means:**
- **The rule stays strict.** GLOBAL.NO_COMMIT_ON_REJECTION is unchanged: a rejected
  operation that moved the catalog pointer is FAIL_UNSAFE_REJECTION. No operation-specific
  exception (no "additive property commits are allowed" carve-out) is added to
  `runner/v4_verdicts.py` or `runner/reconciliation.py`.
- **The environment is fixed, not the rule.** The import failures behind every
  measured case come from the pinned Spark image lacking an S3-capable Hadoop filesystem
  (RL-0116; the same gap blocks 1.10.x streaming reads, RL-0113). Phase 4.5 adds it
  (work item C01 in `docs/phase4/PHASE4.5_PERFORMANCE_OPTIMIZATION.md`), lifts the two
  technical blocks, and reruns the affected tests.
- **Separate behavioural finding.** `AddFilesProcedure` commits
  `schema.name-mapping.default` before it imports (1.10.1 and 1.12.0 source), so a
  failed import leaves that commit behind. It is recorded as a behavioural observation
  (`findings/B-01-…`), NOT as a confirmed cross-version incompatibility (the behaviour is
  identical at both pinned ends) and NOT as an Iceberg specification violation (no spec
  or adopted-contract clause has been established that the additive commit breaks). It
  is escalated only with the evidence that finding lists.
- **Grading in the meantime.** Whenever a future run reproduces it, the verdict is still
  FAIL_UNSAFE_REJECTION by the strict rule. The finding's classification constrains how
  the result is *reported and attributed*, not the verdict.

## D24 — Phase 4.5 executes a budget-constrained joint selection, starting at 1,000 tests

| | |
|---|---|
| **State** | `DECIDED` |
| **Decided by** | User, 2026-12-17 (replaces the full atomic sweep of the PLAN's "two benchmarks" note as the Phase 4.5 scale workload) |
| **Changes** | What Phase 4.5 executes. Nothing in the generated suites, admission or grading |

The user rejected sweeping every ready atomic case (~28,800) and then a coverage-maximal
selection (8k–17k sweep cells, 33k+ Stateful/Dynamic tests) as far too large, and asked
for "meaningful compatibility coverage under a strict combined execution budget": about
5,000 tests in total for an initial Phase 5 evaluation, including atomic prerequisites,
Stateful, Dynamic, V4, frozen main and failure investigation, jointly optimised, with
`docs/generated_test_breakdown.md` as the coverage taxonomy. After the projections for
1,000 / 3,000 / 5,000 the user chose **1,000 first**, to see whether it finishes in good
time before going to 3,000; the selected tests are executed in Phase 4.5.

**What it means:**
- **Algorithm** (`planner/budget_selection.py`, `iceberg-compat bench plan-budget`):
  deterministic lazy greedy budgeted weighted set cover over admitted tests and pending
  tests whose prerequisite cells all have a ready atomic case. Goals per lane: T1
  mandatory category values (no Cartesian product), T2 important crossings, T3
  operation-level breadth (weights 1000/10/1). A test's count cost includes its
  not-yet-selected prerequisite probes; estimated seconds are a secondary cost.
- **Reserve:** 15% of the budget (10% failure investigation under the Step 9 policy, 5%
  replacements for picks their probes do not admit).
- **Staged execution, measured-only admission unchanged (D11):** stage 1 runs the
  atomic probes and picks; `capability-record` records SUPPORTED results; the suites
  are regenerated (IDs unchanged); stage 2 is re-selected from admitted tests only.
  Coverage is reported as achieved; an unexecuted test is never reported as passed.
- **Nothing is removed:** the complete generated suites stay the obligation ledger; the
  selection is a separate artifact.
- **Execution policy until P04/P11 validate session reuse:** the conservative one (a new
  client JVM per call), server-grouped order, two isolated stacks.
