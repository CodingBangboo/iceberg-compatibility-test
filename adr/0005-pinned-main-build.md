# ADR-0005 — Build the V4 artifacts from a pinned `main` commit

- **Status:** accepted
- **Date:** 2026-12-15
- **Supersedes:** [ADR-0004](0004-v4-artifact-deferral.md) (V4 experimental lane: freeze now, build later)
- Governed by `phase2/v4_experimental_requirements.json` (P0, `required: true`), V4-R01 and V4-R02.
- Decision register: `DECISIONS.md` D3 and D6.

## Context

ADR-0004 decided to freeze the commits and the build recipe but **not** to build, holding
the V4 gate at `BLOCKED_ARTIFACT`. Its reasoning is preserved in full in that file and is
not edited here: for a slice whose purpose was pin resolution and attestation, a full V4
lane was out of proportion, and
`v4_experimental_requirements.json#/acceptance/phase3` does permit a blocked gate so long
as nothing calls it passed.

Two things then changed.

**The user required the build.** Verbatim: *"Pinned-main build: APPROVED AND REQUIRED.
Resolve the latest official Apache Iceberg main commit, freeze its SHA, audit V4
capabilities, and attempt both client and server artifact builds. The previous main-build
deferral decision has been superseded."* And, as a standing constraint: *"Do not
preemptively defer the main build, and do not treat BLOCKED as PASS."*

**The deferral's premise turned out to be weaker than it looked.** ADR-0004 treated
building as a large, uncertain undertaking. It took one Dockerfile, one Gradle
invocation and under four minutes of build time once the packaging difference was
understood. Deferring it had been the more expensive choice, because it left V4-R01 and
V4-R02 open and the main-only draft features entirely untested.

## Decision

**Resolve the latest `apache/iceberg` main commit, freeze it as a SHA, build both the
client and server artifacts from it, and attempt the V4 lane rather than deferring it.**

Frozen commit: `3c9c63e64aea7c51fc8d824cf27e14a312fccba6`, verified to equal main HEAD at
resolution time. This replaces ADR-0004's `61fbae0881737526519cfd5e2cc2dd5aa2b59b28`,
which was the older frozen main; the change of pin is recorded rather than silent.

The ref is a **commit SHA, never a branch**, and the build fails closed: it asserts
`git rev-parse HEAD` equals the requested ref before compiling. V4-R02 and the user's
standing constraint both forbid executing floating `main`.

A build failure would have been recorded as `BLOCKED_ARTIFACT` with its captured output,
never downgraded to "V4 untested because we chose not to try". Both builds succeeded.

## What the build measured

This is the part worth keeping, because the first attempt **failed** on it after 22
seconds and nothing in the repository would have predicted it.

**`main` packages the REST fixture differently from the release tags.** At 1.12.0 the
fixture is a single shaded jar from `:iceberg-open-api:shadowJar`. On main that task does
not exist — the shadow plugin was dropped from `open-api`, and a `stageRESTFixtureRuntime`
Sync task stages a *directory* of jars into `open-api/build/rest-fixture-runtime`,
consumed on the classpath as `libs/*`. The runtime base also moved to Java 21, and the
port variable was renamed `REST_PORT` → `CATALOG_REST_PORT`.

A second defect was caught in our own extraction step: an early version globbed the whole
artifacts tree and swept ~48 server-side jars into the *client* classpath. Restricted to
`artifacts/client`, which now yields exactly the two expected jars.

## Consequences

- **V4-R01 (feature audit) is done.** 14 draft features classified at the frozen commit:
  5 implemented in stable, 6 main-only, 3 specified-but-unimplemented, 1 deliberately
  unresolved. Record: `v4/V4-R01-feature-audit.json`, which carries its own caveat that
  it is a **static source audit and not execution evidence**.
- **V4-R02 (pinned artifacts) is done.** Server image and two client jars, sha256-attested,
  registered in `resolved-lock.json#/experimental_v4/pinned_main_artifacts`.
- **The audit corrected this repository's own earlier claim.** ADR-0004-era lockfile text
  named three constants as "main-only leads". Two of the three are present at 1.12.0; only
  `MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS` is genuinely main-only. The main-only property
  belongs to the **writers** (`RootManifestProducer`, `RootManifestFile`, absent from all
  four stable tags), not to the constants, which at 1.12.0 are forward declarations read by
  reader-side adapters with nothing that writes them.
- **The lane status changed from `BLOCKED_ARTIFACT` to `RESOLVED`, and `is_pass` stayed
  `false`.** Artifact resolution is framework readiness, never a compatibility verdict.
  `assert_no_blocked_pass()` was hardened accordingly: it previously only fired when the
  lane was blocked, which meant building the artifacts would have switched the protection
  off at exactly the moment V4 became executable.
- **Per-feature blockers survive the lane-level unblock.** `iter_blockers` now walks the
  remaining-blocker categories individually; reading only the lane status would have
  dropped them, letting artifact resolution read as feature coverage.
- **The census is unaffected.** The pinned-main artifacts are registered outside `axes`.
  A fifth release on either axis would inflate the 64-cell configuration and 96-edge
  transition censuses and mix a draft format into the adopted denominators. Verified
  unchanged at 64.

### Recorded caveat: the `.dirty` version suffix

Jar filenames carry `.dirty` (e.g. `iceberg-spark-runtime-3.5_2.12-3c9c63e.dirty.jar`).
This is **not** an uncommitted-change marker. Iceberg derives its version from
`git describe`; the single-commit shallow fetch carries no tags, so the plugin cannot
describe the commit and marks the tree dirty. The short SHA is embedded in every filename
and the full SHA in `/usr/lib/iceberg-rest/BUILD_COMMIT` and the jar manifest, so
provenance is exact. Recorded here rather than left to mislead a future reader.

### What is still not claimed

Nothing in the V4 lane is a pass, and `format/spec.md` line 29 states that "Version 4 is
under active development and has not been formally adopted." Results live in a separate
experimental ledger and are never averaged into adopted V1–V3 figures. Features needing a
Java fixture helper remain `BLOCKED_CAPABILITY_UNKNOWN`; V4-F13 remains deliberately
unclassified; and V4-F10/F11 are recorded as unimplemented upstream, which is a fact about
Iceberg and explicitly **not** a gap in our coverage.
