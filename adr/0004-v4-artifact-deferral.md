# ADR-0004 — V4 experimental lane: freeze now, build later

- **Status:** SUPERSEDED by [ADR-0005](0005-pinned-main-build.md), 2026-12-15
- **Date:** 2026-12-15

> **Superseded.** The user required the pinned-main build (`DECISIONS.md` D3);
> it was attempted and succeeded, so this ADR's premise -- that attempting it
> was not yet warranted -- no longer holds. The reasoning below is preserved
> unedited as the record of why deferral was defensible at the time. For what
> replaced it, and what the build measured, see ADR-0005.
- Governed by `phase2/v4_experimental_requirements.json` (P0, `required: true`).

## Context

V4 draft testing is mandatory and already authorised — it does not await adoption. V4-R02
requires real client and server artifacts built from pinned `main` commits, and forbids
executing floating `main` or `latest`.

A full V4 lane means: auditing the draft spec feature by feature (V4-R01), building and
attesting artifacts from a frozen commit (V4-R02), extending operation/fixture/oracle
registries (V4-R03), then executing across all seven classifications, three workload modes
and four transition directions (V4-R04). That is far beyond a pin-resolution slice.

`v4_experimental_requirements.json#/acceptance/phase3` anticipates this: if no executable
path exists, the gate is **BLOCKED** with reproducible evidence. What it forbids is calling
it passed.

## Decision

**Freeze the exact commits and the build recipe; do not build in this slice; hold the gate at `BLOCKED_ARTIFACT`.**

Recorded in `resolved-lock.json#/experimental_v4`:

- `client_source_commit` / `server_source_commit`: `61fbae0881737526519cfd5e2cc2dd5aa2b59b28`
- `specification_commit`: the same commit, which genuinely modified `format/spec.md` (verified)
- the reproducible Gradle recipe for both the server fixture and the Spark client runtime
- `status: BLOCKED_ARTIFACT`, `gate: BLOCKED`, `is_pass: false`, `gap_ids: [G08, G17]`

The obligation is **registered for every stable release pair**, per
`mandatory_matrix_and_workloads.all_release_pairs_initial_format_4`, so blocking does not
shrink the denominator.

## Consequences

- No V4 claim of any kind is made. No format-version=4 table has been created.
- `blockers.assert_no_blocked_pass()` enforces in code that this gate cannot be reported as
  a pass, and `tests/unit/test_honesty_guards.py` tests that enforcement.
- The next slice can build from the frozen commit and get a comparable result, because the
  commit is pinned rather than "whatever main was".
- **Risk accepted:** `main` moves. Re-auditing on a new reviewed commit is already required
  by V4-R06, so this is a scheduled cost, not a surprise.

---

## Addendum — 2026-12-15, same day: a wrong assumption corrected by measurement

The decision above assumed V4 needed pinned-`main` artifacts to be reachable at all. That
is **wrong**, and the error was in the direction of under-claiming.

**Measured:**

- Every in-scope stable release already declares `SUPPORTED_TABLE_FORMAT_VERSION = 4` in
  `core/src/main/java/org/apache/iceberg/TableMetadata.java` — checked at tags
  `apache-iceberg-1.10.1`, `1.10.2`, `1.11.0` and `1.12.0`.
- Client **1.12.0** and client **1.10.1** (the oldest in-scope release) each created a
  `format-version=4` table, inserted rows including a `NULL`, and read them back.
- The metadata JSON was fetched straight from object storage and parsed **without Spark**:
  `"format-version": 4`, plus `next-row-id`, showing row lineage is active.

**Consequences:**

- The **16 stable pair x V4 configuration obligations are executable now.** Holding the
  whole lane at `BLOCKED` would misstate the position.
- What genuinely remains blocked is narrower and now better targeted: the **main-only
  draft features**, with concrete code-level leads replacing the generic ones in
  `format_registry.json`:
  `MIN_FORMAT_VERSION_PARQUET_MANIFESTS`, `MIN_FORMAT_VERSION_OPTIONAL_LOCATION`,
  `MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS` (all `= 4`).
- `main` still builds Spark 3.5 (`knownSparkVersions=3.5,4.0,4.1,4.2`), so the pinned-main
  client can keep our Spark 3.5 runtime constant — supporting infrastructure stays pinned
  as `scope.json` requires. Build with `-DsparkVersions=3.5`.
- The gate field is now
  `PARTIALLY_EXECUTABLE_ON_STABLE_MAIN_FEATURES_BLOCKED`, and `is_pass` stays `false`.

**Still not a result.** Those two runs are feasibility probes: no independent oracle, no
baseline control, no coverage obligation satisfied. V4-R01 (feature audit) and V4-R02
(pinned-main build) remain open, and nothing here counts toward adopted-format acceptance.
