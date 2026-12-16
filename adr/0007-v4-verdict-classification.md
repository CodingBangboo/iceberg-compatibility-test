# ADR-0007 — V4 verdicts: expected rejection, unknown commit, and adopted contracts

- **Status:** accepted
- **Date:** 2026-12-16
- **Amends:** the "Classification discipline" table in `findings/README.md`, and the
  verdict logic in `src/iceberg_compat/runner/v4_slice.py`
- Decision register: `DECISIONS.md` D9. Code: `src/iceberg_compat/runner/v4_verdicts.py`.
  Registry: `v4/V4-expected-rejections.json`.

## Context

A review found that the V4 slice turned **every** exception or rejection into
`BLOCKED_CAPABILITY_UNKNOWN`. The only failure it could issue was `FAIL_CORRECTNESS`,
for silently wrong rows. `findings/README.md` wrote that rule down: "Expected
unsupported behaviour → `BLOCKED_CAPABILITY_UNKNOWN`".

The Phase 2 specification says otherwise (`SCENARIO_SPECIFICATION.md` §3, `spec/phase2/correctness_verdicts.json`):

| Status | Definition (verbatim) |
|---|---|
| `PASS_EXPECTED_REJECTION` | Precisely expected rejection type/semantics and no forbidden state mutation; not reported as supported |
| `FAIL_UNSAFE_REJECTION` | Rejection with forbidden committed mutation, destructive cleanup or corruption |
| `BLOCKED_CAPABILITY_UNKNOWN` | Contract or probe insufficient; no conclusion about support |
| `INCONCLUSIVE_COMMIT` | Durable commit status cannot be reconciled; preserve artifacts |

BLOCKED_* are *separate-ledger* statuses: "not executed". Three concrete harms followed
from collapsing them:

1. Three cases raised `CommitStateUnknownException` and were filed BLOCKED without
   reconciliation, against the spec's "reconcile ambiguous commit".
2. V4-R01 had pre-declared one rejection (V4-F12) as executable as an expected
   rejection, but the harness had no way to issue that verdict.
3. Draft status was used to excuse a violated contract that is **not** draft. A
   500 for an unparseable request breaks the REST OpenAPI, which is adopted.

## Decision

One classifier, `v4_verdicts.classify_step`, applied to every graded operation:

1. **PASS_EXPECTED_REJECTION needs an expectation declared before execution.** It comes
   only from `v4/V4-expected-rejections.json`. Each entry names the exception type
   AND message, a scope (client, server, operation) and an **independent basis**:
   `spec_text`, `explicit_guard_in_source` (ref + path + line), or `feature_audit`. The
   loader rejects any other basis. The runner uses the registry only if it is
   committed at HEAD when the run starts. It records the file's sha256 and the HEAD
   commit in the ledger. If the registry is uncommitted, nothing counts as expected.
2. **A rejection nobody predicted is not retroactively expected.** It stays
   `BLOCKED_CAPABILITY_UNKNOWN`, since the contract really was insufficient. It gets a
   `rejection_class` tag: `EXPLICIT_UNSUPPORTED_NOT_PREDECLARED` for an explicit
   `UnsupportedOperationException` with no prior expectation, `UNEXPLAINED_REJECTION`
   otherwise. It also gets a `candidate_expectation` for a reviewer. A later entry
   applies only to later runs. Historical ledgers are never relabelled.
3. **Every rejection gets a no-forbidden-mutation check** (`GLOBAL.NO_COMMIT_ON_REJECTION`):
   the authoritative pointer (the JDBC catalog row in Postgres, not the server under
   test) is unchanged, no snapshot was added or lost, no pre-existing object was
   removed, and the visible rows are unchanged where they can be read. If this fails,
   the verdict is `FAIL_UNSAFE_REJECTION`, expected or not. If it cannot be established,
   the verdict is `INCONCLUSIVE_COMMIT`.
4. **An unknown commit is reconciled before it is classified.** It is
   `INCONCLUSIVE_COMMIT` until catalog DB, REST, metadata.json and an object listing
   decide `COMMITTED`, `ABORTED` or `UNKNOWN`. Orphans (new, unreferenced files) are
   listed by kind. It is never BLOCKED, because it was executed.
5. **Draft status decides what is expected of the table format. It does not suspend an
   adopted contract.** Contracts are registered in `v4_verdicts.CONTRACTS` with exact
   citations. A violation is `FAIL_COMPATIBILITY` in the V4 ledger. The first contract
   is `REST.BAD_REQUEST_IS_400`: the OpenAPI at apache-iceberg-1.12.0 and at the frozen
   main commit defines request-validation failures as 400, says a 500 on a commit route
   means "the commit state is unknown", and requires an `IcebergErrorResponse` body. The
   rule fires only when three conditions all hold: a 5xx, the server's own
   parse-failure message, and reconciliation proving the commit `ABORTED`.

**Why a 5xx-with-orphans is not `FAIL_UNSAFE_REJECTION`.** That status requires
"forbidden committed mutation, destructive cleanup or corruption". A reconciled
`ABORTED` attempt that leaves only unreferenced files has none of these, and
`GLOBAL.NO_COMMIT_ON_REJECTION` permits the files explicitly. The violated contract is
the error semantics, graded `FAIL_COMPATIBILITY` on the cell (valid same-version
baselines, failing skewed combination). The attribution is recorded separately, as in
F-01: the fixture's request handling, present in every release probed. Each
no-mutation verdict lists its orphans and the clause that permits them.

**A write by a client that cannot read back is a data-safety check.** The table's
creator must read back all rows exactly and every snapshot pointer file must exist.
Otherwise the verdict is `FAIL_CORRECTNESS`, draft or not.

Case verdicts fold step verdicts by severity. Failures come first, then
`INCONCLUSIVE_COMMIT`, then BLOCKED, then `PASS_EXPECTED_REJECTION`, then
`PASS_SUPPORTED`. A case that contains an expected rejection is never reported as
supported.

### What "observed explicit unsupported, not pre-declared" is, and why

Two parts of the spec settle it. The spec says: "Compute the expected outcome
independently before execution", "Expected behavior is derived from version-specific
documented or reviewed contracts, not the observed implementation", and "Never treat
unknown feature support as expected rejection automatically". It also defines
`BLOCKED_CAPABILITY_UNKNOWN` as "contract or probe insufficient". That is exactly the
state before anyone predicted the rejection. So the verdict stays BLOCKED, and the
information is kept in `rejection_class` rather than in the verdict. A reviewer may
then register the behaviour, but only with an independent basis such as the source
guard itself, and only for future runs. The registry discloses
`origin: post_observation` for such entries (V4-X01).

### Reconciling with V4-R01

- **V4-F12 ("EXECUTABLE AS AN EXPECTED REJECTION")**: rechecked at the frozen commit.
  The cited guard (`SparkTypeToType.java` 251-254) exists only in `spark/v4.2`, not in
  the v3.5, v4.0 or v4.1 modules. This harness runs `iceberg-spark-runtime-3.5`, so
  there is no pre-declared expectation for our client. F12 is **not** registered.
  The audit gets a correction entry. Its original text stays unedited, per its
  precedence rule.
- **V4-F10 / V4-F11** ("BLOCKED_CAPABILITY_UNKNOWN is wrong"): agreed and unchanged.
  They have no implementation and no SQL surface, so they are recorded as
  specified-not-implemented and kept out of the executed ledger. The new classifier
  never assigns them a verdict.

## Consequences

- Gate-level `runner/execute.py` already distinguishes `KNOWN_UNSUPPORTED` from
  `UNKNOWN` and issues `PASS_EXPECTED_REJECTION` / `FAIL_UNSAFE_REJECTION`. It did not
  share this root cause and is unchanged. It differs in two places, both left alone and
  disclosed: it folds a mix of supported and expected-rejection steps into
  `PASS_SUPPORTED`, and it grades an expected rejection that succeeds as
  `FAIL_COMPATIBILITY` where V4 grades it as drift.
- The V4 ledger can now contain FAIL_* verdicts, and `v4-slice` exits non-zero when it
  does. That is the framework working. The lane stays `is_pass: false`.
- Every graded step records `registry_sha256`, so a verdict can be traced to the exact
  expectations it was graded against.
