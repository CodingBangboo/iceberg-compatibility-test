# Decisions needed

Questions I could not resolve from evidence, and assumptions I made to keep moving.
Nothing here is settled. Review and arbitrate; I will regenerate affected work.

Policy in force (user instruction, 2026-12-15): when something is genuinely ambiguous,
make the most defensible assumption, label it loudly, and proceed — rather than stopping.

**The one line I will not cross:** an assumption may decide *what gets built and run*,
but it will never produce a `PASS_SUPPORTED` verdict for Iceberg behaviour that has no
version-specific evidence. Those obligations stay `BLOCKED_CAPABILITY_UNKNOWN` in the
ledger while the surrounding work proceeds. Reporting unverified behaviour as supported
would invalidate the findings and is forbidden by the specification this project is
built on (`correctness_verdicts.json#/support_rule`).

---

## Open questions

### Q1 — `fixtures.json` "namespace" recipe is not executable through Spark

The recipe reads *"Create namespace n with owner=test"*, but Spark rejects it:

```
[UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY] owner is a reserved namespace property,
it will be set to the current user
```

MEASURED on client 1.10.1. `owner` is reserved by Spark and cannot be set by a user.
Any operation record or fixture depending on setting `owner` is unexecutable as written.

**Needs deciding:** correct the fixture recipe in the research package (it is an input
to 29 operation records that use the `namespace` fixture), or scope it to a non-Spark
producer. Proceeding meanwhile under assumption A2.

### Q2 — old client + new server: metadata tables rejected (CORRECTED, and a real finding)

**My first framing of this was too broad and is withdrawn.** I originally recorded it as
"the REST fixture rejects metadata-table identifiers". Re-testing across the matrix shows
it is a **client x server interaction**, not a property of the fixture.

MEASURED, same table, metadata-table read (`t.snapshots`):

| server | client 1.10.1 | client 1.12.0 |
|---|---|---|
| 1.10.1 | OK | OK |
| 1.12.0 | **REJECTED** | OK |

Rejection is `BadRequestException: Malformed request: {"message":"Suspicious Path Character"}`.
Verified on the failing cell that **ordinary operations are unaffected**: client 1.10.1
against server 1.12.0 created a namespace and table, inserted two rows and read back
`count(*) = 2`. Only metadata-table access fails.

This is an **old client + new server** incompatibility -- deck scenario 1, mission 1 --
scoped to metadata-table addressing. The rejection is returned *by the server*, so it is
server-observed evidence, not a client-local rejection.

**Likely mechanism, NOT yet confirmed:** the 1.10.1 client encodes the metadata-table
identifier into the REST path in a form that the newer Jetty bundled in the 1.12.0
open-api fixture rejects as an ambiguous path. Both servers here are our own builds from
release tags, so the Jetty version travels with the tag.

**Needs deciding:** (a) confirm the mechanism by capturing the actual request path from
each client, (b) establish whether this reproduces against a non-fixture catalog -- the
handover warns the Apache fixture "is a test implementation, not a proxy for all
commercial catalogs", so this may be a fixture-dependency issue rather than an Iceberg
protocol one, and (c) decide the verdict class: on current evidence it is
FAIL_COMPATIBILITY for the `META.*` family (16 inventory operations) on that cell, but
calling it that requires (b).

**Impact on the harness:** gate 8 therefore proves physical representation from
**object storage**, which is client-independent, rather than relying on metadata tables.

## Assumptions in force

| # | Assumption | Why | Affects | Reversible? |
|---|---|---|---|---|
| A2 | Gate 3 uses non-reserved namespace properties (`purpose`, `retention-note`) instead of `owner=test` | `owner` is reserved by Spark and cannot be set; the durability property under test is identical either way | gate 3 fixture; see Q1 | yes — swap keys if the recipe is corrected |
| A1 | Gate 2 counts as "largely met" although `doctor` inspects rows but not metadata | The metadata oracle is proven to work, just not wired in | status page gate 2 | yes — flagged to user, stricter reading is "partial" |
