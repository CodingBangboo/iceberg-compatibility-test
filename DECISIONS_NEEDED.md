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

### Q2 — the REST fixture rejects metadata-table and ref-suffix identifiers

MEASURED on server 1.12.0 (our build from the release tag), client 1.10.1:

```
SELECT ... FROM gate4.t VERSION AS OF 'pre_upgrade'   -> works, 2 rows
SELECT ... FROM gate4.t.tag_pre_upgrade               -> BadRequestException
SELECT ... FROM gate4.t.refs                          -> BadRequestException
     Malformed request: {"message":"Suspicious Path Character"}
```

Jetty, inside the Apache REST test fixture, rejects the identifier at the HTTP layer
before Iceberg parses it. The client then cannot parse the reply either, because the
body is not a valid Iceberg `ErrorResponse` ("Cannot parse missing field: error").

**Why it matters:** this plausibly blocks the whole `META.*` family (16 operations in the
inventory) and any `tag_`/`branch_` suffix addressing, against this catalog. The
handover already warns that the "Apache fixture is a test implementation, not a proxy
for all commercial catalogs", so this may be a fixture limitation rather than an Iceberg
one -- that distinction is exactly what needs deciding.

**Needs deciding:** (a) confirm whether this reproduces on the *published* fixture image
and on another catalog implementation, (b) decide whether `META.*` obligations are
BLOCKED_FIXTURE against this server or genuinely NOT_APPLICABLE, and (c) whether a
Jetty configuration flag makes it addressable. Not worked around in code: gate 4 and the
planner now use `VERSION AS OF`, which is the documented form and works.

## Assumptions in force

| # | Assumption | Why | Affects | Reversible? |
|---|---|---|---|---|
| A2 | Gate 3 uses non-reserved namespace properties (`purpose`, `retention-note`) instead of `owner=test` | `owner` is reserved by Spark and cannot be set; the durability property under test is identical either way | gate 3 fixture; see Q1 | yes — swap keys if the recipe is corrected |
| A1 | Gate 2 counts as "largely met" although `doctor` inspects rows but not metadata | The metadata oracle is proven to work, just not wired in | status page gate 2 | yes — flagged to user, stricter reading is "partial" |
