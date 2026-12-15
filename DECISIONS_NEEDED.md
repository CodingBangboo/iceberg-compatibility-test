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

## Assumptions in force

| # | Assumption | Why | Affects | Reversible? |
|---|---|---|---|---|
| A2 | Gate 3 uses non-reserved namespace properties (`purpose`, `retention-note`) instead of `owner=test` | `owner` is reserved by Spark and cannot be set; the durability property under test is identical either way | gate 3 fixture; see Q1 | yes — swap keys if the recipe is corrected |
| A1 | Gate 2 counts as "largely met" although `doctor` inspects rows but not metadata | The metadata oracle is proven to work, just not wired in | status page gate 2 | yes — flagged to user, stricter reading is "partial" |
