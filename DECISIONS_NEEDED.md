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

_(none yet)_

## Assumptions in force

| # | Assumption | Why | Affects | Reversible? |
|---|---|---|---|---|
| A1 | Gate 2 counts as "largely met" although `doctor` inspects rows but not metadata | The metadata oracle is proven to work, just not wired in | status page gate 2 | yes — flagged to user, stricter reading is "partial" |
