# ADR-0008 — One verdict classifier for every suite

- **Status:** accepted
- **Date:** 2026-12-16
- **Amends:** ADR-0007 "Consequences" (which left `runner/execute.py` on its own rules).
  ADR-0007 is not edited.
- Decision register: `DECISIONS.md` D10. Code: `runner/v4_verdicts.py` (classifier),
  `runner/execute.py`, `runner/expected_rejections.py`, `runner/reconciliation.py`.
  Registry: `spec/expected_rejections/<family>.json`. Ledger: RL-0001, RL-0004,
  RL-0006, RL-0017 in `spec/reconciliation/correction_ledger.json`.

## Context

ADR-0007 fixed the V4 lane's verdicts and recorded two places where gate-level
`execute.py` graded differently, leaving them alone because they had a different root
cause. Phase 4 changes that premise: every Atomic, Stateful and Dynamic suite runs
through `execute.py`, so two grading rules would give one verdict two meanings
(`docs/phase4/PLAN.md`, open item O1). Auditing `execute.py` found more than the two
disclosed differences:

1. a case mixing `PASS_SUPPORTED` and `PASS_EXPECTED_REJECTION` folded to `PASS_SUPPORTED`;
2. an expected rejection that succeeded was `FAIL_COMPATIBILITY`, where the spec calls
   it capability-ledger drift to be verified before grading;
3. **any** rejection of a structurally negative or KNOWN_UNSUPPORTED step was
   `PASS_EXPECTED_REJECTION`, with no registered exception type or message, against
   D9 rule 1;
4. the no-forbidden-mutation check compared rows only, so a rejection that committed a
   snapshot without changing visible rows would have passed;
5. a step with no adapter was `NOT_APPLICABLE`, and the V4 `fold` ignored `NOT_RUN`,
   so a partial case could fold to a pass.

## Decision

`execute.py` grades every operation with `v4_verdicts.classify_step` and every case with
`v4_verdicts.fold`. The module keeps its historical name.

- **The planner's claim is an input, not a verdict.** `classify_step(claimed=...)`:
  `None` is the V4 path, byte-identical to ADR-0007. `supported` means recorded
  capability evidence said SUPPORTED; a rejection then contradicts evidence and is
  `FAIL_COMPATIBILITY` after the same mutation, unknown-commit and contract checks.
  `rejection` means the planner expected a rejection. It never yields
  `PASS_EXPECTED_REJECTION` on its own; a success is drift, as for a registered
  expectation.
- **Expectations for adopted formats** live in `spec/expected_rejections/<family>.json`,
  one file per inventory category, under the V4 rules: an independent basis, exact
  exception type and message, committed at HEAD when the run starts (otherwise
  nothing is expected), and never relabelling an earlier run. The loader also refuses
  an operation that is not in the inventory or not in the file's family. The V4
  registry stays where it is, because its path and sha256 are bound into the V4 ledger.
- **A rejection is graded from independent state.** The catalog DB row, metadata.json
  and an object listing come before and after every operation
  (`runner/reconciliation.py`, moved verbatim from `v4_slice`).
- **A partial case is never a pass.** `NOT_RUN` outranks every pass in `fold`, and a
  no-adapter step is `NOT_RUN`. No committed V4 case changes verdict.

## Consequences

- The Phase 3 gate 7 MERGE result (`PASS_EXPECTED_REJECTION` on an exit code) is not
  relabelled (RL-0005). Phase 4 re-measures `MERGE.duplicate_source` through
  `execute.py` against `ER-MERGE-001`.
- Format-floor rejections (for example a merge-on-read DELETE on V1) now grade
  `BLOCKED_CAPABILITY_UNKNOWN` until a family registers the path Spark actually takes
  (RL-0014). That is less favourable, and correct.
- Every operation step pays two commit-state captures. Phase 4.5 may optimise how they
  are taken, but not whether they are taken.
