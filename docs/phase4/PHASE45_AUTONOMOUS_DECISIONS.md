# Phase 4.5 overnight run: decisions taken without the user

The user is unavailable until 2026-12-18 and asked that no question be asked: "If you
encounter any questions, go with your recommendation and record it." Each entry below is
reversible unless stated, and says how to reverse it.

| # | When | Decision | Why (recommendation) | How to reverse |
|---|---|---|---|---|
| A-45-1 | 12-17 22:20 | Stage 1 runs on the conservative policy (new client JVM per call), server-grouped order, 2 workers on isolated stacks | Pooled sessions are not validated (1 of 2 pool-vs-fresh comparisons differed); correctness before speed | Re-run with `--session-pool` after P04/P11 |
| A-45-2 | 12-17 23:34 | A run keeps the code it started with; harness defects found mid-run are fixed on the branch, the results they affect are **invalidated with their reason** and **rerun on the fixed code** in a dedicated rerun counted against the failure-investigation reserve | Every result traceable to one code version; the run's fingerprint refuses a resume on changed code by design | — |
| A-45-3 | 12-17 23:40 | RL-0124 (STREAM.read_rate on 1.10.x clients): record a **KNOWN_UNSUPPORTED** capability entry for STREAM.read_rate on clients 1.10.1 and 1.10.2 (all servers, all formats), basis = bytecode check (`SparkMicroBatchStream` lacks `SupportsTriggerAvailableNow` in 1.10.x, present in 1.11.0+) + Spark's AvailableNow wrapper behaviour; applied at the next regeneration, before any rerun | It was my recommendation when the user was asked; FAIL_CORRECTNESS misattributes a client capability gap; D9 requires the basis to be committed before the run, which this does. Labelled `autonomous, pending user review` | Delete the entry from `spec/capability/stream.json`, re-freeze, regenerate |
| A-45-4 | 12-17 23:40 | Budget continuation to 3,000 starts automatically after the 1,000 tier's stage 2 and harness fixes, via `bench plan-continue` (executed work counts; nothing repeated) | User instruction ("start what is left in the 3000 tiers") | Stop the workers; the store keeps every terminal result |

Later entries are appended as they are taken.
