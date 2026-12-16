# Start here

Entry point for any session picking this up cold — a fresh conversation, a compacted
continuation, or a different person. Read this file, then the four below, and continue.

**To resume in a new session, one line is enough:** *"Read HANDOVER.md and continue."*

## Read in this order (about four reads)

1. **`STATUS.md`** — where the project is. Derived from real data; regenerate with
   `.venv/bin/iceberg-compat status`.
2. **`WORKLOG.md`** — what happened per slice, and critically what was **MEASURED**.
   Trust these over any recollection; several were discovered the hard way.
3. **`DECISIONS.md`** — the durable decision register: approved user decisions with
   their rationale, superseded decisions, and unresolved technical evidence kept
   separate from unresolved user decisions.
4. **`resolved-lock.json`** — the exact pins everything runs on.

Then `adr/` for *why* a design choice was made. Do not re-derive a decision an ADR
already settles; if you disagree with one, add an addendum rather than silently
reversing it (ADR-0004 has an example of doing this correctly).

## Scope authority

The v0.6 deck in `docs/iceberg_compatibility_research_v0.6/deck/` governs scope. The
research package elaborates it. Any disagreement resolves **in favour of the deck**, and
must be reported rather than silently interpreted as a scope change.

Two approved missions only: cross-version compatibility, and stateful upgrade
compatibility. Two independent version axes only: Iceberg client release and Iceberg
catalog server release. Everything else is pinned supporting infrastructure, never a
matrix axis.

## Working rules

- **Branch is `ai_main`.** Never commit or push to `main`; the user reviews and merges.
- **Per slice:** work → `scripts/check.sh` → append to `WORKLOG.md` → commit → push.
  Leave the tree green at every commit, so any commit is a valid resume point.
- **Never read the big spec files whole.** `spec/phase1/operations.json` is ~1 MB and
  `spec/phase2/scenario_catalog.json` ~1.8 MB. Query them with small scripts that print
  only what is needed.
- **Background long builds**, read only the log tail. Catalog server builds take ~3 min each.
- **Ambiguity policy (user instruction):** make the most defensible assumption, label it
  **ASSUMED**, log it in `DECISIONS.md`, and proceed. Do not stop.
  **The boundary:** an assumption may decide what gets built and run, but never produces
  a `PASS_SUPPORTED` verdict for Iceberg behaviour lacking version-specific evidence —
  those stay `BLOCKED_CAPABILITY_UNKNOWN`.
- **Never** merge to main, force-push, delete branches or volumes, or run
  `docker system prune` (it would destroy unrelated projects on this machine).

## Invariants the tests enforce — do not weaken them

- A blocked pin can never be executable; a blocked V4 gate can never be a pass.
- No floating image tags; every image digest-pinned, `platform: linux/amd64`. This
  covers **Dockerfile `FROM` lines too** — the rule was enforced only on the lockfile
  until a reproducibility audit found our own base images floating.
- Exactly **two** version axes: Iceberg client release and Iceberg catalog server
  release. The `control` profile's extra catalogs are pinned infrastructure, never
  axes; the census stays at 64 configuration cells.
- A verdict and its attribution are separate. Learning that a failure is caused by the
  test fixture explains it; it never turns the cell into a pass.
- Executed-obligation counts stay zero until a real coverage ledger exists.
- Row comparison is a typed multiset: duplicates count, and **a missing key is not a
  null value**. Always pass `map('ignoreNullFields','false')` to `to_json`.

If a change requires weakening one of these, that is a signal the change is wrong, or a
question for `DECISIONS.md` — not a test to relax.

## Environment

- macOS **arm64**; all images pinned to `linux/amd64`, so they run emulated. Disclosed in
  every run manifest.
- Harness needs Python 3.11+ (`uv venv --python 3.11 .venv`); system Python is 3.9.
- `gh` is authenticated. Network needed for Maven Central, Docker Hub, github.com.
- Client jars (~430 MB) are gitignored; restore with `iceberg-compat fetch-jars`.
- Catalog server images are local only; rebuild with `scripts/build_server_images.sh`.
  `iceberg-compat provenance` checks every dependency still has a pinned route back
  from committed state, and `scripts/verify_rebuild.sh <release>` proves one for real.
- A native-arm64 CONTROL lane is possible on this host and has reproduced gate 8
  assertion for assertion; see README. Control, not a third axis.
- Two extra catalogs are available for controls, off by default:
  `cd infra/compose && COMPOSE_PROFILES=control docker compose up -d` adds a second
  Apache fixture release (`rest-b`, port 8182) and a second REST *implementation*
  (`control-catalog`, port 8183), both on the same Postgres. See ADR-0006.

## Current position

**Phase 3 complete** (2026-12-15): all ten gates met, 16/16 WG tests pass. Gate 10's
"clean machine" was narrowed by user decision D8 — kernel, daemon and hardware are out
of scope. Still open, not Phase 3 criteria: the four V4 features the Java fixture helper
cannot reach (T3), and review sign-off on the "closed pending review" research gaps.
See `STATUS.md` for live gate status. Phase 4 (expansion to the 342 operation candidates) has not begun
and is not expected to.
