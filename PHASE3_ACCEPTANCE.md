# Phase 3 acceptance report

**Date:** 2026-12-15 · **Branch:** `ai_main` · **Deck revision:** v0.6

Reports against the Phase 3 acceptance criteria. Written to the standing constraint:

> "Do not declare Phase 3 complete unless the required acceptance criteria are
> satisfied, or explicitly report which mandatory requirements remain unresolved."

---

## 1. Verdict

**Phase 3 is complete.** All ten gates are met. Gate 10's "clean machine" was narrowed
by user decision D8 (DECISIONS.md, 2026-12-15): kernel, Docker daemon and physical
hardware are not Iceberg or catalog-server variables and are out of scope (see §3). The
additional gates are met, all 16 WG acceptance tests pass, and the five V4 experimental
requirements are discharged.

**Two mandatory requirements remain unresolved and are named in §7.** None of them is
a Phase 3 acceptance criterion; each is recorded as a retained obligation with
reproducible evidence rather than closed.

**This is framework acceptance, not Iceberg compatibility success.** The two are
different claims and are never merged. The framework passing its gates says the
instrument works. What the instrument *measured* is in §6, and it includes two genuine
Iceberg compatibility failures.

---

## 2. The ten Phase 3 acceptance gates

All **met**. Each carries evidence whose existence is checked, so a claim cannot outlive
its proof.

| # | Gate | Evidence summary |
|---|---|---|
| 1 | Spec validation | 342 operations registered with explicit adapter readiness, 64-cell census and 96 directed edges before gating. Negative validation demonstrated: a duplicate operation id, unknown fixture, missing source and unknown interaction reference each **fail** validation against a corrupted temp copy |
| 2 | Version independence | 4 combinations (both diagonals, both mismatch directions) attested with rows **and** an independent metadata oracle reading object storage; no floating tags |
| 3 | Persistence | 18 durability checks pass on 1.10.1 and 1.12.0 across a same-pin server recreate, verified **before** mutation; empty-volume negative control correctly fails |
| 4 | Server-only upgrade | Both session lanes pass with the client pinned. One Spark application spans the replacement (same application id), historical read via a pre-upgrade tag, uniquely marked append |
| 5 | Upgrade extensions | 10 generated paths: client upgrade/rollback, guarded server rollback, round trip with and without intervening writes, both mixed orders, two placement variants, format-upgrade-then-rollback. All four directions executed |
| 6 | Spark cross-version interactions | Two **simultaneously live** Spark sessions on different client releases sharing one table, distinct application ids, actor provenance on every observation. Zero transitions: alternation is not a binary replacement |
| 7 | Operation granularity | Eight representative behaviours with targeted assertions, each mapped to a real inventory `operation_id` and reserved `test_id`. Both mutation tests detect their **specific** assertion |
| 8 | Physical state coverage | All three delete representations proven **from object storage**, which no client can misreport: V2 position delete (`-deletes.parquet`), V3 deletion vector (`-deletes.puffin`) and equality delete (manifest content `EQUALITY_DELETES`), the last written by the pinned Java fixture helper |
| 9 | Failure semantics | Six cases including response loss after a server-observed commit reconciling COMMITTED with no duplicate and no blind retry |
| 10 | Reproducibility | **Met** (scope per D8). Deterministic plan generation under reordered inputs, byte-identical lockfile, credential redaction, and a **failing** case replayed to the same FAIL_CORRECTNESS verdict — in an isolated Compose project on this host. Kernel, daemon and hardware are not varied, and by D8 need not be |

### Additional gates

| Gate | Status |
|---|---|
| Required restart controls (`TPL.SERVER-RESTART`, `TPL.CLIENT-RESTART`) | met — both contribute **zero** transitions |
| Aggregated report | met — canonical verdicts projected onto display buckets without a competing enum; planned / executable / executed kept strictly separate |
| Real V4 experimental | met — stable **and** pinned-main lanes exercised (§5) |
| Synthetic future-format extensibility | met — a format arrives as data plus adapters, with no core edit |

**Test suite:** run `scripts/check.sh`. The count is deliberately not written down
here — a hand-maintained number has drifted in this project three separate times
(durability check counts, the status-page gate counter, and this line), and each time
the stale figure was discovered by accident rather than by a check.

---

## 3. Workload generation acceptance (WG-01 … WG-15)

**16 PASS.**

**WG-14 (replay and stable IDs) — PASS, under the scope set by D8.** Shuffled adapter
and inventory order yield identical output; placement, order and session each change
the ID as required. Replay runs in an isolated Compose project with its own containers,
network and named volumes, on this host; the limitation is recorded in every
reproduction manifest. Reconstruction from committed state and CPU-architecture
independence were demonstrated separately (U3a, U3b in §7).

**Gate 10 and WG-14 were previously PARTIAL** because "clean machine" was read
literally, as a different kernel, Docker daemon and hardware. The user ruled (D8) that
none of those is an Iceberg or catalog variable, so neither is required. What was not
done is also stated plainly: the failing-case replay was not run from a fresh clone on
another machine.

---

## 4. Required controls and census integrity

- **Both required controls implemented** and recorded as `transitions: 0`. Counting a
  restart as an upgrade would inflate the transition denominators.
- **Census held exactly:** 64 configuration cells (4 clients × 4 servers × 4 formats),
  96 directed edges, 24 per direction, 384 edge-format cells. Verified unchanged after
  the pinned-main artifacts were registered — they live **outside** `axes` precisely so
  a fifth release cannot silently inflate the census or mix a draft format into adopted
  denominators.
- **Two independent version axes only.** Supporting infrastructure is a
  `dependency_lock`, never a third axis.
- **No floating references.** Every pin is a digest, a release tag or a commit SHA. The
  pinned-main build fails closed if the resolved HEAD does not match the requested ref.

---

## 5. V4 experimental requirements

| Req | Status | Evidence |
|---|---|---|
| V4-R01 feature audit | **DONE** | `v4/V4-R01-feature-audit.json` — 14 features classified at frozen commit `3c9c63e64aea`. Carries its own caveat that it is a **static source audit, not execution evidence** |
| V4-R02 pinned artifacts | **DONE** | Client jars and catalog server image built from that commit, sha256-attested. ADR-0005 supersedes ADR-0004's deferral |
| V4-R03 registry extension | **DONE** | Operation, fixture and oracle registries carry format 4; the synthetic-format test proves extension needs no core edit |
| V4-R04 execution | **DONE** | 16 cases: all three workload modes, all four transition directions (2 each), stable/stable, main/main and both stable↔main cross-version combinations |
| V4-R05 separate ledger | **DONE** | `v4/V4-R05-experimental-ledger.json`, structurally separate so V4 results cannot be totalled into adopted V1–V3 figures |

**V4 ledger:** 16 cases — 11 `PASS_SUPPORTED`, 5 `BLOCKED_CAPABILITY_UNKNOWN`, no
aggregate pass. `format/spec.md` line 29: *"Version 4 is under active development and
has not been formally adopted."* Nothing in this lane is a pass, however its artifacts
resolve; `assert_no_blocked_pass()` enforces that in code regardless of lane status.

---

## 6. What the instrument measured

Full write-ups with controls in `findings/README.md`. Finding these is the framework
working correctly; none was suppressed to make a gate pass.

| # | Finding | Classification |
|---|---|---|
| F-01 | Old client + new server: **all 16** inventory `META.*` operations rejected, each executed (six in the first run; scope corrected after review 2026-12-16). Jetty 12.1.13 rejects the REST spec's default `%1F` namespace separator before Iceberg sees the request; server 1.12.0 advertises a `%2E` override that only newer clients honour | **FAIL_COMPATIBILITY**, scoped to the 16 executed `META.*` operations on client 1.10.1 × server 1.12.0, this catalog. Mechanism proven by two independent discriminators |
| F-V4-02 | Client rollback at format 4 makes previously written data unreadable: 1.10.1 cannot read a v4 table written by 1.12.0 | **Genuine backward incompatibility**, scoped to format 4. Controlled: both baselines and the upgrade direction pass; only the writer varies |
| F-V4-01 | At format 4, 1.12.0 writes Parquet **leaf** manifests, 1.10.1 writes Avro, main writes a Parquet root-manifest tree | Measured difference, **not** a failure. **Corrects our own V4-R01 audit** |
| F-V4-04 | `UPDATE` at format 4 is rejected on main (`Cannot remove data files in v4`) but **works** on stable 1.12.0 | Expected unsupported behaviour; the new v4 write path is currently less capable than the legacy one |
| F-V4-03 | New client + old server at format 4 returns HTTP 500, surfacing as `CommitStateUnknownException` — the caller cannot tell whether the commit landed | Observation; the incompatibility is expected, the indeterminate failure mode is the point |
| F-02 | All three delete representations — position, deletion vector, equality — are physically distinguishable from object storage. Spark *applies* an equality delete correctly although it cannot write one | Confirms `CAP-V3-POSITION` |
| F-03 | Metadata-delete vs merge-on-read delete depends on file layout, not SQL | Fixture design consequence |
| F-04 | `main` packages the REST fixture differently from the release tags | Build finding, recorded in ADR-0005 |

**Classification discipline held throughout.** Genuine incompatibilities, expected
unsupported behaviour, fixture limitations and harness defects are kept apart; the
`BLOCKED_*` verdicts in §5 are not failures, and the failures in this table are not
framework defects.

---

## 7. Mandatory requirements that remain unresolved

Named explicitly, as required. **None is a Phase 3 acceptance criterion.**

| # | Unresolved | Why it is not closed | Status |
|---|---|---|---|
| U1 | **Operation adapter coverage is 14 of 342** | The planner registers all 342 with explicit readiness: 14 `READY`, 328 `NO_ADAPTER`, never silently skipped. Building the remaining 328 is **Phase 4**, which the user scoped out | Phase 4 |
| U2 | **Four V4 features the Java fixture helper could not reach** (V4-F02 rejection path, F03, F07, F09) | The helper was built and closed G07, but not these: F02 needs `TableMetadata.addSnapshot`, which is not public API, and F03/F07/F09 have no public writer at any audited ref. Recorded as `BLOCKED_CAPABILITY_UNKNOWN` rather than proxied with a weak test | `BLOCKED_TECHNICAL` |
| U3a | **Reconstruction from committed state** (WG-14) | Was bundled with U3b below, which overstated the blocker: this half needs no second machine. `iceberg-compat provenance` classifies all 20 dependencies into pinned reconstruction routes and fails if any has none. It **found a real defect** — the Dockerfiles that build our catalog server images used floating base-image tags, so the no-floating-tags rule was enforced on the lockfile but not where it most mattered. Pinned by index digest, with a guard test that now covers `FROM` lines. Proven empirically too: `scripts/verify_rebuild.sh 1.12.0` rebuilt the catalog server image from committed sources with `--no-cache` (165s, versus 18s when the first version of that script silently reused the layer cache and proved nothing), resolving the same upstream commit `212aa894` and serving `/v1/config`. Repeated with `COLD_DEPS=1` (174s), which gives the build a fresh, empty Gradle cache id rather than deleting the shared one — `docker buildx prune` and `docker system prune` are forbidden here because they destroy other projects' state. The cold mount re-downloaded to exactly the same 1.146 GB, and the script now fails if the Gradle distribution download is absent from the log, since a warm mount would not fetch it | **CLOSED** |
| U3b | **CPU-architecture independence** (WG-14) | Was folded into "needs a second machine", which was wrong for the third time in this project: the host is arm64, so running the stack *natively* is a genuine second architecture. Every pinned image publishes arm64, and the catalog server builds pure bytecode on `$BUILDPLATFORM` with an arm64-capable runtime base. An isolated native-arm64 lane (`aarch64` containers, versus `x86_64` emulated in the attested lane) ran gate 8: **3 cases and 22 assertions identical**, all three delete representations proven on both | **CLOSED** |
| U3c | **Kernel, Docker daemon and physical hardware** (WG-14) | The genuinely irreducible residual, and much narrower than "clean machine" implied: every container here shares one Docker Desktop Linux VM, so the kernel and daemon cannot be varied locally. None of the three is an Iceberg or catalog-server variable | **WITHDRAWN** — out of scope by user decision D8 |

### Closed since this report was first written

- **T1a — does F-01 reproduce against a REST catalog other than the Apache fixture?**
  **Resolved: it does not.** This was previously listed as blocked on infrastructure we
  did not have; that was wrong, and the correction is worth recording. It needed a
  second *process*, not a second machine. A second, independent REST implementation
  (Lakekeeper 0.9.3, Rust/axum) now runs digest-pinned on the same Postgres container
  under the `control` Compose profile, and serves client 1.10.1 all sixteen `META.*` operations
  over the identical `%1F` request. F-01's *verdict* is unchanged — the cell genuinely
  fails — but its *attribution* is now the Apache fixture's embedded Jetty rather than
  the Iceberg REST protocol, and the finding is stated no more widely than that.
  See ADR-0006.
- **G07 equality-delete fixture** — **closed.** The pinned Java fixture helper writes a
  genuine equality delete against the same checksum-attested client jars as the client
  axis, so gate 8 now proves all three delete representations.

### Related, and deliberately not closed

- **V4-F13 — does v4 prohibit new equality deletes?** No stable tag enforces it and
  main's v4 writer never mentions equality deletes, but a precondition class outside the
  audit's scope could. **Deliberately left unclassified** rather than guessed.
- **V4-F10 (vector type), V4-F11 (constraints)** — specified in `format/spec.md` with no
  implementing code at any audited ref. A fact about Iceberg's development state, **not**
  a gap in our coverage, and explicitly not `BLOCKED_CAPABILITY_UNKNOWN`.

---

## 8. Decisions and corrections

- **Decision register:** `DECISIONS.md`. Open user decisions: **none**. Unresolved
  technical evidence is tracked separately, because conflating the two is what produced
  stale records earlier in this project.
- **ADR-0005** supersedes **ADR-0004**; ADR-0004's reasoning is preserved unedited, per
  the standing constraint against rewriting decision history.
- **ADR-0006** amends **ADR-0002**: two independent catalog controls on the shared
  Postgres, behind an opt-in Compose profile and explicitly not version axes. This
  resolved T1a and separated F-01's *attribution* from its *verdict* — the cell still
  fails; what changed is how widely the failure may be stated.
- **One correction to the research package**, recorded in `PACKAGE_CORRECTIONS.md` C1:
  the `namespace` fixture's `owner=test` recipe was unexecutable (Spark reserves
  `owner`). Applied atomically across source, both mirrors and both indexes; all 14
  package checks and 23 provenance checks pass; 37 fixtures and all 29 dependent
  operation ids unchanged.

---

## 9. Harness defects found and fixed during this phase

Listed because the pattern matters more than the individual bugs: **every one was a test
that passed without testing anything.** All were caught by assertions, not by review.

| Defect | How it hid |
|---|---|
| Reachability oracle walked only `manifest-list`; a v4 snapshot carries `root-manifest` | Checked zero pointers and passed, on **every** v4 table. Now walks the union, plus a `reachability_was_not_vacuous` guard |
| Transition assertions compared only rows | An errored command produced `actual=[]`, indistinguishable from a read returning nothing. **Two cases were misreported as FAIL_COMPATIBILITY.** Errors and wrong data are now separate verdicts |
| `stderr[-1500:]` on a Java stack trace | Captured twenty frames of SparkSubmit plumbing and discarded the cause at the top. Now extracts exception messages |
| Q2 server probe addressed a path the client never sends | Produced a confident "no discrimination" from an experiment that tested nothing. Now derived from the captured stack trace |
| `assert_no_blocked_pass` only fired when the lane was blocked | Would have switched itself off at the moment V4 became executable. Now unconditional |
| `iter_blockers` read only the lane status | Resolving the artifacts would have dropped the per-feature blockers, letting artifact resolution read as feature coverage |
| Vacuous 0/0 oracle, mutation-test false positive, untested response-loss timer | Earlier instances of the same family, fixed previously |

---

## 10. What is **not** claimed

- Not that Iceberg is compatible across versions. Two genuine compatibility failures were
  found and are reported in §6.
- Not that the 342-operation inventory has been executed. 14 operations have adapters;
  the rest are registered as `NO_ADAPTER`. That is Phase 4.
- Not that V4 is supported. It is an unadopted draft format, its lane has no aggregate
  pass, and its results are never averaged into adopted figures.
- Not that F-01 affects catalogs beyond the Apache REST test fixture. Unresolved, and
  the verdict is scoped to what was measured.
- Not that replay was run on a second machine. It ran in an isolated Compose project
  on this host; kernel, daemon and hardware were never varied (out of scope, D8).
- Not that the static V4 feature audit is execution evidence. It says so itself, and
  execution has already corrected it once (F-V4-01).
