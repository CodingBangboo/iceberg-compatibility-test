# Phase 3 step 0 — completion record

**Run:** `run-20261215T040552Z` · **Date:** 2026-12-15 · **Platform:** `linux/amd64` on an arm64 host (emulated, disclosed)

Delivered: the Quickstart gate, resolution and attestation of every release pin, and a
runnable Compose stack. **No compatibility test was executed and no compatibility result
exists.**

## Results

| Item | Outcome |
|---|---|
| Quickstart gate | **ran and inspected** → `quickstart/INSPECTION.md` |
| Iceberg client releases | **4/4 resolved**, every jar sha512-verified |
| Catalog server releases | **4/4 resolved**, each built from its release tag with an attested commit |
| Supporting infrastructure | 3/3 digest-pinned to `linux/amd64` |
| V4 experimental lane | **BLOCKED_ARTIFACT**, commit frozen, recipe recorded — *not a pass* |
| Attested combinations | **4/4** — both diagonals + both mismatch directions |
| Durability spot-check | catalog survives same-pin server recreate |
| Tests | 43 passed |

### Resolved pins

| Role | Release | Identity |
|---|---|---|
| client | 1.10.1 / 1.10.2 / 1.11.0 / 1.12.0 | `iceberg-spark-runtime-3.5_2.12` + `iceberg-aws-bundle`, sha512-verified (~110 MB each) |
| server | 1.10.1 | built from `apache-iceberg-1.10.1` @ `ccb8bc43` (148 s) |
| server | 1.10.2 | built from `apache-iceberg-1.10.2` @ `57396d62` (182 s) |
| server | 1.11.0 | built from `apache-iceberg-1.11.0` @ `6976e020` (153 s) |
| server | 1.12.0 | built from `apache-iceberg-1.12.0` @ `212aa894` (187 s) |
| spark | 3.5.10 / Scala 2.12 / Java 17 | `apache/spark@sha256:441bae46…` |
| object store | rustfs 1.0.0 | `rustfs/rustfs@sha256:ba0a1b53…` |
| catalog DB | postgres 17.12-alpine | `postgres@sha256:a47ffc11…` |

### Attestation

All four combinations started, reported their effective runtime, and reproduced the `base`
fixture exactly — 4 typed rows across 2 commits at an explicitly selected V2, including the
`NULL` — compared against an independently computed expected model.

| client | server | effective runtime | rows | attested |
|---|---|---|---|---|
| 1.10.1 | 1.10.1 | 1.10.1 | 4/4 | yes |
| 1.12.0 | 1.12.0 | 1.12.0 | 4/4 | yes |
| 1.10.1 | 1.12.0 | 1.10.1 | 4/4 | yes |
| 1.12.0 | 1.10.1 | 1.12.0 | 4/4 | yes |

The effective-runtime column differing with `ICEBERG_CLIENT_VERSION` is the evidence that
the client axis is real rather than nominal.

## What the gate found

1. **The widely-linked Quickstart compose is stale and unusable on a clean machine.** The
   `databricks/docker-spark-iceberg` mirror still references `minio/minio` and `minio/mc`,
   which no longer exist on Docker Hub (`quay.io/minio/*` requires auth). It appeared to work
   here only from a stale local image cache. The authority is
   `apache/iceberg @ site/docs/spark-quickstart.md` (`8b08b9e`), which now uses **RustFS**.
2. **`tabulario/spark-iceberg` cannot be the client actor.** It bakes Iceberg **1.8.1** into
   `$SPARK_HOME/jars` — below the approved 1.10.1 floor — so a bundled runtime would silently
   win over any requested version.
3. **The fixture's default backend cannot support an upgrade claim.** `CATALOG_URI` is
   `jdbc:sqlite:/tmp/iceberg_catalog.db` with no volume. Measured: recreating the container at
   the *same* image returned `TABLE_OR_VIEW_NOT_FOUND` while the data files remained in the
   warehouse, orphaned.
4. **Three quarters of the server axis does not exist as a published artifact.**
   `apache/iceberg-rest-fixture` publishes only up to 1.10.1. Resolved by building each release
   from its tag ([ADR-0002](../../adr/0002-catalog-server-and-backend.md)).
5. **The fixture ships no Postgres driver** and its entrypoint has no classpath extension point,
   so Postgres required an image we build ourselves.
6. **Floating tags move daily.** `apache/iceberg-rest-fixture:latest` was rebuilt the same day
   it was pulled; with no `platform:` key every image silently resolved to arm64.

## Correctness trap caught by the oracle

The first attestation **failed** with 4/4 rows returned. Spark's `to_json` omits null fields,
so `(2,a,20,NULL)` came back as `{"id":2,"p":"a","v":20}` — `note` absent, not null. The oracle
refused to equate *missing* with *null*, which is exactly the distinction
`SCENARIO_SPECIFICATION.md` section 3 requires. Fixed in the adapter
(`ignoreNullFields=false`), with three regression tests added. Had the oracle been written more
loosely, this would have silently passed — and every later null-related verdict would have been
unreliable.

## Verification performed

| Check | Result |
|---|---|
| `validate_package.py` | 14/14 PASS, unchanged |
| spec provenance (23 files vs handover SHA-256 index) | PASS |
| drift detection (one byte mutated in `spec/scope.json`) | correctly FAILS, exit 1 |
| lockfile determinism (two independent runs) | byte-identical |
| `resolve` exit code with blockers | 3 |
| blocked-path demonstration | `artifacts/run-blocked-demo/` |
| `pytest tests` | 43 passed |
| teardown | 0 containers, 0 volumes; no global prune |

## Explicitly NOT established

- **No compatibility result.** Attestation proves a pin works, not that a release pair is
  compatible. No cell of the coverage matrix is filled.
- **No V4 result.** No `format-version=4` table was created. Gate is BLOCKED.
- **No upgrade result.** Transitions are not implemented.
- The durability spot-check is **not** acceptance gate 3: it omits namespace properties, table
  UUID and snapshot-history preservation, and the deliberate empty-volume test that must fail.
- Gate 1 is reused, not reimplemented. Gate 2 is partly exercised. Gates 3–10 are open.
- Only format V2 was exercised. V1/V3 obligations are registered but unexercised.
- The 64 configuration and 384 directed-edge obligations are **registered**, which is not
  executable, executed, or passed.

## Next

Acceptance gate 3 in full — same-pin server remove/recreate with UUID, namespace properties and
snapshot history preserved, plus the deliberate empty-volume harness test that *must* fail —
then the planner with its 64/384 set-equality tests and the EX.002 / EX.012 trace reproductions.
