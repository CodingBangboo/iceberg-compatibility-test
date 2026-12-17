# Iceberg compatibility test framework

Tests whether Apache Iceberg **clients and catalog servers running different releases**
can correctly execute each supported operation, and whether existing clients keep working
correctly against existing tables **after the catalog server is upgraded**.

Those are the two approved missions. Scope authority is the v0.6 deck in
[`docs/iceberg_compatibility_research_v0.6/deck/`](docs/iceberg_compatibility_research_v0.6/deck/);
the research package elaborates it, and any disagreement resolves in favour of the deck.

![The two missions: cross-version compatibility and stateful upgrade compatibility](docs/images/deck/02-missions.png)

*The two missions (deck p. 2). All diagrams in this README are pages of the v0.6 deck, [`docs/iceberg_compatibility_framework_plan_v0.6.pdf`](docs/iceberg_compatibility_framework_plan_v0.6.pdf).*

> **Status: Phase 3, step 0.** Release pins are resolved and attested and the stack runs.
> **No compatibility test has been executed and no compatibility result exists.** The
> planner, the operation registry and the independent oracle library are not built yet.
> See [What this does and does not establish](#what-this-does-and-does-not-establish).

## What it is

The same shape as the [official Spark Quickstart](https://iceberg.apache.org/spark-quickstart/) —
a Spark client, a REST catalog, an S3-compatible warehouse — with the three things that
Quickstart cannot provide, each change driven by something we measured:

![System under test: an Iceberg client and a catalog server, each versioned, over controlled infrastructure](docs/images/deck/04-system-under-test.png)

*Only the client and the catalog server are release axes; Spark, object storage and the catalog database are controlled infrastructure (deck p. 4).*


| | Quickstart | Here |
|---|---|---|
| Iceberg **client** release | baked into the image (1.8.1, below the 1.10.1 floor) | `ICEBERG_CLIENT_VERSION`, verified jars |
| Iceberg **server** release | one floating tag | `ICEBERG_SERVER_IMAGE`, pinned per release |
| Catalog state | SQLite in `/tmp`, no volume — **lost on container recreate** | Postgres on a named volume |
| Image identity | floating tags, arch by accident | every image digest-pinned, `linux/amd64` explicit |

The evidence for each row is in
[`artifacts/<run-id>/quickstart/INSPECTION.md`](artifacts/).

### How the framework is built

![Framework architecture: spec and lockfile feed the planner, the scenario executor runs plans through adapters and independent oracles](docs/images/deck/18-framework-architecture.png)

*A data-driven planner and a stateful executor: one operation implementation serves every version binding and history (deck p. 18).*

## How tests are generated

Every operation in the inventory is exercised in three modes: alone (Atomic), as part of
an ordered history on one table at fixed releases (Stateful), and with client or server
binaries replaced between operations while the table persists (Dynamic).

![Three execution modes: atomic, stateful and dynamic](docs/images/deck/12-execution-modes.png)

*Three ways to exercise the same operation inventory (deck p. 12).*

![Generation algorithm: release manifest and operation inventory combine into bounded workloads and directed release paths](docs/images/deck/08-generation-algorithm.png)

*Workloads and release paths are generated together; every obligation is registered before any capability gating (deck p. 8).*

![Transition enumeration: client and server can each upgrade or roll back; the table state is preserved](docs/images/deck/13-transition-enumeration.png)

*Each directed edge (server or client, upgrade or rollback, adjacent or skip) can be placed between workload operations (deck p. 13).*

## How a result is judged

![Correctness: an operation is compared against expected data, metadata, transaction and durability outcomes before a verdict](docs/images/deck/19-correctness.png)

*An operation must behave as expected, not merely return successfully. A safe, registered rejection can pass a test but never establishes feature support (deck p. 19).*

## Requirements

- Docker with Compose v2 (tested: Docker 28.5.1, Compose 2.40.2)
- **~8 GB RAM and ~4 CPUs** available to Docker; ~6 GB disk for images and jars
- Python 3.11+ *(only for the harness; not needed to run the stack)*
- Network access on first run: Maven Central, Docker Hub, github.com
- On an arm64 machine (Apple Silicon), images run under emulation — see
  [ADR-0003](adr/0003-platform.md)

## Quick start

```bash
# 1. Harness (Python 3.11+ required; this repo's host had 3.9, hence the explicit version)
uv venv --python 3.11 .venv && uv pip install --python .venv/bin/python -e ".[dev]"

# 2. Import the research spec and verify it against the handover's SHA-256 index
.venv/bin/python scripts/import_spec.py

# 3. Resolve every release pin to an exact artifact (writes resolved-lock.json)
.venv/bin/iceberg-compat resolve \
    --v4-commit "$(gh api repos/apache/iceberg/commits/main --jq .sha)" \
    --v4-spec-commit "$(gh api 'repos/apache/iceberg/commits?path=format/spec.md&per_page=1' --jq '.[0].sha')"
# exit code 3 means "resolved, but blocked obligations exist" -- read artifacts/<run>/BLOCKERS.md

# 4. Download the Iceberg client jars and verify every checksum (~430 MB)
.venv/bin/iceberg-compat fetch-jars

# 5. Build the catalog server images from their release tags (~3 min each, see ADR-0002)
./scripts/build_server_images.sh 1.10.1 1.10.2 1.11.0 1.12.0

# 6. Pick a client x server combination and start the stack
.venv/bin/iceberg-compat render-env --client 1.10.1 --server 1.12.0
docker compose -f infra/compose/docker-compose.yml up -d

# 7. Attest that this combination genuinely works
.venv/bin/iceberg-compat doctor --client 1.10.1 --server 1.12.0
```

### Changing the version axes

Both axes are environment variables. Re-render and restart:

```bash
.venv/bin/iceberg-compat render-env --client 1.12.0 --server 1.10.1   # the other direction
docker compose -f infra/compose/docker-compose.yml up -d
```

Digests are always generated from `resolved-lock.json` by `render-env`. **Never hand-edit
`.env`** — a hand-typed digest is an unverified pin.

### Checking everything can be rebuilt

```bash
.venv/bin/iceberg-compat provenance
```

Classifies every dependency — supporting images, the locally built catalog server
images, and the client jars — into a pinned reconstruction route, and fails if any has
none. The catalog server images are the interesting case: they are built here and
published nowhere, so they are the ones a fresh machine would not have.

To prove one of those routes for real rather than on paper:

```bash
scripts/verify_rebuild.sh 1.12.0
```

It rebuilds with `--no-cache` to a separate tag, checks the upstream commit matches and
the image serves `/v1/config`, then removes the temporary tag. The working image is
never touched.

This answers "can the run be rebuilt from committed state?", **not** "does it behave the
same on other hardware?". The second question needs a second machine and is still open.

### Running the stack on a second CPU architecture

The attested stack is pinned `linux/amd64`. On an arm64 host that runs emulated, so
running it *natively* is a genuine second architecture and a useful reproducibility
control — it is where reproducibility bugs actually live (Parquet, Avro, Puffin,
compression):

```bash
docker buildx build --platform linux/arm64   --build-arg ICEBERG_TAG=apache-iceberg-1.12.0   -t iceberg-compat/iceberg-rest-fixture:1.12.0-arm64 --load infra/server

.venv/bin/iceberg-compat render-env --client 1.12.0 --server 1.12.0   --platform linux/arm64   --server-image iceberg-compat/iceberg-rest-fixture:1.12.0-arm64   --project icebergarm64 --rest-port 8281 --output infra/compose/.env.arm64

cd infra/compose && docker compose --env-file .env.arm64 -p icebergarm64 up -d
```

The generated file is stamped **CONTROL LANE — NOT the attested stack**, and supporting
images switch to their multi-arch *index* digest (still immutable, still not a floating
tag). This is a control, **not** a third version axis: the census stays at 64 cells and
a test asserts it.

### The `control` profile — two extra catalogs, same Postgres

Some questions cannot be answered by one catalog at a time. Two controls are available,
both opt-in so a plain `docker compose up` stays the Quickstart-shaped deliverable:

```bash
cd infra/compose && COMPOSE_PROFILES=control docker compose up -d
```

| service | port | what it is for |
|---|---|---|
| `rest-b` | 8182 | a **second Apache fixture release** on the same catalog database and warehouse. One client can read one table through two server releases at the same instant, so a difference cannot be blamed on the container replacement a sequential test needs |
| `control-catalog` | 8183 | a **second REST implementation** (Lakekeeper, Rust/axum). Tells an Iceberg REST *protocol* problem apart from a quirk of the Apache fixture's embedded Jetty. It runs on the same Postgres server, on its own database |

Pick the second server release with `render-env --server-b <release>`. Both are pinned
exactly like every other dependency, and **neither is a version axis** — the client ×
server census stays at 64 cells, and a test asserts it. This is how finding F-01's
attribution was settled; see `findings/README.md`.

### Using the stack directly

```bash
scripts/spark-sql.sh                                  # interactive
scripts/spark-sql.sh -e "SHOW NAMESPACES; SELECT * FROM n.t;"
```

It reads the client release from `.env`, so you always get the release the stack was
started with. Catalog configuration is passed per invocation on purpose: there is no
`spark-defaults.conf`, because a stale default could silently define the actor under test —
which is exactly what the Quickstart image does.

> **Watch out when writing your own queries:** Spark's `to_json` **omits null fields** by
> default, so a `NULL` column vanishes from the output instead of appearing as `null`. Pass
> `map('ignoreNullFields','false')` whenever a result is compared against an expectation.
> This bit the first attestation run; see `artifacts/<run-id>/STATUS.md`.

### Shutting down

```bash
docker compose -f infra/compose/docker-compose.yml down          # keep volumes
docker compose -f infra/compose/docker-compose.yml down -v       # destroy catalog DB + warehouse
```

Never run `docker system prune` — it would destroy other projects' state.

## Layout

```
infra/compose/      the deliverable: the Compose stack
infra/server/       Dockerfile that builds a catalog server from a release tag
infra/quickstart/   the official Quickstart, kept verbatim as the Phase 3 gate
infra/jars/         verified Iceberg client jars, one directory per release
spec/               research spec, imported and SHA-256 verified (do not edit)
src/iceberg_compat/ the harness
adr/                decisions, each tied to measured evidence
artifacts/<run-id>/ generated evidence; never edited back into spec/
```

## What this does and does not establish

**Established, with evidence:**

- The official Quickstart runs, and precisely what it does and does not provide.
- All four Iceberg **client** releases resolve to sha512-verified jars.
- Catalog **server** images build reproducibly from release tags, each recording the commit.
- Supporting infrastructure is digest-pinned to `linux/amd64`.
- A given client x server combination starts and executes the `base` fixture correctly.

**Not established — do not infer it:**

- **No compatibility result.** Attestation proves a pin works, not that any release pair is
  compatible. Nothing here fills a cell of the coverage matrix.
- **No V4 result.** The lane is frozen to a commit and deliberately `BLOCKED` ([ADR-0004](adr/0004-v4-artifact-deferral.md)).
- **No upgrade result.** Transitions are not implemented; the persistence gate is next.
- Phase 3 acceptance gates 3–10 are open. Gate 2 is only partly exercised: pins are
  attested, but without the independent oracle library the formal gate stays open.

The registered obligation grid (64 configuration cells, 384 directed edge cells) is
*registered*, which is deliberately not the same as executable, executed, or passed.

## Picking this up cold

Read [`HANDOVER.md`](HANDOVER.md) — the single entry point for a new session, a new
contributor, or a resumed one. It names the four files to read, the working rules and the
invariants that must not be weakened.

## Where the project stands

[`STATUS.md`](STATUS.md) is the single orientation page: phase position, coverage
denominators against what has actually been executed, Phase 3 gate status, V4 lane and
open research gaps. Regenerate it after any run:

```bash
.venv/bin/iceberg-compat status
```

Counts are derived from `spec/`, `resolved-lock.json` and `artifacts/`. Rows marked
**DECLARED** are judgements, each carrying an evidence path that is existence-checked, so
a claim cannot quietly outlive its proof.

## Tests

```bash
.venv/bin/python -m pytest tests -q
```

The suite's main job is proving the harness cannot overclaim: a blocked pin cannot be
executable, a blocked V4 gate cannot be a pass, a wrong expected row fails, `NULL` never
compares equal to `'NULL'`, and no floating tag can enter the lockfile.
