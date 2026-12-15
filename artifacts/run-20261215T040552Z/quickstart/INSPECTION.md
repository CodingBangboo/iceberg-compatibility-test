# Quickstart gate — run and inspection record

**Gate:** v0.6 deck slides 17/18/21 and all three handover documents require that Phase 3 begins by actually
running and inspecting the official Spark Quickstart Docker Compose before any framework is developed.

**Run ID:** `run-20261215T040552Z` · **Date:** 2026-12-15 · **Result: PASSED** (ran successfully end to end)

- Host: macOS 26.6.2, **arm64** (`aarch64`), Docker 28.5.1 / Compose 2.40.2-desktop.1, 8 CPU, 8.2 GB RAM to Docker.
- Compose as run: `docker-compose.yml.asrun` (verbatim copy of `infra/quickstart/docker-compose.yml`).
- Evidence in this directory: `compose-pull.txt`, `compose-up.txt`, `compose-ps.txt`, `resolved-images.txt`,
  `catalog-env.txt`, `spark-image-inspection.txt`, `spark-sql-smoke.txt`, `durability-probe.txt`,
  `warehouse-after-catalog-loss.txt`, `host.txt`.

## 0. Which Quickstart is authoritative

The first compose we fetched — from `databricks/docker-spark-iceberg` (the `tabular-io` mirror), commit
`4f10427`, 2025-06-22 — is **stale and no longer startable on a clean machine**. It references `minio/minio`
and `minio/mc`, and as verified on 2026-12-15 those Docker Hub repositories return *"object not found"*, while
`quay.io/minio/*` returns *"Requires authentication"*. It appeared to start on this machine only because both
images were already in the local image cache from unrelated prior work — the exact class of hidden dependency
that breaks the "hand it to someone else" requirement.

The authority is the Apache site doc itself: **`apache/iceberg` @ `site/docs/spark-quickstart.md`, commit
`8b08b9e` (2026-10-13)**, which renders to <https://iceberg.apache.org/spark-quickstart/>. It has replaced the
object store with **RustFS**. All findings below use that version. Recorded in `../../../infra/quickstart/PROVENANCE.json`.

## 1. It works

`docker compose up -d` brought up all services; `object-store` and `rest` reached `healthy`, `create-bucket`
exited 0. A real end-to-end Spark operation succeeded (`spark-sql-smoke.txt`):

```
CREATE NAMESPACE demo.qs; CREATE TABLE demo.qs.t (id INT, p STRING) USING iceberg;
INSERT INTO demo.qs.t VALUES (1,'a'),(2,'b');  -->  SELECT count(*) = 2, rows (1,a),(2,b)
```

So the Quickstart is a sound starting point, and our stack should stay recognisably close to it.

## 2. What a floating tag actually resolved to today

| Service | Image as written | Resolved digest | Arch |
|---|---|---|---|
| `spark-iceberg` | `tabulario/spark-iceberg` (floating) | `sha256:790a72e7…23460` | **linux/arm64** |
| `rest` | `apache/iceberg-rest-fixture` (floating) | `sha256:5c12ae4d…cb699` | **linux/arm64** |
| `object-store` / `create-bucket` | `rustfs/rustfs:1.0.0` (version-pinned, not digest-pinned) | `sha256:8cc98017…4d1ff` | **linux/arm64** |

Two consequences:

1. **Nothing is reproducible.** `apache/iceberg-rest-fixture:latest` was built **2026-12-15T02:23Z** — the same
   day it was pulled. The tag moves. Two people running the Quickstart a day apart test different servers.
2. **The architecture is implicit.** No `platform:` key, so on this arm64 host every image silently resolved to
   `linux/arm64`, not the x86_64 the handover declares as the primary platform (§5). Platform was never a
   decision here; it was an accident of the host.

## 3. Where catalog state lives — and why it cannot support an upgrade claim

`RESEARCH.md` §2 predicted this, and it is confirmed exactly (`catalog-env.txt`):

```
CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL
```

File-backed SQLite at `/tmp` **inside the container**, and `docker inspect iceberg-rest` shows `Mounts: []` —
no volume of any kind.

**Measured, not inferred** (`durability-probe.txt`): recreating the `rest` container at the *same image* — not
even an upgrade — destroys the catalog:

```
before:  /tmp/iceberg_catalog.db  4096 bytes  (+ -shm, -wal)
after:   /tmp/iceberg_catalog.db  4096 bytes  (fresh, new mtime)
query:   [TABLE_OR_VIEW_NOT_FOUND] demo.qs.t cannot be found
```

Meanwhile the warehouse **does** survive (`warehouse-after-catalog-loss.txt`) — data, manifests and metadata
JSON are all still on the object-store volume:

```
/d/warehouse/qs/t/data/00000-0-1b518daa-…parquet
/d/warehouse/qs/t/metadata/00001-4d258109-…metadata.json
/d/warehouse/qs/t/metadata/snap-254510513658618708-1-….avro
```

The files are intact and **orphaned**: the catalog no longer points at them. This is precisely the split the
handover warns about — "A successful server upgrade must preserve the database **and** warehouse."

This is Phase 3 **acceptance gate 3**'s own same-pin remove/recreate control, and the stock Quickstart fails it.
Any upgrade result produced on this configuration would be meaningless, so a durable catalog backend is a
prerequisite, not a refinement.

One more detail: the object-store volume is **anonymous** (`fc66875afdce…`), so it is destroyed by
`docker compose down -v` and cannot be referred to by name. Our stack must use **named** volumes.

## 4. Critical check — the Spark image bundles its own Iceberg

`spark-image-inspection.txt`, from `$SPARK_HOME/jars`:

```
iceberg-spark-runtime-3.5_2.12-1.8.1.jar
iceberg-aws-bundle-1.8.1.jar
iceberg-azure-bundle-1.8.1.jar
iceberg-gcp-bundle-1.8.1.jar
```

**`tabulario/spark-iceberg` cannot be our client actor.** Three independent reasons:

1. It hard-bakes **Iceberg 1.8.1** into the Spark classpath. A bundled runtime wins over `--packages`, so the
   client version axis would silently collapse to 1.8.1 regardless of what we asked for.
2. **1.8.1 is below the approved release floor of 1.10.1.** `scope.json` forbids a below-floor runtime actor.
3. The image is from 2025-03-11 and is not release-tracked at all.

It also hard-codes catalog config in `spark-defaults.conf` (`spark.sql.catalog.demo.uri http://rest:8181`,
`s3.endpoint http://minio:9000`) — which is why upstream has to alias RustFS as `minio` and
`warehouse.minio`, documented in their own inline comment.

Useful reference values taken from the image: **Spark 3.5.5, Scala 2.12.18, OpenJDK 17.0.14** — consistent with
`version_manifest.json` (Spark 3.5 / Scala 2.12 / "prefer Java 17 if verified") and with CAP-JAVA (1.11.0
removed Java 11 support).

## 5. Keep / change

**Keep** — this is why our stack stays recognisable to anyone who knows the Quickstart:

- the service shape: a Spark client, a REST catalog, an S3-compatible object store;
- **RustFS** as that object store, matching what `apache/iceberg` itself now uses in-tree;
- `S3FileIO` with `CATALOG_S3_PATH__STYLE__ACCESS=true` and a consistent `s3://warehouse/` URI for all actors;
- one-command start, no notebook required;
- client selection via `--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:<version>`, which is the
  mechanism the Quickstart doc itself documents.

**Change** — each item traced to evidence above:

| Change | Driven by |
|---|---|
| Stock Spark image, Iceberg injected per release — never `tabulario/spark-iceberg` | §4: bundled 1.8.1, below floor |
| Every image pinned **by digest**, `platform: linux/amd64` explicit | §2: moving tags, accidental arch |
| Catalog backend → **Postgres on a named volume** | §3: `/tmp` SQLite loses state on recreate |
| **Named** volumes for warehouse and catalog DB | §3: anonymous volume, not addressable |
| `rest` image selected per release by digest | §2: one floating tag cannot be a version axis |
| Drop the baked-in `spark-defaults.conf`; configure catalog explicitly per actor | §4: hard-coded `rest`/`minio` endpoints |

## 6. Scope note

This gate establishes that the Quickstart runs and what it does and does not provide. It is **not** a
compatibility result: a single Iceberg 1.8.1 client against one floating-tag server tests nothing in the
approved matrix. No obligation in the coverage ledger is satisfied by this record.
