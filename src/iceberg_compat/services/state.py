"""State capture and comparison across a component replacement.

Implements `capture_state` and the durability comparison from the handover's
interface contract. The state model follows
``workload_transition_contract.json#/state_model``: client pin, server pin, table
uuid, format, schema and spec, refs and snapshots, logical rows, physical
artifacts, catalog DB identity, warehouse identity, session state, ordered history.

Three independent sources are read, deliberately: the catalog database (is it the
same database?), the catalog over REST (does it still hold the entry?), and object
storage (do the referenced objects still exist?). A single source could not
distinguish "state preserved" from "state convincingly re-created".
"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass, field

from ..oracles import catalog as catalog_oracle
from ..oracles import storage as storage_oracle
from ..runner import timing
from . import redact


@dataclass(frozen=True)
class StackContext:
    """Where a running stack is and how to reach it."""

    project: str = "icebergcompat"
    rest_url: str = "http://localhost:8181"
    bucket: str = "warehouse"
    access_key: str = "admin"
    secret_key: str = "password"
    region: str = "us-east-1"
    client_release: str | None = None
    server_release: str | None = None

    @property
    def rest_container(self) -> str:
        return f"{self.project}-rest"

    @property
    def db_container(self) -> str:
        return f"{self.project}-catalog-db"

    @property
    def object_store_container(self) -> str:
        return f"{self.project}-object-store"

    @property
    def spark_container(self) -> str:
        return f"{self.project}-spark"

    @property
    def rest_b_container(self) -> str:
        """Second Apache fixture release, `control` profile. Shares this Postgres."""
        return f"{self.project}-rest-b"

    @property
    def control_catalog_container(self) -> str:
        """Second REST *implementation*, `control` profile. Not a version axis."""
        return f"{self.project}-control-catalog"

    @property
    def catalog_db_volume(self) -> str:
        return f"{self.project}_catalog_db_data"

    @property
    def warehouse_volume(self) -> str:
        return f"{self.project}_warehouse_data"


@dataclass
class StateObservation:
    """What was true at one point in time. Never fabricated: a field that could not
    be read is recorded as an error, not as an absent or default value."""

    catalog_db: dict[str, object] = field(default_factory=dict)
    catalog: dict[str, object] = field(default_factory=dict)
    warehouse: dict[str, object] = field(default_factory=dict)
    table: dict[str, object] = field(default_factory=dict)
    metadata_file: dict[str, object] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, object]:
        return redact.redact_value(
            {
                "catalog_db": self.catalog_db,
                "catalog": self.catalog,
                "warehouse": self.warehouse,
                "table": self.table,
                "metadata_file": self.metadata_file,
                "errors": self.errors,
            }
        )  # type: ignore[return-value]


def _psql(ctx: StackContext, sql: str) -> str | None:
    completed = subprocess.run(
        [
            "docker", "exec", ctx.db_container,
            "psql", "-U", "iceberg", "-d", "iceberg_catalog", "-At", "-c", sql,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    if completed.returncode != 0:
        return None
    return completed.stdout.strip()


def _volume_id(name: str) -> str | None:
    completed = subprocess.run(
        ["docker", "volume", "inspect", name, "--format", "{{.Mountpoint}}"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    return completed.stdout.strip() if completed.returncode == 0 else None


@timing.timed("oracle")
def capture(ctx: StackContext, namespace: str, table: str) -> StateObservation:
    """Capture durable state from all three independent sources."""
    observation = StateObservation()

    # --- catalog database identity ---------------------------------------------
    # system_identifier is assigned by initdb, so it changes if the cluster is
    # reinitialised -- exactly what an empty replacement volume would cause.
    system_identifier = _psql(ctx, "select system_identifier from pg_control_system()")
    database_oid = _psql(ctx, "select oid from pg_database where datname='iceberg_catalog'")
    table_rows = _psql(ctx, "select count(*) from iceberg_tables")
    namespace_rows = _psql(ctx, "select count(*) from iceberg_namespace_properties")
    schema_tables = _psql(
        ctx,
        "select string_agg(tablename, ',' order by tablename) "
        "from pg_tables where schemaname='public'",
    )
    if system_identifier is None:
        observation.errors.append("catalog database unreachable")
    observation.catalog_db = {
        "system_identifier": system_identifier,
        "database_oid": database_oid,
        "iceberg_tables_rows": int(table_rows) if table_rows and table_rows.isdigit() else None,
        "iceberg_namespace_properties_rows": (
            int(namespace_rows) if namespace_rows and namespace_rows.isdigit() else None
        ),
        "public_schema_tables": schema_tables,
        "volume": ctx.catalog_db_volume,
        "volume_mountpoint": _volume_id(ctx.catalog_db_volume),
    }

    # --- catalog over REST ------------------------------------------------------
    try:
        observation.catalog = {
            "namespaces": catalog_oracle.list_namespaces(ctx.rest_url),
            "namespace": catalog_oracle.load_namespace(ctx.rest_url, namespace),
            "tables": catalog_oracle.list_tables(ctx.rest_url, namespace),
        }
    except catalog_oracle.CatalogError as exc:
        observation.errors.append(f"catalog REST: {exc}")

    try:
        observation.table = catalog_oracle.load_table(ctx.rest_url, namespace, table)
    except catalog_oracle.CatalogError as exc:
        observation.errors.append(f"table load: {exc}")

    # --- object storage ---------------------------------------------------------
    try:
        keys = storage_oracle.list_objects(
            ctx.object_store_container,
            ctx.bucket,
            prefix=f"{namespace}/{table}/",
            access_key=ctx.access_key,
            secret_key=ctx.secret_key,
        )
        observation.warehouse = {
            "bucket": ctx.bucket,
            "prefix": f"{namespace}/{table}/",
            "object_count": len(keys),
            "object_keys": keys,
            "data_files": [k for k in keys if "/data/" in k],
            "metadata_files": [k for k in keys if "/metadata/" in k],
            "volume": ctx.warehouse_volume,
            "volume_mountpoint": _volume_id(ctx.warehouse_volume),
        }
    except storage_oracle.StorageError as exc:
        observation.errors.append(f"warehouse listing: {exc}")

    # --- metadata JSON parsed independently of Spark and of Iceberg -------------
    location = observation.table.get("metadata_location")
    if isinstance(location, str):
        try:
            raw = storage_oracle.read_table_metadata(
                ctx.object_store_container,
                location,
                access_key=ctx.access_key,
                secret_key=ctx.secret_key,
            )
            summary = storage_oracle.summarise_metadata(raw)
            # Reachability: every snapshot's top-level file must still exist. For
            # v1-v3 that is the manifest list; for v4 it is the root manifest, which
            # is a different field name. `snapshot_files` is the union -- reading only
            # `manifest_lists` made this check vacuous on every v4 table.
            missing = []
            for manifest_list in summary.get("snapshot_files") or []:
                if not isinstance(manifest_list, str):
                    continue
                bucket, key = storage_oracle.parse_s3_uri(manifest_list)
                if not storage_oracle.object_exists(
                    ctx.object_store_container,
                    bucket,
                    key,
                    access_key=ctx.access_key,
                    secret_key=ctx.secret_key,
                ):
                    missing.append(manifest_list)
            summary["missing_manifest_lists"] = missing
            observation.metadata_file = summary
        except storage_oracle.StorageError as exc:
            observation.errors.append(f"metadata parse: {exc}")

    return observation


# Checks whose subject is identity: these must be byte-identical across an ordinary
# component replacement. GLOBAL.IDENTITY in SCENARIO_SPECIFICATION.md section 3.
_IDENTITY_CHECKS = (
    ("catalog_db.system_identifier", lambda o: o.catalog_db.get("system_identifier")),
    ("catalog_db.volume_mountpoint", lambda o: o.catalog_db.get("volume_mountpoint")),
    ("warehouse.volume_mountpoint", lambda o: o.warehouse.get("volume_mountpoint")),
    ("table.table_uuid", lambda o: o.table.get("table_uuid")),
    ("table.format_version", lambda o: o.table.get("format_version")),
    ("table.location", lambda o: o.table.get("location")),
    ("metadata_file.table_uuid", lambda o: o.metadata_file.get("table_uuid")),
    ("metadata_file.format_version", lambda o: o.metadata_file.get("format_version")),
    ("namespace.properties", lambda o: (o.catalog.get("namespace") or {}).get("properties")),
    # G03 asks for backend schema evidence, and a server upgrade may legitimately
    # migrate it -- but it must never change unnoticed. Captured since the first
    # slice; it was not actually COMPARED until this was added.
    ("catalog_db.public_schema_tables", lambda o: o.catalog_db.get("public_schema_tables")),
)


def compare(
    before: StateObservation,
    after: StateObservation,
    *,
    expect_new_snapshots: bool = False,
) -> dict[str, object]:
    """Compare two observations.

    ``expect_new_snapshots=False`` is the pre-mutation check: nothing may have
    changed at all. With ``True``, history may only grow -- prior snapshots must
    still be present and their parent links unchanged, because a rewritten history
    is a correctness failure even when the row count looks right.
    """
    checks: list[dict[str, object]] = []

    # Phase 4.5 (RL-0139): a table that does not exist on EITHER side (dropped or
    # purged before the transition) is consistent, not an observation failure. The
    # REST load answers 404 both times; the identity checks then compare None with
    # None. A table present before and absent after still fails every identity check.
    def _absent(o: StateObservation) -> bool:
        return not o.table and any(
            e.startswith("table load:") and "HTTP 404" in e for e in o.errors or [])

    both_absent = _absent(before) and _absent(after)
    if both_absent:
        checks.append({"check": "table.absent_before_and_after", "kind": "identity",
                       "expected": "absent (404) before and after",
                       "actual": "absent (404) before and after", "passed": True})

    for name, accessor in _IDENTITY_CHECKS:
        want, got = accessor(before), accessor(after)
        checks.append(
            {
                "check": name,
                "kind": "identity",
                "expected": want,
                "actual": got,
                "passed": want == got,
            }
        )

    # Snapshot history: prior snapshots must survive, with their parents intact.
    before_ids = [s for s in (before.table.get("snapshot_ids") or [])]
    after_ids = [s for s in (after.table.get("snapshot_ids") or [])]
    retained = set(before_ids) <= set(after_ids)
    checks.append(
        {
            "check": "table.snapshot_history_retained",
            "kind": "history",
            "expected": f"all of {before_ids} present",
            "actual": after_ids,
            "passed": retained,
        }
    )

    before_parents = before.table.get("snapshot_parents") or {}
    after_parents = after.table.get("snapshot_parents") or {}
    unchanged_parents = all(
        after_parents.get(sid) == parent for sid, parent in before_parents.items()
    )
    checks.append(
        {
            "check": "table.snapshot_parents_unchanged",
            "kind": "history",
            "expected": before_parents,
            "actual": {k: v for k, v in after_parents.items() if k in before_parents},
            "passed": unchanged_parents,
        }
    )

    if not expect_new_snapshots:
        checks.append(
            {
                "check": "table.snapshot_count_unchanged",
                "kind": "history",
                "expected": before.table.get("snapshot_count"),
                "actual": after.table.get("snapshot_count"),
                "passed": before.table.get("snapshot_count")
                == after.table.get("snapshot_count"),
            }
        )
        checks.append(
            {
                "check": "table.metadata_pointer_unchanged",
                "kind": "identity",
                "expected": before.table.get("metadata_location"),
                "actual": after.table.get("metadata_location"),
                "passed": before.table.get("metadata_location")
                == after.table.get("metadata_location"),
            }
        )

    # Reachability: no object that existed before may have disappeared, and every
    # referenced manifest list must still resolve.
    before_keys = set(before.warehouse.get("object_keys") or [])
    after_keys = set(after.warehouse.get("object_keys") or [])
    lost = sorted(before_keys - after_keys)
    checks.append(
        {
            "check": "warehouse.no_objects_lost",
            "kind": "reachability",
            "expected": "no previously present object removed",
            "actual": f"{len(lost)} lost" + (f": {lost[:5]}" if lost else ""),
            "passed": not lost,
        }
    )
    missing_lists = after.metadata_file.get("missing_manifest_lists")
    checks.append(
        {
            "check": "metadata_file.manifest_lists_reachable",
            "kind": "reachability",
            "expected": "all referenced snapshot files exist",
            "actual": missing_lists,
            "passed": missing_lists == [] or (both_absent and missing_lists is None),
        }
    )

    # Guard against the check above passing because there was nothing to check. Every
    # snapshot must expose a top-level file pointer under SOME field name; a snapshot
    # exposing neither would make reachability silently vacuous, which is how the v4
    # root-manifest rename slipped past this oracle in the first place.
    if after.metadata_file:
        orphans = after.metadata_file.get("snapshots_without_a_file_pointer")
        walked = after.metadata_file.get("snapshot_files") or []
        snapshot_count = after.metadata_file.get("snapshot_count") or 0
        # Phase 4.5 (RL-0135): a table with no snapshot at all (created empty, maybe
        # upgraded) has nothing to reach; failing it graded an honest empty table as
        # "state changed across the transition" (FAIL_CORRECTNESS). It counts as empty
        # only when every source agrees: no current snapshot and no ref in the
        # metadata file, and zero snapshots in the REST catalog's own load. Snapshots
        # hidden under an unknown field would still leave a current-snapshot-id.
        genuinely_empty = (
            snapshot_count == 0
            and after.metadata_file.get("current_snapshot_id") in (None, -1)
            and not after.metadata_file.get("refs")
            and (after.table or {}).get("snapshot_count") == 0
        )
        checks.append(
            {
                "check": "metadata_file.reachability_was_not_vacuous",
                "kind": "evidence",
                "expected": (
                    f"a file pointer walked for each of {snapshot_count} snapshots, "
                    "none missing a pointer entirely (or a table with no snapshot, "
                    "agreed by metadata file and catalog)"
                ),
                "actual": {
                    "pointers_walked": len(walked),
                    "snapshots_without_a_pointer": orphans,
                    "genuinely_empty": genuinely_empty,
                },
                "passed": genuinely_empty or (bool(snapshot_count) and not orphans
                                              and len(walked) >= snapshot_count),
            }
        )

    # An observation that failed to read is not a pass.
    checks.append(
        {
            "check": "capture.no_errors",
            "kind": "evidence",
            "expected": "no capture errors" + (" (the table's 404 is the absence checked "
                                               "above)" if both_absent else ""),
            "actual": after.errors,
            "passed": not [e for e in after.errors or [] if not (
                both_absent and e.startswith("table load:") and "HTTP 404" in e)],
        }
    )

    failed = [c for c in checks if not c["passed"]]
    return {
        "passed": not failed,
        "checks": checks,
        "failed_checks": [c["check"] for c in failed],
        "total": len(checks),
        "failures": len(failed),
    }
