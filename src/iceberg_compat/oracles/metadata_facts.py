"""Metadata facts oracle: field IDs, partition spec IDs, sort orders, format version.

Phase 4 Step 4, Batch B (evolution). A row comparison cannot see what schema, partition
and format evolution are about: a rename that silently re-assigned a field id, or an
ADD PARTITION FIELD that replaced the old spec instead of adding one, returns exactly
the same rows. This module compares an adapter's *predicted* metadata facts with the
facts parsed from the table's ``metadata.json``.

Independence (guide section 4, "Parse metadata JSON independently"):

* the metadata file is located through the JDBC catalog's own row in Postgres (the
  authoritative pointer), never through the REST server or Spark under test;
* the bytes are read from object storage and parsed here, with no Iceberg code in the
  path (`oracles.storage.read_table_metadata`);
* the expected facts come from the planner's abstract state model
  (`adapters/families/_evolution.facts_from_state`) and the adapter's arguments, never
  from a read-back of the system under test.

Pure functions (`observe`, `check`, `mutate`) are separated from the I/O (`capture`,
`verify`) so the comparison logic is unit-tested against recorded metadata.
"""

from __future__ import annotations

import json
import subprocess

from ..runner import timing
from typing import Any

#: Keys `check` understands. Anything else in an expectation is refused rather than
#: silently ignored (an unknown key would be a vacuous assertion).
KNOWN_KEYS = frozenset({
    "format_version",
    "fields",                 # ordered [{name, id, type, required[, doc]}] of the current schema
    "field_ids_absent",       # ids that must not be in the current schema
    "last_column_id",
    "schemas_added",          # number of schemas added by the step (needs a before capture)
    "schemas_added_drop_then_add",  # {dropped_ids, added}: RL-0154, see check()
    "identifier_field_ids",   # sorted list
    "default_spec_id",
    "spec_ids",               # sorted list of every spec id in the metadata
    "current_spec_fields",    # [{name?, transform, source-id, field-id?}]
    "spec_fields_by_id",      # {spec_id: [...]} for retained historical specs
    "default_sort_order_id",
    "sort_order_fields",      # current order: [{source-id, transform, direction, null-order}]
    "sort_order_ids",         # sorted list of every order id
    "properties",             # {key: value | None}; None means "must be absent"
    "table_uuid_unchanged",   # bool; needs a before capture
    "new_data_files_under",   # [path fragment]; every new data file must contain one
    "new_data_file_count_min",
    "new_object_kinds",       # {kind: min_count} of objects added by the step
    "snapshot_count_delta",
    "next_row_id_delta",      # V3 row lineage: next-row-id advanced by exactly this
})


class MetadataOracleError(Exception):
    """An expectation is malformed. Never treated as a pass."""


# ---------------------------------------------------------------------------
# Pure: observation of a parsed metadata.json
# ---------------------------------------------------------------------------

def _type_string(value: Any) -> str:
    """Primitive types are strings in the metadata JSON; nested ones are objects.

    Decimal is canonicalised to ``decimal(P,S)``: Iceberg writes Types.DecimalType's
    toString, ``decimal(9, 2)`` with a space (MEASURED, run-p4b-smoke-c1120-s1120-v2,
    RL-B-010), while the spec text spells it ``decimal(P,S)``. Precision and scale are
    still compared exactly; only the separator whitespace is dropped.
    """
    if isinstance(value, str):
        if value.startswith("decimal(") and value.endswith(")"):
            precision, scale = (part.strip() for part in value[len("decimal("):-1].split(","))
            return f"decimal({int(precision)},{int(scale)})"
        return value
    return json.dumps(value, sort_keys=True)


def _schema_key(schema: dict) -> str:
    """What Iceberg compares to reuse a schema (RL-0154): the struct (ids, names, types,
    required, docs) and the identifier field ids."""
    return json.dumps({"fields": schema.get("fields") or [],
                       "identifier": sorted(schema.get("identifier-field-ids") or [])},
                      sort_keys=True)


def _current_schema(metadata: dict) -> dict:
    schemas = metadata.get("schemas") or []
    current = metadata.get("current-schema-id")
    for schema in schemas:
        if schema.get("schema-id") == current:
            return schema
    # V1 metadata may carry only the legacy single "schema".
    return metadata.get("schema") or (schemas[-1] if schemas else {})


def _spec_fields(fields: list) -> list[dict]:
    return [
        {"name": f.get("name"), "transform": f.get("transform"),
         "source-id": f.get("source-id"), "field-id": f.get("field-id")}
        for f in fields or []
    ]


def observe(metadata: dict) -> dict:
    """Project the facts `check` compares, straight from the metadata JSON."""
    schema = _current_schema(metadata)
    specs = {s.get("spec-id"): _spec_fields(s.get("fields"))
             for s in metadata.get("partition-specs") or []}
    default_spec = metadata.get("default-spec-id")
    if not specs and "partition-spec" in metadata:  # legacy V1 layout
        specs = {0: _spec_fields(metadata.get("partition-spec"))}
        default_spec = 0 if default_spec is None else default_spec
    orders = {
        o.get("order-id"): [
            {"source-id": f.get("source-id"), "transform": f.get("transform"),
             "direction": f.get("direction"), "null-order": f.get("null-order")}
            for f in o.get("fields") or []
        ]
        for o in metadata.get("sort-orders") or []
    }
    default_order = metadata.get("default-sort-order-id")
    return {
        "format_version": metadata.get("format-version"),
        "table_uuid": metadata.get("table-uuid"),
        "current_schema_id": metadata.get("current-schema-id"),
        "schema_count": len(metadata.get("schemas") or []),
        # RL-0154: every schema, as Iceberg compares them for reuse
        "schema_keys": [_schema_key(x) for x in metadata.get("schemas") or []],
        "current_schema_key": _schema_key(schema),
        "last_column_id": metadata.get("last-column-id"),
        "fields": [
            {"name": f.get("name"), "id": f.get("id"), "type": _type_string(f.get("type")),
             "required": bool(f.get("required")), "doc": f.get("doc")}
            for f in schema.get("fields") or []
        ],
        "identifier_field_ids": sorted(schema.get("identifier-field-ids") or []),
        "default_spec_id": default_spec,
        "spec_ids": sorted(k for k in specs if k is not None),
        "specs": specs,
        "current_spec_fields": specs.get(default_spec, []),
        "default_sort_order_id": default_order,
        "sort_order_ids": sorted(k for k in orders if k is not None),
        "sort_order_fields": orders.get(default_order, []),
        "properties": dict(metadata.get("properties") or {}),
        "snapshot_count": len(metadata.get("snapshots") or []),
        "next_row_id": metadata.get("next-row-id"),
    }


def _field_matches(expected: dict, observed: dict) -> bool:
    return all(observed.get(k) == v for k, v in expected.items())


def _subset_list(expected: list[dict], observed: list[dict]) -> bool:
    return len(expected) == len(observed) and all(
        _field_matches(e, o) for e, o in zip(expected, observed))


def check(expected: dict, observed: dict, *, before: dict | None = None,
          object_delta: dict | None = None) -> dict:
    """Compare predicted facts with observed ones. Every key is checked exactly.

    ``before`` is the observation before the step (for deltas); ``object_delta`` is
    ``{"added": [keys]}`` from an object listing before and after the step.
    Returns ``{"passed": bool, "checked": [...], "mismatches": [...]}``. A key that
    cannot be evaluated (no before capture for a delta) is a mismatch, never a pass.
    """
    unknown = set(expected) - KNOWN_KEYS
    if unknown:
        raise MetadataOracleError(f"unknown metadata expectation keys: {sorted(unknown)}")
    mismatches: list[dict] = []
    checked: list[str] = []

    def miss(key: str, want: Any, got: Any, note: str = "") -> None:
        entry = {"key": key, "expected": want, "observed": got}
        if note:
            entry["note"] = note
        mismatches.append(entry)

    for key in sorted(expected):
        want = expected[key]
        checked.append(key)
        if key == "fields":
            got = observed.get("fields") or []
            if not _subset_list(want, got):
                miss(key, want, got)
        elif key in ("current_spec_fields", "sort_order_fields"):
            got = observed.get(key) or []
            if not _subset_list(want, got):
                miss(key, want, got)
        elif key == "spec_fields_by_id":
            specs = observed.get("specs") or {}
            for spec_id, fields in want.items():
                got = specs.get(int(spec_id))
                if got is None or not _subset_list(fields, got):
                    miss(f"{key}[{spec_id}]", fields, got)
        elif key == "field_ids_absent":
            present = {f.get("id") for f in observed.get("fields") or []}
            clash = sorted(set(want) & present)
            if clash:
                miss(key, want, clash, "retired field id reused in the current schema")
        elif key == "properties":
            props = observed.get("properties") or {}
            for name, value in want.items():
                got = props.get(name)
                if got != value:
                    miss(f"properties[{name}]", value, got)
        elif key in ("schemas_added", "snapshot_count_delta", "next_row_id_delta"):
            source = {"schemas_added": "schema_count", "snapshot_count_delta": "snapshot_count",
                      "next_row_id_delta": "next_row_id"}[key]
            if before is None or before.get(source) is None or observed.get(source) is None:
                miss(key, want, None, "no before/after observation to compute a delta")
            elif observed[source] - before[source] != want:
                miss(key, want, observed[source] - before[source])
        elif key == "schemas_added_drop_then_add":
            # RL-0154: dropping a column can return the table to a schema it already has;
            # Iceberg then reuses that schema instead of adding one. The intermediate
            # schema is derived from the OBSERVED before schema, as Iceberg derives it.
            if (before is None or before.get("current_schema_key") is None
                    or before.get("schema_count") is None
                    or observed.get("schema_count") is None):
                miss(key, want, None, "no before/after observation to compute a delta")
            else:
                cur = json.loads(before["current_schema_key"])
                dropped = set(want["dropped_ids"])
                inter = json.dumps({"fields": [f for f in cur["fields"]
                                               if f.get("id") not in dropped],
                                    "identifier": [i for i in cur["identifier"]
                                                   if i not in dropped]}, sort_keys=True)
                reused = inter in set(before.get("schema_keys") or [])
                expect = (0 if reused else 1) + int(want["added"])
                got = observed["schema_count"] - before["schema_count"]
                if got != expect:
                    miss(key, expect, got, "drop reuses an existing schema"
                         if reused else "drop adds a schema")
        elif key == "table_uuid_unchanged":
            if before is None:
                miss(key, want, None, "no before observation")
            elif (observed.get("table_uuid") == before.get("table_uuid")) != want:
                miss(key, want, observed.get("table_uuid") == before.get("table_uuid"))
        elif key in ("new_data_files_under", "new_data_file_count_min", "new_object_kinds"):
            if object_delta is None:
                miss(key, want, None, "no object listing before and after the step")
                continue
            added = object_delta.get("added") or []
            data_files = [k for k in added if "/data/" in k and _kind(k) == "data_file"]
            if key == "new_data_files_under":
                stray = [k for k in data_files if not any(frag in k for frag in want)]
                if not data_files or stray:
                    miss(key, want, data_files, "every new data file must lie under one of "
                         "the expected partition paths, and there must be at least one")
            elif key == "new_data_file_count_min":
                if len(data_files) < want:
                    miss(key, want, len(data_files))
            else:
                counts: dict[str, int] = {}
                for k in added:
                    counts[_kind(k)] = counts.get(_kind(k), 0) + 1
                for kind, minimum in want.items():
                    if counts.get(kind, 0) < minimum:
                        miss(f"new_object_kinds[{kind}]", minimum, counts.get(kind, 0))
        else:
            got = observed.get(key)
            if got != want:
                miss(key, want, got)
    return {"passed": not mismatches, "checked": checked, "mismatches": mismatches}


def _kind(key: str) -> str:
    name = key.rsplit("/", 1)[-1]
    if "/data/" in key:
        if name.endswith(".puffin"):
            return "deletion_vector_file"
        if "delete" in name:
            return "delete_file"
        return "data_file"
    if name.endswith(".metadata.json"):
        return "table_metadata_json"
    return "other"


def mutate(expected: dict) -> dict:
    """A deliberately wrong expectation, for mutation tests (WG-13 style).

    Perturbs the first field id (or, failing that, the format version or the default
    spec id) so a correct oracle must report a mismatch.
    """
    wrong = json.loads(json.dumps(expected))
    if wrong.get("fields"):
        first = wrong["fields"][0]
        first["id"] = (first.get("id") or 0) + 1000
        return wrong
    if "format_version" in wrong:
        wrong["format_version"] = (wrong["format_version"] or 0) + 10
        return wrong
    if "default_spec_id" in wrong:
        wrong["default_spec_id"] = (wrong["default_spec_id"] or 0) + 100
        return wrong
    wrong["format_version"] = -1
    return wrong


# ---------------------------------------------------------------------------
# I/O: capture from the catalog DB + object storage
# ---------------------------------------------------------------------------

def _catalog_pointer(ctx, namespace: str, table: str) -> tuple[bool, str | None]:
    """The JDBC catalog's own row (authoritative), read from Postgres directly."""
    sql = ("select metadata_location from iceberg_tables "
           f"where table_namespace='{namespace}' and table_name='{table}'")
    completed = subprocess.run(
        ["docker", "exec", ctx.db_container,
         "psql", "-U", "iceberg", "-d", "iceberg_catalog", "-At", "-c", sql],
        capture_output=True, text=True, timeout=60,
    )
    if completed.returncode != 0:
        return False, None
    return True, (completed.stdout.strip() or None)


@timing.timed("oracle")
def capture(ctx, namespace: str, table: str) -> dict:
    """Pointer, parsed metadata facts and an object listing. Errors are recorded."""
    from . import storage as storage_oracle

    out: dict = {"errors": []}
    readable, pointer = _catalog_pointer(ctx, namespace, table)
    out["catalog_db_pointer"] = pointer
    if not readable:
        out["errors"].append("catalog database unreadable")
    out["observed"] = None
    if pointer:
        try:
            raw = storage_oracle.read_table_metadata(
                ctx.object_store_container, pointer,
                access_key=ctx.access_key, secret_key=ctx.secret_key)
            out["observed"] = observe(raw)
        except storage_oracle.StorageError as exc:
            out["errors"].append(f"metadata.json unreadable: {exc}"[:300])
    try:
        out["objects"] = sorted(storage_oracle.list_objects(
            ctx.object_store_container, ctx.bucket, prefix=f"{namespace}/{table}/",
            access_key=ctx.access_key, secret_key=ctx.secret_key))
    except storage_oracle.StorageError as exc:
        out["objects"] = None
        out["errors"].append(f"object listing failed: {exc}"[:300])
    return out


def evaluate(expectation: dict, before: dict | None, after: dict) -> dict:
    """Grade one step's ``{"before": facts|None, "after": facts}`` expectation.

    ``before`` facts are the fixture/pre-state validation: the real table must match
    the model *before* the operation, or the operation's result means nothing.
    """
    record: dict = {
        "method": ("metadata.json located by the JDBC catalog row (not the REST server), "
                   "read from object storage and parsed without Iceberg; expected facts "
                   "from the planner's state model"),
        "pointer_before": (before or {}).get("catalog_db_pointer"),
        "pointer_after": after.get("catalog_db_pointer"),
    }
    errors = list((before or {}).get("errors") or []) + list(after.get("errors") or [])
    if errors:
        # RL-0112 (auditor C-06): an unreadable source is an unestablished oracle,
        # not evidence of wrong metadata.
        record.update(passed=False, established=False,
                      reason="capture failed: " + "; ".join(errors))
        return record
    observed_before = (before or {}).get("observed")
    observed_after = after.get("observed")
    delta = None
    if before is not None and before.get("objects") is not None and after.get("objects") is not None:
        delta = {"added": sorted(set(after["objects"]) - set(before["objects"]))}
    results: dict = {}
    want_before = expectation.get("before")
    if want_before is not None:
        if observed_before is None:
            results["before"] = {"passed": False, "mismatches": [
                {"key": "*", "note": "no table metadata before the step"}]}
        else:
            results["before"] = check(want_before, observed_before)
    want_after = expectation.get("after")
    if want_after is not None:
        if observed_after is None:
            results["after"] = {"passed": False, "mismatches": [
                {"key": "*", "note": "no table metadata after the step"}]}
        else:
            results["after"] = check(want_after, observed_after, before=observed_before,
                                     object_delta=delta)
    record["results"] = results
    record["observed_before"] = observed_before  # RL-0112: deltas can be re-checked
    record["observed_after"] = observed_after
    record["passed"] = bool(results) and all(r["passed"] for r in results.values())
    if not results:
        record["reason"] = "nothing was expected; an empty expectation is not a pass"
    return record
