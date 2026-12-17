"""Adapters for the V4 operation variants (V4-R03, D-P4-4; Phase 4 Step 8).

Not a discovered family module (`adapters/registry.py` reads ``adapters/families``):
these adapters are added only to the Atomic suite's registry, in format-4 cells
(`planner.v4_variants`), so the Stateful search pool, and the adopted suites with it,
are unchanged.

None claims support. At the draft format no documentation claim applies (RL-0080), so
each is an atomic capability probe: a success with the modelled state is
PASS_SUPPORTED, a rejection is PASS_EXPECTED_REJECTION only through a registered entry
with an independent basis, and anything else is BLOCKED or a failure.

* ``FORMAT.v4_snapshot_timestamp_ahead`` / ``_behind`` (V4-F02): the pinned fixture
  helper commits a child of the current snapshot 1 ms after / before it, through the
  public API of the client release under test. The oracles read metadata.json from
  object storage (pointer from the catalog database) and a fresh client's rows.
* ``FORMAT.v4_manifest_layout`` (V4-F05 / F14 / F08): one Spark SQL append; graded
  assertions are the rows and that every snapshot's file pointer exists in object
  storage. The encoding of each manifest level is recorded as an observation against
  V4-R01 (as corrected by execution), never graded: two draft implementations writing
  different physical layouts is not a defect by itself.
"""

from __future__ import annotations

import json

from ..planner.state import TableState  # noqa: F401  (type context for readers)
from ..runner import v4_slice
from .families._dataplane import (
    HELPER_PREFIX,
    NONE,
    DataPlaneAdapter,
    OpSpec,
    fq,
    main_rows,
    rows_of,
    snapshot_by_id,
    with_rows,
    with_snapshot,
)

AUDIT = "v4/V4-R01-feature-audit.json"
#: Model snapshot-token kind of a helper commit: a new snapshot over the parent's own
#: manifests, no data written (scripts/v4_audit.py classes it as snapshot metadata).
HELPER_SNAPSHOT = "helper_snapshot"


def _timestamp_statements(offset_ms: int):
    def statements(state, args):
        return [f"{HELPER_PREFIX}snapshot-timestamp --namespace {state.namespace} "
                f"--table {state.table_name} --offset-ms {offset_ms}"]
    return statements


def _child_snapshot(offset_ms: int):
    """metadata.json (object storage): a new current snapshot, child of the old one,
    whose timestamp is exactly the parent's plus the offset."""
    def oracle(op, obs) -> None:
        before = (op.fixture.get("captured") or {}).get("target") or {}
        meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
        current = meta.get("current-snapshot-id")
        child = snapshot_by_id(meta, current)
        parent = snapshot_by_id(meta, before.get("current"))
        try:
            obs.evidence["helper_payload"] = json.loads(getattr(op.run, "stdout", "") or "{}")
        except ValueError:
            obs.evidence["helper_payload"] = {"unparseable": (op.run.stdout or "")[:300]}
        obs.evidence["snapshot_timestamp"] = {
            "parent": {k: parent.get(k) for k in ("snapshot-id", "timestamp-ms")},
            "child": {k: child.get(k) for k in ("snapshot-id", "parent-snapshot-id",
                                                "timestamp-ms", "sequence-number",
                                                "summary")},
            "format_version": meta.get("format-version")}
        obs.add("a new current snapshot (metadata.json)", True,
                current is not None and current != before.get("current"))
        obs.add("its parent is the previous current snapshot",
                before.get("current"), child.get("parent-snapshot-id"))
        delta = (child.get("timestamp-ms") - parent.get("timestamp-ms")
                 if isinstance(child.get("timestamp-ms"), int)
                 and isinstance(parent.get("timestamp-ms"), int) else None)
        obs.add(f"child timestamp - parent timestamp = {offset_ms} ms", offset_ms, delta)
        obs.add("format version still 4", 4, meta.get("format-version"))
    return oracle


def _no_new_snapshot(op) -> list[dict]:
    """On a rejection: nothing committed (catalog pointer and current snapshot)."""
    before = (op.fixture.get("captured") or {}).get("target") or {}
    now = op.probe.pointer(op.after.namespace, op.after.table_name)
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    return [
        {"name": "catalog pointer unchanged", "passed": now == before.get("pointer"),
         "expected": before.get("pointer"), "actual": now},
        {"name": "current snapshot unchanged",
         "passed": meta.get("current-snapshot-id") == before.get("current"),
         "expected": before.get("current"), "actual": meta.get("current-snapshot-id")},
    ]


def _pointers_exist(op, obs) -> None:
    """Graded: every snapshot's manifest-list / root-manifest object exists."""
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    missing = []
    for snapshot in meta.get("snapshots") or []:
        pointer = snapshot.get("manifest-list") or snapshot.get("root-manifest")
        if not pointer or not op.probe.object_exists(pointer):
            missing.append({"snapshot-id": snapshot.get("snapshot-id"), "pointer": pointer})
    obs.add("every snapshot's file pointer exists in object storage", [], missing)


def _expected_layout(client: str) -> dict:
    """V4-R01 part 1 as corrected by execution (V4-F05, V4-F14 corrections_from_execution)."""
    if client.startswith("main-"):
        return {"pointer_layer": [".parquet"], "pointer_field": "root-manifest",
                "basis": "V4-F05 + V4-F14: RootManifestProducer, Parquet root tree"}
    if client == "1.12.0":
        return {"pointer_layer": [".avro"], "leaf_manifest_layer": [".parquet"],
                "pointer_field": "manifest-list",
                "basis": "V4-F14 corrections_from_execution: Avro list, Parquet leaves"}
    return {"pointer_layer": [".avro"], "leaf_manifest_layer": [".avro"],
            "pointer_field": "manifest-list",
            "basis": "V4-F01 only: the legacy v1-v3 layout carrying version 4"}


def layout_from_keys(new_keys: list[str], current_snapshot: dict) -> dict:
    """Pointer and leaf encodings of the objects ONE commit wrote under metadata/."""
    names = [k.rsplit("/", 1)[-1] for k in new_keys if "/metadata/" in k]
    pointer_files = sorted(n for n in names if n.startswith(("snap-", "root-")))
    leaf_files = sorted(n for n in names if v4_slice._is_leaf_manifest(n))
    return {
        "pointer_layer": sorted({v4_slice._extension(n) for n in pointer_files}),
        "leaf_manifest_layer": sorted({v4_slice._extension(n) for n in leaf_files}),
        "pointer_field": ("root-manifest" if "root-manifest" in current_snapshot else
                          "manifest-list" if "manifest-list" in current_snapshot else "none"),
        "pointer_files": pointer_files,
        "leaf_files": leaf_files,
    }


def _layout_observation(op, obs) -> None:
    """NOT graded: the encoding per level of what THIS append wrote, vs V4-R01.

    Only objects absent from the fixture's captured listing count (RL-0083): the root
    preparation drops the table without purging, so a listing of the whole prefix also
    returns an earlier case's files at the same location (measured: a 1.10.1 case's
    Avro leaves showed up under a 1.12.0 case).
    """
    before = set(((op.fixture.get("captured") or {}).get("target") or {}).get("objects") or [])
    keys = op.probe.objects(f"{op.after.namespace}/{op.after.table_name}/metadata/")
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    current = snapshot_by_id(meta, meta.get("current-snapshot-id"))
    observed = layout_from_keys([k for k in keys if k not in before], current)
    client = getattr(op.probe.ctx, "client_release", "") or ""
    expected = _expected_layout(client)
    compared = {k: observed[k] for k in ("pointer_layer", "leaf_manifest_layer", "pointer_field")}
    matches = all(compared.get(k) == v for k, v in expected.items() if k != "basis")
    obs.evidence["manifest_layout"] = {
        "graded": False, "writer_client": client, "observed": compared,
        "written_by_this_commit": {"pointer_files": observed["pointer_files"],
                                   "leaf_files": observed["leaf_files"]},
        "objects_before_operation": len(before),
        "expected_from_v4_r01": expected, "matches_v4_r01": matches,
        "is_compatibility_failure": False,
        "note": "recorded for the V4-R05 ledger; a mismatch is an observation to "
                "investigate, not a verdict"}


# ---------------------------------------------------------------- V4-F09 geo bounds

GEO_COLUMN = "g"
#: The two points the helper writes (POINT(1 2), POINT(3 4)) and their bounding box, as
#: the spec's bound serialisation: x then y, 8-byte little-endian IEEE 754 doubles.
GEO_POINTS = ((1.0, 2.0), (3.0, 4.0))


def _le_xy(x: float, y: float) -> str:
    import struct
    return struct.pack("<dd", x, y).hex()


GEO_LOWER_HEX = _le_xy(1.0, 2.0)
GEO_UPPER_HEX = _le_xy(3.0, 4.0)


def _geo_effect(state, args):
    from .families._v3 import _append, _with_column
    with_g = _with_column(state, GEO_COLUMN, "geometry", None)
    return _append(with_g, [{"id": 101, "p": "geo", "v": 0, "note": None,
                             GEO_COLUMN: "POINT (1 2)"},
                            {"id": 102, "p": "geo", "v": 1, "note": None,
                             GEO_COLUMN: "POINT (3 4)"}])


def _geo_statements(state, args):
    return [f"{HELPER_PREFIX}geo-append --namespace {state.namespace} "
            f"--table {state.table_name} --column {GEO_COLUMN}"]


def _geo_bounds(op, obs) -> None:
    """Graded, from object storage only (Spark 3.5 cannot read a geometry table).

    * metadata.json has the geometry column and a new current snapshot;
    * the helper's data file is live in that snapshot with 2 records (the physical
      observer: Avro leaves, Parquet leaves via Spark's reader, RL-0084);
    * its bounds for the geometry field are the points' bounding box, (1, 2) / (3, 4),
      in the spec's serialisation, wherever the writer release put them: the legacy
      lower/upper bound maps (stable writers) or the typed geo bounds of main's root
      manifest (V4-F09).
    """
    from .families import _maint_physical as mp
    meta = op.probe.metadata(op.after.namespace, op.after.table_name) or {}
    schemas = {s.get("schema-id"): s for s in meta.get("schemas") or []}
    current = schemas.get(meta.get("current-schema-id")) or {}
    field = next((f for f in current.get("fields") or [] if f.get("name") == GEO_COLUMN), {})
    obs.add("geometry column in metadata.json", True,
            str(field.get("type", "")).startswith("geometry"))
    helper = {}
    try:
        helper = json.loads(getattr(op.run, "stdout", "") or "{}")
    except ValueError:
        pass
    obs.evidence["helper_payload"] = helper
    data_file = helper.get("data_file")
    snapshot = snapshot_by_id(meta, meta.get("current-snapshot-id"))
    obs.evidence["snapshot"] = {k: snapshot.get(k) for k in
                                ("snapshot-id", "manifest-list", "root-manifest", "summary")}
    observed = mp.observe(op.probe.ctx, op.after.namespace, op.after.table_name,
                          all_snapshots=False)
    obs.evidence["observer_errors"] = observed.get("errors")
    obs.evidence["manifest_reader"] = observed.get("manifest_reader")
    live = mp.live_data(observed, meta.get("current-snapshot-id"))
    entry = live.get(mp.key_of(data_file) or "") or {}
    obs.add("helper data file live in the current snapshot with 2 records",
            2, entry.get("record_count"))
    want = {"lower": GEO_LOWER_HEX, "upper": GEO_UPPER_HEX}
    stats = (entry.get("content_stats") or {}).get(GEO_COLUMN)
    if "root-manifest" in snapshot:
        # V4-F09 on main: typed bounds in the root manifest's content_stats (V4-F08).
        obs.evidence["typed_geo_stats"] = stats
        obs.add("main root manifest: typed geo bounds of the geometry column", want,
                typed_geo_bounds(stats))
        return
    fid = str(field.get("id"))
    obs.add("legacy bound maps: geometry lower/upper = bounding box of the points", want,
            {"lower": (entry.get("lower_bounds") or {}).get(fid),
             "upper": (entry.get("upper_bounds") or {}).get(fid)})


def _xy_hex(value) -> str | None:
    """A geometry bound as the spec's serialisation (x then y, LE doubles), whatever
    representation the reader returned: a struct with x/y, a list, or base64 bytes."""
    import base64
    import struct
    if isinstance(value, dict) and "x" in value and "y" in value:
        return struct.pack("<dd", float(value["x"]), float(value["y"])).hex()
    if isinstance(value, (list, tuple)) and len(value) >= 2:
        return struct.pack("<dd", float(value[0]), float(value[1])).hex()
    if isinstance(value, str):
        try:
            return base64.b64decode(value)[:16].hex()
        except ValueError:
            return None
    return None


def typed_geo_bounds(stats) -> dict | None:
    """``content_stats[<geometry column>]`` -> {"lower", "upper"} hex, or None."""
    if not isinstance(stats, dict):
        return None
    lower = next((stats[k] for k in ("lower_bound", "geo_lower", "lower") if k in stats), None)
    upper = next((stats[k] for k in ("upper_bound", "geo_upper", "upper") if k in stats), None)
    if lower is None and upper is None:
        return None
    return {"lower": _xy_hex(lower), "upper": _xy_hex(upper)}


def _append_one(state, args):
    return with_rows(state, rows_of(state) + [{"id": 9, "p": "v4", "v": 90, "note": "layout"}],
                     "append")


SPECS = (
    OpSpec(
        "FORMAT.v4_snapshot_timestamp_ahead", _timestamp_statements(1),
        lambda s, a: with_snapshot(s, HELPER_SNAPSHOT),
        (main_rows(), _child_snapshot(1)),
        fixture=NONE, helper=True, schema_agnostic=True,
        tags=("format_evolution",), evidence=AUDIT + " V4-F02 (positive control)",
    ),
    OpSpec(
        "FORMAT.v4_snapshot_timestamp_behind", _timestamp_statements(-1),
        lambda s, a: with_snapshot(s, HELPER_SNAPSHOT),
        (main_rows(), _child_snapshot(-1)),
        fixture=NONE, helper=True, schema_agnostic=True,
        reject_checks=(_no_new_snapshot,),
        tags=("format_evolution",), evidence=AUDIT + " V4-F02 (rejection path, D-P4-4)",
    ),
    OpSpec(
        "FORMAT.v4_geo_bounds", _geo_statements, _geo_effect, (_geo_bounds,),
        fixture=NONE, helper=True, schema_agnostic=True,
        tags=("format_evolution",), evidence=AUDIT + " V4-F09 (D-P4-4)",
    ),
    OpSpec(
        "FORMAT.v4_manifest_layout",
        lambda s, a: [f"INSERT INTO {fq(s)} (id, p, v, note) VALUES (9, 'v4', 90, 'layout')"],
        _append_one,
        (main_rows(), _pointers_exist, _layout_observation),
        fixture=NONE, tags=("format_evolution",),
        evidence=AUDIT + " V4-F05 / V4-F14 / V4-F08",
    ),
)

#: Format evolution into V4 (cell format 3): the existing explicit-upgrade adapter,
#: bound 3 -> 4. It already declares a V4 target UNKNOWN ("V4 is a draft format"), so
#: its atomic case is a probe; its oracles are the evolution family's (format-version
#: and table uuid from metadata.json, history preserved).
from .families.format import UpgradeFormat  # noqa: E402

ADAPTERS = tuple(DataPlaneAdapter(spec) for spec in SPECS) + (
    UpgradeFormat("FORMAT.v4_upgrade_3_4", source_format=3),
)
