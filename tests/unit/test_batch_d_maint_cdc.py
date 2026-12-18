"""Batch D (Phase 4 Step 4): MAINT and CDC adapters, their oracles and fixtures.

Table-driven over all 30 operations:

* positive control: an observation of the effect the operation should have makes the
  physical oracle pass;
* negative control: a no-op (after == before, which leaves the rows equal, i.e. what a
  rows-only oracle would accept) makes it fail; the two safe negatives are instead
  checked to be refused structurally and covered by a registered expected rejection;
* one mutation test per family: a single wrong detail in an otherwise correct
  observation is caught.

Observations are synthetic but have the exact shape `_maint_physical.observe` records
(the Avro decoder and the shape were checked against live storage; the live smoke runs
are under artifacts/run-p4d-smoke-*). Plus: the Avro and Puffin decoders, and the
executor hooks (fixture invalid -> BLOCKED_FIXTURE; physical failure ->
FAIL_CORRECTNESS) through Batch C's standard hooks, against the real `execute_plan` with I/O faked.
"""

from __future__ import annotations

import copy
import io
import json
import struct
import zlib
from pathlib import Path

import pytest

from iceberg_compat.adapters.base import Applicability, Capability, CapabilityEvidence
from iceberg_compat.adapters.families import _maint_physical as mp
from iceberg_compat.adapters.families import cdc, maint
from iceberg_compat.adapters.families._maint_fixtures import live_tokens
from iceberg_compat.planner.workloads import Policy, initial_state
from iceberg_compat.runner import expected_rejections as er

REPO = Path(__file__).resolve().parents[2]
LOC = "s3://warehouse/wg/t/"
OLD, NOW = "2020-01-01T00:00:00.000Z", "2026-12-16T08:00:00.000Z"


# ---------------------------------------------------------------------------
# Observation builder
# ---------------------------------------------------------------------------

def f(name, rc=1, content=0, seq=1, p=None, ref=None, fmt="PARQUET", sort=0):
    out = {"content": content, "file_path": LOC + "data/" + name, "record_count": rc,
           "file_format": fmt, "sort_order_id": sort, "seq": seq}
    if p is not None:
        out["lower_bounds"] = {"2": p.encode().hex()}
        out["upper_bounds"] = {"2": p.encode().hex()}
        out["partition"] = {"p": p}
    if ref:
        out["referenced_data_file"] = LOC + "data/" + ref
    return out


def build(snaps, *, refs=None, extra=None, pointer="m9", log=("m0", "m1"),
          statistics=(), pstats=(), sort_id=0, summaries=None):
    """snaps: [(snapshot_id, [manifest_name, ...])]; manifests: name -> (content, files)."""
    manifests_spec = {}
    lists, manifests, objects = {}, {}, {}
    snapshots = []
    for sid, mlist in snaps:
        lists[str(sid)] = []
        for name, content, files in mlist:
            path = LOC + "metadata/" + name + ".avro"
            lists[str(sid)].append({"manifest_path": path, "content": content,
                                    "added_snapshot_id": sid})
            manifests[path] = [{"status": 1, "snapshot_id": sid, "sequence_number": x["seq"],
                                "file": {k: v for k, v in x.items() if k != "seq"}}
                               for x in files]
            manifests_spec[path] = True
            objects[mp.key_of(path)] = {"last_modified": NOW, "size": 10}
            for x in files:
                objects[mp.key_of(x["file_path"])] = {"last_modified": NOW, "size": 10}
        ml = LOC + f"metadata/snap-{sid}.avro"
        objects[mp.key_of(ml)] = {"last_modified": NOW, "size": 10}
        snapshots.append({"snapshot-id": sid, "parent-snapshot-id": None,
                          "sequence-number": sid, "timestamp-ms": 1_700_000_000_000 + sid,
                          "manifest-list": ml,
                          "summary": (summaries or {}).get(sid, {"operation": "append"})})
    for m in (pointer, *log):
        objects[f"wg/t/metadata/{m}.metadata.json"] = {"last_modified": NOW, "size": 10}
    for s in list(statistics) + list(pstats):
        objects[mp.key_of(s["statistics-path"])] = {"last_modified": NOW,
                                                    "size": s["file-size-in-bytes"]}
    objects.update(extra or {})
    return {
        "errors": [], "pointer": LOC + f"metadata/{pointer}.metadata.json",
        "objects": objects,
        "metadata": {
            "current_snapshot_id": snaps[-1][0] if snaps else None,
            "snapshots": snapshots,
            "refs": refs or {"main": {"snapshot-id": snaps[-1][0], "type": "branch"}},
            "metadata_log": [LOC + f"metadata/{m}.metadata.json" for m in log],
            "statistics": list(statistics), "partition_statistics": list(pstats),
            "properties": {}, "default_sort_order_id": sort_id,
            "default_spec_id": 0, "partition_specs": [],
        },
        "manifest_lists": lists, "manifests": manifests,
    }


BASE_FILES = [f("a1", p="a"), f("a2", p="a", seq=1), f("b1", p="b", seq=2), f("b2", p="b", seq=2)]


def base_chain(n):
    """n snapshots; snapshot i adds file x<i> in its own manifest and reuses earlier ones."""
    snaps = []
    for i in range(1, n + 1):
        snaps.append((i, [(f"m{j}", 0, [f(f"x{j}", seq=j)]) for j in range(1, i + 1)]))
    return snaps


def prepared(adapter, args, before, planted=()):
    state = adapter.physical_fixture_state(initial_state(2, seeded=True), args)
    tokens = live_tokens(state.table)
    ids = mp.snapshot_ids(before)
    return state, {"observation": before, "token_map": dict(zip(tokens, ids)),
                   "fixture": {"planted": list(planted)}, "fixture_valid": True}


# ---------------------------------------------------------------------------
# One case per adapter: (before, positive after, stdout, prepared extras)
# ---------------------------------------------------------------------------

def _expire_case(adapter):
    args = (list(adapter.parameter_domain(
        adapter.physical_fixture_state(initial_state(2, seeded=True), {}), None)) or [{}])[0]
    state = adapter.physical_fixture_state(initial_state(2, seeded=True), args)
    tokens = live_tokens(state.table)
    before = build(base_chain(len(tokens)),
                   refs={name: {"snapshot-id": tokens.index(tok) + 1}
                         for name, tok in state.table.refs})
    expired = {tokens.index(t) + 1 for t in adapter.expired_tokens(state, args)}
    kept = [s for s in base_chain(len(tokens)) if s[0] not in expired]
    after = build(kept, pointer="m10", refs=before["metadata"]["refs"])
    for sid in expired:  # manifest m<sid> stays: later snapshots still list it
        after["objects"][f"wg/t/metadata/m{sid}.avro"] = before["objects"][f"wg/t/metadata/m{sid}.avro"]
        after["objects"][f"wg/t/data/x{sid}"] = before["objects"][f"wg/t/data/x{sid}"]
    after["objects"].update({k: v for k, v in before["objects"].items() if k.endswith(".metadata.json")})
    return args, before, after, ""


def _orphan_case(adapter):
    old = {"label": "old", "key": "wg/t/data/maint-orphan-old-1.parquet", "backdated": True}
    recent = {"label": "recent", "key": "wg/t/data/maint-orphan-recent-1.parquet",
              "backdated": False}
    planted = [old, recent] if adapter.recipe == "orphan_old_and_recent" else [old]
    extra = {old["key"]: {"last_modified": OLD, "size": 5},
             "wg/t/data/stale-recent.parquet": {"last_modified": NOW, "size": 5}}
    if len(planted) == 2:
        extra[recent["key"]] = {"last_modified": NOW, "size": 5}
    before = build(base_chain(2), extra=extra)
    after = copy.deepcopy(before)
    stdout = ""
    if adapter.dry_run:
        stdout = "s3://warehouse/" + old["key"] + "\n"
    else:
        after["objects"].pop(old["key"])
    return {}, before, after, stdout, planted


def _rewrite_case(adapter):
    selected_p = "a" if isinstance(adapter, maint.RewriteFiltered) else None
    before = build([(1, [("m1", 0, BASE_FILES[:2])]), (2, [("m1", 0, BASE_FILES[:2]),
                                                           ("m2", 0, BASE_FILES[2:])])])
    keep = [x for x in BASE_FILES if selected_p and x["lower_bounds"]["2"] != "61"]
    new = f("n1", rc=4 - len(keep), seq=3)
    after = build([(1, [("m1", 0, BASE_FILES[:2])]),
                   (2, [("m1", 0, BASE_FILES[:2]), ("m2", 0, BASE_FILES[2:])]),
                   (3, [("m3", 0, keep + [new])])],
                  summaries={3: {"operation": "replace"}}, pointer="m10")
    return {}, before, after, ""


def _mor_case(adapter):
    files = BASE_FILES + [f("F", rc=3, seq=3)]
    deletes = [f("F-pos-deletes", content=1, seq=4, ref="F"), f("F-eq", content=2, seq=5)]
    before = build([(1, [("m1", 0, files[:2])]), (2, [("m1", 0, files[:2])]),
                    (3, [("m1", 0, files)]), (4, [("m1", 0, files), ("d1", 1, deletes[:1])]),
                    (5, [("m1", 0, files), ("d1", 1, deletes[:1]), ("d2", 1, deletes[1:])])])
    after = copy.deepcopy(before)
    new = build([(6, [("m6", 0, [f("n1", rc=5, seq=6)]), ("d1", 1, deletes[:1]),
                      ("d2", 1, deletes[1:])])], summaries={6: {"operation": "replace"}},
                pointer="m10")
    _merge(after, new)
    return {}, before, after, ""


def _merge(into, extra):
    into["pointer"] = extra["pointer"]
    into["objects"].update(extra["objects"])
    into["metadata"]["snapshots"] += extra["metadata"]["snapshots"]
    into["metadata"]["current_snapshot_id"] = extra["metadata"]["current_snapshot_id"]
    into["manifest_lists"].update(extra["manifest_lists"])
    into["manifests"].update(extra["manifests"])


def _manifests_case(adapter):
    content = adapter.content
    data = BASE_FILES
    dels = [f("d-1", content=1, seq=2, ref="a1"), f("d-2", content=2, seq=3)]
    if content == 0:
        snaps = [(1, [("m1", 0, data[:2])]), (2, [("m1", 0, data[:2]), ("m2", 0, data[2:])])]
        new = (3, [("m3", 0, data)])
    else:
        snaps = [(1, [("m1", 0, data)]), (2, [("m1", 0, data), ("d1", 1, dels[:1])]),
                 (3, [("m1", 0, data), ("d1", 1, dels[:1]), ("d2", 1, dels[1:])])]
        new = (4, [("m1", 0, data), ("d3", 1, dels)])
    before = build(snaps)
    after = copy.deepcopy(before)
    _merge(after, build([new], summaries={new[0]: {"operation": "replace"}}, pointer="m10"))
    return {}, before, after, ""


def _posdel_case(adapter):
    filtered = isinstance(adapter, maint.RewritePositionDeletesFiltered)
    data = [f("M", rc=3, seq=1, p="m"), f("N", rc=3, seq=1, p="n")] if filtered else [f("F", rc=3)]
    dels = [f("dm1", content=1, seq=2, ref=data[0]["file_path"].rsplit("/", 1)[1],
              p="m" if filtered else None),
            f("dm2", content=1, seq=3, ref=data[0]["file_path"].rsplit("/", 1)[1],
              p="m" if filtered else None)]
    if filtered:
        dels += [f("dn1", content=1, seq=4, ref="N", p="n")]
    before = build([(1, [("m1", 0, data), ("d1", 1, dels)])])
    after = copy.deepcopy(before)
    replaced = [f("dm3", content=1, seq=3, ref=dels[0]["referenced_data_file"].rsplit("/", 1)[1],
                  p="m" if filtered else None)] + dels[2:]
    _merge(after, build([(2, [("m1", 0, data), ("d9", 1, replaced)])], pointer="m10"))
    return {}, before, after, ""


def _dangling_case(adapter):
    data = [f("R", rc=6, seq=5)]
    dangling = f("P", content=1, seq=4, ref="F")
    before = build([(1, [("m1", 0, data), ("d1", 1, [dangling])])])
    after = copy.deepcopy(before)
    _merge(after, build([(2, [("m2", 0, [f("R2", rc=6, seq=6)])])],
                        summaries={2: {"operation": "replace"}}, pointer="m10"))
    return {}, before, after, ""


def _stats_case(adapter):
    before = build(base_chain(2))
    after = copy.deepcopy(before)
    path = LOC + "metadata/2-stats.stats"
    entry = {"snapshot-id": 2, "statistics-path": path, "file-size-in-bytes": 99}
    if isinstance(adapter, maint.ComputeTableStats):
        after["metadata"]["statistics"] = [entry]
        ndv = {"1": 4, "2": 2, "3": 4, "4": 3}  # base rows: id, p, v, note (one null)
        after["puffin_footers"] = {mp.key_of(path): {"blobs": [
            {"type": "apache-datasketches-theta-v1", "fields": [int(k)], "snapshot-id": 2,
             "properties": {"ndv": str(v)}} for k, v in ndv.items()]}}
    else:
        after["metadata"]["partition_statistics"] = [entry]
    after["objects"][mp.key_of(path)] = {"last_modified": NOW, "size": 99}
    return {}, before, after, ""


def _metadata_case(adapter):
    before = build(base_chain(2), pointer="m3", log=("m0", "m1", "m2"))
    after = build(base_chain(2), pointer="m4", log=("m3",))
    return {}, before, after, ""


def _cdc_case(adapter):
    files = {1: [f("c1", rc=2, seq=1)], 2: [f("c2", rc=2, seq=2)],
             3: [f("C", rc=2, seq=3)], 4: [f("C2", rc=2, seq=4)]}
    snaps = [(1, [("m1", 0, files[1])]), (2, [("m1", 0, files[1]), ("m2", 0, files[2])]),
             (3, [("m1", 0, files[1]), ("m2", 0, files[2]), ("m3", 0, files[3])]),
             (4, [("m1", 0, files[1]), ("m2", 0, files[2]), ("m4", 0, files[4])])]
    before = build(snaps)
    rows = cdc.VARIANTS[adapter.operation_id][1]
    stdout = "\n".join(cdc.PREFIX + json.dumps(r) for r in rows)
    return {}, before, copy.deepcopy(before), stdout


def case_for(adapter):
    if isinstance(adapter, cdc.Changelog):
        out = _cdc_case(adapter)
    elif isinstance(adapter, maint._Expire):
        out = _expire_case(adapter)
    elif isinstance(adapter, maint._Orphan):
        args, before, after, stdout, planted = _orphan_case(adapter)
        return args, before, after, stdout, planted
    elif isinstance(adapter, (maint.RewriteMergeOnRead,)):
        out = _mor_case(adapter)
    elif isinstance(adapter, maint.RemoveDanglingDeletes):
        out = _dangling_case(adapter)
    elif isinstance(adapter, maint._Rewrite):
        out = _rewrite_case(adapter)
    elif isinstance(adapter, maint.RewriteManifests):
        out = _manifests_case(adapter)
    elif isinstance(adapter, maint.RewritePositionDeletes):
        out = _posdel_case(adapter)
    elif isinstance(adapter, (maint.ComputeTableStats, maint.ComputePartitionStats)):
        out = _stats_case(adapter)
    elif isinstance(adapter, maint.MetadataRetention):
        out = _metadata_case(adapter)
    else:
        raise AssertionError(adapter.operation_id)
    return (*out, ())


SAFE_NEGATIVES = {"MAINT.expire_current", "MAINT.rewrite_hilbert"}
ALL = sorted(maint.ADAPTERS + cdc.ADAPTERS, key=lambda a: a.operation_id)
POSITIVE = [a for a in ALL if a.operation_id not in SAFE_NEGATIVES]


def verify(adapter, args, before, after, stdout, planted):
    state, prep = prepared(adapter, args, before, planted)
    # As in execute_plan: the success model is computed from the pre-fixture state.
    success = adapter.expected_effect(initial_state(2, seeded=True), args, "success").state
    return adapter.physical_verify(state, success, args, prep, after, stdout)


def test_all_thirty_operations_have_an_adapter():
    inventory = json.loads((REPO / "spec/phase1/operations.json").read_text())
    wanted = {o["operation_id"] for o in inventory if o["category"] in ("MAINT", "CDC")}
    assert {a.operation_id for a in ALL} == wanted and len(wanted) == 30


@pytest.mark.parametrize("adapter", POSITIVE, ids=lambda a: a.operation_id)
def test_positive_control(adapter):
    args, before, after, stdout, planted = case_for(adapter)
    result = verify(adapter, args, before, after, stdout, planted)
    assert result["passed"], {k: v for k, v in result["assertions"].items() if not v["passed"]}


@pytest.mark.parametrize("adapter", POSITIVE, ids=lambda a: a.operation_id)
def test_negative_control_a_no_op_is_caught(adapter):
    """after == before keeps the rows equal: exactly what a rows-only oracle accepts."""
    args, before, _after, stdout, planted = case_for(adapter)
    if isinstance(adapter, (cdc.Changelog, maint._Orphan)):
        stdout = ""  # the view / dry run returned nothing
    result = verify(adapter, args, before, copy.deepcopy(before), stdout, planted)
    assert not result["passed"]


def test_an_oracle_that_cannot_see_fails():
    adapter = maint.ExpireByTime()
    args, before, after, stdout, planted = case_for(adapter)
    after["errors"] = ["object listing failed"]
    assert not verify(adapter, args, before, after, stdout, planted)["passed"]


# ---------------------------------------------------------------------------
# Mutation tests, one per family
# ---------------------------------------------------------------------------

def test_mutation_maint_one_extra_deleted_object_is_caught():
    """Orphan cleanup that also deletes one referenced manifest must fail."""
    adapter = maint.OrphanDelete()
    args, before, after, stdout, planted = case_for(adapter)
    assert verify(adapter, args, before, after, stdout, planted)["passed"]
    mutated = copy.deepcopy(after)
    mutated["objects"].pop("wg/t/metadata/m1.avro")
    result = verify(adapter, args, before, mutated, stdout, planted)
    assert not result["passed"]
    assert not result["assertions"]["no_referenced_object_removed"]["passed"]


def test_mutation_cdc_one_wrong_change_row_is_caught():
    adapter = next(a for a in cdc.ADAPTERS if a.operation_id == "CDC.update_images")
    args, before, after, stdout, planted = case_for(adapter)
    assert verify(adapter, args, before, after, stdout, planted)["passed"]
    mutated = stdout.replace('"UPDATE_AFTER"', '"INSERT"')
    assert not verify(adapter, args, before, after, mutated, planted)["passed"]


def test_cdc_carryover_leak_is_caught():
    adapter = next(a for a in cdc.ADAPTERS if a.operation_id == "CDC.carryover")
    args, before, after, stdout, planted = case_for(adapter)
    leaked = stdout + "\n" + cdc.PREFIX + json.dumps(cdc.S4_CARRYOVER[0])
    result = verify(adapter, args, before, after, leaked, planted)
    assert not result["assertions"]["carryover_rows_not_emitted"]["passed"]


# ---------------------------------------------------------------------------
# Safe negatives
# ---------------------------------------------------------------------------

def test_expire_current_is_a_registered_safe_negative():
    adapter = maint.ExpireCurrentRejected()
    root = initial_state(2, seeded=True)
    assert adapter.structural_precondition(root, {}).applicability is Applicability.EXPECTED_NEGATIVE
    assert adapter.expected_effect(root, {}, "success").is_unknown
    tagged = root.with_table(root.table.add_ref("t", root.table.current_snapshot.token))
    assert adapter.structural_precondition(tagged, {}).applicability is Applicability.NOT_APPLICABLE
    stderr = ("java.lang.IllegalArgumentException: Cannot expire 123. Still referenced by "
              "refs: [main]")
    entry = er.load(REPO).find(client="1.12.0", server="1.12.0",
                               operation="MAINT.expire_current", table_format=2)
    assert entry is not None and entry.matches([stderr])
    assert not entry.matches([stderr.replace("[main]", "[main, t]")])


def test_hilbert_is_known_unsupported_with_a_registered_rejection():
    adapter = maint.RewriteHilbertRejected()
    root = initial_state(2, seeded=True)
    decision = adapter.capability(root, {}, CapabilityEvidence())
    assert decision.capability is Capability.KNOWN_UNSUPPORTED
    entry = er.load(REPO).find(client="1.10.1", server="1.12.0",
                               operation="MAINT.rewrite_hilbert", table_format=3)
    assert entry.matches(["java.lang.IllegalArgumentException: unsupported strategy: "
                          "hilbert. Only binpack or sort is supported"])


# ---------------------------------------------------------------------------
# Planner side: binding, format floors, search bound
# ---------------------------------------------------------------------------

def test_runtime_placeholders_bind_from_the_observation_and_never_leak():
    adapter = maint.ExpireIds()
    args, before, *_ = case_for(adapter)
    state, prep = prepared(adapter, args, before)
    sql = adapter.physical_bind(adapter.compile(state, args, "A"), prep)
    assert "snapshot_ids => array(1)" in sql[0] and "{{" not in sql[0]
    with pytest.raises(ValueError):
        adapter.physical_bind(["CALL x({{sid:s9}})"], prep)


@pytest.mark.parametrize("op", ["MAINT.rewrite_mor", "MAINT.rewrite_delete_manifests",
                                "MAINT.rewrite_position_deletes",
                                "MAINT.rewrite_position_filter", "MAINT.remove_dangling"])
def test_delete_file_operations_are_below_floor_on_v1(op):
    adapter = next(a for a in ALL if a.operation_id == op)
    decision = adapter.capability(initial_state(1, seeded=True), {}, CapabilityEvidence())
    assert decision.capability is Capability.KNOWN_UNSUPPORTED


def test_a_second_maintenance_step_is_still_applicable():
    """RL-0034: the one-maintenance-step budget is a SEARCH bound, not an Iceberg
    applicability rule. Expire-then-rewrite on one table is valid, and curated or
    dynamic histories may contain it."""
    root = initial_state(2, seeded=True)
    after = maint.ExpireByTime().expected_effect(root, {}, "success").state
    second = maint.RewriteFiltered()
    args = (list(second.parameter_domain(after, Policy())) or [{}])[0]
    decision = second.structural_precondition(after, args)
    assert "one maintenance step" not in (decision.reason or "")


def test_the_default_search_has_no_per_family_cap_and_an_explicit_one_still_works(repo_root):
    """D19: the D17 stopgap (one MAINT and one CDC step per generated history) is no
    longer the default; the coverage budget bounds growth. The cap stays available
    as an explicit, search-only budget."""
    import json

    from iceberg_compat.planner.operations import CapabilityEvidence, Registry
    from iceberg_compat.planner.workloads import explore

    assert Policy().max_steps_per_family == ()
    inventory = [o["operation_id"] for o in json.loads(
        (repo_root / "spec/phase1/operations.json").read_text())]
    registry = Registry(inventory, adapters=ALL)
    capped = Policy(max_semantic_operations=2, search_mode="exhaustive",
                    max_steps_per_family=(("MAINT", 1), ("CDC", 1)))
    emitted, _ = explore(initial_state(2, seeded=True), registry, capped,
                         CapabilityEvidence())
    for workload in emitted:
        families = [a.operation_id.split(".", 1)[0] for a in workload.actions]
        assert families.count("MAINT") <= 1 and families.count("CDC") <= 1
    uncapped, _ = explore(initial_state(2, seeded=True), registry,
                          Policy(max_semantic_operations=2, search_mode="exhaustive"),
                          CapabilityEvidence())
    assert any([a.operation_id.split(".", 1)[0] for a in w.actions].count("MAINT") == 2
               for w in uncapped)


def test_rewrite_binpack_keeps_its_evidence_only_capability():
    """WG-10 relies on it (coordinator, D13): no documentation claim was added."""
    decision = maint.RewriteDataFiles().capability(initial_state(2, seeded=True), {},
                                                   CapabilityEvidence())
    assert decision.capability is Capability.UNKNOWN


# ---------------------------------------------------------------------------
# Decoders
# ---------------------------------------------------------------------------

def _zz(n):
    n = (n << 1) ^ (n >> 63)
    out = b""
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out += bytes([b | 0x80])
        else:
            return out + bytes([b])


def _bytes(b):
    return _zz(len(b)) + b


def test_avro_container_round_trip_deflate():
    schema = json.dumps({"type": "record", "name": "r", "fields": [
        {"name": "id", "type": "long"}, {"name": "path", "type": "string"},
        {"name": "opt", "type": ["null", "int"]},
        {"name": "m", "type": {"type": "array", "items": {"type": "record", "name": "kv",
                                                           "fields": [{"name": "key", "type": "int"},
                                                                      {"name": "value", "type": "bytes"}]}}}]})
    rec = _zz(-7) + _bytes(b"s3://w/x") + _zz(1) + _zz(5) + _zz(1) + _zz(2) + _bytes(b"\x61") + _zz(0)
    block = zlib.compress(rec + rec)[2:-4]
    sync = b"S" * 16
    meta = _zz(2) + _bytes(b"avro.schema") + _bytes(schema.encode()) + _bytes(b"avro.codec") + _bytes(b"deflate") + _zz(0)
    data = b"Obj\x01" + meta + sync + _zz(2) + _bytes(block) + sync
    _, records = mp.read_avro(data)
    assert records == [{"id": -7, "path": "s3://w/x", "opt": 5, "m": [{"key": 2, "value": b"a"}]}] * 2
    with pytest.raises(mp.AvroError):
        mp.read_avro(data[:-1] + b"X")


def test_puffin_footer():
    footer = json.dumps({"blobs": [{"fields": [1]}]}).encode()
    data = b"PFA1" + b"blob" + b"PFA1" + footer + struct.pack("<i", len(footer)) + b"\0\0\0\0" + b"PFA1"
    assert mp.read_puffin_footer(data) == {"blobs": [{"fields": [1]}]}
    with pytest.raises(mp.AvroError):
        mp.read_puffin_footer(b"nope" * 5)


# ---------------------------------------------------------------------------
# Executor hook (I/O faked; real execute_plan)
# ---------------------------------------------------------------------------

class _Hooked(maint.ExpireByTime):
    """Real PhysicalMixin hooks; only the I/O-bound pieces are replaced."""

    def __init__(self, valid, passed):
        self.valid, self.passed = valid, passed

    def physical_prepare(self, ctx, state, args, classpath):
        check = mp.check(self.valid, True, self.valid)
        return {"fixture_valid": self.valid, "token_map": {"s1": 1, "s2": 2},
                "observation": build(base_chain(2)), "fixture": {}, "checks": {"c": check}}

    def physical_observe(self, ctx, state, args):
        return {}

    def physical_verify(self, *a):
        return {"passed": self.passed, "assertions": {}}


@pytest.mark.parametrize("valid, passed, expected", [
    (False, True, "BLOCKED_FIXTURE"),
    (True, False, "FAIL_CORRECTNESS"),
    (True, True, "PASS_SUPPORTED"),
])
def test_executor_physical_hook(monkeypatch, valid, passed, expected):
    from iceberg_compat.adapters.spark import SqlResult
    from iceberg_compat.planner.operations import Registry, bind
    from iceberg_compat.runner import execute
    from iceberg_compat.services.state import StackContext

    root = initial_state(2, seeded=True)
    rows = root.table.rows.as_dicts()
    monkeypatch.setattr(execute.spark, "run_sql",
                        lambda c, s, j, **k: SqlResult(0, "", "", [dict(r) for r in rows]
                                                       if s.startswith("SELECT") else []))
    monkeypatch.setattr(execute.reconciliation, "capture_commit_state",
                        lambda ctx, t, n: {"errors": [], "objects": [], "snapshot_ids": []})
    monkeypatch.setattr(execute.compose, "logs", lambda c, tail=400, **k: "x\ny")
    monkeypatch.setattr(execute.jars_service, "classpath", lambda d, c: "cp")
    hooked = _Hooked(valid, passed)
    hooked.operation_id = "MAINT.expire_time"
    inventory = [o["operation_id"] for o in json.loads(
        (REPO / "spec/phase1/operations.json").read_text())]
    result = execute.execute_plan(
        StackContext(project="t", client_release="1.12.0", server_release="1.12.0"),
        candidate_id="c", case_id=None, mode="atomic",
        schedule=(("operation", bind("MAINT.expire_time")),), root=root,
        registry=Registry(inventory, [hooked]), evidence=CapabilityEvidence(),
        jars_dir=Path("/x"), repo=REPO, initial_format=2)
    step = result.steps[0]
    assert step.verdict == expected
    assert step.grading["runtime_preparation"]["checks"]["c"]["passed"] is valid
    if valid:
        # the runtime id reached compile through args["_runtime"]
        assert "TIMESTAMP '2023-11-14 22:13:20.002Z'" in step.sql[0], step.sql
        assert step.grading["state_oracle"]["passed"] is passed


def test_orphan_put_sends_a_content_length(monkeypatch):
    """Regression (run-p4d-smoke-1120): chunked ``-T -`` got HTTP 411 from MinIO, so the
    orphan fixture never planted and MAINT.orphan_delete was BLOCKED_FIXTURE."""
    seen = {}

    def fake(ctx, *args, binary=False, stdin=None, fail=True):
        seen["args"], seen["stdin"], seen["fail"] = args, stdin, fail
        return "200"

    monkeypatch.setattr(mp, "_curl", fake)
    from iceberg_compat.services.state import StackContext
    assert mp.put_object(StackContext(), "k", b"x", backdate_to="2020-01-01T00:00:00Z") == 200
    assert "-T" not in seen["args"] and "--data-binary" in seen["args"]
    assert "X-Minio-Source-Mtime: 2020-01-01T00:00:00Z" in seen["args"]
