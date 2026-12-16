"""Phase 4 Step 3: adapters split into discovered families; capability evidence files.

A pure move: readiness stays 14 READY / 328 NO_ADAPTER, every adapter is the same
class re-exported from planner.operations, and discovery refuses malformed families
instead of skipping them.
"""

from __future__ import annotations

import json
import shutil
import types
from pathlib import Path

import pytest

from iceberg_compat.adapters import capability, registry
from iceberg_compat.adapters.base import BaseAdapter, Capability, CapabilityKey
from iceberg_compat.planner import operations
from iceberg_compat.planner.state import PlanningState, TableState

REPO = Path(__file__).resolve().parents[2]


def _inventory() -> list[dict]:
    return json.loads((REPO / "spec/phase1/operations.json").read_text())


#: The 14 operations READY at the Step 3 pure move. Phase 4 batches add adapters
#: (Batch C: SNAP, REF, META), so the READY count grows; these 14 must stay READY.
PHASE3_READY = frozenset({
    "DELETE.row_cow", "DELETE.row_mor", "FORMAT.upgrade_2_3", "MAINT.rewrite_binpack",
    "MERGE.duplicate_source", "NS.create", "PART.add_identity", "READ.scan",
    "READ.snapshot_id_sql", "REF.tag_create", "SCHEMA.rename_top", "TABLE.create_empty",
    "WRITE.conditional_overwrite", "WRITE.insert_values",
})


def test_readiness_is_unchanged_by_the_split():
    readiness = operations.Registry([o["operation_id"] for o in _inventory()]).readiness()
    values = list(readiness.values())
    assert len(readiness) == 342
    assert {op for op, r in readiness.items() if r == "READY"} >= PHASE3_READY
    discovered = {a.operation_id for a in registry.discover()}
    assert values.count("READY") == len(discovered)
    assert values.count("NO_ADAPTER") == 342 - len(discovered)


def test_discovery_finds_every_family_module_and_nothing_else():
    found = registry.families()
    assert set(found) >= {"DELETE", "FORMAT", "MAINT", "MERGE", "NS", "PART", "READ",
                          "REF", "SCHEMA", "TABLE", "WRITE"}
    # Every module found is a real inventory category (no stray modules).
    categories = {o["category"] for o in _inventory()}
    assert set(found) <= categories
    assert sorted(a.operation_id for a in operations.PHASE3_ADAPTERS) == sorted(
        op for ops in found.values() for op in ops)
    ids = [a.operation_id for a in registry.discover()]
    assert ids == sorted(ids), "canonical order, independent of module layout"


def test_planner_operations_re_exports_the_same_classes():
    from iceberg_compat.adapters.families import read, table, write
    assert operations.CreateTable is table.CreateTable
    assert operations.InsertValues is write.InsertValues
    assert operations.ReadScan is read.ReadScan
    assert operations.BaseAdapter is BaseAdapter


def _fake(name: str, family, adapters) -> types.ModuleType:
    module = types.ModuleType(f"{registry.PACKAGE}.{name}")
    module.FAMILY = family
    module.ADAPTERS = adapters
    return module


class _Adapter(BaseAdapter):
    def __init__(self, operation_id: str):
        self.operation_id = operation_id


@pytest.mark.parametrize("module, message", [
    (_fake("write", "write", (_Adapter("WRITE.x"),)), "upper-case"),
    (_fake("writes", "WRITE", (_Adapter("WRITE.x"),)), "named write.py"),
    (_fake("write", "WRITE", ()), "non-empty tuple"),
    (_fake("write", "WRITE", (object(),)), "not a BaseAdapter"),
    (_fake("write", "WRITE", (_Adapter("READ.scan"),)), "not in family"),
])
def test_discovery_refuses_malformed_families(monkeypatch, module, message):
    monkeypatch.setattr(registry, "family_modules", lambda: [module])
    with pytest.raises(registry.FamilyError, match=message):
        registry.discover()


def test_discovery_refuses_duplicate_operation_ids(monkeypatch):
    a = _fake("write", "WRITE", (_Adapter("WRITE.x"),))
    b = _fake("write", "WRITE", (_Adapter("WRITE.x"),))
    monkeypatch.setattr(registry, "family_modules", lambda: [a, b])
    with pytest.raises(registry.FamilyError, match="duplicate"):
        registry.discover()


# --- spec/capability/<family>.json ------------------------------------------------

def test_every_inventory_category_has_an_evidence_file_and_all_load():
    categories = {o["category"] for o in _inventory()}
    files = {p.stem.upper() for p in (REPO / capability.CAPABILITY_DIR).glob("*.json")}
    assert files == categories and len(files) == 21
    assert set(registry.families()) <= files
    capability.load(REPO)


def test_planner_default_evidence_is_still_empty():
    """An empty `CapabilityEvidence` still defaults to UNKNOWN. (Step 3 docstring said
    nothing loaded the files; since the Step 4 wiring the planner loads them, see
    tests/unit/test_capability_wiring.py. The assertion is unchanged.)"""
    state = PlanningState(table=TableState(), initial_format=None, namespace="n",
                          table_name="t")
    decision = operations.CapabilityEvidence().lookup("WRITE.insert_values", state)
    assert decision.capability is Capability.UNKNOWN


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    (tmp_path / "spec/phase1").mkdir(parents=True)
    shutil.copy(REPO / "spec/phase1/operations.json", tmp_path / "spec/phase1/")
    shutil.copy(REPO / "resolved-lock.json", tmp_path)
    (tmp_path / capability.CAPABILITY_DIR).mkdir(parents=True)
    return tmp_path


def _write(repo: Path, entries: list[dict], family: str = "WRITE") -> None:
    (repo / capability.CAPABILITY_DIR / f"{family.lower()}.json").write_text(
        json.dumps({"family": family, "entries": entries}))


MEASURED = {
    "key": {"operation_id": "WRITE.insert_values", "client": "1.10.1", "server": "1.12.0",
            "table_format": 2},
    "capability": "SUPPORTED", "reason": "measured on the corner pair",
    "evidence": {"basis": "measured", "run": "artifacts/run-x/execution/a.json"},
}


def test_measured_entry_loads_and_the_most_specific_key_wins(repo):
    _write(repo, [MEASURED])
    evidence, counts = capability.load(repo)
    assert counts == {"WRITE": 1}
    state = PlanningState(table=TableState(format_version=2), initial_format=2,
                          namespace="n", table_name="t", client_pin="1.10.1",
                          server_pin="1.12.0")
    assert evidence.lookup("WRITE.insert_values", state).capability is Capability.SUPPORTED
    other = PlanningState(table=TableState(format_version=3), initial_format=3,
                          namespace="n", table_name="t", client_pin="1.10.1",
                          server_pin="1.12.0")
    assert evidence.lookup("WRITE.insert_values", other).capability is Capability.UNKNOWN


@pytest.mark.parametrize("change, message", [
    ({"capability": "UNKNOWN"}, "not recordable"),
    ({"evidence": {"basis": "spec_text", "reference": "doc"}}, "needs basis"),
    ({"evidence": {"basis": "measured"}}, "reference required"),
    ({"reason": ""}, "reference required"),
    ({"key": {"operation_id": "READ.scan"}}, "not a WRITE inventory operation"),
    ({"key": {"operation_id": "WRITE.insert_values", "client": "9.9.9"}}, "not in lock"),
    ({"key": {"operation_id": "WRITE.insert_values", "table_format": 7}}, "format 7"),
])
def test_loader_refuses_defective_entries(repo, change, message):
    _write(repo, [dict(MEASURED, **change)])
    with pytest.raises(capability.CapabilityFileError, match=message):
        capability.load(repo)


def test_loader_refuses_duplicates_and_misnamed_files(repo):
    _write(repo, [MEASURED, MEASURED])
    with pytest.raises(capability.CapabilityFileError, match="duplicate"):
        capability.load(repo)
    (repo / capability.CAPABILITY_DIR / "write.json").unlink()
    (repo / capability.CAPABILITY_DIR / "writes.json").write_text(
        json.dumps({"family": "WRITE", "entries": []}))
    with pytest.raises(capability.CapabilityFileError, match="file name"):
        capability.load(repo)


def test_pinned_main_is_an_accepted_pin(repo):
    _write(repo, [dict(MEASURED, key={"operation_id": "WRITE.insert_values",
                                      "client": "main-3c9c63e64aea", "table_format": 4})])
    _, counts = capability.load(repo)
    assert counts == {"WRITE": 1}
    assert CapabilityKey("WRITE.insert_values", "main-3c9c63e64aea", None, 4).specificity() == 2
