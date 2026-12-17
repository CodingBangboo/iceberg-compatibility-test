"""The generalised expected-rejection registry, `spec/expected_rejections/`.

Same rules as the V4 registry (D9, ADR-0007). The negative tests matter most: an
entry without an independent basis, without an exact type+message, for an operation
the inventory lacks, or in the wrong family file must be refused, and an
uncommitted registry must expect nothing.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from iceberg_compat.runner import expected_rejections as er
from iceberg_compat.runner import v4_verdicts as v

REPO = Path(__file__).resolve().parents[2]


def _entry(**overrides) -> dict:
    entry = {
        "id": "ER-MERGE-900",
        "feature": "MERGE.duplicate_source",
        "scope": {"client": "any", "server": "any", "table_format": "any",
                  "operations": ["MERGE.duplicate_source"]},
        "expected_rejection": {"exception": "x.Y", "message": "boom"},
        "basis": {"class": "spec_text", "ref": "r", "path": "p", "line": "1"},
        "registered": {"date": "2026-12-16", "origin": "pre_observation"},
    }
    entry.update(overrides)
    return entry


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A minimal repo: the real inventory plus an empty registry directory."""
    (tmp_path / "spec/phase1").mkdir(parents=True)
    shutil.copy(REPO / "spec/phase1/operations.json", tmp_path / "spec/phase1/")
    (tmp_path / er.REGISTRY_DIR).mkdir(parents=True)
    return tmp_path


def _write(repo: Path, name: str, entries: list[dict], family: str = "MERGE") -> None:
    (repo / er.REGISTRY_DIR / name).write_text(json.dumps({
        "registry": "t", "family": family, "rules": ["r"], "expectations": entries,
    }))


def test_committed_registry_loads_and_matches_the_spark_message():
    registry = er.load(REPO)
    found = registry.find(client="1.10.1", server="1.12.0",
                          operation="MERGE.duplicate_source", table_format=1)
    assert found is not None and found.id == "ER-MERGE-001"
    assert found.source == "spec/expected_rejections/merge.json"
    assert found.matches([
        "org.apache.spark.SparkRuntimeException: [MERGE_CARDINALITY_VIOLATION] The ON "
        "search condition of the MERGE statement matched a single row from the target "
        "table with multiple rows of the source table. This could ..."
    ])
    # type alone, or message alone, is not a match
    assert not found.matches(["org.apache.spark.SparkRuntimeException: other"])
    assert not found.matches(["[MERGE_CARDINALITY_VIOLATION] The ON search condition of "
                              "the MERGE statement matched a single row from the target "
                              "table with multiple rows of the source table."])


def test_every_registry_file_is_valid():
    """Fails the build if any family file is malformed (the loader never treats a
    defect as an empty registry)."""
    er.load(REPO)


@pytest.mark.parametrize("bad, message", [
    ({"basis": {"class": "observed_in_run"}}, "not independent"),
    ({"basis": {"class": "explicit_guard_in_source", "ref": "r", "path": "p"}},
     "ref, path and line"),
    ({"expected_rejection": {"exception": "x.Y", "message": ""}}, "exception and message"),
    ({"scope": {"operations": ["MERGE.no_such_op"]}}, "not in"),
    ({"scope": {"operations": ["WRITE.insert_values"]}}, "not this file's family"),
    ({"scope": {"operations": []}}, "empty"),
    ({"scope": {"operations": ["MERGE.duplicate_source"], "table_format": "2"}},
     "table_format"),
    ({"registered": {"date": "2026-12-16"}}, "origin"),
])
def test_loader_refuses_defective_entries(repo, bad, message):
    _write(repo, "merge.json", [_entry(**bad)])
    with pytest.raises(v.RegistryError, match=message):
        er.load(repo)


def test_loader_refuses_missing_keys_duplicates_and_misnamed_files(repo):
    entry = _entry()
    del entry["basis"]
    _write(repo, "merge.json", [entry])
    with pytest.raises(v.RegistryError, match="lacks 'basis'"):
        er.load(repo)
    _write(repo, "merge.json", [_entry(), _entry()])
    with pytest.raises(v.RegistryError, match="duplicate"):
        er.load(repo)
    (repo / er.REGISTRY_DIR / "merge.json").unlink()
    _write(repo, "merges.json", [_entry()])
    with pytest.raises(v.RegistryError, match="named after its family"):
        er.load(repo)


def test_table_format_scope_is_enforced(repo):
    _write(repo, "merge.json", [_entry(scope={
        "operations": ["MERGE.duplicate_source"], "table_format": [2, 3]})])
    registry = er.load(repo)
    assert registry.find(client="a", server="b", operation="MERGE.duplicate_source",
                         table_format=2)
    assert registry.find(client="a", server="b", operation="MERGE.duplicate_source",
                         table_format=1) is None


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


def test_uncommitted_registry_expects_nothing(repo):
    _git(repo, "init", "-q")
    _git(repo, "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q",
         "--allow-empty", "-m", "root")
    _write(repo, "merge.json", [_entry()])
    registry, record = er.load_for_run(repo)
    assert record["registry_committed_at_head"] is False
    assert registry.expectations == [] and registry.sha256 is None

    _git(repo, "add", "-A")
    _git(repo, "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "-m", "reg")
    registry, record = er.load_for_run(repo)
    assert record["registry_committed_at_head"] is True
    assert [e.id for e in registry.expectations] == ["ER-MERGE-900"]
    assert record["registry_sha256"] == registry.sha256
    assert set(record["files"]) == {"spec/expected_rejections/merge.json"}

    # an edit after the commit voids the whole registry, not just the edited entry
    _write(repo, "merge.json", [_entry(), _entry(id="ER-MERGE-901")])
    registry, record = er.load_for_run(repo)
    assert record["registry_committed_at_head"] is False
    assert registry.expectations == []


def test_v4_registry_is_not_moved():
    """Its path and sha256 are bound into the committed V4 ledger."""
    ledger = json.loads((REPO / "v4/V4-R05-experimental-ledger.json").read_text())
    assert ledger["expectation_registry"]["registry_path"] == v.REGISTRY_RELATIVE_PATH
    assert (REPO / v.REGISTRY_RELATIVE_PATH).exists()


# --- D15: a Spark error class may be the exception "type" ----------------------------

@pytest.mark.parametrize("exception, basis, ok", [
    ("org.apache.spark.SparkRuntimeException", "spec_text", True),
    ("[FIELDS_ALREADY_EXISTS]", "explicit_guard_in_source", True),
    ("[FIELDS_ALREADY_EXISTS]", "spec_text", False),        # must rest on the guard
    ("FIELDS_ALREADY_EXISTS", "explicit_guard_in_source", False),  # unbracketed
    ("[fields_already_exists]", "explicit_guard_in_source", False),
    ("SparkException", "explicit_guard_in_source", False),  # not fully qualified
])
def test_exception_type_forms(repo, exception, basis, ok):
    _write(repo, "merge.json", [_entry(
        expected_rejection={"exception": exception, "message": "boom"},
        basis={"class": basis, "ref": "r", "path": "p", "line": "1"})])
    if ok:
        er.load(repo)
    else:
        with pytest.raises(v.RegistryError, match="D15"):
            er.load(repo)


def test_error_class_type_still_needs_the_exact_message(repo):
    _write(repo, "merge.json", [_entry(
        expected_rejection={"exception": "[FIELDS_ALREADY_EXISTS]",
                            "message": "Cannot add column, because `p` already exists"},
        basis={"class": "explicit_guard_in_source", "ref": "r", "path": "p", "line": "1"})])
    found = er.load(repo).expectations[0]
    assert found.matches(["[FIELDS_ALREADY_EXISTS] Cannot add column, because `p` already exists in root."])
    assert not found.matches(["[FIELDS_ALREADY_EXISTS] something else"])
    assert not found.matches(["Cannot add column, because `p` already exists"])
