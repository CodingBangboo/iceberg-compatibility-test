"""Gate 1 negative validation: a corrupt spec must FAIL, not pass quietly.

The gate requires that duplicate IDs, an unknown fixture and a missing source all
fail validation. The enforcement lives in the research package's own
validate_package.py; these tests prove it actually fires, by corrupting a copy of
the spec and checking the validator rejects it.

The package is copied to a temp directory first -- the real one is SHA-256 pinned
and must never be mutated, even transiently.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys

import pytest


@pytest.fixture
def package_copy(tmp_path, package_dir):
    destination = tmp_path / "pkg"
    shutil.copytree(package_dir, destination)
    return destination


def _validate(package: "object") -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "validate_package.py"],
        cwd=package, capture_output=True, text=True, timeout=300,
    )


def test_unmodified_package_passes(package_copy):
    assert _validate(package_copy).returncode == 0


def test_duplicate_operation_id_fails(package_copy):
    path = package_copy / "phase1" / "operations.json"
    operations = json.loads(path.read_text())
    path.write_text(json.dumps(operations + [dict(operations[0])]))
    result = _validate(package_copy)
    assert result.returncode != 0
    assert "operation_id" in result.stderr


def test_unknown_fixture_fails(package_copy):
    path = package_copy / "phase1" / "operations.json"
    operations = json.loads(path.read_text())
    operations[0]["preconditions"] = dict(
        operations[0]["preconditions"], fixture_id="NO_SUCH_FIXTURE"
    )
    path.write_text(json.dumps(operations))
    assert _validate(package_copy).returncode != 0


def test_missing_source_fails(package_copy):
    path = package_copy / "phase1" / "operations.json"
    operations = json.loads(path.read_text())
    operations[0]["source_urls"] = []
    path.write_text(json.dumps(operations))
    assert _validate(package_copy).returncode != 0


def test_unknown_interaction_reference_fails(package_copy):
    path = package_copy / "phase1" / "operations.json"
    operations = json.loads(path.read_text())
    operations[0]["interaction_ids"] = ["INT.does_not_exist"]
    path.write_text(json.dumps(operations))
    assert _validate(package_copy).returncode != 0
