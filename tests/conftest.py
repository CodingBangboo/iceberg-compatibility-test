from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def spec_dir(repo_root: Path) -> Path:
    """Imported machine-readable spec. JSON/CSV only -- the handover index mirrors
    no Markdown, so prose documents are read from `package_dir` instead."""
    return repo_root / "spec"


@pytest.fixture(scope="session")
def package_dir(repo_root: Path) -> Path:
    """The canonical research package, including its Markdown specifications."""
    return repo_root / "docs" / "iceberg_compatibility_research_v0.6"
