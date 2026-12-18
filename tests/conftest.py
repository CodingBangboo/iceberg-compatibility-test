from __future__ import annotations

import os
from pathlib import Path

import pytest

#: Tests marked ``slow`` run the full bounded search (``explore``) or whole-plan
#: generation (``planner.generate`` / ``representative_plans``) over every adapter.
#: Each costs tens of seconds to minutes and together they were ~99% of the suite's
#: 18 minutes, so they are skipped by default. Run them when changing the search,
#: the planner or adapter parameter domains: ``pytest --run-slow`` (or
#: ``ICEBERG_COMPAT_RUN_SLOW=1``); ``pytest -m slow`` runs only them.
RUN_SLOW_ENV = "ICEBERG_COMPAT_RUN_SLOW"


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--run-slow", action="store_true", default=False,
                     help="also run tests marked slow (full bounded search / generate)")


def _run_slow(config: pytest.Config) -> bool:
    if config.getoption("--run-slow") or os.environ.get(RUN_SLOW_ENV) == "1":
        return True
    # `-m slow` (or any -m expression naming slow) is an explicit request for them.
    return "slow" in (config.getoption("markexpr") or "").replace("not slow", "")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if _run_slow(config):
        return
    skip = pytest.mark.skip(reason="slow (full search/generate): use --run-slow")
    for item in items:
        if "slow" in item.keywords:
            item.add_marker(skip)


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


@pytest.fixture(autouse=True)
def _stack_is_alive(monkeypatch):
    """RL-0092: execute grades a rejection only after checking the stack is alive
    (Docker + the catalog's /v1/config). Unit tests have no stack; they fake the
    client's answers, so the environment is reported intact unless a test says
    otherwise (by patching these again)."""
    from iceberg_compat.runner import execute

    monkeypatch.setattr(execute.compose, "is_running", lambda name: True)
    monkeypatch.setattr(execute, "_catalog_answers", lambda url: True)
