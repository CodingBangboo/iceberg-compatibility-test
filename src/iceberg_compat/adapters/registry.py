"""Discover operation adapter families.

Phase 4 Step 3: adapters used to live in one ``PHASE3_ADAPTERS`` tuple in
``planner/operations.py``. Five batches editing that tuple would conflict on every
merge, so each inventory category now has its own module under
``adapters/families/`` and this registry finds them. Adding a family is adding a
file; nothing here or in the planner changes.

A family module must define:

* ``FAMILY``   -- the inventory category, upper case (``"WRITE"``); the module file is
  that name in lower case (``write.py``);
* ``ADAPTERS`` -- a tuple of adapter instances, every one with an ``operation_id`` in
  that category.

Discovery refuses a malformed module, a duplicate operation id, or an adapter filed
under the wrong family, rather than silently skipping it. The order returned is
canonical (sorted by ``operation_id``), so it does not depend on module names or on
the order families were added. Planning never depended on that order: WG-14 plans
with a shuffled adapter list and gets identical output.
"""

from __future__ import annotations

import importlib
import pkgutil
from types import ModuleType

from . import families as _families_pkg
from .base import BaseAdapter

PACKAGE = _families_pkg.__name__


class FamilyError(Exception):
    """A family module is malformed. Never skipped silently."""


def family_modules() -> list[ModuleType]:
    """Every module in ``adapters/families``, in name order."""
    names = sorted(
        info.name for info in pkgutil.iter_modules(_families_pkg.__path__)
        if not info.name.startswith("_")
    )
    return [importlib.import_module(f"{PACKAGE}.{name}") for name in names]


def _validate(module: ModuleType) -> tuple[str, tuple[BaseAdapter, ...]]:
    short = module.__name__.rsplit(".", 1)[-1]
    family = getattr(module, "FAMILY", None)
    adapters = getattr(module, "ADAPTERS", None)
    if not isinstance(family, str) or not family.isupper():
        raise FamilyError(f"{module.__name__}: FAMILY must be an upper-case category")
    if short != family.lower():
        raise FamilyError(f"{module.__name__}: module must be named {family.lower()}.py")
    if not isinstance(adapters, tuple) or not adapters:
        raise FamilyError(f"{module.__name__}: ADAPTERS must be a non-empty tuple")
    for adapter in adapters:
        if not isinstance(adapter, BaseAdapter):
            raise FamilyError(f"{module.__name__}: {adapter!r} is not a BaseAdapter")
        if adapter.operation_id.split(".", 1)[0] != family:
            raise FamilyError(
                f"{module.__name__}: {adapter.operation_id} is not in family {family}"
            )
    return family, adapters


def discover() -> tuple[BaseAdapter, ...]:
    """All adapters from all family modules, canonically ordered by operation id."""
    seen: dict[str, str] = {}
    found: list[BaseAdapter] = []
    for module in family_modules():
        _family, adapters = _validate(module)
        for adapter in adapters:
            if adapter.operation_id in seen:
                raise FamilyError(
                    f"duplicate adapter {adapter.operation_id} in {module.__name__} "
                    f"and {seen[adapter.operation_id]}"
                )
            seen[adapter.operation_id] = module.__name__
            found.append(adapter)
    return tuple(sorted(found, key=lambda a: a.operation_id))


def families() -> dict[str, tuple[str, ...]]:
    """family -> operation ids it provides (for reports and the readiness view)."""
    out: dict[str, tuple[str, ...]] = {}
    for module in family_modules():
        family, adapters = _validate(module)
        out[family] = tuple(sorted(a.operation_id for a in adapters))
    return out
