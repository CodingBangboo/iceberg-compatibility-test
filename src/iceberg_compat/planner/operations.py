"""Operation adapters: the semantic interface the planner consumes.

Three concepts are kept strictly separate, per the addendum section 4. Conflating
them is the main way a framework like this starts lying:

1. **Structural applicability** -- does this make semantic sense in this state?
   INSERT needs a table. A deliberately invalid operation is an explicit negative
   variant, never an admitted success.
2. **Version capability** -- can this client, server and table format actually do it?
   Evidence-backed supported / known-unsupported / unknown.
3. **Expected outcome and effect** -- success, safe rejection, or unresolved.

``UNKNOWN`` is never promoted to "expected rejection" and never advances a predicted
success path. That rule is enforced in `expected_effect` and tested in WG-07/WG-10.

Operation IDs are the real ones from `spec/phase1/operations.json`. An operation with
no adapter is a Phase 4 implementation gap, recorded as `NO_ADAPTER` -- explicitly not
an unsupported Iceberg feature.

Phase 4 Step 3: the vocabulary and base classes moved to ``adapters/base.py`` and the
adapters to ``adapters/families/<family>.py``, discovered by ``adapters/registry.py``.
Every name is re-exported here, so imports from this module are unchanged.
``PHASE3_ADAPTERS`` keeps its name; it is now the discovered set, in canonical
``operation_id`` order.
"""

from __future__ import annotations

from typing import Iterable

from ..adapters.base import (  # noqa: F401  (re-exported)
    Applicability,
    BaseAdapter,
    BoundAction,
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    CapabilityKey,
    Decision,
    Effect,
    OperationAdapter,
    _fq,
    _literal,
    bind,
)
from ..adapters.families.delete import DeleteRowsCow, DeleteRowsMor  # noqa: F401
from ..adapters.families.format import UpgradeFormat  # noqa: F401
from ..adapters.families.maint import RewriteDataFiles  # noqa: F401
from ..adapters.families.merge import MergeDuplicateSource  # noqa: F401
from ..adapters.families.ns import CreateNamespace  # noqa: F401
from ..adapters.families.part import AddPartitionField  # noqa: F401
from ..adapters.families.read import ReadScan, ReadTaggedSnapshot  # noqa: F401
from ..adapters.families.ref import CreateTag  # noqa: F401
from ..adapters.families.schema import RenameColumn  # noqa: F401
from ..adapters.families.table import CreateTable  # noqa: F401
from ..adapters.families.write import ConditionalOverwrite, InsertValues  # noqa: F401
from ..adapters.registry import discover

#: Every adapter the family modules provide. Everything else in the inventory is
#: NO_ADAPTER. (Name kept from Phase 3; it is no longer a hand-maintained tuple.)
PHASE3_ADAPTERS: tuple[BaseAdapter, ...] = discover()


class Registry:
    """Operation registry over the full inventory.

    Every inventory operation stays visible even without an adapter (WG-01), so the
    coverage ledger shows real denominators rather than only what we have built.
    """

    def __init__(
        self,
        inventory_ids: Iterable[str],
        adapters: Iterable[BaseAdapter] = PHASE3_ADAPTERS,
    ) -> None:
        self.inventory_ids = tuple(sorted(inventory_ids))
        self._adapters = {a.operation_id: a for a in adapters}

    @property
    def adapters(self) -> dict[str, BaseAdapter]:
        return dict(self._adapters)

    def ready_adapters(self) -> list[BaseAdapter]:
        """Canonically ordered, so traversal is deterministic."""
        return [self._adapters[k] for k in sorted(self._adapters)]

    def get(self, operation_id: str) -> BaseAdapter | None:
        return self._adapters.get(operation_id)

    def readiness(self) -> dict[str, str]:
        """operation_id -> READY | NO_ADAPTER, for every inventory operation."""
        report = {op: "NO_ADAPTER" for op in self.inventory_ids}
        for op in self._adapters:
            report[op] = "READY"
        return report

    def unknown_to_inventory(self) -> list[str]:
        """Adapters whose id is not in the inventory -- a spec/code drift signal."""
        return sorted(set(self._adapters) - set(self.inventory_ids))
