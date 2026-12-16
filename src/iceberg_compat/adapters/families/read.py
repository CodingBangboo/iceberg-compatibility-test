"""READ family adapters.

Moved verbatim from ``planner/operations.py`` in Phase 4 Step 3 (a pure move: the
readiness report, plans and tests are byte-identical before and after). New READ.*
adapters belong here; `adapters/registry.py` discovers this module through ``FAMILY``
and ``ADAPTERS``. Capability evidence for the family is
``spec/capability/read.json``.
"""

from __future__ import annotations

from typing import Iterable

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq

FAMILY = "READ"


class ReadTaggedSnapshot(BaseAdapter):
    """Gate 7 (part 2): time travel to a tag.

    The tagged snapshot must still show the content it had when tagged, even after
    later writes -- which is the actual property worth asserting.
    """

    operation_id = "READ.snapshot_id_sql"
    minimum_format = 1
    tags = ("historical_state",)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"ref": name} for name, _ in state.table.refs if name != "main"]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not any(name == args.get("ref") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, f"no ref {args.get('ref')!r}")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "tag-qualified read is documented Spark SQL",
            evidence="https://iceberg.apache.org/docs/latest/spark-queries/",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        # A read does not change state. It can create a loop in the state graph,
        # which is why the search bounds depth rather than deduplicating by state.
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..spark import json_row

        fq = _fq(state)
        names = state.table.schema.names()
        # VERSION AS OF, not the table.tag_<name> suffix form. MEASURED: the suffix
        # form is rejected by the Apache REST fixture's Jetty layer with
        # "Suspicious Path Character" before Iceberg ever sees the request.
        return [f"SELECT {json_row(*names)} FROM {fq} VERSION AS OF '{args['ref']}'"]


class ReadScan(BaseAdapter):
    operation_id = "READ.scan"
    minimum_format = 1
    tags = ("data_evolution",)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED, "full scan is the baseline read",
            evidence="observed end-to-end in gate 2",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..spark import json_row

        return [f"SELECT {json_row(*state.table.schema.names())} FROM {_fq(state)}"]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    ReadTaggedSnapshot(),
    ReadScan(),
)
