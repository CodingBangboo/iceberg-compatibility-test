"""FORMAT family adapters.

Format evolution is an explicit operation. Format advances ONLY on an explicit,
expected-successful upgrade; a binary replacement never moves it, in either
direction (WG-11), and there is no implicit rollback: a downgrade is a separate,
safe-negative operation (``FORMAT.format_downgrade``) whose success has no model.

Phase 3 provided one upgrade adapter, filed as ``FORMAT.upgrade_2_3`` but binding
``to = current + 1`` from any format, so on a V1 table it actually performed the
1 -> 2 upgrade under the 2 -> 3 operation id. Batch B splits it (RL-B ledger): each
upgrade operation now binds only its own source format, with the inventory floor as
``minimum_format``. The V2 -> V3 class keeps its name and its Phase 3 behaviour for a
V4 target (UNKNOWN: draft format), which no adopted plan binds.

Oracles: ``format-version`` and the table uuid from metadata.json (via the JDBC
catalog row), rows unchanged across an upgrade, and for writes after an upgrade the
physical delete artifact the step added (object listing: a ``-deletes`` file on V2, a
Puffin deletion vector on V3).
"""

from __future__ import annotations

from dataclasses import replace
from typing import Iterable

from ...planner.state import ArtifactExpectation, SchemaModel, TypedMultiset
from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq, _literal
from ._dataplane import DataPlaneAdapter
from ._v3 import DEFAULT_SPECS, HELPER_SPECS_FORMAT, LINEAGE_SPEC
from ._evolution import EvoTableState, EvolutionAdapter, needs_table, negative_effect, set_property

FAMILY = "FORMAT"


class UpgradeFormat(EvolutionAdapter):
    """Format evolution: explicit V2 -> V3 (``FORMAT.upgrade_2_3``).

    Format advances ONLY on an explicit, expected-successful upgrade. A binary
    replacement never moves it, in either direction (WG-11).
    """

    operation_id = "FORMAT.upgrade_2_3"
    tags = ("format_evolution",)
    #: The format this operation upgrades FROM, and the inventory floor.
    source_format = 2
    minimum_format = 2

    def __init__(self, operation_id: str | None = None, source_format: int | None = None):
        if operation_id is not None:
            self.operation_id = operation_id
        if source_format is not None:
            self.source_format = source_format
            self.minimum_format = source_format

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        current = state.table.format_version
        if current != self.source_format or not state.table.exists:
            return []
        target = current + 1
        return [{"to": target}] if target in policy.registered_formats else []

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        current = state.table.format_version
        target = int(args.get("to", 0))
        if current is None:
            return Decision(Applicability.UNKNOWN, "current format unknown")
        if "to" not in args:
            return Decision(
                Applicability.NOT_APPLICABLE,
                f"{self.operation_id} upgrades V{self.source_format} -> "
                f"V{self.source_format + 1} only (table is V{current}; no target bound)",
            )
        if target <= current:
            return Decision(
                Applicability.NOT_APPLICABLE,
                f"downgrade or no-op: V{current} -> V{target}; format downgrade is a "
                "negative case, never an upgrade route",
            )
        if current != self.source_format or target != self.source_format + 1:
            return Decision(
                Applicability.NOT_APPLICABLE,
                f"{self.operation_id} upgrades V{self.source_format} -> "
                f"V{self.source_format + 1} only (table is V{current}, target V{target})",
            )
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        target = int(args.get("to", 0))
        if target >= 4:
            return CapabilityDecision(
                Capability.UNKNOWN,
                "V4 is a draft format; per-release feature support is unaudited",
                evidence="phase2/v4_experimental_requirements.json; G08/G17 open",
            )
        return CapabilityDecision(
            Capability.SUPPORTED, f"explicit upgrade to V{target} is documented",
            evidence="https://iceberg.apache.org/spec/#format-versioning",
        )

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        target = int(args["to"])
        # The CURRENT format moves; initial_format must not.
        return Effect(state.with_table(replace(state.table, format_version=target)))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES "
            f"('format-version'='{int(args['to'])}')"
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        # Existing history is preserved: no snapshot added or lost by the upgrade.
        return {"snapshot_count_delta": 0}


class CreateFormat(EvolutionAdapter):
    """``FORMAT.create_v1`` / ``create_v2`` / ``create_v3``: an explicit format at
    creation. Fixture ``namespace``. Metadata format-version = N; the empty table
    reads back empty."""

    tags = ("format_evolution",)
    claim_reason = "format-version table property is documented"
    claim_evidence = "https://iceberg.apache.org/docs/latest/configuration/#reserved-table-properties"

    def __init__(self, operation_id: str, version: int):
        self.operation_id = operation_id
        self.version = version
        # The floor applies to the table being created, not to an absent one; the
        # target format is fixed per operation instead.
        self.minimum_format = None

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        if state.table.exists or not state.table.namespace_exists:
            return []
        return [{"format_version": self.version}]

    def structural_precondition(self, state, args) -> Decision:
        if state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table already exists")
        if not state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace does not exist")
        if int(args.get("format_version", 0)) != self.version:
            return Decision(Applicability.NOT_APPLICABLE, f"{self.operation_id} creates V{self.version}")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        schema = (SchemaModel().add("id", "int", required=True).add("p", "string")
                  .add("v", "int").add("note", "string"))
        table = EvoTableState(
            exists=True, namespace_exists=True,
            logical_table_id=f"{state.namespace}.{state.table_name}",
            format_version=self.version, schema=schema, rows=TypedMultiset(),
        )
        return Effect(replace(state.with_table(table), initial_format=self.version))

    def compile(self, state, args, actor) -> list[str]:
        return [
            f"CREATE TABLE {_fq(state)} (id INT NOT NULL, p STRING, v INT, note STRING) "
            f"USING iceberg TBLPROPERTIES ('format-version'='{self.version}')"
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"snapshot_count_delta": 0} if before and before.table.exists else {}


class FormatDowngrade(EvolutionAdapter):
    """``FORMAT.format_downgrade``: SET format-version to current - 1. Safe negative:
    format and rows unchanged. Fixture ``format_upgraded`` (any table at V2+; the
    guard does not depend on how it got there)."""

    operation_id = "FORMAT.format_downgrade"
    minimum_format = 2
    tags = ("format_evolution", "negative")

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        current = state.table.format_version
        if state.table.exists and current and current >= 2:
            return [{"to": current - 1}]
        return []

    def extra_atomic_bindings(self, state) -> list[dict]:
        """D20 parameter map: every lower target, not only the adjacent one. The
        transition contract distinguishes adjacent and skip edges, and the guard
        (TableMetadata.Builder.upgradeFormatVersion) is reached with each target."""
        current = state.table.format_version
        if not state.table.exists or not current or current < 3:
            return []
        return [{"to": t} for t in range(current - 2, 0, -1)]

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        current = state.table.format_version
        target = int(args.get("to", 0))
        if current is None or current < 2 or not (1 <= target < current):
            return Decision(Applicability.NOT_APPLICABLE, "needs a V2+ table and a lower target")
        return Decision(Applicability.EXPECTED_NEGATIVE,
                        f"V{current} -> V{target} is a downgrade: reject, format unchanged")

    def expected_effect(self, state, args, outcome: str) -> Effect:
        return negative_effect(state, outcome, "a format downgrade has no success model")

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {_fq(state)} SET TBLPROPERTIES "
                f"('format-version'='{int(args['to'])}')"]


class MorDeleteAfterFormat(EvolutionAdapter):
    """``FORMAT.v2_delete_after_upgrade`` (V1 -> V2 table) and ``FORMAT.v3_dv`` (V3):
    a merge-on-read delete. Logical rows exact; physically the step must add the
    format's delete artifact: a position-delete file on V2, a Puffin deletion vector
    on V3 (spec: V3 forbids new position delete files).

    The step first appends two rows as ONE data file (``COALESCE(1)``, as gate 8's
    single-file fixtures do) and then deletes one of them. Without that, a row that
    happens to sit alone in a file is removed by a metadata-only delete and no delete
    artifact is written, which would make the physical assertion depend on Spark's
    file layout rather than on the format.
    """

    tags = ("format_evolution", "data_evolution")
    claim_reason = "merge-on-read deletes are documented for V2+"
    claim_evidence = "https://iceberg.apache.org/docs/latest/spark-writes/"

    def __init__(self, operation_id: str, minimum: int, needs_upgrade_from_v1: bool):
        self.operation_id = operation_id
        self.minimum_format = minimum
        self.needs_upgrade_from_v1 = needs_upgrade_from_v1

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        args = {"start_id": 500 + len(state.table.rows)}
        return [args] if self.structural_precondition(state, args).is_applicable else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        fmt = state.table.format_version or 0
        if self.needs_upgrade_from_v1 and not (state.initial_format == 1 and fmt == 2):
            return Decision(Applicability.NOT_APPLICABLE,
                            "fixture 'format_upgraded': needs a table created at V1 and "
                            "explicitly upgraded to V2")
        if not self.needs_upgrade_from_v1 and fmt < 3:
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'v3': needs a V3 table")
        names = state.table.schema.names()
        if "id" not in names or any(
                f.required for f in state.table.schema.fields if f.name != "id"):
            return Decision(Applicability.NOT_APPLICABLE, "needs the base id column")
        start = int(args.get("start_id", 0))
        if any(r.get("id") in (start, start + 1) for r in state.table.rows.as_dicts()):
            return Decision(Applicability.NOT_APPLICABLE, "ids already used")
        return Decision(Applicability.APPLICABLE)

    def _rows(self, state, args) -> list[dict]:
        start = int(args["start_id"])
        out = []
        for i in (start, start + 1):
            row = {"id": i, "p": "d", "v": i, "note": f"d{i}"}
            out.append({n: row.get(n) for n in state.table.schema.names()})
        return out

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        start = int(args["start_id"])
        table = replace(state.table, rows=state.table.rows.append(self._rows(state, args)))
        table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        table = replace(table, rows=table.rows.delete_where("id", start))
        table = table.with_snapshot("delete", len(table.snapshot_history) + 1)
        kind = "deletion_vector" if (state.table.format_version or 0) >= 3 else "position_delete"
        table = replace(table, artifact_expectations=table.artifact_expectations + (
            ArtifactExpectation(kind, f"{self.operation_id} merge-on-read"),))
        table = set_property(table, "write.delete.mode", "merge-on-read")
        return Effect(state.with_table(table))

    def rejection_baseline(self, state, args, failing_index: int):
        """What the statements before the rejected one left (Phase 4.5, RL-0133): each
        of ALTER / INSERT / DELETE is its own transaction. Index 1 (the INSERT
        rejected): the property was set. Index 2 (the DELETE rejected, e.g. main's V4
        'Cannot add new delete files in v4'): the property and the two rows."""
        if failing_index <= 0:
            return state
        table = set_property(state.table, "write.delete.mode", "merge-on-read")
        if failing_index >= 2:
            table = replace(table, rows=table.rows.append(self._rows(state, args)))
            table = table.with_snapshot("append", len(table.snapshot_history) + 1)
        return state.with_table(table)

    def compile(self, state, args, actor) -> list[str]:
        fq = _fq(state)
        names = state.table.schema.names()
        values = ", ".join("(" + ", ".join(_literal(r[n]) for n in names) + ")"
                           for r in self._rows(state, args))
        return [
            f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
            f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}",
            f"DELETE FROM {fq} WHERE id = {int(args['start_id'])}",
        ]

    def extra_after_facts(self, before, after, args) -> dict:
        v3 = (before.table.format_version or 0) >= 3
        return {
            "snapshot_count_delta": 2,
            "new_data_file_count_min": 1,
            "new_object_kinds": {"deletion_vector_file" if v3 else "delete_file": 1},
        }


class OlderReader(EvolutionAdapter):
    """``FORMAT.older_reader``: a full read of a V3 table. Its point is the client
    that runs it: placed after a client rollback (dynamic mode), an older reader reads
    a table a newer one wrote. Oracle: exact rows (no silent wrong result) and no
    metadata change. A rejection is graded by the classifier; it is a pass only with a
    registered, pre-declared expectation (none is registered: every stable pin
    declares SUPPORTED_TABLE_FORMAT_VERSION = 4, TableMetadata.java at each tag)."""

    operation_id = "FORMAT.older_reader"
    minimum_format = 3
    tags = ("format_evolution", "cross_version")
    claim_reason = ("all stable pins read format 3 (SUPPORTED_TABLE_FORMAT_VERSION=4 at "
                    "tags 1.10.1-1.12.0)")
    claim_evidence = "MEASURED: TableMetadata.java at tags 1.10.1/1.10.2/1.11.0/1.12.0"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{}] if state.table.exists and (state.table.format_version or 0) >= 3 else []

    def structural_precondition(self, state, args) -> Decision:
        missing = needs_table(state)
        if missing:
            return missing
        if (state.table.format_version or 0) < 3:
            return Decision(Applicability.NOT_APPLICABLE, "fixture 'v3': needs a V3 table")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        return Effect(state)

    def compile(self, state, args, actor) -> list[str]:
        from ..spark import json_row
        return [f"SELECT {json_row(*state.table.schema.names())} FROM {_fq(state)}"]

    def extra_after_facts(self, before, after, args) -> dict:
        return {"snapshot_count_delta": 0}


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    UpgradeFormat(),
    UpgradeFormat("FORMAT.upgrade_1_2", 1),
    CreateFormat("FORMAT.create_v1", 1),
    CreateFormat("FORMAT.create_v2", 2),
    CreateFormat("FORMAT.create_v3", 3),
    FormatDowngrade(),
    MorDeleteAfterFormat("FORMAT.v2_delete_after_upgrade", 2, needs_upgrade_from_v1=True),
    MorDeleteAfterFormat("FORMAT.v3_dv", 3, needs_upgrade_from_v1=False),
    OlderReader(),
    # D20 gap closure: V3 probes, no prior claim (families/_v3.py).
    *(DataPlaneAdapter(spec) for spec in DEFAULT_SPECS + (LINEAGE_SPEC,) + HELPER_SPECS_FORMAT),
)
