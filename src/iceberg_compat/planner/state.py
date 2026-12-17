"""Abstract semantic state model for the planner.

Predicts what an operation *should* do. It never queries the system under test to
manufacture an expectation -- that would make the oracle circular. The executor
observes reality separately and the two are compared.

Everything here is frozen and copy-on-write. Sibling branches of the search tree
share ancestors, so a mutable state would let one branch silently corrupt another's
expected rows (WG-04).

Runtime identities -- table UUIDs, snapshot ids, file paths -- are not known at
generation time and are deliberately **not** guessed. Snapshots are symbolic tokens
and the table carries a logical id; the oracles compare *relationships* (same UUID
as captured, parent links intact, refs reachable) rather than predicted numbers.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Mapping

#: Sentinel for "the planner cannot know this yet". Distinct from None, which means
#: "known to be absent".
UNKNOWN = "<unknown>"


@dataclass(frozen=True)
class SchemaField:
    """A column. ``field_id`` is the identity that survives a rename.

    RESEARCH.md section 4: "field ID, not name/ordinal, governs historical
    projection. Rename preserves ID; drop/re-add must not accidentally expose old
    values."
    """

    field_id: int
    name: str
    type: str
    required: bool = False

    def renamed(self, new_name: str) -> SchemaField:
        return replace(self, name=new_name)


@dataclass(frozen=True)
class SchemaModel:
    fields: tuple[SchemaField, ...] = ()
    #: Monotonic, so a dropped-then-re-added column never reuses a retired id.
    next_field_id: int = 1
    schema_id: int = 0

    def names(self) -> tuple[str, ...]:
        return tuple(f.name for f in self.fields)

    def by_name(self, name: str) -> SchemaField | None:
        for f in self.fields:
            if f.name == name:
                return f
        return None

    def add(self, name: str, type_: str, required: bool = False) -> SchemaModel:
        new_field = SchemaField(self.next_field_id, name, type_, required)
        return replace(
            self,
            fields=self.fields + (new_field,),
            next_field_id=self.next_field_id + 1,
            schema_id=self.schema_id + 1,
        )

    def rename(self, old: str, new: str) -> SchemaModel:
        """Rename preserving the field id -- the property most worth asserting."""
        return replace(
            self,
            fields=tuple(f.renamed(new) if f.name == old else f for f in self.fields),
            schema_id=self.schema_id + 1,
        )

    def drop(self, name: str) -> SchemaModel:
        return replace(
            self,
            fields=tuple(f for f in self.fields if f.name != name),
            schema_id=self.schema_id + 1,
        )


@dataclass(frozen=True)
class PartitionModel:
    #: (source column name, transform). A transform is not a visible column.
    fields: tuple[tuple[str, str], ...] = ()
    spec_id: int = 0
    #: Older specs stay readable, so they are retained rather than replaced.
    historical_spec_ids: tuple[int, ...] = ()

    def evolve(self, source: str, transform: str) -> PartitionModel:
        return replace(
            self,
            fields=self.fields + ((source, transform),),
            spec_id=self.spec_id + 1,
            historical_spec_ids=self.historical_spec_ids + (self.spec_id,),
        )


@dataclass(frozen=True)
class TypedMultiset:
    """Expected rows as a multiset of typed tuples.

    A multiset, not a set: duplicates count, because an Iceberg identifier field is
    not a general uniqueness constraint (SCENARIO_SPECIFICATION.md section 3).
    Rows are keyed by column name so a schema rename does not silently reorder them.
    """

    rows: tuple[tuple[tuple[str, object], ...], ...] = ()

    @staticmethod
    def from_dicts(dicts: list[dict]) -> TypedMultiset:
        return TypedMultiset(tuple(tuple(sorted(d.items())) for d in dicts))

    def as_dicts(self) -> list[dict]:
        return [dict(row) for row in self.rows]

    def append(self, new_rows: list[dict]) -> TypedMultiset:
        return TypedMultiset(self.rows + tuple(tuple(sorted(d.items())) for d in new_rows))

    def rename_column(self, old: str, new: str) -> TypedMultiset:
        renamed = []
        for row in self.rows:
            renamed.append(tuple(sorted(((new if k == old else k), v) for k, v in row)))
        return TypedMultiset(tuple(renamed))

    def delete_where(self, column: str, value: object) -> TypedMultiset:
        return TypedMultiset(tuple(r for r in self.rows if dict(r).get(column) != value))

    def update_where(
        self, column: str, value: object, assignments: Mapping[str, object]
    ) -> TypedMultiset:
        updated = []
        for row in self.rows:
            as_dict = dict(row)
            if as_dict.get(column) == value:
                as_dict.update(assignments)
            updated.append(tuple(sorted(as_dict.items())))
        return TypedMultiset(tuple(updated))

    def __len__(self) -> int:
        return len(self.rows)


@dataclass(frozen=True)
class SnapshotToken:
    """A symbolic snapshot. The real id is only known after execution.

    ``parent`` records the expected ancestry, which is what the oracle actually
    checks -- a rewritten parent chain is a correctness failure even when the rows
    happen to match.
    """

    token: str
    operation_index: int
    kind: str  # append | overwrite | delete | replace | compact | ...
    parent: str | None = None
    #: Step 6 (RL-0070): the schema the snapshot was written under, as (field id, name,
    #: type). Iceberg time travel to a snapshot reads that snapshot's schema, so a read
    #: predicted from the CURRENT schema holds only while the two are the same.
    schema_sig: tuple = ()


@dataclass(frozen=True)
class ArtifactExpectation:
    """An expected physical artifact, e.g. a position delete or deletion vector.

    Physical representation is asserted separately from logical rows: a successful
    SQL statement never proves which representation was written (gate 8).
    """

    kind: str  # position_delete | equality_delete | deletion_vector | data_file
    detail: str = ""
    required: bool = True


@dataclass(frozen=True)
class TableState:
    exists: bool = False
    #: Stable logical identity assigned by the planner. NOT a guessed runtime UUID.
    logical_table_id: str | None = None
    format_version: int | None = None
    schema: SchemaModel = field(default_factory=SchemaModel)
    partition_spec: PartitionModel = field(default_factory=PartitionModel)
    rows: TypedMultiset = field(default_factory=TypedMultiset)
    snapshot_history: tuple[SnapshotToken, ...] = ()
    refs: tuple[tuple[str, str], ...] = ()  # (ref name, snapshot token)
    artifact_expectations: tuple[ArtifactExpectation, ...] = ()
    namespace_properties: tuple[tuple[str, str], ...] = ()
    namespace_exists: bool = False

    @property
    def current_snapshot(self) -> SnapshotToken | None:
        return self.snapshot_history[-1] if self.snapshot_history else None

    def with_snapshot(self, kind: str, operation_index: int) -> TableState:
        parent = self.current_snapshot.token if self.current_snapshot else None
        token = SnapshotToken(
            token=f"s{len(self.snapshot_history) + 1}",
            operation_index=operation_index,
            kind=kind,
            parent=parent,
            schema_sig=tuple((f.field_id, f.name, f.type) for f in self.schema.fields),
        )
        refs = dict(self.refs)
        refs["main"] = token.token
        return replace(
            self,
            snapshot_history=self.snapshot_history + (token,),
            refs=tuple(sorted(refs.items())),
        )

    def add_ref(self, name: str, token: str) -> TableState:
        refs = dict(self.refs)
        refs[name] = token
        return replace(self, refs=tuple(sorted(refs.items())))


@dataclass(frozen=True)
class PlanningState:
    """Abstract state plus everything the planner must track alongside it."""

    table: TableState = field(default_factory=TableState)
    client_pin: str | None = None
    server_pin: str | None = None
    #: The format the workload STARTED at, kept distinct from the current format.
    #: WG-10 requires these never be conflated; a binary change must not move either.
    initial_format: int | None = None
    actor: str = "A"
    session_mode: str = "fresh"  # fresh | retained
    #: True while the remaining operations can still legitimately execute. A blocked
    #: or rejected step sets this False, so a dependent suffix is never claimed.
    suffix_executable: bool = True
    namespace: str = "wg"
    table_name: str = "t"

    def with_table(self, table: TableState) -> PlanningState:
        return replace(self, table=table)

    def blocked(self) -> PlanningState:
        return replace(self, suffix_executable=False)
