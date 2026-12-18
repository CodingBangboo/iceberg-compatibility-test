"""Model contracts: where an adapter's model is valid (D19, Phase 4 Step 6).

D17 kept 171 adapters out of the generated-history search with one blanket flag.
D19 (user, 2026-12-16) replaced it: every adapter with valid state semantics takes
part, and growth is controlled by budgets, prioritisation and *justified* pruning.

A contract states, per state, why an adapter's statements, fixture or oracle would
not mean what its model predicts. It is a limitation of this harness, never an
Iceberg result, so the search records every pruned step under one of the classes
below and reports the pruned coverage as unexplored. Nothing here assumes that two
operations are equivalent: a contract only ever says "the model of THIS adapter does
not hold in THIS state", with the reason.

The reason string is ``"<CLASS>: <detail>"``; `contract_class` recovers the class.
"""

from __future__ import annotations

from collections import Counter

from ..planner.state import PlanningState

#: Contract classes. Each is a limitation of the harness, stated with its cause.
CONTRACT_CLASSES: dict[str, str] = {
    "SCHEMA_BINDING": (
        "the adapter's SQL, DataFrame schema and model name the base columns "
        "(id INT NOT NULL, p STRING, v INT, note STRING) by name and arity; after a "
        "rename, drop, add, type change or nullability change they would not bind "
        "(an analysis error) or would bind to a different meaning. Re-binding through "
        "field ids is not implemented."),
    "PARTITION_LAYOUT": (
        "the fixture adds a partition field or rewrites the table into one file, and "
        "its validation and the operation's model assume the table was unpartitioned "
        "before it"),
    "NAME_IN_USE": (
        "the fixture creates a ref, table or namespace under a fixed name that the "
        "current state already uses (a second CREATE BRANCH would fail, or the "
        "fixture would drop the table under test)"),
    "BASE_ROOT_ONLY": (
        "the fixture binds snapshot ids and timestamps of the seeded base root's two "
        "commits, and the model knows the rows of each snapshot only there "
        "(TableState keeps current rows, not rows per snapshot); the Batch C "
        "precedent `is_base_root`"),
    "NEEDS_ROWS": (
        "the fixture validates a layout (one data file, one file per partition, "
        "files of one format) that does not exist without live rows"),
    "NO_PHYSICAL_CHANGE": (
        "the oracle asserts a physical rewrite (deleted data files, a delete file, "
        "a moved row), but the model predicts the statement changes no row here, so "
        "the representation check would fail for a reason that is not a "
        "compatibility result"),
    "ROWS_AT_SNAPSHOT": (
        "the operation reads an older snapshot or ref, and the model knows rows only "
        "for the current snapshot (and for the base root's two commits); a read of a "
        "ref is predicted only while the ref still points at main's current snapshot"),
    "FIXTURE_FORMAT": (
        "the fixture writes a delete file (a position delete, deletion vector or "
        "equality delete) that the table's current format cannot hold "
        "(spec/phase1/fixtures.json: delete fixtures are 'base format 2+'); below that "
        "floor the precondition cannot be produced, so the step is neither a support "
        "nor a rejection test (RL-0052, applied to histories: RL-0078)"),
    "MODEL_ERROR": (
        "the adapter's model raised in this state: a harness defect, reported so it "
        "is fixed rather than hidden"),
}

#: Successor limitations: the step is modelled, the state after it is not.
SUCCESSOR_CLASSES: dict[str, str] = {
    "STORAGE_PREFIX": (
        "after the step the table's files no longer live under "
        "<namespace>/<table>/ (a rename keeps the old location; SET LOCATION moves "
        "new files), and the object-listing oracles derive the prefix from the "
        "catalog name"),
    "REPLACE_RESETS": (
        "REPLACE TABLE / createOrReplace / replace() reset the schema (nullability, "
        "field ids), the partition spec and the sort order; the model tracks only "
        "the rows, so later steps would be predicted against the old metadata"),
    "BRANCH_HEAD_UNTRACKED": (
        "a write to a branch commits a new snapshot on that branch; the model keeps "
        "only main's lineage, so the branch ref would still be predicted at main's "
        "head and a later ref/snapshot oracle would fail correct Iceberg behaviour "
        "(Step 9, RL-0097)"),
}

#: The base schema every data-plane adapter was written against: the `base` fixture
#: of spec/phase1/fixtures.json, as `planner.workloads.initial_state` builds it.
BASE_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("id", "int", True),
    ("p", "string", False),
    ("v", "int", False),
    ("note", "string", False),
)


def reason(cls: str, detail: str) -> str:
    assert cls in CONTRACT_CLASSES or cls in SUCCESSOR_CLASSES, cls
    return f"{cls}: {detail}"


def contract_class(text: str | None) -> str | None:
    if not text:
        return None
    head = text.split(":", 1)[0].strip()
    return head if head in CONTRACT_CLASSES or head in SUCCESSOR_CLASSES else "UNCLASSIFIED"


def columns_of(state: PlanningState) -> tuple[tuple[str, str, bool], ...]:
    return tuple((f.name, f.type, bool(f.required)) for f in state.table.schema.fields)


def base_schema_violation(state: PlanningState, *, prefix: bool = False) -> str | None:
    """SCHEMA_BINDING unless the columns are exactly the base columns.

    ``prefix``: only the first four must match (an adapter that tolerates trailing
    columns it adds itself, such as schema merge). Column docs and identifier fields
    are not part of the binding.
    """
    if not state.table.exists:
        return None  # the structural precondition speaks for a missing table
    got = columns_of(state)
    want = BASE_COLUMNS
    if (got[:len(want)] if prefix else got) == want:
        return None
    return reason("SCHEMA_BINDING", f"bound to {[c[0] for c in want]} "
                  f"({'prefix' if prefix else 'exact'}); current columns "
                  f"{[(n, t, 'required' if r else 'optional') for n, t, r in got]}")


def is_unpartitioned(state: PlanningState) -> bool:
    table = state.table
    if table.partition_spec.fields:
        return False
    from .families._evolution import current_spec

    return not current_spec(table)


def unpartitioned_violation(state: PlanningState, what: str) -> str | None:
    if is_unpartitioned(state):
        return None
    from .families._evolution import current_spec

    fields = current_spec(state.table) or state.table.partition_spec.fields
    return reason("PARTITION_LAYOUT", f"{what} needs an unpartitioned table; current "
                  f"spec {list(fields)}")


def rows_violation(state: PlanningState, what: str, minimum: int = 1) -> str | None:
    if len(state.table.rows) >= minimum:
        return None
    return reason("NEEDS_ROWS", f"{what} needs >= {minimum} live row(s); the model has "
                  f"{len(state.table.rows)}")


def removed_rows(before: PlanningState, after: PlanningState) -> Counter:
    """Rows present before and not after, as a multiset (an updated row counts)."""
    return Counter(before.table.rows.rows) - Counter(after.table.rows.rows)
