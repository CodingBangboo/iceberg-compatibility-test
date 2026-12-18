"""Machine-readable stateful pattern registry (guide 5.3; P4-04, P4-05).

The six patterns are coverage PREDICATES over histories, not scripts and not labels.
A history satisfies a pattern when its steps, classified by what the model predicts
they DO to the table (not by the adapter's tag), contain the pattern's roles as an
ordered subsequence. A tag is never evidence on its own.

Step classes come from `classify_step`, which compares the predicted state before
and after the step:

* ``write``: rows were added and none removed or changed;
* ``row_change``: at least one row was removed or changed;
* ``schema_change``: a column's id, name, type or nullability changed, or one was
  added or dropped;
* ``spec_change``: the default partition spec changed;
* ``format_upgrade``: the table format version increased;
* ``ref_create``: a ref other than main appeared;
* ``maintenance``: a successful MAINT step (its own oracles assert the rewrite);
* ``read``: the table is unchanged and the operation is a read (READ, META, or an
  adapter that declares ``read_only``);
* ``time_travel_read``: a read of an older snapshot or ref (a READ/META/SNAP step
  tagged ``historical_state``);
* ``negative``: a deliberately invalid step, expected to be safely rejected;
* ``create``: the namespace or the table came into existence;
* ``other_change``: any other modelled change (a property, a dropped table, a
  rename, a snapshot without row change such as a layout rewrite).

The seeded ``base`` root already holds two committed writes, so for histories from
that root the first ``write`` role is satisfied by the root itself (it is recorded as
such in the coverage report).
"""

from __future__ import annotations

from dataclasses import dataclass

from .state import PlanningState

STEP_CLASSES = ("write", "row_change", "schema_change", "spec_change", "format_upgrade",
                "ref_create", "maintenance", "read", "time_travel_read", "negative",
                "create", "other_change")


@dataclass(frozen=True)
class Pattern:
    pattern_id: str
    #: Ordered roles; each role is the set of step classes that can fill it.
    roles: tuple[frozenset[str], ...]
    illustrative: str
    required_evidence: str

    def as_dict(self) -> dict:
        return {"pattern_id": self.pattern_id,
                "roles": [sorted(r) for r in self.roles],
                "illustrative": self.illustrative,
                "required_evidence": self.required_evidence}


def _r(*classes: str) -> frozenset[str]:
    assert set(classes) <= set(STEP_CLASSES), classes
    return frozenset(classes)


#: Guide 5.3, "the six patterns". The illustrative sequences are the guide's.
PATTERNS: tuple[Pattern, ...] = (
    Pattern("data_evolution",
            (_r("write"), _r("row_change"), _r("row_change"), _r("read", "time_travel_read")),
            "create -> insert -> update -> delete -> read",
            "exact data and accumulated snapshots"),
    Pattern("schema_evolution",
            (_r("write"), _r("schema_change"), _r("write"), _r("read", "time_travel_read")),
            "insert -> rename column -> insert -> read",
            "stable field IDs and old/new row interpretation"),
    Pattern("partition_evolution",
            (_r("write"), _r("spec_change"), _r("write"), _r("read", "time_travel_read")),
            "write -> change partition spec -> write -> query",
            "distinct specs and correct reads across both"),
    Pattern("format_evolution",
            (_r("write"), _r("format_upgrade"), _r("read", "write", "time_travel_read")),
            "V1 -> V2 -> V3 (-> V4 draft)",
            "explicit supported upgrades; existing history preserved"),
    Pattern("historical_state",
            (_r("write"), _r("ref_create"), _r("write", "row_change"), _r("time_travel_read")),
            "write -> create tag -> modify -> time travel",
            "old reference resolves to old state; current state distinct"),
    Pattern("maintenance",
            (_r("write"), _r("row_change"), _r("maintenance")),
            "write -> delete -> compact -> verify",
            "logical equivalence and physical rewrite evidence"),
)
PATTERN_IDS = tuple(p.pattern_id for p in PATTERNS)


def _by_field_id(table, common: set[int]):
    """Rows projected onto field ids (RL-0115): column DDL is not a row change, and a
    rename keeps its rows."""
    from collections import Counter

    ids = {f.name: f.field_id for f in table.schema.fields}
    return Counter(tuple(sorted((ids[k], repr(v)) for k, v in row
                                if k in ids and ids[k] in common))
                   for row in table.rows.rows)


def _reads_history_table(adapter, before: PlanningState, args: dict | None) -> bool:
    """RL-0115 (auditor D-03): a step fills a read role only when its own statements
    read the history table, not a fixture table of its own (wg.ba_typed, ...)."""
    if args is None:
        return True
    try:
        statements = adapter.compile(before, dict(args), "A")
    except Exception:  # noqa: BLE001 - a model that cannot compile keeps the old rule
        return True
    table = f"{before.namespace}.{before.table_name}"
    return any(table in str(s) for s in statements)


def classify_step(adapter, before: PlanningState, after: PlanningState | None,
                  *, negative: bool, args: dict | None = None) -> frozenset[str]:
    """What the model predicts this step does, as step classes."""
    if negative:
        return frozenset({"negative"})
    if after is None:
        return frozenset()
    from collections import Counter

    from ..adapters.families._evolution import current_spec

    out: set[str] = set()
    tb, ta = before.table, after.table
    family = adapter.operation_id.split(".", 1)[0]
    if ta.exists and tb.exists:
        common = ({f.field_id for f in tb.schema.fields}
                  & {f.field_id for f in ta.schema.fields})
        b_rows, a_rows = _by_field_id(tb, common), _by_field_id(ta, common)
        removed = b_rows - a_rows
        added = a_rows - b_rows
        if removed:
            out.add("row_change")
        elif added:
            out.add("write")
        b_cols = [(f.field_id, f.name, f.type, f.required) for f in tb.schema.fields]
        a_cols = [(f.field_id, f.name, f.type, f.required) for f in ta.schema.fields]
        if b_cols != a_cols:
            out.add("schema_change")
        if (current_spec(tb), tb.partition_spec.fields) != (current_spec(ta), ta.partition_spec.fields):
            out.add("spec_change")
        if (tb.format_version or 0) < (ta.format_version or 0):
            out.add("format_upgrade")
        if {n for n, _ in ta.refs} - {n for n, _ in tb.refs} - {"main"}:
            out.add("ref_create")
        if family == "MAINT":
            out.add("maintenance")
    elif ta.exists and not tb.exists:
        out.add("create")
        if len(ta.rows):
            out.add("write")
    elif ta.namespace_exists and not tb.namespace_exists:
        out.add("create")
    if not out and before != after:
        out.add("other_change")
    if not out and tb == ta:
        reads = family in ("READ", "META") or getattr(adapter, "read_only", False) is True
        if reads and _reads_history_table(adapter, before, args):
            historical = "historical_state" in (adapter.tags or ())
            out.add("time_travel_read" if historical else "read")
    return frozenset(out)


def advance(progress: int, pattern: Pattern, classes: frozenset[str]) -> int:
    """Greedy ordered-subsequence matching: the next role is filled if it can be."""
    if progress < len(pattern.roles) and classes & pattern.roles[progress]:
        return progress + 1
    return progress


def initial_progress(root_fixture: str) -> dict[str, int]:
    """The base root's two commits fill each pattern's leading ``write`` role."""
    seeded = root_fixture != "empty"
    return {p.pattern_id: (1 if seeded and p.roles[0] == frozenset({"write"}) else 0)
            for p in PATTERNS}


def satisfied(step_classes: tuple[frozenset[str], ...], root_fixture: str) -> tuple[str, ...]:
    """Patterns whose roles occur, in order, in this history."""
    out = []
    for pattern in PATTERNS:
        progress = initial_progress(root_fixture)[pattern.pattern_id]
        for classes in step_classes:
            progress = advance(progress, pattern, classes)
        if progress == len(pattern.roles):
            out.append(pattern.pattern_id)
    return tuple(out)


def registry() -> dict:
    return {"step_classes": list(STEP_CLASSES),
            "patterns": [p.as_dict() for p in PATTERNS],
            "seeded_root_rule": "the base root's two commits fill a leading 'write' role",
            "mixed": "a history satisfying two or more patterns"}
