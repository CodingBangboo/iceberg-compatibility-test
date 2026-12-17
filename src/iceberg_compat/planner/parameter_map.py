"""The declared parameter map (D20; Step 4 open item "a declared-parameter map").

The approved specification does not give per-operation parameter domains: the
inventory (spec/phase1/operations.json) puts meaningful parameter values into its 342
*variant IDs* (each type, transform, write mode, predicate shape and file format is
its own operation), with one fixture per operation, and the implementation guide asks
for "meaningful parameter bindings" (guide section 5.1, P4-03). This module makes the
binding axis explicit and reviewable instead of assuming one binding per operation is
enough:

* every parameter key of every atomic binding gets a class (`classify`), with what the
  class means and why one value suffices for it, or that it is a domain;
* a ``domain`` axis is expanded into several bindings, each grounded in the Iceberg spec
  or the inventory's own wording (`DOMAIN_AXES`);
* candidate axes that were reviewed and deliberately not expanded are listed with the
  reason (`REVIEWED_NOT_EXPANDED`), including the one that remains an implementation
  gap.

`scripts/parameter_map.py` writes the record (spec/reconciliation/parameter_map.json)
from the live adapters, so the record cannot drift from what is generated.
"""

from __future__ import annotations

#: What each class means, and why it is (or is not) a binding axis.
CLASSES = {
    "format_cell": "the table format: bound by the suite's format axis (V1-V4, N/A), "
                   "not by the binding",
    "domain": "a meaningful parameter: one binding per spec-distinct value (DOMAIN_AXES)",
    "variant_fixed": "the inventory variant ID fixes the semantic value (one operation "
                     "per value class, e.g. PART.create_year vs create_bucket); the "
                     "binding names the column/transform/order the variant asks for",
    "identifier": "a name for an object the step creates or addresses; Iceberg's rules "
                  "do not depend on it (names with special meaning are their own "
                  "variants, e.g. REF.main_drop, TYPE.case_collision)",
    "runtime_reference": "a snapshot/ref token bound at run time from the validated "
                         "fixture ({{placeholders}} in the export); which snapshot it is "
                         "(ancestor, non-ancestor, expired, unknown) is the variant",
    "fixture_selector": "selects the inventory fixture of the operation (one per "
                        "operation in spec/phase1/fixtures.json)",
    "fixture_path": "how a fixture is produced in a cell where it can only be inherited "
                    "(e.g. inherited_from=2: written at V2, explicitly upgraded)",
    "value_literal": "a data or retention value whose particular number selects no "
                     "different rule; boundary behaviour is covered by separate "
                     "variants (e.g. MAINT.expire_retain, WRITE.append_null)",
}

#: Domain axes, with their basis. Each is produced by the adapter's
#: ``extra_atomic_bindings`` and checked by tests/unit/test_d20_step5.py.
DOMAIN_AXES = {
    "PART.create_identity": ("source_type", "Iceberg spec partition transforms: identity "
                             "applies to any primitive; partition values are serialised "
                             "per type (int, long, decimal, date)"),
    "PART.create_bucket": ("source_type", "Iceberg spec Appendix B: the bucket hash is "
                           "defined per type (int/long, decimal, date, timestamp, "
                           "timestamptz, string, binary); verified against the spec's "
                           "own test vectors"),
    "PART.create_truncate": ("source_type", "Iceberg spec partition transforms: truncate "
                             "is defined separately for int/long, decimal (unscaled), "
                             "string (code points) and binary (bytes)"),
    "PART.create_year": ("source_type", "Iceberg spec: year/month/day apply to date, "
                         "timestamp (local fields) and timestamptz (UTC)"),
    "PART.create_month": ("source_type", "as PART.create_year"),
    "PART.create_day": ("source_type", "as PART.create_year"),
    "PART.create_hour": ("source_type", "Iceberg spec: hour applies to timestamp and "
                         "timestamptz"),
    "PART.add_bucket": ("source", "Iceberg spec Appendix B hashes int and string "
                        "sources differently"),
    "FORMAT.format_downgrade": ("to", "spec/phase2/workload_transition_contract.json "
                                "distinguishes adjacent and skip format edges; every "
                                "lower target reaches the guard"),
    "SORT.null_order": ("order", "inventory behaviour 'Set ascending/descending and null "
                        "order': all four direction x null-order combinations"),
}

#: Candidate axes reviewed and not expanded, with the reason. ``gap: True`` marks a
#: remaining implementation gap rather than a justified single value.
REVIEWED_NOT_EXPANDED = {
    ("SCHEMA.add_optional", "type"): {
        "reason": "adding an optional column reads null for old rows whatever its type; "
                  "type-specific behaviour is the TYPE.* variants", "gap": False},
    ("SCHEMA.add_first", "type"): {"reason": "as SCHEMA.add_optional", "gap": False},
    ("SCHEMA.add_after", "type"): {"reason": "as SCHEMA.add_optional", "gap": False},
    ("DELETE.row_cow", "column"): {
        "reason": "predicate shapes are variants (DELETE.no_match, all, null_predicate, "
                  "metadata_partition); the binding targets a non-partition column so "
                  "the delete is row-level", "gap": False},
    ("DELETE.row_mor", "column"): {"reason": "as DELETE.row_cow", "gap": False},
    ("SORT.global", "order"): {
        "reason": "direction and null order are SORT.null_order's domain", "gap": False},
    ("SORT.local", "order"): {"reason": "as SORT.global", "gap": False},
    ("REF.branch_retention", "retain_days"): {
        "reason": "retention outcomes are exercised by the MAINT.expire_* variants",
        "gap": False},
    ("PART.create_identity", "source_type=timestamp|timestamptz"): {
        "reason": "the identity partition path of a timestamp source is not modelled "
                  "by the oracle (its human string is not derived here)", "gap": True},
    ("PART.add_identity", "source"): {
        "reason": "per-type identity serialisation is PART.create_identity's domain; "
                  "add_identity tests the evolution of the spec", "gap": False},
}

_RUNTIME_KEYS = {"at", "snapshot", "before", "ref", "token"}
_IDENTIFIER_KEYS = {"name", "namespace", "branch", "wap_id", "comment"}
_LITERAL_KEYS = {"start_id", "batch", "min_snapshots", "retain_days", "snapshot_days"}


def classify(operation_id: str, key: str, value=None) -> str:
    """The class of one parameter key of one operation's binding."""
    family = operation_id.split(".", 1)[0]
    axis = DOMAIN_AXES.get(operation_id)
    if axis and axis[0] == key:
        return "domain"
    if key == "format_version":
        return "format_cell"
    if key == "inherited_from":
        return "fixture_path"
    if key == "fixture":
        return "fixture_selector"
    if key in _RUNTIME_KEYS:
        return "runtime_reference"
    if key in ("to", "after") and family in ("SNAP", "REF"):
        # A fixture ref name (fx_branch, fx_audit) addresses a ref; any other value is
        # a snapshot token (s1, s2, x4_fx_audit) bound at run time.
        if isinstance(value, str) and value.startswith("fx_"):
            return "identifier"
        return "runtime_reference"
    if key in _IDENTIFIER_KEYS:
        return "identifier"
    if key in _LITERAL_KEYS:
        return "value_literal"
    return "variant_fixed"
