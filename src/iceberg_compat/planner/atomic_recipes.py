"""Atomic fixture recipes: the root and setup an operation's atomic case starts from.

Most adapters build their own fixture inside ``compile`` (``fixture_statements``) or
need only the seeded ``base`` root, and declare it with ``atomic_root``. A few Batch B
operations need a fixture the base root does not have: a column of a particular type,
an identifier field, a partitioned or sorted table, an empty namespace for a CREATE.
Batch B kept those recipes in ``scripts/batch_b_execute.py``; Phase 4 Step 5 copied
them here for the atomic suite generator, and ``tests/unit/test_atomic_suite.py``
fails if the two drift apart.

A recipe is fixture production, never coverage: the setup operations are compiled by
the same adapters from the same modelled states, recorded in the obligation's
``fixture`` field, validated by the executor's metadata oracle before the operation
under test runs, and never counted as atomic coverage of the setup operations.

Argument forms in a recipe:

* ``None`` -- the adapter's first binding in the modelled state (its
  ``parameter_domain``); the suite generator enumerates every binding instead;
* ``FORMAT`` -- the first binding with ``format_version`` set to the cell's format
  (CREATE-style operations whose table format is an argument);
* a ``dict`` -- exactly these arguments.

``formats``: ``None`` means every format the adapter itself admits (structural
precondition and format floor decide, and a refusal is recorded per format). A tuple
restricts the recipe to formats where the operation's *initial* format is fixed by
definition (``FORMAT.create_v1`` creates a V1 table, so it has no V2 cell); outside it
the obligation is registered NOT_APPLICABLE with that reason.
"""

from __future__ import annotations

from dataclasses import dataclass

FORMAT = "FORMAT"


@dataclass(frozen=True)
class AtomicRecipe:
    root: str
    args: object = None  # None | FORMAT | dict
    setup: tuple[tuple[str, object], ...] = ()
    formats: tuple[int, ...] | None = None
    #: Why ``formats`` is restricted (recorded on the NOT_APPLICABLE cells).
    formats_reason: str = ""


TYPED = {
    "TYPE.decimal": ("c_dec", "decimal(9,2)"),
    "TYPE.float_special": ("c_flt", "float"),
    "TYPE.binary": ("c_bin", "binary"),
    "TYPE.utc_timestamp": ("c_tz", "timestamptz"),
    "TYPE.local_timestamp": ("c_ntz", "timestamp"),
}
PARTITIONED = (("PART.add_identity", {"source": "p", "transform": "identity"}),)
SORTED = (("SORT.global", {"order": "id"}),)


def _create_format(n: int) -> AtomicRecipe:
    return AtomicRecipe("namespace", None, formats=(n,),
                        formats_reason=f"creates a V{n} table: its initial format is V{n} "
                                       "by definition")


RECIPES: dict[str, AtomicRecipe] = {
    # SCHEMA on a typed / identifier fixture.
    "SCHEMA.promote_float": AtomicRecipe(
        "base", {"column": "c_flt"}, (("SCHEMA.add_optional", {"name": "c_flt", "type": "float"}),)),
    "SCHEMA.promote_decimal": AtomicRecipe(
        "base", {"column": "c_dec"},
        (("SCHEMA.add_optional", {"name": "c_dec", "type": "decimal(9,2)"}),)),
    "SCHEMA.change_decimal_scale": AtomicRecipe(
        "base", {"column": "c_dec"},
        (("SCHEMA.add_optional", {"name": "c_dec", "type": "decimal(9,2)"}),)),
    "SCHEMA.narrow_int": AtomicRecipe(
        "base", {"column": "c_long"}, (("SCHEMA.add_optional", {"name": "c_long", "type": "long"}),)),
    "SCHEMA.identifier_drop": AtomicRecipe(
        "base", {"column": "id"}, (("SCHEMA.identifier_single", {"column": "id"}),)),
    # TYPE: a column of the type under test.
    **{op: AtomicRecipe("base", {"column": col},
                        (("SCHEMA.add_optional", {"name": col, "type": typ}),))
       for op, (col, typ) in TYPED.items()},
    # PART: CREATE ... PARTITIONED BY, from an empty namespace.
    **{op: AtomicRecipe("namespace", FORMAT) for op in (
        "PART.create_identity", "PART.create_year", "PART.create_month", "PART.create_day",
        "PART.create_hour", "PART.create_bucket", "PART.create_truncate")},
    "PART.invalid_transform": AtomicRecipe("namespace", FORMAT),
    **{op: AtomicRecipe("base", None, PARTITIONED) for op in (
        "PART.drop", "PART.replace", "PART.rename_source", "PART.multi_spec_write")},
    "PART.multi_spec_read": AtomicRecipe(
        "base", None, PARTITIONED + (("PART.multi_spec_write", None),)),
    # SORT
    **{op: AtomicRecipe("base", None, SORTED) for op in ("SORT.replace", "SORT.clear")},
    **{op: AtomicRecipe("base", None, PARTITIONED)
       for op in ("SORT.partition_distribution", "SORT.combined")},
    # FORMAT
    "FORMAT.create_v1": _create_format(1),
    "FORMAT.create_v2": _create_format(2),
    "FORMAT.create_v3": _create_format(3),
    "FORMAT.v2_delete_after_upgrade": AtomicRecipe(
        "base", None, (("FORMAT.upgrade_1_2", None),), formats=(1,),
        formats_reason="the case is a V2 delete on a table upgraded from V1: its initial "
                       "format is V1 by definition"),
    "FORMAT.older_reader": AtomicRecipe("base", None, (("FORMAT.v3_dv", None),)),
}


def special_args(operation_id: str, table_format: int) -> dict | None:
    """Arguments a ``FORMAT`` recipe needs beyond ``format_version`` (from Batch B)."""
    if operation_id == "PART.invalid_transform":
        return {"transform": "year", "source": "p", "format_version": table_format}
    return None
