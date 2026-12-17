"""Stateful roots and fixture recipes (Phase 4 Step 6).

A stateful history starts from a root. The executor materialises two physical roots
(`runner.execute.root_statements`): ``empty`` (a catalog with no table) and ``base``
(the seeded table of spec/phase1/fixtures.json). Every other stateful fixture is a
**recipe**: one of those roots followed by fixture-production steps that are ordinary,
modelled adapter steps. That gives three properties the curated interactions need:

* the fixture is produced by the same adapters, compiled from the same modelled
  states, and verified by the same oracles as any other step, so it cannot drift from
  the model the history's later steps are predicted from;
* the fixture is visible in the schedule, so a dynamic plan (Step 7) can place a
  binary transition between producing the fixture and the steps that use it, which is
  what most curated interactions are about ("written by the old client, read by the
  new one");
* production steps are marked as fixture production (``Workload.fixture_steps``): they
  never count as coverage of their operations (guide 5.1, "do not treat prerequisite
  setup as additional coverage").

Recipes are declared here, once. Their steps use the inventory's own operations; a
fixture no inventory operation can produce is not invented here (see
`UNPRODUCIBLE`).
"""

from __future__ import annotations

from dataclasses import dataclass

from .operations import BoundAction, Registry, bind
from .state import PlanningState
from .workloads import initial_state


@dataclass(frozen=True)
class RootRecipe:
    name: str
    seeded: bool
    steps: tuple[tuple[str, dict], ...] = ()
    #: Lowest initial table format at which the fixture can exist (spec), or None.
    minimum_format: int | None = None
    #: Only these initial formats (a fixture defined at one format), or None.
    formats: tuple[int, ...] | None = None
    basis: str = ""


#: The typed columns of spec/phase1/fixtures.json ``typed`` that Spark SQL can add,
#: under the names the atomic recipes use (planner/atomic_recipes.TYPED).
_TYPED_STEPS = tuple(
    ("SCHEMA.add_optional", {"name": name, "type": type_})
    for name, type_ in (("c_dec", "decimal(9,2)"), ("c_flt", "float"), ("c_long", "long"),
                        ("c_bin", "binary"), ("c_tz", "timestamptz"), ("c_ntz", "timestamp")))

RECIPES: dict[str, RootRecipe] = {
    "empty": RootRecipe("empty", False, basis="fixtures.json empty"),
    "base": RootRecipe("base", True, basis="fixtures.json base"),
    "typed": RootRecipe(
        "typed", True, _TYPED_STEPS,
        basis="fixtures.json typed: 'base plus decimal(9,2), float/double, long, date, "
              "timestamp, timestamp_ntz where supported, binary ...'; the columns the "
              "TYPE.* and type-promotion adapters bind"),
    "history": RootRecipe(
        "history", True, (("WRITE.insert_values", {"batch": 1, "start_id": 5}),),
        basis="fixtures.json history: 'base plus append id 5'"),
    "partitioned": RootRecipe(
        "partitioned", True,
        (("PART.add_identity", {"source": "p", "transform": "identity"}),
         ("WRITE.insert_values", {"batch": 1, "start_id": 5})),
        basis="fixtures.json partitioned: 'base partitioned by identity p; at least two "
              "files/partitions' (the append writes under the new spec)"),
    "position_deleted": RootRecipe(
        "position_deleted", True, (("DELETE.row_mor", {"column": "p", "value": "b"}),),
        formats=(2,),
        basis="fixtures.json position_deleted: 'base format 2+; write actual position "
              "delete via supported producer or MoR'. Only V2 as an INITIAL format: a "
              "table created at V3+ cannot receive position delete files (spec: "
              "deletion vectors replace them; Spark's MoR delete writes a DV there)"),
    "v3": RootRecipe("v3", True, (), formats=(3,),
                     basis="fixtures.json v3: 'base format 3'"),
    "tagged": RootRecipe(
        "tagged", True,
        (("REF.tag_create", {"name": "audit"}),
         ("WRITE.insert_values", {"batch": 1, "start_id": 5})),
        basis="fixtures.json tagged: 'create tag at a recorded snapshot, then append to "
              "main' (the tag is at the base root's head)"),
}

#: Declared fixtures no inventory operation produces through the client axis, with why.
UNPRODUCIBLE = {
    "imported": "the pinned Spark image has no S3 filesystem, so add_files sources sit on "
                "the client's local disk (Batch E, MEASURED); no producer writes them to "
                "the warehouse",
    "equality_deleted": "Spark SQL never writes an equality delete; only the pinned Java "
                        "fixture helper does, inside the adapters that need it",
    "mixed_deleted": "needs an equality delete (see equality_deleted)",
}


class RecipeError(ValueError):
    """The recipe cannot be built at this format, or a step is not modelled."""


def build(name: str, table_format: int, registry: Registry
          ) -> tuple[PlanningState, tuple[BoundAction, ...]]:
    """The modelled root state after the recipe, and the production steps."""
    recipe = RECIPES.get(name)
    if recipe is None:
        raise RecipeError(UNPRODUCIBLE.get(name, f"no recipe for fixture {name!r}"))
    if recipe.formats is not None and table_format not in recipe.formats:
        raise RecipeError(f"fixture {name!r} is defined only at "
                          f"{['V%d' % f for f in recipe.formats]}")
    if recipe.minimum_format is not None and table_format < recipe.minimum_format:
        raise RecipeError(f"fixture {name!r} cannot exist below V{recipe.minimum_format}")
    state = initial_state(table_format, seeded=recipe.seeded)
    actions = []
    for operation_id, args in recipe.steps:
        adapter = registry.get(operation_id)
        if adapter is None:
            raise RecipeError(f"{name}: no adapter for {operation_id}")
        decision = adapter.structural_precondition(state, args)
        if not decision.is_applicable:
            raise RecipeError(f"{name}: {operation_id} not applicable: {decision.reason}")
        violation = adapter.model_contract(state, args)
        if violation:
            raise RecipeError(f"{name}: {operation_id}: {violation}")
        effect = adapter.expected_effect(state, args, "success")
        if effect.state is None or effect.is_unknown:
            raise RecipeError(f"{name}: {operation_id} effect not modelled")
        actions.append(bind(operation_id, args))
        state = effect.state
    return state, tuple(actions)
