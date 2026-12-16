"""NS family adapters.

Phase 3's ``CreateNamespace`` keeps its search binding (``{}``: ``CREATE NAMESPACE IF
NOT EXISTS`` of the plan's own namespace). Phase 4 Batch A gives it an atomic binding
on a dedicated namespace and adds the other NS.* operations as `OpSpec` values on the
shared parameterised adapter (`_dataplane.DataPlaneAdapter`).

Each NS case owns namespaces named ``ba_ns_<case>`` and resets them before use, so
cases cannot see each other's leftovers. The oracle is the catalog DB
(``iceberg_namespace_properties`` and ``iceberg_tables`` in Postgres: authoritative,
not the server under test) and, where the assertion is "a fresh client lists it",
the REST listing seen by a non-Spark client. Namespace operations do not depend on
the table format (`format_independent`). Capability evidence is
``spec/capability/ns.json``; expected rejections are ``spec/expected_rejections/ns.json``.
"""

from __future__ import annotations

from typing import Iterable

from ._dataplane import (
    SPARK_DOCS,
    DataPlaneAdapter,
    Disposition,
    Fixture,
    OpSpec,
    fx_reset_namespaces,
    own_text,
)

FAMILY = "NS"

DOC = SPARK_DOCS["spark_ns"]
REST_DOC = "https://github.com/apache/iceberg/blob/apache-iceberg-1.10.1/open-api/rest-catalog-open-api.yaml"
PROPS = {"ba.k1": "v1", "ba.k2": "v2"}


def ns(case: str) -> str:
    return f"ba_ns_{case}"


def reset(spec: dict) -> Fixture:
    return Fixture("namespaces:" + ",".join(sorted(spec)),
                   lambda fr: fx_reset_namespaces(fr, spec))


def user_props(props: dict | None) -> dict | None:
    """Properties the case set. Spark adds ``owner``; the JDBC catalog adds ``exists``."""
    if props is None:
        return None
    return {k: v for k, v in props.items() if k.startswith("ba.")}


def present(name: str, props: dict | None = None, rest: bool = False):
    def oracle(op, obs):
        names = op.probe.namespaces()
        obs.add(f"namespace {name} in the catalog DB", True, name in names)
        if props is not None:
            obs.add(f"namespace {name} user properties (catalog DB)", props,
                    user_props(op.probe.ns_properties(name)))
        if rest:
            obs.add(f"a fresh REST client lists {name}", True, name in op.probe.rest_namespaces())
    return oracle


def absent(name: str):
    def oracle(op, obs):
        obs.add(f"namespace {name} absent from the catalog DB", False,
                name in op.probe.namespaces())
    return oracle


def props_unchanged(name: str):
    def check(op):
        before = user_props((op.fixture.get("captured") or {}).get(f"props:{name}"))
        now = user_props(op.probe.ns_properties(name))
        return [{"name": f"{name} properties unchanged (catalog DB)",
                 "passed": before is not None and before == now,
                 "expected": before, "actual": now}]
    return check


def still_absent(name: str):
    def check(op):
        exists = name in op.probe.namespaces()
        return [{"name": f"{name} not created (catalog DB)", "passed": not exists,
                 "expected": False, "actual": exists}]
    return check


def tables_kept(name: str):
    def check(op):
        before = (op.fixture.get("captured") or {}).get(f"pointers:{name}") or {}
        now = {t: op.probe.pointer(name, t) for t in before}
        return [{"name": f"{name} still exists (catalog DB)",
                 "passed": name in op.probe.namespaces(), "expected": True,
                 "actual": name in op.probe.namespaces()},
                {"name": f"{name}'s tables and pointers unchanged (catalog DB)",
                 "passed": bool(before) and before == now, "expected": before, "actual": now}]
    return check


def parse_names(text):
    return [{"namespace": cols[0].strip()} for cols in text if cols and cols[0].strip()]


def _db_top_level(op):
    return [{"namespace": n} for n in sorted(op.probe.namespaces()) if "." not in n]


def parse_describe_ns(text):
    out = []
    for cols in text:
        if len(cols) < 2:
            continue
        key, value = cols[0].strip(), cols[1].strip()
        if key == "Namespace Name":
            out.append({"name": value})
        elif key == "Properties":
            # Spark renders ((k1,v1), (k2,v2)).
            pairs = {}
            for item in value.strip("()").split("), ("):
                k, _, v = item.strip("() ").partition(",")
                if k.startswith("ba."):
                    pairs[k] = v
            out.append({"properties": tuple(sorted(pairs.items()))})
    return out


def parse_exists(text):
    names = {cols[0].strip() for cols in text if cols}
    out = []
    if any(cols and cols[0].strip() == "Namespace Name" for cols in text):
        out.append({"known_exists": True})
    out.append({"absent_listed": ns("exists_absent") in names})
    return out


SPECS = (
    OpSpec(
        "NS.create_properties",
        lambda s, a: [f"CREATE NAMESPACE {ns('props')} WITH PROPERTIES "
                      "('ba.k1'='v1', 'ba.k2'='v2')"],
        lambda s, a: s, (present(ns("props"), PROPS, rest=True),),
        fixture=reset({ns("props"): None}), format_independent=True,
        claim="CREATE NAMESPACE ... WITH PROPERTIES", evidence=DOC,
    ),
    OpSpec(
        "NS.create_if_exists",
        lambda s, a: [f"CREATE NAMESPACE IF NOT EXISTS {ns('ifx')} WITH PROPERTIES "
                      "('ba.k1'='changed')"],
        lambda s, a: s, (present(ns("ifx"), PROPS),),
        fixture=reset({ns("ifx"): {"props": PROPS}}), format_independent=True,
        claim="CREATE NAMESPACE IF NOT EXISTS leaves an existing namespace unchanged",
        evidence=DOC,
    ),
    OpSpec(
        "NS.create_duplicate",
        lambda s, a: [f"CREATE NAMESPACE {ns('dup')}"],
        None, (), fixture=reset({ns("dup"): {"props": PROPS}}), outcome="reject",
        format_independent=True, reject_checks=(props_unchanged(ns("dup")),),
        evidence="spec/phase1/operations.json: 'Already-exists rejection; original namespace unchanged'",
    ),
    OpSpec(
        "NS.nested",
        lambda s, a: [f"CREATE NAMESPACE {ns('parent')}.child"],
        lambda s, a: s,
        (present(ns("parent"), {}), present(f"{ns('parent')}.child", {})),
        fixture=reset({ns("parent"): {"props": {}}}), format_independent=True,
        claim="CREATE NAMESPACE of a child namespace", evidence=REST_DOC,
    ),
    OpSpec(
        "NS.list",
        lambda s, a: ["SHOW NAMESPACES"],
        lambda s, a: s,
        (own_text(parse_names, _db_top_level), present(ns("list_a")), present(ns("list_b"))),
        fixture=reset({ns("list_a"): {"props": {}}, ns("list_b"): {"props": {}}}),
        format_independent=True, claim="SHOW NAMESPACES lists exactly the catalog's namespaces",
        evidence=DOC,
    ),
    OpSpec(
        "NS.list_nested",
        lambda s, a: [f"SHOW NAMESPACES IN {ns('tree')}"],
        lambda s, a: s,
        (own_text(parse_names, lambda op: [{"namespace": f"{ns('tree')}.c1"},
                                           {"namespace": f"{ns('tree')}.c2"}]),),
        fixture=reset({ns("tree"): {"props": {}}, f"{ns('tree')}.c1": {"props": {}},
                       f"{ns('tree')}.c2": {"props": {}}}),
        format_independent=True, claim="SHOW NAMESPACES IN <parent> lists only its children",
        evidence=DOC,
    ),
    OpSpec(
        "NS.load",
        lambda s, a: [f"DESCRIBE NAMESPACE EXTENDED {ns('load')}"],
        lambda s, a: s,
        (own_text(parse_describe_ns, lambda op: [{"name": ns("load")},
                                                {"properties": tuple(sorted(PROPS.items()))}]),
         present(ns("load"), PROPS)),
        fixture=reset({ns("load"): {"props": PROPS}}), format_independent=True,
        claim="DESCRIBE NAMESPACE EXTENDED reports identity and properties", evidence=DOC,
    ),
    OpSpec(
        "NS.set",
        lambda s, a: [f"ALTER NAMESPACE {ns('set')} SET PROPERTIES ('ba.k1'='new', 'ba.k3'='v3')"],
        lambda s, a: s,
        (present(ns("set"), {"ba.k1": "new", "ba.k2": "v2", "ba.k3": "v3"}),),
        fixture=reset({ns("set"): {"props": PROPS}}), format_independent=True,
        claim="ALTER NAMESPACE ... SET PROPERTIES keeps unrelated keys", evidence=DOC,
    ),
    OpSpec(
        "NS.unset",
        # Spark 3.5 SQL has no UNSET for namespaces; see spec/capability/ns.json.
        lambda s, a: [f"ALTER NAMESPACE {ns('unset')} UNSET PROPERTIES ('ba.k1')"],
        lambda s, a: s, (present(ns("unset"), {"ba.k2": "v2"}),),
        fixture=reset({ns("unset"): {"props": PROPS}}), format_independent=True,
        reject_checks=(props_unchanged(ns("unset")),),
        claim="removing a namespace property", evidence=REST_DOC,
    ),
    OpSpec(
        "NS.drop_empty",
        lambda s, a: [f"DROP NAMESPACE {ns('drop')}"],
        lambda s, a: s, (absent(ns("drop")),),
        fixture=reset({ns("drop"): {"props": {}}}), format_independent=True,
        claim="DROP NAMESPACE of an empty namespace", evidence=DOC,
    ),
    OpSpec(
        "NS.drop_nonempty",
        lambda s, a: [f"DROP NAMESPACE {ns('full')}"],
        None, (), fixture=reset({ns("full"): {"props": {}, "tables": ["t1"]}}),
        outcome="reject", format_independent=True, reject_checks=(tables_kept(ns("full")),),
        evidence="spec/phase1/operations.json: 'Reject without losing tables'",
    ),
    OpSpec(
        "NS.drop_missing",
        lambda s, a: [f"DROP NAMESPACE {ns('missing')}"],
        None, (), fixture=reset({ns("missing"): None}), outcome="reject",
        format_independent=True, reject_checks=(still_absent(ns("missing")),),
        evidence="spec/phase1/operations.json: 'Missing namespace handled according to "
                 "interface; no namespace created' (contract-dependent safe outcome)",
    ),
    OpSpec(
        "NS.exists",
        # Spark SQL has no EXISTS statement: DESCRIBE succeeds only for a namespace the
        # catalog has, and a filtered listing shows whether an absent one is reported.
        lambda s, a: [f"DESCRIBE NAMESPACE {ns('exists')}",
                      f"SHOW NAMESPACES LIKE '{ns('exists_absent')}'"],
        lambda s, a: s,
        (own_text(parse_exists, lambda op: [{"known_exists": True}, {"absent_listed": False}]),
         present(ns("exists")), absent(ns("exists_absent"))),
        fixture=reset({ns("exists"): {"props": {}}, ns("exists_absent"): None}),
        format_independent=True, claim="namespace existence: true for known, false for absent",
        evidence=DOC,
    ),
)


_CREATE = DataPlaneAdapter(OpSpec(
    "NS.create", lambda s, a: [f"CREATE NAMESPACE {ns('create')}"], lambda s, a: s,
    (present(ns("create"), {}, rest=True),), fixture=reset({ns("create"): None}),
    format_independent=True,
))


class CreateNamespace(DataPlaneAdapter):
    """NS.create. Phase 3 search binding ``{}`` keeps its statement and model; the
    atomic binding ``{"namespace": "ba_ns_create"}`` creates a dedicated namespace that
    the fixture has made absent (no IF NOT EXISTS: a real create)."""

    #: Phase 3 operation, re-implemented by Batch A: stays in the bounded search, as
    #: in Phase 3 (D17 exclusion applies to Batch A's NEW adapters only; RL-0041).
    search_excluded = False

    def __init__(self) -> None:
        super().__init__(_CREATE.spec)

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{}]

    def atomic_bindings(self, state) -> list[dict]:
        return [{"namespace": ns("create")}]

    def structural_precondition(self, state, args):
        from ..base import Applicability, Decision
        if args.get("namespace"):
            return Decision(Applicability.APPLICABLE)
        if state.table.namespace_exists:
            return Decision(Applicability.NOT_APPLICABLE, "namespace already exists")
        return Decision(Applicability.APPLICABLE)

    def declare_capability(self, state, args, evidence):
        from ..base import Capability, CapabilityDecision
        return CapabilityDecision(
            Capability.SUPPORTED, "namespace creation is a baseline catalog operation",
            evidence="observed in gate 2 attestation on all four release pairs",
        )

    def expected_effect(self, state, args, outcome: str):
        from dataclasses import replace

        from ..base import Effect
        if outcome == "expected_rejection" or args.get("namespace"):
            return Effect(state, outcome="expected_rejection") if outcome == "expected_rejection" \
                else Effect(state)
        return Effect(state.with_table(replace(state.table, namespace_exists=True)))

    def compile(self, state, args, actor) -> list[str]:
        if args.get("namespace"):
            return [f"CREATE NAMESPACE {args['namespace']}"]
        return [f"CREATE NAMESPACE IF NOT EXISTS {state.namespace}"]

    # The hooks apply to the atomic binding only; the Phase 3 binding keeps the
    # Phase 3 path (no fixture, default read-back).
    def prepare_fixture(self, ctx, state, args, jars) -> dict:
        if not args.get("namespace"):
            return {"fixture": "none", "prepared": True, "sql": [], "validation": []}
        return super().prepare_fixture(ctx, state, args, jars)

    def observe_success(self, ctx, before, after, args, run, jars, fixture) -> dict:
        if not args.get("namespace"):
            from ...adapters import spark
            from ...services.attest import compare_rows  # noqa: F401
            names = after.table.schema.names()
            rows = spark.run_sql(ctx.spark_container, f"SELECT {spark.json_row(*names)} "
                                 f"FROM {after.namespace}.{after.table_name};", jars).rows \
                if after.table.exists else []
            return {"expected": after.table.rows.as_dicts(), "actual": rows,
                    "evidence": {"path": "Phase 3 default read-back"}, "established": True}
        return super().observe_success(ctx, before, after, args, run, jars, fixture)


DISPOSITIONS: tuple[Disposition, ...] = ()

#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (CreateNamespace(),) + tuple(DataPlaneAdapter(s) for s in SPECS)
