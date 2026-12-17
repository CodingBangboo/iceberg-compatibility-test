#!/usr/bin/env python3
"""Batch B live runs through ``iceberg-compat execute``, with operation selection.

``iceberg-compat execute`` runs `representative_plans`: the FIRST admitted atomic plan
of the pool and one stateful plan. It cannot target an operation, and its root is
always the base fixture. This driver keeps everything else of that command
(`cli.cmd_execute`: the expected-rejection registry bound to HEAD, capability
evidence provenance, `execute_plan`, the payload written to
``artifacts/<run>/execution/``, the mutation flag) and replaces exactly two inputs:

* **plan selection** -- `cli.planner.representative_plans` is swapped, for the
  duration of the call, for a selector that builds the named cases with the same
  planner functions (`validate_stepwise`, `candidate_identity`, `_obligation`,
  `resolve_evidence`); a case that does not admit is reported, never forced;
* **fixture preparation** -- `cli.executor.prepare_root` is swapped for a wrapper
  that runs the original (base / namespace root) and then the fixture's setup
  operations, compiled by the same adapters from the same modelled states. The
  executor's metadata oracle then validates the prepared fixture against the model
  (``before`` facts) before the operation under test runs. Setup steps are fixture
  production, recorded in ``root_preparation``, never counted as coverage.

No shared file is modified. Usage::

    scripts/batch_b_execute.py --client 1.10.1 --server 1.12.0 --format 2 \\
        --project icebergcompat-p4b --rest-url http://localhost:8511 \\
        --run-id run-p4b-... [--cases a,b | --all] [--mutate] [--list]
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat import cli  # noqa: E402
from iceberg_compat.adapters import capability as capability_files  # noqa: E402
from iceberg_compat.planner import plan as plan_mod  # noqa: E402
from iceberg_compat.planner.admission import validate_stepwise  # noqa: E402
from iceberg_compat.planner.ledger import ATOMIC, DYNAMIC, STATEFUL, candidate_identity  # noqa: E402
from iceberg_compat.planner.operations import CreateNamespace, Registry, bind  # noqa: E402
from iceberg_compat.planner.releases import Node, Transition  # noqa: E402
from iceberg_compat.planner.workloads import Policy, Workload, initial_state  # noqa: E402

# --------------------------------------------------------------------------------
# Cases. Each: fixture (root + setup actions), the operations under test, and an
# optional leading client transition. Formats: the case runs only at listed formats.
# --------------------------------------------------------------------------------

ALL_F = (1, 2, 3)


def case(root, ops, setup=(), formats=ALL_F, transition=None, label=None):
    return {"root": root, "ops": tuple(ops), "setup": tuple(setup), "formats": formats,
            "transition": transition, "label": label}


TYPED = {
    "TYPE.decimal": ("c_dec", "decimal(9,2)"),
    "TYPE.float_special": ("c_flt", "float"),
    "TYPE.binary": ("c_bin", "binary"),
    "TYPE.utc_timestamp": ("c_tz", "timestamptz"),
    "TYPE.local_timestamp": ("c_ntz", "timestamp"),
}
PARTITIONED = (("PART.add_identity", {"source": "p", "transform": "identity"}),)
SORTED = (("SORT.global", {"order": "id"}),)

CASES: dict[str, dict] = {
    # SCHEMA, base fixture
    **{op: case("base", [(op, None)]) for op in (
        "SCHEMA.add_optional", "SCHEMA.add_first", "SCHEMA.add_after", "SCHEMA.add_multiple",
        "SCHEMA.add_duplicate", "SCHEMA.drop_top", "SCHEMA.drop_readd", "SCHEMA.rename_top",
        "SCHEMA.rename_conflict", "SCHEMA.promote_int", "SCHEMA.relax_required",
        "SCHEMA.tighten_required", "SCHEMA.reorder_first", "SCHEMA.reorder_after",
        "SCHEMA.comment", "SCHEMA.identifier_single", "SCHEMA.identifier_optional")},
    # SCHEMA, typed / identifier fixtures (base + setup)
    "SCHEMA.promote_float": case("base", [("SCHEMA.promote_float", {"column": "c_flt"})],
                                 setup=[("SCHEMA.add_optional", {"name": "c_flt", "type": "float"})]),
    "SCHEMA.promote_decimal": case("base", [("SCHEMA.promote_decimal", {"column": "c_dec"})],
                                   setup=[("SCHEMA.add_optional", {"name": "c_dec", "type": "decimal(9,2)"})]),
    "SCHEMA.change_decimal_scale": case(
        "base", [("SCHEMA.change_decimal_scale", {"column": "c_dec"})],
        setup=[("SCHEMA.add_optional", {"name": "c_dec", "type": "decimal(9,2)"})]),
    "SCHEMA.narrow_int": case("base", [("SCHEMA.narrow_int", {"column": "c_long"})],
                              setup=[("SCHEMA.add_optional", {"name": "c_long", "type": "long"})]),
    "SCHEMA.identifier_drop": case("base", [("SCHEMA.identifier_drop", {"column": "id"})],
                                   setup=[("SCHEMA.identifier_single", {"column": "id"})]),
    # TYPE
    **{op: case("base", [(op, {"column": col})],
                setup=[("SCHEMA.add_optional", {"name": col, "type": typ})])
       for op, (col, typ) in TYPED.items()},
    "TYPE.case_collision": case("base", [("TYPE.case_collision", None)]),
    # PART
    **{op: case("namespace", [(op, "FORMAT")]) for op in (
        "PART.create_identity", "PART.create_year", "PART.create_month", "PART.create_day",
        "PART.create_hour", "PART.create_bucket", "PART.create_truncate")},
    "PART.invalid_transform": case("namespace", [("PART.invalid_transform", "FORMAT")]),
    **{op: case("base", [(op, None)]) for op in (
        "PART.add_identity", "PART.add_bucket", "PART.add_named")},
    **{op: case("base", [(op, None)], setup=PARTITIONED) for op in (
        "PART.drop", "PART.replace", "PART.rename_source", "PART.multi_spec_write")},
    "PART.multi_spec_read": case("base", [("PART.multi_spec_read", None)],
                                 setup=PARTITIONED + (("PART.multi_spec_write", None),)),
    # SORT
    **{op: case("base", [(op, None)]) for op in ("SORT.global", "SORT.local", "SORT.null_order")},
    **{op: case("base", [(op, None)], setup=SORTED) for op in ("SORT.replace", "SORT.clear")},
    **{op: case("base", [(op, None)], setup=PARTITIONED)
       for op in ("SORT.partition_distribution", "SORT.combined")},
    # FORMAT
    "FORMAT.create_v1": case("namespace", [("FORMAT.create_v1", None)], formats=(1,)),
    "FORMAT.create_v2": case("namespace", [("FORMAT.create_v2", None)], formats=(2,)),
    "FORMAT.create_v3": case("namespace", [("FORMAT.create_v3", None)], formats=(3,)),
    "FORMAT.upgrade_1_2": case("base", [("FORMAT.upgrade_1_2", None)], formats=(1,)),
    "FORMAT.upgrade_2_3": case("base", [("FORMAT.upgrade_2_3", None)], formats=(2,)),
    "FORMAT.format_downgrade": case("base", [("FORMAT.format_downgrade", None)], formats=(2, 3)),
    "FORMAT.v2_delete_after_upgrade": case(
        "base", [("FORMAT.v2_delete_after_upgrade", None)], formats=(1,),
        setup=[("FORMAT.upgrade_1_2", None)]),
    "FORMAT.v3_dv": case("base", [("FORMAT.v3_dv", None)], formats=(3,)),
    "FORMAT.older_reader": case("base", [("FORMAT.older_reader", None)], formats=(3,),
                                setup=[("FORMAT.v3_dv", None)]),
    # Stateful sequences (curated + mixed patterns). Not capability probes.
    "SEQ.INT.schema_drop_readd": case("base", [("SCHEMA.drop_readd", None), ("READ.scan", None)],
                                      label="curated INT.schema_drop_readd"),
    "SEQ.INT.int_promotion": case("base", [("SCHEMA.promote_int", None),
                                           ("WRITE.insert_values", None)],
                                  label="curated INT.int_promotion"),
    "SEQ.INT.format_upgrade": case("base", [("FORMAT.upgrade_1_2", None),
                                            ("FORMAT.v2_delete_after_upgrade", None)],
                                   formats=(1,), label="curated INT.format_upgrade"),
    "SEQ.rename_then_partition_then_write": case(
        "base", [("SCHEMA.rename_top", None), ("PART.add_identity", None),
                 ("PART.multi_spec_write", None), ("PART.multi_spec_read", None)],
        label="mixed: rename column, partition evolution, writes, cross-spec read"),
    "SEQ.format_evolution_v1_v3": case(
        "base", [("FORMAT.upgrade_1_2", None), ("FORMAT.upgrade_2_3", None),
                 ("READ.scan", None)], formats=(1,),
        label="format evolution V1 -> V2 -> V3, history preserved"),
    # Dynamic: an older reader after a client rollback (only from a newer writer).
    "DYN.older_reader_after_client_rollback": case(
        "base", [("FORMAT.older_reader", None)], formats=(3,),
        setup=[("FORMAT.v3_dv", None)], transition="client_rollback",
        label="V3 table with a DV written by the newer client, read by the older one"),
}

CAPABILITY_CASES = sorted(k for k in CASES if not k.startswith(("SEQ.", "DYN.")))


# --------------------------------------------------------------------------------
# Selector + fixture preparation
# --------------------------------------------------------------------------------

def _bind(registry, state, op, args, table_format):
    adapter = registry.get(op)
    if args == "FORMAT":
        args = dict(next(iter(adapter.parameter_domain(state, Policy()))), format_version=table_format)
        if op == "PART.invalid_transform":
            args = {"transform": "year", "source": "p", "format_version": table_format}
    elif args is None:
        domain = list(adapter.parameter_domain(state, Policy()))
        if not domain:
            raise SystemExit(f"{op}: no binding in the modelled state; case is not applicable")
        args = domain[0]
    return bind(op, args)


def _advance(registry, state, action):
    adapter = registry.get(action.operation_id)
    decision = adapter.structural_precondition(state, action.arg_dict)
    if not (decision.is_applicable or decision.is_expected_negative):
        raise SystemExit(f"{action.describe()}: not applicable: {decision.reason}")
    if decision.is_expected_negative:
        return state
    effect = adapter.expected_effect(state, action.arg_dict, "success")
    if effect.state is None:
        raise SystemExit(f"{action.describe()}: no effect model")
    return effect.state


FIXTURES: dict[int, dict] = {}


def build_entries(names, *, client, server, table_format, capability_policy, inputs):
    evidence, record = plan_mod.resolve_evidence(inputs, None, None, capability_policy)
    registry = Registry(inputs.inventory_ids)
    entries, skipped = [], []
    for name in names:
        spec = CASES[name]
        if table_format not in spec["formats"]:
            skipped.append((name, f"not run at V{table_format} (formats {spec['formats']})"))
            continue
        if spec["root"] == "base":
            root = initial_state(table_format, seeded=True)
        else:
            root = initial_state(table_format, seeded=False)
            root = CreateNamespace().expected_effect(root, {}, "success").state
        setup_actions, state = [], root
        for op, args in spec["setup"]:
            action = _bind(registry, state, op, args, table_format)
            setup_actions.append(action)
            state = _advance(registry, state, action)
        fixture_root, actions = state, []
        for op, args in spec["ops"]:
            action = _bind(registry, state, op, args, table_format)
            actions.append(action)
            state = _advance(registry, state, action)
        fixture_name = spec["root"] + "".join(f"+{a.describe()}" for a in setup_actions)
        workload = Workload(actions=tuple(actions), initial_format=table_format,
                            root_fixture=fixture_name,
                            provenance=("batch-b-selected",) + (("curated",) if "curated" in (spec["label"] or "") else ()),
                            origin_ids=(spec["label"].split()[1],) if "curated" in (spec["label"] or "") else ())
        schedule = tuple(("operation", a) for a in actions)
        path_labels: tuple = ()
        placements: tuple = ()
        mode = ATOMIC if len(actions) == 1 else STATEFUL
        if spec["transition"]:
            older = sorted(inputs.clients)[0]
            edge = Transition("client_rollback", Node(client, server), Node(older, server), adjacent=False)
            if client == older:
                skipped.append((name, "client is already the oldest pin; no rollback edge"))
                continue
            schedule = (("transition", edge),) + schedule
            path_labels, placements, mode = (edge.describe(),), (0,), DYNAMIC
        tier = capability_files.tier_for(capability_policy, mode)
        decision = validate_stepwise(schedule, fixture_root, registry, evidence,
                                     client=client, server=server, tier=tier)
        if not decision.admitted:
            skipped.append((name, f"not admitted: {decision.reasons}"))
            continue
        candidate = candidate_identity(
            mode=mode, client=client, server=server, initial_format=table_format,
            workload_identity=workload.semantic_identity, path=path_labels,
            placements=placements, session_mode="fresh", policy_version="batch-b-1")
        obligation = plan_mod._obligation(candidate, mode, client, server, table_format,
                                          workload, path_labels, placements, decision, inputs)
        FIXTURES[id(fixture_root)] = {"name": fixture_name, "root": root,
                                      "setup": setup_actions}
        entries.append({
            "kind": ("atomic" if mode == ATOMIC else mode) + "_" + name.replace(".", "-"),
            "obligation": obligation, "schedule": schedule, "root": fixture_root,
            "workload": workload, "registry": registry, "evidence": evidence,
            "capability_tier": tier, "capability_evidence": record,
        })
    return entries, skipped


def make_prepare(original):
    from iceberg_compat.adapters import spark
    from iceberg_compat.services import jars as jars_service

    def prepare(ctx, root, jars_dir, *, table_format):
        fixture = FIXTURES.get(id(root))
        if fixture is None:
            return original(ctx, root, jars_dir, table_format=table_format)
        base = original(ctx, fixture["root"], jars_dir, table_format=table_format)
        out = {"root_fixture": fixture["name"], "base_preparation": base,
               "setup_actions": [a.describe() for a in fixture["setup"]],
               "note": "fixture production, not coverage; validated against the model by "
                       "the metadata oracle's 'before' facts of the step under test"}
        if not base.get("prepared"):
            return dict(out, prepared=False)
        registry = Registry([a.operation_id for a in fixture["setup"]] + ["NS.create"])
        state, statements = fixture["root"], []
        for action in fixture["setup"]:
            adapter = registry.get(action.operation_id)
            statements.extend(adapter.compile(state, action.arg_dict, "A"))
            state = adapter.expected_effect(state, action.arg_dict, "success").state
        if statements:
            jars = jars_service.classpath(jars_dir, ctx.client_release or "")
            run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
            out.update(setup_sql=statements, prepared=run.ok,
                       stderr_tail=run.stderr.splitlines()[-8:] if not run.ok else [])
        else:
            out["prepared"] = True
        return out

    return prepare


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--client", required=False)
    parser.add_argument("--server", required=False)
    parser.add_argument("--format", type=int, default=2)
    parser.add_argument("--project", default="icebergcompat-p4b")
    parser.add_argument("--rest-url", default="http://localhost:8511")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--cases", default=None, help="comma-separated case names")
    parser.add_argument("--all", action="store_true", help="every case")
    parser.add_argument("--capability-probes", action="store_true",
                        help="every single-operation capability case")
    parser.add_argument("--mutate", action="store_true")
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args()
    if args.list:
        for name, spec in sorted(CASES.items()):
            print(f"{name:42} root={spec['root']:9} formats={spec['formats']} "
                  f"setup={[op for op, _ in spec['setup']]}")
        return 0
    if args.all:
        names = sorted(CASES)
    elif args.capability_probes:
        names = CAPABILITY_CASES
    else:
        names = [n for n in (args.cases or "").split(",") if n]
    unknown = [n for n in names if n not in CASES]
    if unknown or not names:
        print(f"unknown or no cases: {unknown}", file=sys.stderr)
        return 2

    inputs = plan_mod.load_inputs(REPO)
    entries, skipped = build_entries(
        names, client=args.client, server=args.server, table_format=args.format,
        capability_policy=capability_files.DEFAULT_POLICY, inputs=inputs)
    for name, reason in skipped:
        print(f"[SKIP] {name}: {reason}")
    original_select = cli.planner.representative_plans
    original_prepare = cli.executor.prepare_root
    cli.planner.representative_plans = lambda *a, **k: entries
    cli.executor.prepare_root = make_prepare(original_prepare)
    try:
        argv = ["execute", "--client", args.client, "--server", args.server,
                "--format", str(args.format), "--project", args.project,
                "--rest-url", args.rest_url]
        if args.run_id:
            argv += ["--run-id", args.run_id]
        if args.mutate:
            argv.append("--mutate")
        return cli.main(argv)
    finally:
        cli.planner.representative_plans = original_select
        cli.executor.prepare_root = original_prepare


if __name__ == "__main__":
    raise SystemExit(main())
