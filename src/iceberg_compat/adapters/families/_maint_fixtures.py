"""Fixture recipes and the physical-protocol mixin for MAINT and CDC (Batch D).

Not a family module (leading underscore; `adapters/registry.py` skips it).

A recipe is fixture production, not coverage: it builds the declared fixture of the
inventory record (``spec/phase1/operations.json`` ``preconditions.fixture_id``) from the
seeded ``base`` root, and the state model records exactly what it did (rows, snapshot
tokens, refs, partition spec), so the planner's expected state and the real table stay
in step. Every recipe is validated against object storage before the target operation
is attempted (`PhysicalMixin.prepare_runtime`); an invalid fixture is BLOCKED_FIXTURE.

Snapshot tokens a recipe adds are tagged ``fixture:<recipe>:<kind>``. One recipe per
history: an adapter with a recipe is not applicable once any recipe has run, which
keeps the physical expectations exact and the bounded search small. Expired snapshots
keep their token (so later tokens stay unique) with ``|expired`` appended to the kind.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path

from ...adapters import spark
from ...services import fixture_helper
from ..base import Applicability, Decision
from . import _maint_physical as mp

EXPIRED = "|expired"
REPO = Path(__file__).resolve().parents[4]
HELPER_SOURCE = REPO / "infra" / "fixture-helper" / "FixtureHelper.java"
#: Orphans are backdated to this instant; the explicit cutoff below sits after it and
#: long before any object the stack writes, so eligibility does not depend on clocks.
ORPHAN_BACKDATE = "2020-01-01T00:00:00Z"
ORPHAN_CUTOFF = "2021-01-01 00:00:00.000Z"
ORPHAN_CUTOFF_MS = mp.parse_iso("2021-01-01T00:00:00Z")


def row(id_: int, p: str, v: int, note: str | None) -> dict:
    return {"id": id_, "p": p, "v": v, "note": note}


def _values(rows: list[dict]) -> str:
    from ..base import _literal
    return ", ".join(
        "(" + ", ".join(_literal(r[c]) for c in ("id", "p", "v", "note")) + ")" for r in rows)


def insert_one_file(fq: str, rows: list[dict]) -> str:
    """One data file holding every row (gate 8's COALESCE(1); F-03: VALUES alone
    writes one file per row, which turns a row delete into a whole-file delete)."""
    return (f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES {_values(rows)} "
            f"AS v(id, p, v, note)")


@dataclass(frozen=True)
class Recipe:
    name: str
    #: Spark SQL statements, one spark-sql invocation (``{fq}`` is the table).
    sql: tuple[str, ...] = ()
    #: Modelled effect, in order: ("append", rows) | ("delete", id) | ("update", id,
    #: {col: value}) | ("tag", name) | ("branch", name) | ("partition", column) |
    #: ("replace",) | ("eq_delete", id)
    effects: tuple[tuple, ...] = ()
    #: Equality delete through the pinned Java fixture helper: (column, value).
    helper_eq_delete: tuple[str, int] | None = None
    #: Orphans to plant: (label, backdated?)
    orphans: tuple[tuple[str, bool], ...] = ()
    minimum_format: int = 1


def _mor(fq: str) -> str:
    return f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')"


def _cow(fq: str) -> str:
    return (f"ALTER TABLE {fq} SET TBLPROPERTIES ('write.delete.mode'='copy-on-write', "
            f"'write.update.mode'='copy-on-write', 'write.merge.mode'='copy-on-write')")


R101 = [row(101, "m", 1, "f"), row(102, "m", 2, "f"), row(103, "m", 3, "f")]
R_M = [row(111, "m", 11, "g"), row(112, "m", 12, "g"), row(113, "m", 13, "g")]
R_N = [row(121, "n", 21, "h"), row(122, "n", 22, "h"), row(123, "n", 23, "h")]
R_CDC = [row(501, "c", 1, "q"), row(502, "c", 2, "q")]


def recipes(fq: str) -> dict[str, Recipe]:
    return {
        "retain3": Recipe(
            "retain3", (f"INSERT INTO {fq} VALUES (201, 'r', 1, 'k')",),
            (("append", [row(201, "r", 1, "k")]),)),
        "tagged": Recipe(
            "tagged", (f"ALTER TABLE {fq} CREATE TAG `maint_keep`",
                       f"INSERT INTO {fq} VALUES (301, 't', 1, 'k')"),
            (("tag", "maint_keep"), ("append", [row(301, "t", 1, "k")]))),
        "branched": Recipe(
            "branched",
            (f"ALTER TABLE {fq} CREATE BRANCH `maint_br` WITH SNAPSHOT RETENTION 2 SNAPSHOTS",
             f"INSERT INTO {fq} VALUES (401, 'u', 1, 'k')",
             f"INSERT INTO {fq} VALUES (402, 'u', 2, 'k')"),
            (("branch", "maint_br"), ("append", [row(401, "u", 1, "k")]),
             ("append", [row(402, "u", 2, "k")]))),
        "position_deleted": Recipe(
            "position_deleted",
            (_mor(fq), insert_one_file(fq, R101), f"DELETE FROM {fq} WHERE id = 102"),
            (("append", R101), ("delete", 102)), minimum_format=2),
        "position_deleted_twice": Recipe(
            "position_deleted_twice",
            (_mor(fq), insert_one_file(fq, R101), f"DELETE FROM {fq} WHERE id = 102",
             f"DELETE FROM {fq} WHERE id = 103"),
            (("append", R101), ("delete", 102), ("delete", 103)), minimum_format=2),
        "mixed_deleted": Recipe(
            "mixed_deleted",
            (_mor(fq), insert_one_file(fq, R101), f"DELETE FROM {fq} WHERE id = 102"),
            (("append", R101), ("delete", 102), ("eq_delete", 103)),
            helper_eq_delete=("id", 103), minimum_format=2),
        "dangling_deleted": Recipe(
            "dangling_deleted",
            (_mor(fq), insert_one_file(fq, R101), f"DELETE FROM {fq} WHERE id = 102",
             # Rewrite every data file with a NEW data sequence number, so the
             # position delete (lower sequence number) no longer applies to any live
             # data file: dangling by the definition in RemoveDanglingDeletesSparkAction
             # (1.10.1 lines 52-57). Spark's own procedure is the fixture producer.
             f"CALL system.rewrite_data_files(table => '{fq}', options => "
             f"map('rewrite-all','true','use-starting-sequence-number','false'))"),
            (("append", R101), ("delete", 102), ("replace",)), minimum_format=2),
        "partitioned_position_deleted": Recipe(
            "partitioned_position_deleted",
            (f"ALTER TABLE {fq} ADD PARTITION FIELD p", _mor(fq),
             insert_one_file(fq, R_M), insert_one_file(fq, R_N),
             f"DELETE FROM {fq} WHERE id = 112", f"DELETE FROM {fq} WHERE id = 113",
             f"DELETE FROM {fq} WHERE id = 122", f"DELETE FROM {fq} WHERE id = 123"),
            (("partition", "p"), ("append", R_M), ("append", R_N), ("delete", 112),
             ("delete", 113), ("delete", 122), ("delete", 123)), minimum_format=2),
        "partitioned": Recipe(
            "partitioned",
            (f"ALTER TABLE {fq} ADD PARTITION FIELD p",
             f"INSERT INTO {fq} VALUES (141, 'q', 1, 'k'), (142, 'r', 2, 'k')"),
            (("partition", "p"), ("append", [row(141, "q", 1, "k"), row(142, "r", 2, "k")]))),
        "overwrite_history": Recipe(
            "overwrite_history",
            (_cow(fq), insert_one_file(fq, R_CDC),
             f"UPDATE {fq} SET v = 20 WHERE id = 502"),
            (("append", R_CDC), ("update", 502, {"v": 20}))),
        "orphan": Recipe("orphan", orphans=(("old", True),)),
        "orphan_old_and_recent": Recipe(
            "orphan_old_and_recent", orphans=(("old", True), ("recent", False))),
    }


# ---------------------------------------------------------------------------
# Model helpers
# ---------------------------------------------------------------------------

def live_tokens(table) -> list[str]:
    return [t.token for t in table.snapshot_history if not t.kind.endswith(EXPIRED)]


def has_recipe(table) -> bool:
    return any(t.kind.startswith("fixture:") for t in table.snapshot_history)


def ref_tokens(table) -> set[str]:
    return {token for name, token in table.refs if name != "main"}


def expire_tokens(state, tokens: set[str]):
    """Mark tokens expired, keeping their position (token names stay unique)."""
    table = state.table
    history = tuple(
        replace(t, kind=t.kind + EXPIRED) if t.token in tokens and not t.kind.endswith(EXPIRED)
        else t for t in table.snapshot_history)
    return state.with_table(replace(table, snapshot_history=history))


def apply_recipe(state, recipe: Recipe):
    table = state.table
    # Idempotent: the executor computes the effect from the post-fixture state
    # (Batch C's prepare_runtime returns it), the planner from the pre-fixture state.
    if any(t.kind.startswith(f"fixture:{recipe.name}:") for t in table.snapshot_history):
        return state
    for effect in recipe.effects:
        kind = effect[0]
        if kind == "append":
            table = replace(table, rows=table.rows.append([dict(r) for r in effect[1]]))
            table = table.with_snapshot(f"fixture:{recipe.name}:append",
                                        len(table.snapshot_history) + 1)
        elif kind in ("delete", "eq_delete"):
            table = replace(table, rows=table.rows.delete_where("id", effect[1]))
            table = table.with_snapshot(f"fixture:{recipe.name}:{kind}",
                                        len(table.snapshot_history) + 1)
        elif kind == "update":
            table = replace(table, rows=table.rows.update_where("id", effect[1], effect[2]))
            table = table.with_snapshot(f"fixture:{recipe.name}:overwrite",
                                        len(table.snapshot_history) + 1)
        elif kind == "replace":
            table = table.with_snapshot(f"fixture:{recipe.name}:replace",
                                        len(table.snapshot_history) + 1)
        elif kind in ("tag", "branch"):
            current = table.current_snapshot
            assert current is not None
            table = table.add_ref(effect[1], current.token)
        elif kind == "partition":
            # Through the evolution state (D19), not the bare PartitionModel: a later
            # PART/SCHEMA metadata oracle in the same history reads the spec ids and the
            # default spec from it (RL-0145: before, they stayed at the unpartitioned
            # spec 0 and the next schema change was graded FAIL_CORRECTNESS).
            from ._dataplane import add_partition_field
            table = add_partition_field(state.with_table(table), effect[1], "identity").table
        else:  # pragma: no cover - recipe table is static
            raise ValueError(kind)
    return state.with_table(table)


def mark(state, kind: str, detail: str = ""):
    """Record an expected physical artifact the operation leaves behind.

    Used by operations that commit no snapshot (statistics files, orphan cleanup,
    metadata retention), so the model -- and the bounded search -- can tell a table on
    which they already ran from one on which they did not. Without it these steps are
    invisible to the state and every chain of them is a distinct history.
    """
    from ...planner.state import ArtifactExpectation
    table = state.table
    return state.with_table(replace(
        table, artifact_expectations=table.artifact_expectations
        + (ArtifactExpectation(kind, detail),)))


def marked(state, kind: str, detail: str | None = None) -> bool:
    return any(a.kind == kind and (detail is None or a.detail == detail)
               for a in state.table.artifact_expectations)


MAINTENANCE_KINDS = ("compact", "manifest_rewrite", "delete_rewrite")
MAINTENANCE_MARKS = ("orphan_cleanup", "table_statistics", "partition_statistics",
                     "metadata_retention")


def maintained(state) -> bool:
    """Has a MAINT/CDC step (or its fixture recipe) already run in this history?

    Search-bounding rule (Batch D, documented in docs/phase4/batches/batch-d.md):
    at most one maintenance step per generated history. MEASURED: without it, 24 MAINT
    adapters took the depth-4 seeded search from 7,017 to 534,187 histories (72 s).
    Maintenance histories stay reachable after any non-maintenance prefix, and the
    curated lane (e.g. INT.tag_expiration) is not bounded by this.
    """
    for t in state.table.snapshot_history:
        if t.kind in MAINTENANCE_KINDS or t.kind.endswith(EXPIRED) or t.kind.startswith("fixture:"):
            return True
    return any(a.kind in MAINTENANCE_MARKS for a in state.table.artifact_expectations)


def token_map(state, obs: dict) -> dict[str, int] | None:
    """Model token -> runtime snapshot id, by order. None when the counts disagree."""
    tokens = live_tokens(state.table)
    ids = mp.snapshot_ids(obs)
    if len(tokens) != len(ids):
        return None
    return dict(zip(tokens, ids))


# ---------------------------------------------------------------------------
# The physical protocol (see _maint_physical module docstring)
# ---------------------------------------------------------------------------

class PhysicalMixin:
    """Default protocol implementation; adapters override the narrow hooks.

    Hooks: ``recipe_name(args)``, ``validate(state, args, obs, prepared)`` ->
    assertions dict, ``oracle(before_state, success_state, args, prepared, after,
    stdout)`` -> assertions dict.
    """

    recipe: str | None = None
    #: Whether the fixture must be the seeded base root (CDC, whose oracle is the
    #: whole change history).
    requires_base_root = False

    # -- planner side ------------------------------------------------------
    def recipe_name(self, args: dict) -> str | None:
        return self.recipe

    def _recipe(self, state, args) -> Recipe | None:
        name = self.recipe_name(args)
        if not name:
            return None
        return recipes(f"{state.namespace}.{state.table_name}")[name]

    def model_contract(self, state, args) -> str | None:
        """RL-0073: a recipe's SQL inserts base rows by position (``SELECT * FROM VALUES
        ... AS v(id, p, v, note)``) and its model appends base rows, so it holds only on
        the base columns. Found by run-s6-stateful2: MAINT.rewrite_mor after ADD COLUMN
        and MAINT.expire_branch on a table created with another schema were
        BLOCKED_FIXTURE mid-history (the fixture's own validation caught it)."""
        from .. import contracts
        recipe = self._recipe(state, args)
        if recipe is not None and recipe.sql:
            return contracts.base_schema_violation(state)
        return None

    def fixture_precondition(self, state, args) -> Decision | None:
        """NOT_APPLICABLE reasons shared by every recipe-backed adapter."""
        table = state.table
        if not table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not live_tokens(table):
            return Decision(Applicability.NOT_APPLICABLE, "no snapshot")
        # The "one maintenance step per generated history" budget is NOT an
        # applicability rule (a second maintenance step is perfectly valid Iceberg);
        # it is the search-only Policy.max_steps_per_family (D17, RL-0034).
        recipe = self._recipe(state, args)
        if recipe is not None and (recipe.effects or recipe.helper_eq_delete):
            if has_recipe(table):
                return Decision(Applicability.NOT_APPLICABLE,
                                "a fixture recipe already ran in this history (one per history)")
        if self.requires_base_root and not _is_base_root(table):
            return Decision(Applicability.NOT_APPLICABLE,
                            "the oracle is the full change history, defined from the base root")
        return None

    def physical_fixture_state(self, state, args):
        recipe = self._recipe(state, args)
        return apply_recipe(state, recipe) if recipe is not None else state

    # -- executor side -----------------------------------------------------
    # Executor hooks (Batch C's standard, RL-C-001): prepare_runtime runs before the
    # commit-state capture and may stop the step as BLOCKED_FIXTURE; compile sees the
    # runtime ids as args["_runtime"]; verify_runtime can only make the step stricter.
    def prepare_runtime(self, ctx, state, args, classpath) -> dict:
        prepared = self.physical_prepare(ctx, state, args, classpath)
        failed = sorted(k for k, c in prepared["checks"].items() if not c["passed"])
        evidence = {k: prepared[k] for k in ("fixture", "checks", "token_map", "observation")}
        return {
            "ok": bool(prepared["fixture_valid"]),
            "reason": "fixture validation failed before use: " + ", ".join(failed),
            "state": self.physical_fixture_state(state, args),
            "runtime": prepared,
            "evidence": evidence,
        }

    def compile(self, state, args, actor) -> list[str]:
        statements = self.sql(state, args, actor)
        runtime = args.get("_runtime")
        return self.physical_bind(statements, runtime) if runtime else statements

    def verify_runtime(self, ctx, state, success_state, args, run, prepared) -> dict:
        after = self.physical_observe(ctx, state, args)
        result = self.physical_verify(state, success_state, args, prepared["runtime"], after,
                                      getattr(run, "stdout", "") or "")
        return {**result, "observed_after": after}

    def physical_prepare(self, ctx, state, args, classpath) -> dict:
        recipe = self._recipe(state, args)
        record: dict = {"recipe": recipe.name if recipe else None, "steps": []}
        commands_ok = True
        planted: list[dict] = []
        if recipe is not None:
            jars = classpath
            if recipe.sql:
                statements = list(recipe.sql)
                run = spark.run_sql(ctx.spark_container, ";\n".join(statements) + ";", jars)
                record["steps"].append({
                    "kind": "spark_sql", "sql": statements, "ok": run.ok,
                    "errors": _errors(run.stderr) if not run.ok else []})
                commands_ok = commands_ok and run.ok
            if commands_ok and recipe.helper_eq_delete:
                column, value = recipe.helper_eq_delete
                helper = _helper_eq_delete(ctx, state, column, value)
                record["steps"].append({"kind": "fixture_helper_equality_delete", **helper})
                commands_ok = commands_ok and bool(helper.get("ok"))
            for label, backdated in recipe.orphans:
                key = (f"{state.namespace}/{state.table_name}/data/"
                       f"{mp.unique_name('maint-orphan-' + label)}.parquet")
                try:
                    code = mp.put_object(ctx, key, b"batch-d orphan fixture\n",
                                         backdate_to=ORPHAN_BACKDATE if backdated else None)
                except Exception as exc:  # noqa: BLE001 - recorded as fixture evidence
                    code = f"error: {exc}"[:200]
                planted.append({"label": label, "key": key, "backdated": backdated,
                                "http": code})
                commands_ok = commands_ok and code == 200
            record["planted"] = planted
        obs = mp.observe(ctx, state.namespace, state.table_name)
        fixture_state = self.physical_fixture_state(state, args)
        mapping = token_map(fixture_state, obs)
        prepared = {"fixture": record, "observation": obs,
                    "token_map": {k: v for k, v in (mapping or {}).items()}}
        checks = {
            "fixture_commands_succeeded": mp.check(commands_ok, True, commands_ok),
            "observation_complete": mp.check(not obs.get("errors"), [], obs.get("errors")),
            "snapshot_model_matches_storage": mp.check(
                mapping is not None, live_tokens(fixture_state.table), mp.snapshot_ids(obs),
                "model tokens and metadata.json snapshots must correspond one to one"),
        }
        for item in planted:
            meta = (obs.get("objects") or {}).get(item["key"]) or {}
            modified = mp.parse_iso(meta.get("last_modified"))
            if item["backdated"]:
                ok = modified is not None and modified < ORPHAN_CUTOFF_MS
            else:
                ok = modified is not None and modified > ORPHAN_CUTOFF_MS
            checks[f"orphan_{item['label']}_planted_with_expected_age"] = mp.check(
                ok, "backdated before the cutoff" if item["backdated"] else "after the cutoff",
                meta.get("last_modified"))
            checks[f"orphan_{item['label']}_unreferenced"] = mp.check(
                item["key"] not in mp.referenced(obs), "unreferenced", item["key"])
        if commands_ok and mapping is not None and not obs.get("errors"):
            checks.update(self.validate(fixture_state, args, obs, prepared))
        prepared["checks"] = checks
        prepared["fixture_valid"] = all(c["passed"] for c in checks.values())
        return prepared

    def validate(self, state, args, obs, prepared) -> dict:
        return {}

    def physical_bind(self, statements: list[str], prepared: dict) -> list[str]:
        mapping = prepared.get("token_map") or {}
        obs = prepared.get("observation") or {}
        current = mp.current_id(obs)
        token_of_current = next((t for t, sid in mapping.items() if sid == current), None)
        out = []
        for statement in statements:
            for token, sid in list(mapping.items()) + [("current", current)]:
                snap = mp.snapshot(obs, sid) or {}
                ts = snap.get("timestamp-ms")
                statement = statement.replace(f"{{{{sid:{token}}}}}", str(sid))
                if ts is not None:
                    statement = statement.replace(f"{{{{ts:{token}}}}}", mp.iso_millis(ts))
                    statement = statement.replace(f"{{{{ts_after:{token}}}}}",
                                                  mp.iso_millis(ts + 1))
            if "{{" in statement:
                raise ValueError(f"unbound placeholder in {statement!r} "
                                 f"(tokens {sorted(mapping)}, current {token_of_current})")
            out.append(statement)
        return out

    def physical_observe(self, ctx, state, args) -> dict:
        return mp.observe(ctx, state.namespace, state.table_name)

    def physical_verify(self, before_state, success_state, args, prepared, after,
                        stdout: str) -> dict:
        before = prepared.get("observation") or {}
        errors = list(before.get("errors") or []) + list(after.get("errors") or [])
        if errors:
            return mp.verdict({}, errors)
        return mp.verdict(self.oracle(before_state, success_state, args, prepared, after,
                                      stdout))

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        raise NotImplementedError


def _is_base_root(table) -> bool:
    from ...planner.workloads import base_fixture_rows
    from ...planner.state import TypedMultiset
    tokens = [t for t in table.snapshot_history]
    return (len(tokens) == 2 and all(t.kind == "append" for t in tokens)
            and table.rows == TypedMultiset.from_dicts(base_fixture_rows())
            and not ref_tokens(table) and not table.partition_spec.fields)


def _errors(stderr: str) -> list[str]:
    from ...runner.v4_verdicts import exception_summary
    return exception_summary(stderr or "")


def _helper_eq_delete(ctx, state, column: str, value: int) -> dict:
    """Equality delete through the pinned Java fixture helper (gate 8's mechanism)."""
    release = ctx.client_release or ""
    if not HELPER_SOURCE.exists():
        return {"ok": False, "status": "HELPER_SOURCE_MISSING"}
    try:
        built = fixture_helper.build(ctx.spark_container, HELPER_SOURCE, release)
        if not built.get("compiled"):
            return {"ok": False, "status": "COMPILE_FAILED", "build": built}
        result = fixture_helper.run(
            ctx.spark_container, release, "equality-delete",
            namespace=state.namespace, table=state.table_name,
            equality_columns=column, values=f"{column}={value}",
            rest_uri="http://rest:8181", s3_endpoint="http://object-store:9000",
            access_key=ctx.access_key, secret_key=ctx.secret_key,
        )
        return {**result.as_dict(), "build_status": built.get("status")}
    except fixture_helper.HelperError as exc:
        return {"ok": False, "status": "HELPER_ERROR", "error": str(exc)[:300]}
