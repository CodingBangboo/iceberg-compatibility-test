"""REF family adapters: branches and tags (Phase 4 Step 4, Batch C).

``REF.tag_create`` came from Phase 3 (moved verbatim in Step 3). Its binding, its
precondition and its effect model are unchanged, so every plan that already used it
keeps its identity; Batch C adds the history oracle to it (metadata.json from object
storage, `_history.HistoryAdapter.verify_runtime`).

Every other ``REF.*`` operation is a `HistoryAdapter`: one typed binding, a fixture
from ``spec/phase1/fixtures.json`` produced and validated before use, runtime
snapshot ids bound from metadata.json, and an oracle on the refs, the snapshot log
and the rows. Negative variants (``branch_missing``, ``branch_duplicate``,
``tag_write``, ``main_drop``) are structural EXPECTED_NEGATIVE edges; they become
``PASS_EXPECTED_REJECTION`` only through ``spec/expected_rejections/ref.json``.

Every SQL form here addresses the table by its plain identifier. The
``<table>.branch_<name>`` / ``tag_<name>`` suffix forms are avoided on purpose: on
client 1.10.1 x server 1.12.0 they hit the fixture's Jetty rejection of the ``%1F``
namespace separator (finding F-01's mechanism), which would confound a ref result
with a metadata-path result. Branch writes use ``spark.wap.branch`` instead.

Capability evidence: ``spec/capability/ref.json``.
"""

from __future__ import annotations

from typing import Iterable

from ..base import Applicability, Decision, Effect
from . import _history as h
from ._history import Check, HistoryAdapter

FAMILY = "REF"

DAY_MS = 86_400_000
DDL_DOCS = "https://iceberg.apache.org/docs/latest/spark-ddl/#branching-and-tagging-ddl"


class CreateTag(HistoryAdapter):
    """Gate 7 (part 1 of branch/tag time travel): create a tag at the current snapshot.

    Phase 3 binding and model, unchanged. Batch C adds `verify_runtime`; the token
    alignment check applies only when the model and the snapshot log align (a plan
    that went through an adapter whose model counts snapshots differently is checked
    on relations alone, and says so).
    """

    operation_id = "REF.tag_create"
    minimum_format = 1
    tags = ("historical_state",)
    strict_alignment = False
    evidence_url = "feature_evolution.csv historical 1.4.0 DDL branch/tag creation"
    support_reason = "tags are documented Spark DDL from 1.4.0"

    def parameter_domain(self, state, policy) -> Iterable[dict]:
        return [{"name": "audit"}]

    def structural_precondition(self, state, args) -> Decision:
        if not state.table.exists:
            return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
        if not state.table.snapshot_history:
            return Decision(Applicability.NOT_APPLICABLE, "no snapshot to tag")
        if any(name == args.get("name") for name, _ in state.table.refs):
            return Decision(Applicability.NOT_APPLICABLE, "tag already exists")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        if outcome == "expected_rejection":
            return Effect(state, outcome="expected_rejection")
        current = state.table.current_snapshot
        assert current is not None
        return Effect(state.with_table(state.table.add_ref(args["name"], current.token)))

    def compile(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {h._fq(state)} CREATE TAG `{args['name']}`"]

    def op_checks(self, obs, args, runtime) -> list[Check]:
        name = args["name"]
        real = (obs.meta_after.get("refs") or {}).get(name) or {}
        return [
            Check(f"tag {name} pins the snapshot that was current before the step",
                  real.get("snapshot-id") == obs.meta_before.get("current-snapshot-id"),
                  {"expected": obs.meta_before.get("current-snapshot-id"),
                   "actual": real.get("snapshot-id")}),
            Check(f"{name} is a tag", real.get("type") == "tag", real),
            Check("main unchanged", obs.meta_after.get("current-snapshot-id")
                  == obs.meta_before.get("current-snapshot-id")),
        ]


class RefDdl(HistoryAdapter):
    """A ref DDL statement on a fixture; subclasses set the statement and the model."""

    evidence_url = DDL_DOCS
    support_reason = "branch/tag DDL is documented Spark SQL (Iceberg extensions)"
    ref_name = ""
    ref_type = "branch"

    def op_effect(self, table, args, rows_at):
        return table


# ----------------------------------------------------------------------------- branches

class BranchCreate(RefDdl):
    operation_id = "REF.branch_create"
    binding = {"name": "b_new"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE BRANCH `{args['name']}`"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], table.current_snapshot.token)

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=obs.before.table.current_snapshot.token,
                           type_="branch")


class BranchAt(RefDdl):
    operation_id = "REF.branch_at"
    binding = {"name": "b_at", "at": "s1"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE BRANCH `{args['name']}` AS OF VERSION {ids[args['at']]}"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], args["at"])

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=args["at"], type_="branch")


class BranchIfNotExists(RefDdl):
    operation_id = "REF.branch_if"
    fixture = "branched"
    binding = {"name": h.BRANCH}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE BRANCH IF NOT EXISTS `{args['name']}`"]

    def op_checks(self, obs, args, runtime):
        # The branch head (a branch-only append) differs from main's head, so a
        # create that wrongly replaced it would move it to main and fail here.
        return [h.ref_unchanged(obs, args["name"])]


class BranchCreateOrReplace(RefDdl):
    operation_id = "REF.branch_replace_create"
    fixture = "branched"
    binding = {"name": h.BRANCH}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE OR REPLACE BRANCH `{args['name']}`"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], table.current_snapshot.token)

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=obs.before.table.current_snapshot.token,
                           type_="branch")


class BranchRetention(RefDdl):
    operation_id = "REF.branch_retention"
    binding = {"name": "b_ret", "retain_days": 7, "min_snapshots": 2, "snapshot_days": 3}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE BRANCH `{args['name']}` RETAIN {args['retain_days']} "
                f"DAYS WITH SNAPSHOT RETENTION {args['min_snapshots']} SNAPSHOTS "
                f"{args['snapshot_days']} DAYS"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], table.current_snapshot.token)

    def op_checks(self, obs, args, runtime):
        real = (obs.meta_after.get("refs") or {}).get(args["name"]) or {}
        expected = {"max-ref-age-ms": args["retain_days"] * DAY_MS,
                    "min-snapshots-to-keep": args["min_snapshots"],
                    "max-snapshot-age-ms": args["snapshot_days"] * DAY_MS}
        return h.ref_check(obs, args["name"], token=obs.before.table.current_snapshot.token,
                           type_="branch") + [
            Check(f"retention stored as requested: {k}", real.get(k) == v,
                  {"expected": v, "actual": real.get(k)}) for k, v in expected.items()]


class BranchReplace(RefDdl):
    operation_id = "REF.branch_replace"
    fixture = "branched"
    binding = {"name": h.BRANCH, "to": "s1"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} REPLACE BRANCH `{args['name']}` AS OF VERSION {ids[args['to']]}"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], args["to"])

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=args["to"], type_="branch")


class BranchDrop(RefDdl):
    operation_id = "REF.branch_drop"
    fixture = "branched"
    binding = {"name": h.BRANCH}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} DROP BRANCH `{args['name']}`"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], None)

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=None, absent=True)


class BranchDropMissing(RefDdl):
    operation_id = "REF.branch_missing"
    binding = {"name": "fx_missing"}
    negative = True
    negative_reason = ("DROP BRANCH without IF EXISTS on a branch that does not exist: "
                       "a safe missing-ref rejection, no commit")

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} DROP BRANCH `{args['name']}`"]


class BranchDuplicate(RefDdl):
    operation_id = "REF.branch_duplicate"
    fixture = "branched"
    binding = {"name": h.BRANCH}
    negative = True
    negative_reason = "CREATE BRANCH without IF NOT EXISTS on an existing branch"

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE BRANCH `{args['name']}`"]


class MainDrop(RefDdl):
    operation_id = "REF.main_drop"
    binding = {"name": "main"}
    negative = True
    negative_reason = "dropping the main branch must be refused"

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} DROP BRANCH `{args['name']}`"]


# ----------------------------------------------------------------------------- tags

class TagAt(RefDdl):
    operation_id = "REF.tag_at"
    binding = {"name": "t_at", "at": "s1"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE TAG `{args['name']}` AS OF VERSION {ids[args['at']]}"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], args["at"])

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=args["at"], type_="tag")


class TagIfNotExists(RefDdl):
    operation_id = "REF.tag_if"
    fixture = "tagged"
    binding = {"name": h.TAG}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE TAG IF NOT EXISTS `{args['name']}`"]

    def op_checks(self, obs, args, runtime):
        # The fixture's tag pins s1 while main is at s3: a wrong create would move it.
        return [h.ref_unchanged(obs, args["name"])]


class TagCreateOrReplace(RefDdl):
    operation_id = "REF.tag_replace_create"
    fixture = "tagged"
    binding = {"name": h.TAG, "to": "s2"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE OR REPLACE TAG `{args['name']}` "
                f"AS OF VERSION {ids[args['to']]}"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], args["to"])

    def op_checks(self, obs, args, runtime):
        # Requested s2 is neither the old target (s1) nor main's head (s3).
        return h.ref_check(obs, args["name"], token=args["to"], type_="tag")


class TagRetention(RefDdl):
    operation_id = "REF.tag_retention"
    binding = {"name": "t_ret", "retain_days": 5}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} CREATE TAG `{args['name']}` RETAIN {args['retain_days']} DAYS"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], table.current_snapshot.token)

    def op_checks(self, obs, args, runtime):
        real = (obs.meta_after.get("refs") or {}).get(args["name"]) or {}
        want = args["retain_days"] * DAY_MS
        return h.ref_check(obs, args["name"], token=obs.before.table.current_snapshot.token,
                           type_="tag") + [
            Check("max-ref-age-ms stored as requested", real.get("max-ref-age-ms") == want,
                  {"expected": want, "actual": real.get("max-ref-age-ms")})]


class TagReplace(RefDdl):
    operation_id = "REF.tag_replace"
    fixture = "tagged"
    binding = {"name": h.TAG, "to": "s2"}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} REPLACE TAG `{args['name']}` AS OF VERSION {ids[args['to']]}"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], args["to"])

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=args["to"], type_="tag")


class TagDrop(RefDdl):
    operation_id = "REF.tag_drop"
    fixture = "tagged"
    binding = {"name": h.TAG}

    def target_sql(self, fq, args, ids, runtime):
        return [f"ALTER TABLE {fq} DROP TAG `{args['name']}`"]

    def op_effect(self, table, args, rows_at):
        return h.set_ref(table, args["name"], None)

    def op_checks(self, obs, args, runtime):
        return h.ref_check(obs, args["name"], token=None, absent=True)


class TagWrite(RefDdl):
    """Write with a tag as the target branch: ``spark.wap.branch`` names the tag.

    The suffix form ``INSERT INTO <table>.tag_<name>`` is the other surface; it is not
    used, because on client 1.10.1 x server 1.12.0 it fails in the fixture's Jetty
    before Iceberg sees it (F-01 mechanism). ``spark.wap.branch`` is honoured only
    when ``write.wap.enabled`` is true (`SparkWriteConf.branch`), hence the
    ``tagged_wap`` fixture.
    """

    operation_id = "REF.tag_write"
    fixture = "tagged_wap"
    binding = {"name": h.TAG}
    negative = True
    negative_reason = "a tag is immutable: a write targeting it must be refused"

    def target_sql(self, fq, args, ids, runtime):
        return [f"SET spark.wap.branch={args['name']}",
                f"INSERT INTO {fq} VALUES {h.values([h.row(99, 'z', 990, 'to-tag')])}"]


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = (
    CreateTag(),
    BranchCreate(),
    BranchAt(),
    BranchIfNotExists(),
    BranchCreateOrReplace(),
    BranchRetention(),
    BranchReplace(),
    BranchDrop(),
    BranchDropMissing(),
    BranchDuplicate(),
    MainDrop(),
    TagAt(),
    TagIfNotExists(),
    TagCreateOrReplace(),
    TagRetention(),
    TagReplace(),
    TagDrop(),
    TagWrite(),
)
