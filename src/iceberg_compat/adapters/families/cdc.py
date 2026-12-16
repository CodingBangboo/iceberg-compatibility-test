"""CDC family adapters (Phase 4 Step 4, Batch D): one parameterised changelog adapter.

All five inventory operations are ``CALL system.create_changelog_view`` with different
arguments, over one fixture (``overwrite_history``, `_maint_fixtures`): from the seeded
base root (s1: ids 1,2; s2: ids 3,4) a copy-on-write table gets s3 = insert 501, 502
in ONE data file, and s4 = ``UPDATE ... SET v = 20 WHERE id = 502``. The copy-on-write
update rewrites that file, so s4 physically deletes and re-inserts 501 unchanged: a
carry-over row. Copy-on-write is required: MEASURED on 1.12.0, a changelog scan over a
table with delete files fails with "Delete files are currently not supported in
changelog scans".

Oracle: the exact multiset of change rows, predicted here from the fixture alone and
compared with the rows the view returns. The view is printed with a ``CDC|`` prefix so
the executor's row reader does not mistake change rows for table rows; the executor
still checks the table's rows (unchanged) separately. Snapshot ids for the range
variant are bound at run time from metadata.json (`physical_bind`, via args['_runtime']).
"""

from __future__ import annotations

import json

from ..base import Applicability, BaseAdapter, Capability, CapabilityDecision, Decision, Effect, _fq
from . import _maint_physical as mp
from ._maint_fixtures import PhysicalMixin, mark, marked

FAMILY = "CDC"
PREFIX = "CDC|"
COLUMNS = ("id", "p", "v", "note", "_change_type", "_change_ordinal")


def _c(id_, p, v, note, kind, ordinal):
    return {"id": id_, "p": p, "v": v, "note": note, "_change_type": kind,
            "_change_ordinal": ordinal}


BASE = [_c(1, "a", 10, "x", "INSERT", 0), _c(2, "a", 20, None, "INSERT", 0),
        _c(3, "b", 30, "z", "INSERT", 1), _c(4, "b", 40, "w", "INSERT", 1)]
S3 = [_c(501, "c", 1, "q", "INSERT", 2), _c(502, "c", 2, "q", "INSERT", 2)]
S4 = [_c(502, "c", 2, "q", "DELETE", 3), _c(502, "c", 20, "q", "INSERT", 3)]
S4_CARRYOVER = [_c(501, "c", 1, "q", "DELETE", 3), _c(501, "c", 1, "q", "INSERT", 3)]


def _renumber(rows, offset):
    return [dict(r, _change_ordinal=r["_change_ordinal"] - offset) for r in rows]


#: operation -> (procedure arguments, expected change rows, compare ordinals?)
VARIANTS = {
    "CDC.changelog": ("", BASE + S3 + S4, True),
    # start-snapshot-id is exclusive: changes after s2 up to and including s4.
    "CDC.changelog_range": (
        ", options => map('start-snapshot-id','{{sid:s2}}','end-snapshot-id','{{sid:s4}}')",
        _renumber(S3 + S4, 2), True),
    # Same call as CDC.changelog; the assertion that matters is that 501's identical
    # delete+insert pair in s4 is NOT emitted (carry-over removal, on by default).
    "CDC.carryover": ("", BASE + S3 + S4, True),
    # Net changes: 502 inserted with v=2 then replaced cancels to one INSERT v=20.
    # Ordinals of net rows are not compared (the net row's ordinal is an
    # implementation detail of the collapse).
    "CDC.net_changes": (
        ", net_changes => true",
        [dict(r, _change_ordinal=None) for r in BASE + [S3[0]]
         + [_c(502, "c", 20, "q", "INSERT", None)]], False),
    "CDC.update_images": (
        ", compute_updates => true, identifier_columns => array('id')",
        BASE + S3 + [_c(502, "c", 2, "q", "UPDATE_BEFORE", 3),
                     _c(502, "c", 20, "q", "UPDATE_AFTER", 3)], True),
}


def _key(row: dict, ordinals: bool) -> str:
    return json.dumps({k: (row.get(k) if ordinals or k != "_change_ordinal" else None)
                       for k in COLUMNS}, sort_keys=True)


def parse_changes(stdout: str) -> list[dict]:
    out = []
    for line in (stdout or "").splitlines():
        line = line.strip()
        if line.startswith(PREFIX):
            try:
                out.append(json.loads(line[len(PREFIX):]))
            except ValueError:
                out.append({"unparseable": line})
    return out


class Changelog(PhysicalMixin, BaseAdapter):
    minimum_format = 1
    tags = ("historical_state",)
    recipe = "overwrite_history"
    requires_base_root = True

    def __init__(self, operation_id: str):
        self.operation_id = operation_id

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(
            Capability.SUPPORTED,
            "system.create_changelog_view is a documented Spark procedure on every stable pin",
            evidence="https://iceberg.apache.org/docs/latest/spark-procedures/ ; MEASURED: "
                     "CreateChangelogViewProcedure.class in iceberg-spark-runtime-3.5_2.12 "
                     "1.10.1/1.10.2/1.11.0/1.12.0")

    def structural_precondition(self, state, args) -> Decision:
        refusal = self.fixture_precondition(state, args)
        if refusal is not None:
            return refusal
        if marked(state, "changelog_view"):
            return Decision(Applicability.NOT_APPLICABLE, "changelog already read")
        return Decision(Applicability.APPLICABLE)

    def expected_effect(self, state, args, outcome: str) -> Effect:
        fixture = self.physical_fixture_state(state, args)
        if outcome == "expected_rejection":
            return Effect(fixture, outcome="expected_rejection")
        # Reading a changelog commits nothing; the marker only bounds the search.
        return Effect(mark(fixture, "changelog_view", self.operation_id))

    def sql(self, state, args, actor) -> list[str]:
        extra = VARIANTS[self.operation_id][0]
        cols = ", ".join(COLUMNS)
        return [
            f"CALL system.create_changelog_view(table => '{_fq(state)}', "
            f"changelog_view => 'batch_d_changes'{extra})",
            f"SELECT concat('{PREFIX}', to_json(struct({cols}), "
            f"map('ignoreNullFields','false'))) FROM batch_d_changes",
        ]

    def oracle(self, before_state, success_state, args, prepared, after, stdout) -> dict:
        return change_oracle(self.operation_id, parse_changes(stdout), prepared, after)

    def independent_oracle(self, before, after, outcome: str) -> dict:
        return {"change_rows_must_equal_exactly": VARIANTS[self.operation_id][1]}


def change_oracle(operation_id: str, observed: list[dict], prepared: dict, after: dict) -> dict:
    before = prepared["observation"]
    _, expected, ordinals = VARIANTS[operation_id]
    want = sorted(_key(r, ordinals) for r in expected)
    got = sorted(_key(r, ordinals) for r in observed)
    out = {
        "change_rows_exact_multiset": mp.check(want == got, expected, observed,
                                               "typed multiset incl. explicit nulls"),
        "no_commit": mp.check(before.get("pointer") == after.get("pointer"),
                              before.get("pointer"), after.get("pointer"),
                              "reading a changelog commits nothing"),
    }
    if operation_id == "CDC.carryover":
        leaked = [r for r in observed if r.get("id") == 501 and r.get("_change_ordinal") == 3]
        out["carryover_rows_not_emitted"] = mp.check(not leaked, [], leaked)
        # Non-vacuity control, from the manifests: s3's two-row file (501, 502) is no
        # longer live at s4 and a new two-row file replaced it, so 501 WAS physically
        # deleted and re-inserted. Without this the assertion above could pass on a
        # fixture that never produced a carry-over.
        s3 = (prepared.get("token_map") or {}).get("s3")
        added_in_s3 = {k: v for k, v in mp.live_data(before, s3).items()
                       if k not in mp.live_data(before, (prepared.get("token_map") or {}).get("s2"))}
        current = mp.live_data(before)
        out["carryover_exists_physically"] = mp.check(
            len(added_in_s3) == 1 and not (set(added_in_s3) & set(current))
            and any(v.get("record_count") == 2 for k, v in current.items()
                    if k not in mp.live_data(before, s3)),
            "s3's 2-row file replaced by a new 2-row file at s4",
            {"s3_file": sorted(added_in_s3), "current": sorted(current)})
    return out


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
ADAPTERS = tuple(Changelog(op) for op in sorted(VARIANTS))
