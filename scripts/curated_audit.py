#!/usr/bin/env python3
"""Phase 4 Step 1: re-audit every curated interaction against its declared intent.

Writes spec/reconciliation/curated_interactions_audit.json. Mechanical facts (what
the loader compiles, which blockers it finds) come from `load_curated`; the intent
review below is a human judgement per interaction, written down so it can be
challenged. Nothing is dropped: all 44 records appear, each with a disposition.

    .venv/bin/python scripts/curated_audit.py          # regenerate
    .venv/bin/python scripts/curated_audit.py --check  # fail if the file is stale
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.planner.operations import Registry  # noqa: E402
from iceberg_compat.planner.workloads import Policy, load_curated  # noqa: E402

OUT = REPO / "spec" / "reconciliation" / "curated_interactions_audit.json"

#: Phase 4 batch that owns each inventory category (docs/phase4/PLAN.md Step 4).
BATCH = {
    **dict.fromkeys(["TABLE", "NS", "WRITE", "READ", "DELETE", "UPDATE", "MERGE"], "A"),
    **dict.fromkeys(["SCHEMA", "TYPE", "PART", "SORT", "FORMAT"], "B"),
    **dict.fromkeys(["SNAP", "REF", "META"], "C"),
    **dict.fromkeys(["MAINT", "CDC"], "D"),
    **dict.fromkeys(["VIEW", "STREAM", "MIG", "CAT"], "E"),
}

#: Intent review: does the declared sequence, as compiled, exercise what the
#: rationale and assertion say? Only interactions with something specific to say
#: are listed; the rest get the generic note.
INTENT_NOTES = {
    "INT.failed_merge": "Faithful: base fixture, single actor; the duplicate-source MERGE "
        "is graded against ER-MERGE-001 since O1. The client_forward family is a "
        "transition placement the dynamic planner adds, not part of the workload.",
    "INT.rollback_after_new_write": "Faithful: base fixture, write then read; the "
        "rollback_guarded family is a transition placement the dynamic planner adds.",
    "INT.delete_append": "Compiled in Phase 3 from the base root. Intent ('deleted "
        "positions remain absent; new rows visible') needs the position_deleted fixture; "
        "from base there are no deletes to mask anything. RL-0009.",
    "INT.import_rename": "Compiled in Phase 3 from the base root. Intent is name mapping "
        "on IMPORTED files (add_files / migrate), which base does not have. RL-0009.",
    "INT.append_nonconflicting": "Compiled in Phase 3 as one insert. Intent is two "
        "independent concurrent appends; gate 9's concurrency lane is the right vehicle. "
        "RL-0009.",
    "INT.partition_rename": "Declares rename p -> p_new; the rename adapter's own domain "
        "binds v -> value, so a compiled history would rename the wrong column unless "
        "the adapter gains an explicit declared_parameter_map.",
    "INT.schema_rename_read": "Declared parameters (v -> value) happen to equal the "
        "adapter's domain, but the binding must be explicit, not coincidental. D19: no "
        "longer compiled. The target READ.metadata_projection builds its own "
        "evolved_schema fixture, which renames v -> value again after the history did; "
        "its base-column contract (SCHEMA_BINDING) now catches that (WORKLOG, harness "
        "gaps after Step 4).",
    "INT.int_promotion": "Target WRITE.insert_values must write a value beyond the int "
        "range after promotion; the current insert adapter writes fixed small rows and "
        "cannot express that parameter.",
    "INT.old_reader_new_format": "Assertion allows 'documented safe rejection': under D9 "
        "that is PASS_EXPECTED_REJECTION only with a registry entry committed before "
        "the run; otherwise BLOCKED.",
    "INT.checkpoint_client": "Assertion allows a 'verified rejection': same D9 rule. "
        "STREAM scope per D-P4-2 (streaming driver on the same Spark client).",
    "INT.checkpoint_server": "STREAM scope per D-P4-2.",
    "INT.view_source": "VIEW in scope per D-P4-2.",
    "INT.view_replace": "VIEW in scope per D-P4-2.",
    "INT.unknown_commit": "Fault lane: gate 9 already implements response loss and "
        "reconcile_commit; the interaction needs CAT.commit_unknown as an adapter.",
    "INT.credential_refresh": "Fault lane plus vended credentials; the fixture serves "
        "static credentials, so this may become BLOCKED_FIXTURE after Batch E checks.",
    "INT.server_live_session": "Retained-session lane: gate 4's retained Spark "
        "application is the existing mechanism.",
    "INT.stale_commit": "Concurrency lane.",
    "INT.merge_conflict": "Concurrency lane (overlapping MERGE).",
    "INT.merge_append": "Concurrency lane (disjoint append + row modification).",
    "INT.drop_rename_conflict": "Concurrency lane (catalog identity changes).",
    "INT.format_v3": "FORMAT.upgrade_2_3 already has an adapter; FORMAT.v3_dv and the "
        "position_deleted fixture are missing.",
}

LANE_OWNER = {
    "CONCURRENCY_LANE": "Step 6/7 using gate 9's concurrency harness (runner/failures.py)",
    "FAULT_LANE": "Step 6/7 using gate 9's fault harness (runner/failures.py)",
    "RETAINED_SESSION_LANE": "Step 7 using gate 4's retained session "
                             "(infra/compose/spark/retained_session.py)",
}


def build() -> dict:
    operations = json.loads((REPO / "spec/phase1/operations.json").read_text())
    category = {o["operation_id"]: o["category"] for o in operations}
    interactions = json.loads((REPO / "spec/phase2/interactions.json").read_text())
    workloads, rejections = load_curated(interactions, Registry(category), Policy())
    compiled = {w.origin_ids[0]: w for w in workloads}
    rejected = {r["interaction_id"]: r for r in rejections}
    phase3_compiled = {"INT.delete_append", "INT.import_rename", "INT.failed_merge",
                       "INT.rollback_after_new_write", "INT.append_nonconflicting"}

    records = []
    for interaction in interactions:
        iid = interaction["interaction_id"]
        record = {
            "interaction_id": iid,
            "fixture_id": interaction.get("fixture_id"),
            "history": interaction.get("history") or [],
            "target_operation_id": interaction.get("target_operation_id"),
            "transition_family": interaction.get("transition_family"),
            "classification": interaction.get("classification"),
            "intent": {
                "rationale": interaction.get("rationale"),
                "assertion": interaction.get("additional_assertion"),
            },
            "phase3_compiled": iid in phase3_compiled,
        }
        if iid in compiled:
            record.update(
                disposition="COMPILED",
                compiled_actions=[a.describe() for a in compiled[iid].actions],
                root_fixture=compiled[iid].root_fixture,
            )
        else:
            blockers = rejected[iid]["blockers"]
            owners = set()
            for blocker in blockers:
                if blocker["class"] == "NO_ADAPTER":
                    owners |= {f"Batch {BATCH[category[op]]} ({category[op]})"
                               for op in blocker["operations"]}
                elif blocker["class"] == "FIXTURE_NOT_MODELLED":
                    owners.add("Step 6: fixture recipe in the state model")
                elif blocker["class"] == "LANE_REQUIRED":
                    lane = blocker["detail"].split(":")[0]
                    owners.add(LANE_OWNER.get(lane, lane))
                elif blocker["class"] == "PARAMETERS_NOT_BINDABLE":
                    owners.add("Step 6: explicit declared_parameter_map on the adapter")
                elif blocker["class"] in ("NOT_APPLICABLE", "EFFECT_UNKNOWN"):
                    # This audit compiles every interaction at initial format V2; an
                    # interaction that only applies from another starting format (e.g.
                    # FORMAT.upgrade_1_2 needs V1) is Step 6 work, not a drop.
                    owners.add("Step 6: compile at the interaction's applicable initial "
                               "format (this audit evaluates V2)")
                elif blocker["class"] in ("MODEL_CONTRACT", "SUCCESSOR_NOT_MODELLED"):
                    # D19: the step's model does not hold in the state the history
                    # reaches (e.g. a target fixture that redoes the history's rename).
                    owners.add("Step 6: adapter model contract (D19; "
                               + blocker["detail"].split(":")[0] + ")")
                else:
                    owners.add(f"Step 6: unclassified blocker {blocker['class']}")
            record.update(
                # Every blocker found is implementation work this harness can do; none
                # is an Iceberg capability claim, so none is KNOWN_UNSUPPORTED/UNKNOWN.
                disposition="UNFINISHED_PHASE4_WORK",
                blockers=blockers,
                owners=sorted(owners),
            )
        record["intent_review"] = INTENT_NOTES.get(
            iid,
            "Declared fixture + history + target express the rationale once the listed "
            "blockers are removed; transition placement comes from the dynamic planner.",
        )
        records.append(record)

    counts: dict[str, int] = {}
    for record in records:
        counts[record["disposition"]] = counts.get(record["disposition"], 0) + 1
    blocker_counts: dict[str, int] = {}
    for record in records:
        for blocker in record.get("blockers") or []:
            blocker_counts[blocker["class"]] = blocker_counts.get(blocker["class"], 0) + 1
    return {
        "audit": "Phase 4 Step 1 curated interaction re-audit (gate P4-01 input to P4-04)",
        "source": "spec/phase2/interactions.json",
        "generator": "scripts/curated_audit.py",
        "total": len(records),
        "before": {"compiled": 5, "retained": 39,
                   "source": "WG-05 as declared at the end of Phase 3"},
        "after": {"compiled": counts.get("COMPILED", 0),
                  "retained": len(records) - counts.get("COMPILED", 0)},
        "dispositions": counts,
        "blocker_classes": dict(sorted(blocker_counts.items())),
        "rules": [
            "Nothing is dropped: every original interaction id appears exactly once.",
            "COMPILED means the compiled history can exercise the declared intent, not "
            "merely that every operation has an adapter (RL-0009).",
            "Every blocker is harness work (adapter, fixture recipe, lane, parameter "
            "binding); none is a statement about Iceberg capability.",
        ],
        "interactions": records,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    text = json.dumps(build(), indent=2, sort_keys=True) + "\n"
    if args.check:
        if not OUT.exists() or OUT.read_text() != text:
            print(f"STALE: {OUT.relative_to(REPO)}; rerun scripts/curated_audit.py")
            return 1
        print(f"PASS: {OUT.relative_to(REPO)} is current")
        return 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(text)
    print(f"wrote {OUT.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
