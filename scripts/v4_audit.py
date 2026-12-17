#!/usr/bin/env python3
"""V4-R01, part 2: the per-operation audit of the draft format 4 (Phase 4 Step 8, P4-07).

    PYTHONPATH=src .venv/bin/python scripts/v4_audit.py           # write the audit
    PYTHONPATH=src .venv/bin/python scripts/v4_audit.py --check   # fail if it would change

Part 1 (``v4/V4-R01-feature-audit.json``, Phase 3) audits the 14 V4 *features* at the
frozen commit and the four stable tags. This part applies it to every operation of the
inventory, in each of the four release configurations (stable/stable, stable/main,
main/stable, main/main), and writes ``v4/V4-R01-operation-audit.json``:

* the operation's **V4 code path**, derived offline from the planner's own model of its
  atomic case at V4 (read only, metadata-only commit, appending snapshot, or a snapshot
  that removes or rewrites rows), never from a run;
* the V4 **features** that path exercises in each configuration, with their part-1
  classification (implemented in stable, main only, specified not implemented,
  unresolved) as corrected by execution;
* the operation's **standing** at V4 per configuration: may its atomic case run as a
  capability probe (and so, in the measured tiers, be *pending* atomic evidence)?
  `adapters.v4_standing` reads exactly this field;
* the **registered expected rejections** that apply at V4 (``spec/expected_rejections``);
* the **reconciliation** of the adapter's static claim (what the code said about V4
  before Step 8) against the measured evidence (``spec/capability`` and the V4-R05
  ledger).

Static and offline: nothing is executed, and nothing here is execution evidence.
Execution wins wherever the ledger disagrees (part 1's precedence rule).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from iceberg_compat.adapters import v4_standing as V  # noqa: E402
from iceberg_compat.adapters.base import Capability  # noqa: E402
from iceberg_compat.planner import atomic_suite as A  # noqa: E402
from iceberg_compat.planner import plan as planner  # noqa: E402
from iceberg_compat.planner import v4_variants  # noqa: E402
from iceberg_compat.runner import expected_rejections as ER  # noqa: E402

OUT = REPO / V.AUDIT_PATH
FEATURES = REPO / "v4" / "V4-R01-feature-audit.json"
LEDGER = REPO / "v4" / "V4-R05-experimental-ledger.json"

BATCHES = {
    "A": ("TABLE", "NS", "WRITE", "READ", "DELETE", "UPDATE", "MERGE"),
    "B": ("SCHEMA", "TYPE", "PART", "SORT", "FORMAT"),
    "C": ("SNAP", "REF", "META"),
    "D": ("MAINT", "CDC"),
    "E": ("VIEW", "STREAM", "MIG", "CAT"),
}

# Commit classes, from the planner's model of the atomic case (fixture -> success).
READ_ONLY = "read_only"
METADATA_COMMIT = "metadata_commit"
APPEND = "snapshot_append"
REMOVE = "snapshot_remove_or_rewrite"
SNAPSHOT_METADATA = "snapshot_metadata"  # refs/current snapshot move, no new data
CREATE = "table_create"
NO_MODEL = "no_success_model"
MANIFEST_REWRITE = "manifest_rewrite"

#: Model snapshot-token kinds (planner/state.py SnapshotToken.kind), by what they write.
WRITE_KINDS = {"append"}
REMOVE_KINDS = {"overwrite", "delete", "replace", "compact", "delete_rewrite", "eq_delete"}
# Everything else (rollback, set_current, fast_forward, cherrypick_fast_forward,
# publish_fast_forward) moves a pointer to an existing snapshot.


def _kind(kind: str) -> str:
    return kind.split(":")[-1].split("|")[0]

# The V4-R05 Phase 3 slice ran these steps; its vocabulary predates the inventory, so
# the mapping is stated here, not inferred. Each target is the inventory operation the
# slice step's SQL corresponds to; the slice cases are NOT atomic-suite cases.
SLICE_STEP_TO_OPERATION = {
    "create_v4_table": "TABLE.create_empty",
    "seed_two_appends": "WRITE.insert_values",
    "delete:DELETE_COPY_ON_WRITE": "DELETE.row_cow",
    "delete:DELETE_MERGE_ON_READ": "DELETE.row_mor",
    "delete:DELETE_METADATA_ONLY": "DELETE.metadata_partition",
}


def batch_of(family: str) -> str:
    for batch, families in BATCHES.items():
        if family in families:
            return batch
    return "?"


def commit_class(registry, template) -> tuple[str, str]:
    """(class, detail) of the operation's atomic case at V4, from the model only."""
    adapter = registry.get(template.operation_id)
    before = template.fixture_state
    args = template.action.arg_dict
    if not before.table.exists:
        return CREATE, "creates the table: the first metadata and (for CTAS) data files"
    effect = adapter.expected_effect(before, args, "success")
    if effect.is_unknown or effect.state is None:
        return NO_MODEL, effect.reason or "no success model (a rejection is the contract)"
    a, b = before.table, effect.state.table
    new_snaps = len(b.snapshot_history) - len(a.snapshot_history)
    before_rows = sorted(map(repr, a.rows.rows))
    after_rows = sorted(map(repr, b.rows.rows))
    removed = any(r not in after_rows for r in before_rows) or len(after_rows) < len(before_rows)
    if new_snaps > 0:
        # Snapshot tokens of the model; a fixture's own tokens are "fixture:<name>:<kind>".
        kinds = sorted({_kind(s.kind) for s in b.snapshot_history[len(a.snapshot_history):]})
        if set(kinds) & REMOVE_KINDS:
            return REMOVE, (f"the atomic case (fixture production and operation) commits "
                            f"snapshot(s) {kinds} that remove or rewrite rows/files")
        if "manifest_rewrite" in kinds:
            return MANIFEST_REWRITE, f"rewrites manifests only (snapshot kinds {kinds})"
        if set(kinds) & WRITE_KINDS:
            return APPEND, (f"the atomic case (fixture production and operation) commits "
                            f"snapshot(s) {kinds}; rows only added")
        return SNAPSHOT_METADATA, (f"moves the current snapshot or a ref ({kinds}) without "
                                   "writing data files")
    changed = [name for name, x, y in (
        ("schema", a.schema, b.schema), ("partition_spec", a.partition_spec, b.partition_spec),
        ("format_version", a.format_version, b.format_version), ("exists", a.exists, b.exists))
        if x != y]
    if changed:
        return METADATA_COMMIT, f"metadata change without a new snapshot: {changed}"
    if b.refs != a.refs or b.snapshot_history != a.snapshot_history or before_rows != after_rows:
        # No new snapshot, yet the current state moved: a rollback, a ref change or
        # snapshot expiry. No data file is written.
        return SNAPSHOT_METADATA, ("moves refs, the current snapshot or the snapshot list "
                                   "without writing data files")
    return READ_ONLY, "no modelled change to the table"


def fixture_production_kinds(registry, template) -> set[str]:
    """Snapshot kinds the case's fixture production commits (root -> prepared state)."""
    adapter = registry.get(template.operation_id)
    prepared = template.fixture_state
    if hasattr(adapter, "fixture_state"):
        prepared = adapter.fixture_state(template.fixture_state, template.action.arg_dict)
    new = prepared.table.snapshot_history[len(template.base_state.table.snapshot_history):]
    return {_kind(s.kind) for s in new}


def features_for(klass: str, kind: str, operation_id: str) -> list[dict]:
    """Which V4-R01 features the path exercises in this configuration."""
    client_main = kind.startswith("main/")
    server_main = kind.endswith("/main")
    out = [{"feature": "V4-F01", "role": "format version 4 accepted by both sides "
            "(SUPPORTED_TABLE_FORMAT_VERSION = 4 at every audited ref)"}]
    writes_manifests = klass in (APPEND, REMOVE, MANIFEST_REWRITE) or (klass == CREATE and "ctas" in operation_id
                                                     or "rtas" in operation_id)
    if writes_manifests:
        if client_main:
            out.append({"feature": "V4-F05", "role": "main client commits through "
                        "RootManifestProducer: a Parquet root manifest, no manifest list"})
            out.append({"feature": "V4-F14", "role": "Parquet manifests (main writer)"})
            out.append({"feature": "V4-F08", "role": "typed content stats aggregated by "
                        "the main writer"})
            out.append({"feature": "V4-F02", "role": "main enforces a strictly increasing "
                        "snapshot timestamp (an ordinary commit satisfies it)"})
        else:
            out.append({"feature": "V4-F14", "role": "stable client: 1.12.0 writes Parquet "
                        "LEAF manifests under an Avro manifest list; 1.10.x and 1.11.0 write "
                        "Avro at both layers (measured, V4-R05 corrections_from_execution)"})
        if server_main and not client_main:
            out.append({"feature": "V4-F02", "role": "the main REST server applies the "
                        "AddSnapshot update with the monotonic-timestamp check"})
    if klass == REMOVE:
        out.append({"feature": "V4-F06" if not client_main else "V4-F05",
                    "role": ("deletes at V4 on a stable client: deletion vectors / "
                             "position deletes in the legacy manifest layout"
                             if not client_main else
                             "main's v4 producer refuses to remove data files and to add "
                             "delete files (RootManifestProducer guards; V4-X01..X03)")})
    if "equality" in operation_id:
        out.append({"feature": "V4-F13", "role": "equality deletes at V4: prohibition "
                    "specified, enforcement unresolved (V4-R01 part 1)"})
    if klass == READ_ONLY and client_main:
        out.append({"feature": "V4-F04", "role": "main reads its own root-manifest tree "
                    "(V4ManifestReader)"})
    return out


def related_features(operation_id: str) -> list[dict]:
    """Features the operation is near but does not exercise (no effect on standing)."""
    if "default" in operation_id:
        return [{"feature": "V4-F12", "exercised": False,
                 "note": "this operation sets or reads a LITERAL default (a V3 feature, "
                         "implemented); V4's value-expression write-default is specified "
                         "and not implemented, and no Spark 3.5 surface reaches it"}]
    return []


def classification_for(kind: str, feats: list[dict], status: dict[str, str]) -> str:
    if any(status.get(f["feature"]) == "unresolved" for f in feats):
        return "unresolved"
    if any(status.get(f["feature"]) == "specified_not_implemented" for f in feats):
        return "specified_not_implemented"
    if kind == "stable/stable":
        if any(status.get(f["feature"]) == "implemented_on_main_only" for f in feats):
            # e.g. V4-F02 on a stable pair: the commit path exists, the draft check does
            # not; the probe measures that the stable release does not enforce it.
            return "main_only_feature_absent_in_stable"
        return "implemented_in_stable"
    return "involves_main"


def standing_for(kind: str, klass: str, feats: list[dict], status: dict[str, str],
                 refusal: tuple | None) -> dict:
    classification = classification_for(kind, feats, status)
    names = ", ".join(sorted({f["feature"] for f in feats}))
    if refusal is not None:
        return {"probe": False, "classification": "no_case",
                "reason": f"no atomic case at V4 ({refusal[0]}): {refusal[1][:200]}"}
    if classification == "specified_not_implemented":
        return {"probe": False, "classification": classification,
                "reason": f"exercises a feature specified for V4 with no implementation at "
                          f"any audited ref ({names}); nothing to probe"}
    if klass == NO_MODEL:
        return {"probe": False, "classification": "expected_negative_contract",
                "reason": "a safe-rejection contract with no success model: never a probe; "
                          "graded through the D9 registry (spec/expected_rejections), "
                          "unregistered rejections stay BLOCKED"}
    reason = {
        "implemented_in_stable": "every stable tag accepts format 4 (V4-F01); the "
                                 "operation's V4 path exists in both releases",
        "involves_main": "the frozen main build implements this V4 path "
                         f"({names}); outcome to be measured",
        "unresolved": f"the V4 path touches an unresolved feature ({names}); the probe "
                      "is how it gets resolved",
        "main_only_feature_absent_in_stable": f"the stable releases implement the commit "
                      f"path but not the main-only draft feature ({names}); the probe "
                      "measures what a stable release does without it (expected: not "
                      "enforced; never a V4 conformance claim)",
    }[classification]
    return {"probe": True, "classification": classification, "reason": reason}


def static_claim(registry, template) -> dict:
    """What the adapter's own claim said at V4 before Step 8 (RL-0080)."""
    adapter = registry.get(template.operation_id)
    state = template.fixture_state
    args = template.action.arg_dict
    evidenced = getattr(adapter, "evidenced_formats", None)
    if type(adapter).__name__ == "DataPlaneAdapter":
        return {"before_step8": "no_standing",
                "detail": "evidenced_formats was (1, 2, 3): no claim and no probe at V4, so "
                          "every V4 cell was a permanent BLOCKED_CAPABILITY_UNKNOWN"}
    claim = adapter.declare_capability(state, args, _NoEvidence())
    if claim.capability is Capability.SUPPORTED:
        structural = adapter.structural_precondition(state, args)
        if structural.is_expected_negative:
            return {"before_step8": "expected_negative_contract",
                    "detail": "a safe-rejection contract, graded through the D9 registry; "
                              "unchanged"}
        return {"before_step8": "adopted_format_claim_carried_into_v4",
                "detail": f"claimed SUPPORTED at V4 from documentation: {claim.reason[:160]}"}
    return {"before_step8": "no_claim", "detail": (claim.reason or "")[:200],
            "evidenced_formats": list(evidenced) if evidenced else None}


class _NoEvidence:
    def lookup(self, operation_id, state):
        from iceberg_compat.adapters.base import CapabilityDecision
        return CapabilityDecision(Capability.UNKNOWN, "no evidence")

    def find(self, operation_id, state):
        return None


def measured_at_v4(repo: Path) -> dict[str, list[dict]]:
    """Inventory operation -> measured V4 evidence (spec/capability and V4-R05 slice)."""
    out: dict[str, list[dict]] = {}
    for path in sorted((repo / "spec" / "capability").glob("*.json")):
        for e in json.loads(path.read_text())["entries"]:
            if e["key"].get("table_format") == 4:
                out.setdefault(e["key"]["operation_id"], []).append({
                    "source": str(path.relative_to(repo)), "capability": e["capability"],
                    "client": e["key"].get("client"), "server": e["key"].get("server"),
                    "basis": (e.get("evidence") or {}).get("basis"),
                    "run": (e.get("evidence") or {}).get("run")})
    ledger = json.loads(LEDGER.read_text())
    for case in ledger.get("cases") or []:
        steps = case.get("steps") or []
        names = [s if isinstance(s, str) else s.get("label", "") for s in steps]
        mapped = set()
        for name in names:
            if name in SLICE_STEP_TO_OPERATION:
                mapped.add(SLICE_STEP_TO_OPERATION[name])
        if case.get("mode") == "atomic" and names == ["delete"]:
            section = case["case_id"].split(".")[1]
            target = SLICE_STEP_TO_OPERATION.get(f"delete:{section}")
            if target:
                mapped.add(target)
        for op in sorted(mapped):
            out.setdefault(op, []).append({
                "source": "v4/V4-R05-experimental-ledger.json (Phase 3 slice)",
                "case_id": case["case_id"], "cell": case.get("cell"),
                "cell_kind": case.get("cell_kind"), "verdict": case.get("verdict"),
                "note": "slice step mapped to the inventory operation; not an atomic-suite "
                        "case, so not recorded in spec/capability"})
    return out


def registered_rejections(registry, operation_id: str, kind: str, args: dict) -> list[str]:
    """Ids of registry entries that reach this operation's V4 case in this kind."""
    client = "main-3c9c63e64aea" if kind.startswith("main/") else "1.12.0"
    server = "main-3c9c63e64aea" if kind.endswith("/main") else "1.12.0"
    found = registry.find(client=client, server=server, operation=operation_id,
                          table_format=4, args=args)
    return [found.id] if found is not None else []


def build(repo: Path) -> dict:
    features = json.loads(FEATURES.read_text())
    status = {f["feature_id"]: f["classification"] for f in features["features"]}
    for c in features.get("corrections_from_execution") or []:
        if c.get("classification_change", "").startswith("implemented_on_main_only -> implemented_in_stable"):
            status[c["feature_id"]] = "implemented_in_stable"
    ctx = A.build_context(repo, planner.load_inputs(repo), A.Settings())
    measured = measured_at_v4(repo)
    rejections = ER.load(repo)
    operations = []
    variant_features = {e["operation_id"]: e["feature"] for e in v4_variants.load(repo)}
    for operation_id in sorted(set(ctx.inputs.inventory_ids) | set(ctx.v4_variant_ids)):
        family = ctx.categories.get(operation_id, operation_id.split(".")[0])
        scope = A.scope_of(ctx, operation_id)
        entry = {"operation_id": operation_id, "family": family, "batch": batch_of(family),
                 "scope": scope}
        if operation_id in variant_features:
            entry["v4_variant"] = {"registry": v4_variants.PATH,
                                   "feature": variant_features[operation_id],
                                   "cells": "format 4 only (V4-R03)"}
        if scope == A.SCOPE_FORMAT_INDEPENDENT:
            entry["v4_path"] = {"class": "format_independent",
                                "detail": "the table format does not reach this operation; "
                                          "its cells are N/A, never V4"}
            entry["standing"] = {}
            operations.append(entry)
            continue
        templates = A.templates(ctx, operation_id,
                                ctx.v4_variant_cells.get(operation_id, 4))
        first = templates[0]
        refusal = first.refusal
        if refusal is None:
            klass, detail = commit_class(ctx.registry, first)
            entry["static_claim"] = static_claim(ctx.registry, first)
        else:
            klass, detail = "no_case", f"{refusal[0]}: {refusal[1][:200]}"
        entry["v4_path"] = {"class": klass, "detail": detail,
                            "bindings_at_v4": len(templates) if refusal is None else 0}
        if refusal is None:
            fixture_kinds = fixture_production_kinds(ctx.registry, first)
            if fixture_kinds & REMOVE_KINDS:
                entry["fixture_production_hazard"] = {
                    "fixture_snapshot_kinds": sorted(fixture_kinds),
                    "main_client": "SUSPECTED, not measured: the fixture's own production "
                                   "removes or rewrites data files (e.g. the F-03 single-file "
                                   "layout's INSERT OVERWRITE), which main's v4 producer refuses "
                                   "('Cannot remove data files in v4', RootManifestProducer "
                                   "line 89). If confirmed, these cells end BLOCKED_FIXTURE "
                                   "before the operation under test runs.",
                    "stable_client": "no hazard: stable releases remove data files at V4 "
                                     "through the legacy producer"}
        entry["standing"] = {}
        entry["features"] = {}
        entry["expected_rejections_at_v4"] = {}
        for kind in V.CELL_KINDS:
            feats = features_for(klass, kind, operation_id) if refusal is None else []
            if operation_id in variant_features:
                for fid in variant_features[operation_id].replace(" ", "").split("/"):
                    if fid not in {f["feature"] for f in feats}:
                        feats.append({"feature": fid, "role": "the feature this V4 "
                                      "variant exists to exercise (v4/V4-operations.json)"})
            for f in feats:
                f["classification"] = status.get(f["feature"])
            entry["features"][kind] = feats
            entry["standing"][kind] = standing_for(kind, klass, feats, status, refusal)
            if refusal is None:
                ids = registered_rejections(rejections, operation_id, kind,
                                            dict(first.action.arg_dict))
                if ids:
                    entry["expected_rejections_at_v4"][kind] = ids
        related = related_features(operation_id)
        if related:
            entry["related_features_not_exercised"] = related
        if not entry["expected_rejections_at_v4"]:
            del entry["expected_rejections_at_v4"]
        if operation_id in measured:
            entry["measured_at_v4"] = measured[operation_id]
        operations.append(entry)

    def count(pred) -> int:
        return sum(1 for o in operations if pred(o))

    table_ops = [o for o in operations if o["scope"] != A.SCOPE_FORMAT_INDEPENDENT]
    summary = {
        "operations": len(operations),
        "v4_variants": sum(1 for o in operations if "v4_variant" in o),
        "format_independent": len(operations) - len(table_ops),
        "table_operations": len(table_ops),
        "by_batch": {b: count(lambda o, b=b: o["batch"] == b) for b in BATCHES},
        "by_path_class": {},
        "probe_standing_by_kind": {
            kind: count(lambda o, k=kind: (o["standing"].get(k) or {}).get("probe"))
            for kind in V.CELL_KINDS},
        "classification_by_kind": {},
        "static_claims_before_step8": {},
        "operations_with_measured_v4_evidence": count(lambda o: "measured_at_v4" in o),
        "operations_with_fixture_production_hazard_on_main": count(
            lambda o: "fixture_production_hazard" in o),
        "operations_with_registered_v4_rejection": count(
            lambda o: "expected_rejections_at_v4" in o),
    }
    for o in table_ops:
        c = o["v4_path"]["class"]
        summary["by_path_class"][c] = summary["by_path_class"].get(c, 0) + 1
        sc = (o.get("static_claim") or {}).get("before_step8", "no_case")
        summary["static_claims_before_step8"][sc] = summary["static_claims_before_step8"].get(sc, 0) + 1
        for kind, cell in o["standing"].items():
            bucket = summary["classification_by_kind"].setdefault(kind, {})
            bucket[cell["classification"]] = bucket.get(cell["classification"], 0) + 1
    for key in ("by_path_class", "static_claims_before_step8"):
        summary[key] = dict(sorted(summary[key].items()))
    return {
        "requirement": "V4-R01",
        "part": "operation audit (part 2 of 2; part 1 is v4/V4-R01-feature-audit.json)",
        "frozen_commit": features["frozen_commit"],
        "generator": "scripts/v4_audit.py (offline; executes nothing)",
        "inputs": {
            "feature_audit": {"path": str(FEATURES.relative_to(repo)),
                              "sha256": hashlib.sha256(FEATURES.read_bytes()).hexdigest()},
            "inventory": "spec/phase1/operations.json",
            "v4_variants": v4_variants.provenance(repo),
            "expected_rejections": "spec/expected_rejections/",
            "measured_evidence": ["spec/capability/", str(LEDGER.relative_to(repo))],
        },
        "method": "For every inventory operation, the planner's own model of its first "
                  "atomic case at format 4 (fixture state -> modelled success) gives the "
                  "operation's V4 code path; part 1's feature classifications, as corrected "
                  "by execution, give what that path exercises in each release "
                  "configuration. No adapter is run and no Iceberg code is executed.",
        "is_execution_evidence": False,
        "precedence_rule": "Static. Measured evidence (spec/capability entries at format 4 "
                           "and the V4-R05 ledger) wins wherever it disagrees; a "
                           "disagreement is recorded, never argued away.",
        "cell_kinds": {
            "stable/stable": "client and server both stable releases (1.10.1-1.12.0)",
            "stable/main": "stable client, frozen main REST server",
            "main/stable": "frozen main client, stable REST server",
            "main/main": "frozen main client and server",
        },
        "standing_rule": "probe = the atomic case at V4 is a meaningful capability probe "
                         "in this configuration (adapters/v4_standing.py). Atomic: "
                         "ADMITTED_AS_PROBE. Stateful and Dynamic (measured tier): "
                         "BLOCKED_PENDING_ATOMIC_EVIDENCE, linked to that atomic case. No "
                         "documentation claim applies at V4 (RL-0080). probe = false: the "
                         "cell stays a genuine unknown with the reason given.",
        "feature_status_used": dict(sorted(status.items())),
        "summary": summary,
        "operations": operations,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    record = build(REPO)
    text = json.dumps(record, indent=1, sort_keys=False) + "\n"
    if args.check:
        current = OUT.read_text() if OUT.exists() else ""
        if current != text:
            print(f"{V.AUDIT_PATH} is stale: rerun scripts/v4_audit.py", file=sys.stderr)
            return 1
        print(f"{V.AUDIT_PATH} up to date")
        return 0
    OUT.write_text(text)
    print(json.dumps(record["summary"], indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
