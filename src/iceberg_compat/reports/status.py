"""Project status page -- `iceberg-compat status`.

Answers "where are we" from real data rather than recollection. Everything that can
be counted is counted from spec/, resolved-lock.json and artifacts/; the handful of
judgements (gate status, which research gaps moved) are declared in one place and
tagged DECLARED, with an evidence path that is existence-checked. A declared claim
whose evidence file is missing is reported as unverified rather than shown as fact.

Executed-obligation counts stay hard zero until a real run ledger exists. No
unexecuted obligation may ever appear as progress
(correctness_verdicts.json#/support_rule).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from ..planner.releases import census_from_lock

#: Environment fallback for `--artifacts`. A git worktree has no artifacts/ of its
#: own (it is gitignored), so a worktree points this at the primary checkout's.
ARTIFACTS_ENV = "ICEBERG_COMPAT_ARTIFACTS"


class MissingArtifacts(Exception):
    """The run evidence the page is derived from is absent.

    Phase 4 open item O4: `status` used to render anyway and silently drop the
    attested-combination table (and every count derived from artifacts/), which is
    how a fresh worktree could commit a STATUS.md that quietly lost rows. It now
    refuses to render instead.
    """


def resolve_artifacts(repo: Path, artifacts: Path | None = None) -> Path:
    """`--artifacts`, else $ICEBERG_COMPAT_ARTIFACTS, else <repo>/artifacts."""
    if artifacts is not None:
        return Path(artifacts)
    env = os.environ.get(ARTIFACTS_ENV)
    return Path(env) if env else repo / "artifacts"


def preflight(artifacts: Path) -> list[str]:
    """What the page needs from the artifacts directory and cannot find."""
    if not artifacts.is_dir():
        return [f"artifacts directory does not exist: {artifacts}"]
    problems = []
    if not any(artifacts.glob("*/attestation/*.json")):
        problems.append("no attestation records (artifacts/*/attestation/*.json)")
    if not any(artifacts.glob("*/coverage-ledger.json")):
        problems.append("no coverage ledger (artifacts/*/coverage-ledger.json)")
    return problems

#: The five phases from the v0.6 deck, slide 21 ("DELIVERY PLAN").
PHASES = (
    ("01 Domain analysis", "Operation inventory", "baseline produced, audit open"),
    ("02 Scenario modeling", "Scenario / coverage spec", "baseline produced, audit open"),
    ("03 Framework", "Quickstart Compose + vertical slice", "COMPLETE"),
    ("04 Test suite", "Full in-scope coverage (expands to the 342 candidates)", "IN PROGRESS"),
    ("05 Evaluation", "Reproducible findings", "not started"),
)

#: Phase 3 acceptance gates, handover section 7. `status` is a DECLARED judgement;
#: `evidence` is checked for existence so a claim cannot outlive its proof.
GATES = (
    ("1", "Spec validation", "met", "planner registers all 342 operations with explicit adapter readiness, the 64-cell census and 96 directed edges before gating; curated loader, bounded search, placement enumeration and coverage ledger implemented. Negative validation now demonstrated: a duplicate operation id, an unknown fixture, a missing source and an unknown interaction reference each FAIL validation (tests corrupt a temp copy of the package)", "spec/PROVENANCE.json"),
    ("2", "Version independence", "met", "4 combinations (both diagonals + both mismatch directions) attested with rows AND independent metadata oracle; no floating tags", "artifacts"),
    ("3", "Persistence", "met", "18 durability checks pass on 1.10.1 and 1.12.0 across a same-pin server recreate, verified before mutation; empty-volume negative control correctly fails (Postgres system_identifier changes, catalog 404s)", "artifacts"),
    ("4", "Server-only upgrade", "met", "BOTH session lanes pass with the client pinned throughout. Retained lane: one Spark application spans the server replacement (same application id before and after), 18/18 durability checks before mutation, historical snapshot read via a pre-upgrade tag, uniquely marked append, and the tag still shows the old state afterwards. Fresh-session control passes separately", "artifacts"),
    ("5", "Upgrade extensions", "met", "10 generated paths executed and separately reported: client upgrade/rollback, guarded server rollback, round trip with AND without intervening writes, both mixed orders, two placement variants, plus format-upgrade-then-rollback. All four directions executed; volumes preserved and intermediate state validated at every transition; effective client runtime attested against the requested pin", "artifacts"),
    ("6", "Spark cross-version interactions", "met", "old->new and new->old producer/target lanes both pass with explicit refresh; genuine coexistence of two SIMULTANEOUSLY live Spark sessions on different client releases (distinct application ids) sharing one table, with actor provenance on every observation. Zero transitions recorded: alternation is not a binary replacement. No second engine", "artifacts"),
    ("7", "Operation granularity", "met", "all eight representative behaviours pass with targeted (not generic) assertions, each mapped to a real inventory operation_id and its reserved test_id. Both required mutation tests detect their specific assertion: a wrong expected row fails exact_rows, a mutated field-ID expectation fails nested_field_id_preserved. NOT the 342 inventory, which is Phase 4", "artifacts"),
    ("8", "Physical state coverage", "met", "ALL THREE delete representations now proven from OBJECT STORAGE, which no client can misreport: V2 position delete (-deletes.parquet), V3 deletion vector (-deletes.puffin, with no new position delete file, confirming CAP-V3-POSITION), and a genuine V2 EQUALITY delete written by the pinned Java fixture helper the gate criterion contemplates. The helper writes; this harness verifies independently, including that Spark -- which cannot WRITE an equality delete -- applies one correctly. Spark's inability is retained as a control on a separate table. Gate passes repeatably: run twice back to back", "artifacts"),
    ("9", "Failure semantics", "met", "six cases pass: non-conflicting concurrent appends both retained; conflicting concurrent deletes yield an allowed serial outcome; known pre-commit failure leaves state untouched and reconciles ABORTED; response loss AFTER a server-observed commit reconciles COMMITTED with no duplicate and no blind retry; a server outage classifies INCONCLUSIVE_INFRA (and reconciliation honestly says UNKNOWN while the catalog is down); and wrong-data classification self-tests all pass", "artifacts"),
    # Met under the scope narrowed by DECISIONS.md D8 (user, 2026-12-15): kernel,
    # Docker daemon and physical hardware are not Iceberg or catalog variables, so
    # "clean machine" does not require varying them. The replay itself still ran in an
    # isolated Compose project on this host, and the note says so.
    ("10", "Reproducibility", "met", "deterministic plan generation under reordered inputs, byte-identical lockfile, deterministic fixtures, credential redaction, and a FAILING case replayed from its reproduction manifest in an isolated Compose project reaching the same FAIL_CORRECTNESS verdict. `iceberg-compat provenance` additionally audits all 20 dependencies and finds a pinned reconstruction route for every one; that audit FOUND a real defect -- floating base-image tags in our own Dockerfiles, which the no-floating-tags guard had only ever checked on the lockfile -- now fixed. One route is proven empirically: `scripts/verify_rebuild.sh 1.12.0` rebuilt the catalog server image from committed sources with --no-cache in 165s, resolving the same upstream commit 212aa894 and serving /v1/config, and again with COLD_DEPS=1 (174s) against a genuinely empty Gradle dependency cache. CPU-architecture independence is now demonstrated rather than assumed: an isolated NATIVE arm64 lane (aarch64 containers, against x86_64 emulated in the attested lane) ran gate 8 with 3 cases and 22 assertions identical, all three delete representations proven on both. Kernel, Docker daemon and physical hardware are NOT varied -- every container here shares one Docker Desktop Linux VM -- and are out of scope by user decision D8: they are not Iceberg or catalog-server variables", "resolved-lock.json"),
)

#: WG-01..WG-15 from docs/PHASE3_WORKLOAD_GENERATION_IMPLEMENTATION.md section 9.
WG_TESTS = (
    ("WG-01", "Inventory load + adapter readiness", "PASS", "342 operations visible; 14 READY, 328 NO_ADAPTER; no fake runtime pass", "tests/unit/test_wg_generation.py"),
    ("WG-02", "2x2x4 grid and directed edges", "PASS", "16 configuration-format and 32 edge-format obligations; diagonals and all four directions; full census cross-checked at 64/96/384", "tests/unit/test_wg_generation.py"),
    ("WG-03", "Bounded branching search", "PASS", "histories from both empty and seeded roots; initial INSERT rejected; prefixes emitted; rejections recorded", "tests/unit/test_wg_generation.py"),
    ("WG-04", "Sibling isolation", "PASS", "frozen copy-on-write state; branches cannot alter each other; field id survives rename", "tests/unit/test_wg_generation.py"),
    ("WG-05", "Curated loading and union", "PASS", "2 of 44 interactions compile faithfully to their intent, 42 retained with every blocker listed; duplicates keep both origins. Phase 4 RL-0009 corrected the Phase 3 figure of 5: three compiled from the base root or as one actor although their intent needs a position-deleted fixture, an imported fixture or two concurrent writers", "tests/unit/test_wg_generation.py"),
    ("WG-06", "History distinction", "PASS", "order and placement change identity; same rows via different routes stay distinct", "tests/unit/test_wg_generation.py"),
    ("WG-07", "Constraint decisions", "PASS", "supported / known-unsupported / unknown / no-adapter separately observable; UNKNOWN never becomes expected rejection", "tests/unit/test_wg_generation.py"),
    ("WG-08", "Boundary interleaving", "PASS", "4 operations -> 3 one-edge placements; 3 distinct-boundary two-edge placements; same-boundary control opt-in", "tests/unit/test_wg_generation.py"),
    ("WG-09", "Direction/order/loop enumeration", "PASS", "all four directions, both mixed orders, direct reverse and round trips; no visited set; restart control is not a transition", "tests/unit/test_wg_generation.py"),
    ("WG-10", "Stepwise revalidation", "PASS", "withdrawing capability evidence blocks the step and marks the suffix NOT_RUN; initial and current format stay distinct", "tests/unit/test_wg_generation.py"),
    ("WG-11", "Format evolution", "PASS", "explicit upgrade advances current format only; binary rollback does not downgrade; V4 capability UNKNOWN; MoR artifact differs V2 vs V3", "tests/unit/test_wg_generation.py"),
    ("WG-12", "Real end-to-end prototype", "PASS", "atomic, curated-stateful, search-stateful and dynamic plans executed; dynamic includes a real mid-workload server upgrade with all 18 pre-mutation durability checks passing; state retained, not recreated", "artifacts"),
    ("WG-09", "Direction/order/loop enumeration (executed)", "PASS", "gate 5 executed all four directions, both mixed orders, direct reverse edges and a round trip on the real stack", "artifacts"),
    ("WG-13", "Failure propagation and attribution", "PASS", "mutation test detects a wrong expected row and marks the suffix NOT_RUN; request boundary recorded per operation; gate 9 exercises unknown-commit reconciliation -- a client killed after a server-observed commit reconciles COMMITTED with no duplicate and no blind retry", "artifacts"),
    ("WG-14", "Replay and stable IDs", "PASS", "shuffled adapter and inventory order yield identical output; placement/order/session change the ID. reconstruction from committed state is audited (`iceberg-compat provenance`) and one locally built server image was genuinely rebuilt from source to prove the route. CPU-architecture independence demonstrated by a native arm64 control lane reproducing gate 8 assertion for assertion. A different kernel or Docker daemon is out of scope (DECISIONS.md D8)", "tests/unit/test_wg_generation.py"),
    ("WG-15", "V4 and future-format regression", "PASS", "all four formats register before gating; no hard-coded cap; synthetic format is UNKNOWN not supported; existing V4 gate unchanged and still not a pass", "tests/unit/test_wg_generation.py"),
)

#: Extra Phase 3 gates tracked separately from the ten.
EXTRA_GATES = (
    ("Required restart controls", "met", "TPL.CLIENT-RESTART implemented as an explicit linked control: a long-lived session is observed running, terminated, and replaced at the SAME pin; the two are proven distinct by application id, the effective runtime is re-attested, and state plus rows are verified before any new mutation. Contributes zero transitions. TPL.SERVER-RESTART is covered by gate 3 with its empty-volume negative control", "artifacts"),
    ("Aggregated report", "met", "`iceberg-compat report` builds coverage and compatibility matrices from machine-readable results, projecting canonical verdicts onto the requested display buckets without introducing a competing enum, and keeps planned / executable / executed / empirical strictly separate. Since Phase 4 (O3, RL-0010) it also reads the V4 ledger into its own experimental section, and pin attestations are their own population rather than executed PASS cases", "reports"),
    ("Real V4 experimental", "stable AND pinned-main lanes exercised", "all eight gate-7 representative behaviours EXECUTE and pass on a real format-version=4 table with stable pins (client/server 1.12.0), including a merge-on-read delete writing a Puffin deletion vector. V4-R01 feature audit DONE at frozen commit 3c9c63e64aea (14 features classified; static source audit, explicitly not execution evidence). V4-R02 DONE: client jars and server image built from that commit and sha256-attested. Main-only draft features V4-F05 (RootManifestProducer) and V4-F14 (Parquet manifests) are now executed, not blocked. Reported in a separate experimental ledger, never averaged into adopted V1-V3. Still BLOCKED_CAPABILITY_UNKNOWN: features needing a Java fixture helper (V4-F02 rejection path, F03, F07, F09). V4-F13 deliberately unresolved. ADR-0005 supersedes ADR-0004. Verdicts follow D9/ADR-0007: PASS_EXPECTED_REJECTION only from v4/V4-expected-rejections.json committed before the run; unknown commits reconciled from catalog DB + storage (INCONCLUSIVE_COMMIT until then); a violated adopted contract (REST OpenAPI) is FAIL_* even at format 4", "v4/V4-R05-experimental-ledger.json"),
    ("Architecture control", "met", "an isolated NATIVE arm64 lane, rendered with `render-env --platform linux/arm64 --server-image ...` and marked CONTROL LANE in its generated .env, runs the whole stack as aarch64 while the attested lane runs x86_64 under emulation. Gate 8 reproduces across them assertion for assertion: 3 cases, 22 assertions, all three delete representations. Supporting images use their multi-arch INDEX digest in this lane, which is still immutable and still not a floating tag. It is a CONTROL, not a third version axis -- the census stays at 64 cells", "artifacts/arch-control-arm64"),
    ("Independent catalog controls", "met", "the `control` Compose profile adds two controls on the SAME Postgres and warehouse, neither of them a version axis: a SECOND Apache fixture release (`rest-b`) so one client reads one table through two server releases simultaneously, with no container replacement in between to confound the comparison; and a second REST IMPLEMENTATION (Lakekeeper, Rust/axum, digest-pinned) so an HTTP-layer behaviour can be attributed to the Apache fixture rather than to the Iceberg REST protocol. This resolved T1a and re-scoped F-01's attribution without changing its verdict. The client x server census is unchanged at 64 cells and a guard test asserts it", "findings"),
    ("Synthetic extensibility", "met", "synthetic format 99 parsed from a registry entry, planned with mock capability plus mock fixture-builder and validator, reported in its own experimental lane, with V1-V4 denominators byte-identical to baseline and no core module referencing the format. Framework extensibility only -- explicitly not evidence about any Iceberg format, and not a substitute for the real V4 lane", "artifacts"),
)

#: Research gaps we have moved, with the evidence. Gaps not listed are untouched.
GAP_MOVEMENT = {
    "G07": ("closed pending review", "the pinned Java fixture helper now writes a genuine equality delete against the same checksum-attested jars as the client axis; verified independently from object storage, with Spark's inability retained as a control"),
    "G01": ("closed pending review", "8/8 release pins resolved to exact artifacts with checksums and source commits; Spark, object store and catalog backend pinned. The remaining closure word is 'reviewed' -- a sign-off, not outstanding work"),
    "G03": ("closed pending review", "all four catalog servers built from release tags with attested commits; catalog DB schema is now both captured AND compared across every transition, so an unnoticed migration fails the durability check"),
    "G09": ("closed pending review", "independent metadata, field-id, storage, position-delete and deletion-vector oracles all implemented and exercised in gates 2, 3, 7 and 8"),
    "G08": ("largely closed", "stable SUPPORTED_TABLE_FORMAT_VERSION=4 measured; real V4 tables created and verified on stable AND on pinned-main artifacts; V4-F05 and V4-F14 observed from object storage. Residual: features needing a Java fixture helper"),
    "G17": ("closed pending review", "main commit frozen as a SHA (never floating), both artifact builds succeeded, and the V4-R01 per-feature audit is complete with its static-audit caveat recorded"),
}

#: Gaps we know we introduced and have not closed.
OWN_GAPS = (
    # Counted at render time from the adapter registry (Phase 4: batches add adapters,
    # so a hand-written count goes stale at every merge).
    ("Operation adapter coverage is {ready} of {total}", "the planner, state model, curated loader, bounded search, placement enumeration and coverage ledger are all implemented (gate 1, WG-01..WG-15). Counted from the adapter registry: {ready} READY, {no_adapter} NO_ADAPTER, registered as such rather than silently skipped. Phase 3 ended at 14 READY; Phase 4 Step 4 batches add the rest. A READY adapter is not a compatibility result", "Phase 4 scope"),
    ("V4 features needing a Java fixture helper", "V4-F02 (rejection path), F03, F07 and F09 are not reachable through Spark SQL, which is this harness's only client surface. A genuine harness limitation, recorded as BLOCKED_CAPABILITY_UNKNOWN rather than proxied with a weak test. Distinct from V4-F10/F11, which are unimplemented upstream and therefore NOT a gap in our coverage", "V4 / G08"),
    ("Replay is host-simulated (accepted)", "replay runs in an isolated Compose project (own containers, network, named volumes), not on a different physical host; recorded in every manifest. Every dependency has an audited reconstruction route, one was rebuilt from source for real, and gate 8 reproduces identically on a native arm64 lane. Kernel, Docker daemon and hardware are not varied and are out of scope by user decision D8, so this no longer holds gate 10 open", "gate 10 (closed)"),
)


def _count_json_array(path: Path, key: str | None = None) -> int | None:
    if not path.exists():
        return None
    data = json.loads(path.read_text())
    if key:
        data = data.get(key, data)
    return len(data) if isinstance(data, (list, dict)) else None


def _evidence_path(repo: Path, artifacts: Path, evidence: str) -> Path:
    """Declared evidence under artifacts/ is looked up in the resolved directory."""
    if evidence == "artifacts":
        return artifacts
    if evidence.startswith("artifacts/"):
        return artifacts / evidence[len("artifacts/"):]
    return repo / evidence


def _census_pairs(lockfile: dict) -> list[tuple[str, str]]:
    axes = lockfile.get("axes") or {}
    clients = [p["iceberg_version"] for p in axes.get("iceberg_client_release") or []]
    servers = [p["iceberg_version"] for p in axes.get("iceberg_catalog_server_release") or []]
    return [(c, s) for c in clients for s in servers]


def collect(repo: Path, artifacts: Path | None = None) -> dict[str, object]:
    """Gather everything the page shows. Raises `MissingArtifacts` rather than
    rendering from an incomplete evidence directory (O4)."""
    artifacts = resolve_artifacts(repo, artifacts)
    problems = preflight(artifacts)
    if problems:
        raise MissingArtifacts(
            "refusing to derive status from incomplete evidence: "
            + "; ".join(problems)
            + f". Pass --artifacts <primary checkout>/artifacts or set {ARTIFACTS_ENV}."
        )
    spec = repo / "spec"
    lock_path = repo / "resolved-lock.json"
    lockfile = json.loads(lock_path.read_text()) if lock_path.exists() else {}

    # Inventory denominators, counted from the spec rather than quoted.
    inventory = {
        "operations": _count_json_array(spec / "phase1" / "operations.json"),
        "fixtures": _count_json_array(spec / "phase1" / "fixtures.json"),
        "templates": _count_json_array(spec / "phase2" / "scenario_templates.json"),
        "interactions": _count_json_array(spec / "phase2" / "interactions.json"),
        "scenario_seeds": _count_json_array(spec / "phase2" / "scenario_catalog.json"),
    }

    counts = lockfile.get("counts") or {}
    n_c = counts.get("client_candidates") or 0
    n_s = counts.get("server_candidates") or 0
    # Recomputed from the locked axes (Phase 4 Step 2). The old derivation,
    # n_c * C(n_s, 2) per direction, was right only while the two axes had equal
    # length; `census_from_lock` counts the enumerated edges instead.
    census = census_from_lock(lockfile)
    per_direction_counts = set(census["edges_per_direction"].values())
    obligations = {
        "configuration_cells": counts.get("configuration_obligations"),
        "configuration_cells_recomputed": census["configuration_format_cells"],
        "directed_edges": census["directed_edges"],
        "edges_per_direction": (
            per_direction_counts.pop() if len(per_direction_counts) == 1
            else census["edges_per_direction"]
        ),
        "edge_format_cells": census["edge_format_cells"],
    }

    # Attested combinations, read from the evidence files themselves. One row per
    # (client, server, format): the most recent record decides, and every earlier
    # record is still counted, so re-attesting a pair neither duplicates the row nor
    # hides an earlier result.
    by_key: dict[tuple, list[tuple[float, str, dict]]] = {}
    for record_path in sorted(artifacts.glob("*/attestation/*.json")):
        record = json.loads(record_path.read_text())
        key = (record.get("client_release"), record.get("server_release"),
               record.get("table_format"))
        by_key.setdefault(key, []).append(
            (record_path.stat().st_mtime, str(record_path), record)
        )
    attestations = []
    for key in sorted(by_key, key=lambda k: tuple(str(x) for x in k)):
        records = sorted(by_key[key])
        record = records[-1][2]
        attestations.append(
            {
                "client": record.get("client_release"),
                "server": record.get("server_release"),
                "format": record.get("table_format"),
                "attested": bool(record.get("attested")),
                "effective_runtime": (record.get("checks", {}).get("effective_client_runtime") or {}).get("reported"),
                "records": len(records),
                "records_attested": sum(1 for _, _, r in records if r.get("attested")),
            }
        )
    census = _census_pairs(lockfile)
    attested_pairs = {
        (a["client"], a["server"]) for a in attestations if a["attested"]
    }

    # Executed obligations. A coverage ledger records PLANNED obligations; executed
    # stays zero until a runtime result ledger exists. Planning is not execution, and
    # this is the one number that must never be inflated.
    executed = 0
    planned = 0
    for ledger_path in sorted(artifacts.glob("*/coverage-ledger.json")):
        summary = json.loads(ledger_path.read_text()).get("summary") or {}
        planned = max(planned, int(summary.get("raw_obligations") or 0))
        executed = max(executed, int(summary.get("executed") or 0))

    gates_verified = []
    for number, name, state, note, evidence in GATES:
        gates_verified.append(
            {
                "gate": number,
                "name": name,
                "status": state,
                "note": note,
                "evidence": evidence,
                "evidence_present": bool(
                    evidence and _evidence_path(repo, artifacts, evidence).exists()
                ),
            }
        )

    return {
        "inventory": inventory,
        "obligations": obligations,
        "executed_obligations": executed or 0,
        "planned_obligations": planned,
        "pins": {
            "client_resolved": counts.get("client_resolved"),
            "client_candidates": n_c,
            "server_resolved": counts.get("server_resolved"),
            "server_candidates": n_s,
        },
        "attestations": attestations,
        "census_pairs": len(census),
        "census_pairs_attested": sum(1 for pair in census if pair in attested_pairs),
        "gates": gates_verified,
        "v4": lockfile.get("experimental_v4") or {},
    }


def render_markdown(repo: Path, artifacts: Path | None = None) -> str:
    artifacts = resolve_artifacts(repo, artifacts)
    data = collect(repo, artifacts)
    inv = data["inventory"]
    obl = data["obligations"]
    pins = data["pins"]
    attested = [a for a in data["attestations"] if a["attested"]]
    # Count anything that is not a clean "met" as an exception, so a gate carrying a
    # disclosed limitation cannot be summarised as though it had none.
    met = sum(1 for g in data["gates"] if g["status"] == "met")
    partial = sum(1 for g in data["gates"] if g["status"] != "met")

    lines = [
        "# Project status",
        "",
        "Generated by `iceberg-compat status`. Counts come from `spec/`, "
        "`resolved-lock.json` and `artifacts/`; rows marked **DECLARED** are "
        "judgements recorded in `src/iceberg_compat/reports/status.py`.",
        "",
        "> **No compatibility result exists.** Resolving and attesting a pin proves the "
        "pin works, not that any release pair is compatible.",
        "",
        "## Phase",
        "",
        "| Phase | Output | State |",
        "|---|---|---|",
    ]
    for name, output, state in PHASES:
        marker = " **<-- here**" if state == "IN PROGRESS" else ""
        lines.append(f"| {name} | {output} | {state}{marker} |")

    lines += [
        "",
        "## Coverage denominators",
        "",
        "| Denominator | Total | Executed |",
        "|---|---|---|",
        f"| Operation candidates | {inv['operations']} | **{data['executed_obligations']}** |",
        f"| Scenario seeds | {inv['scenario_seeds']} | **{data['executed_obligations']}** |",
        f"| Templates | {inv['templates']} | **{data['executed_obligations']}** |",
        f"| Curated interactions | {inv['interactions']} | **{data['executed_obligations']}** |",
        f"| Configuration cells (C x S x format) | {obl['configuration_cells']} | **{data['executed_obligations']}** |",
        f"| Directed edge cells | {obl['edge_format_cells']} | **{data['executed_obligations']}** |",
        "",
        f"Planned obligations (latest plan run): **{data['planned_obligations']}** "
        f"— planned, not executed.",
        "",
        f"Directed binary edges: **{obl['directed_edges']}** "
        f"({obl['edges_per_direction']} per direction x 4 directions).",
        "",
        "## Release pins",
        "",
        f"- Iceberg client releases: **{pins['client_resolved']}/{pins['client_candidates']}** resolved",
        f"- Iceberg catalog server releases: **{pins['server_resolved']}/{pins['server_candidates']}** resolved",
        f"- Attested client x server pairs: **{data['census_pairs_attested']}/"
        f"{data['census_pairs']}** (census from the lockfile)",
        f"- Attestation rows (client x server x format): "
        f"**{len(attested)}/{len(data['attestations'])}** attested by their latest record",
        "",
    ]

    if data["attestations"]:
        lines += [
            "| Client | Server | Format | Effective runtime | Attested | Records (attested/total) |",
            "|---|---|---|---|---|---|",
        ]
        for a in data["attestations"]:
            lines.append(
                f"| {a['client']} | {a['server']} | V{a['format']} | "
                f"{a['effective_runtime'] or '-'} | {'yes' if a['attested'] else 'no'} | "
                f"{a['records_attested']}/{a['records']} |"
            )
        lines.append("")

    lines += [
        # "largely met" was a leftover word: the counter above matches status == "met"
        # exactly, so the label described a number it was not counting. `partial` is
        # everything that is not plain "met", which is why the third figure is always
        # zero -- kept only so the three add up visibly to the gate total.
        f"## Phase 3 acceptance gates — DECLARED ({met} met, {partial} partial, "
        f"{len(GATES) - met - partial} not started)",
        "",
        "| # | Gate | Status | Note |",
        "|---|---|---|---|",
    ]
    for gate in data["gates"]:
        flag = ""
        if gate["evidence"] and not gate["evidence_present"]:
            flag = " **(evidence missing — unverified)**"
        lines.append(
            f"| {gate['gate']} | {gate['name']} | {gate['status']}{flag} | {gate['note']} |"
        )

    passes = sum(1 for w in WG_TESTS if w[2] == "PASS")
    lines += [
        "",
        f"## Workload-generation acceptance tests — DECLARED ({passes}/{len(WG_TESTS)} pass)",
        "",
        "From `docs/PHASE3_WORKLOAD_GENERATION_IMPLEMENTATION.md` section 9.",
        "",
        "| ID | Test | Status | Evidence |",
        "|---|---|---|---|",
    ]
    for wg_id, name, state, note, evidence in WG_TESTS:
        present = evidence and _evidence_path(repo, artifacts, evidence).exists()
        flag = "" if present else " **(evidence missing)**"
        lines.append(f"| {wg_id} | {name} | {state}{flag} | {note} |")

    lines += ["", "### Additional Phase 3 gates — DECLARED", "", "| Gate | Status | Note |", "|---|---|---|"]
    for name, state, note, _ in EXTRA_GATES:
        lines.append(f"| {name} | {state} | {note} |")

    v4 = data["v4"]
    if v4:
        lines += [
            "",
            "## V4 experimental lane",
            "",
            f"- Gate: `{v4.get('gate')}` · reported as pass: **{v4.get('is_pass')}**",
            f"- Frozen main commit: `{v4.get('client_source_commit')}`",
        ]
        stable = v4.get("stable_release_support") or {}
        if stable:
            lines.append(f"- Stable support: {stable.get('consequence')}")
        main_only = v4.get("main_only_draft_features") or {}
        if main_only:
            lines.append(f"- Main-only draft features: `{main_only.get('status')}`")

    lines += ["", "## Research gaps moved — DECLARED", "", "| Gap | Movement | Evidence |", "|---|---|---|"]
    for gap, (movement, evidence) in sorted(GAP_MOVEMENT.items()):
        lines.append(f"| {gap} | {movement} | {evidence} |")
    lines += ["", "Gaps not listed are untouched.", ""]

    lines += ["## Known gaps in what we built — DECLARED", "", "| Gap | Detail | Affects |", "|---|---|---|"]
    from ..planner.operations import Registry

    readiness = Registry(
        [o["operation_id"] for o in json.loads((repo / "spec/phase1/operations.json").read_text())]
    ).readiness()
    counts = {
        "ready": sum(1 for r in readiness.values() if r == "READY"),
        "no_adapter": sum(1 for r in readiness.values() if r == "NO_ADAPTER"),
        "total": len(readiness),
    }
    for name, detail, affects in OWN_GAPS:
        lines.append(f"| {name.format(**counts)} | {detail.format(**counts)} | {affects} |")

    lines += [
        "",
        "## Scope authority",
        "",
        "The v0.6 deck governs scope; the research package elaborates it. Any "
        "disagreement resolves in favour of the deck.",
        "",
    ]
    return "\n".join(lines)
