"""Aggregated coverage and compatibility report (handover section 5 `report`).

Builds matrices from **actual machine-readable results** under `artifacts/`, never
from handcrafted values (handover section 4D).

Four populations are kept strictly apart, because collapsing them is how a framework
starts overstating itself:

1. **planned obligations** -- what the planner registered. Not tests.
2. **executable cases** -- admitted plans with resolved pins and a case id.
3. **executed cases** -- cases with runtime evidence on disk.
4. **empirical findings** -- what those executions actually say about Iceberg.

The display buckets the report asks for are a *projection* of the canonical statuses
in `phase2/correctness_verdicts.json`. No new status vocabulary is introduced: the
canonical verdict is always carried alongside its bucket, so nothing is lost.
"""

from __future__ import annotations

import csv
import io
import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

# Display buckets requested for the report, mapped FROM canonical verdicts.
NOT_RUN = "NOT_RUN"
BLOCKED = "BLOCKED"
INAPPLICABLE = "INAPPLICABLE"
EXPECTED_REJECTION = "EXPECTED_REJECTION"
PASS = "PASS"
COMPATIBILITY_FAILURE = "COMPATIBILITY_FAILURE"
CORRECTNESS_FAILURE = "CORRECTNESS_FAILURE"
INCONCLUSIVE = "INCONCLUSIVE"

BUCKET_ORDER = (
    PASS, EXPECTED_REJECTION, COMPATIBILITY_FAILURE, CORRECTNESS_FAILURE,
    INCONCLUSIVE, BLOCKED, INAPPLICABLE, NOT_RUN,
)

#: canonical verdict -> display bucket. The canonical name is always retained.
CANONICAL_TO_BUCKET = {
    "PASS_SUPPORTED": PASS,
    "PASS_EXPECTED_REJECTION": EXPECTED_REJECTION,
    "FAIL_COMPATIBILITY": COMPATIBILITY_FAILURE,
    "FAIL_CORRECTNESS": CORRECTNESS_FAILURE,
    # An unsafe rejection is a correctness failure with a worse blast radius; it is
    # bucketed as a correctness failure but never loses its canonical name.
    "FAIL_UNSAFE_REJECTION": CORRECTNESS_FAILURE,
    "INCONCLUSIVE_INFRA": INCONCLUSIVE,
    "INCONCLUSIVE_COMMIT": INCONCLUSIVE,
    "BLOCKED_ARTIFACT": BLOCKED,
    "BLOCKED_CAPABILITY_UNKNOWN": BLOCKED,
    "BLOCKED_FIXTURE": BLOCKED,
    "NOT_APPLICABLE": INAPPLICABLE,
    "NOT_RUN": NOT_RUN,
}


def bucket_for(canonical: str | None) -> str:
    if not canonical:
        return NOT_RUN
    return CANONICAL_TO_BUCKET.get(canonical, NOT_RUN)


@dataclass
class ExecutedCase:
    """One executed thing with runtime evidence behind it."""

    source: str
    gate: str
    name: str
    canonical_verdict: str
    client: str | None = None
    server: str | None = None
    table_format: int | None = None
    operation_id: str | None = None
    lane: str = "adopted"
    mode: str | None = None

    @property
    def bucket(self) -> str:
        return bucket_for(self.canonical_verdict)

    def as_dict(self) -> dict:
        return {
            "source": self.source, "gate": self.gate, "name": self.name,
            "canonical_verdict": self.canonical_verdict, "bucket": self.bucket,
            "client": self.client, "server": self.server,
            "table_format": self.table_format, "operation_id": self.operation_id,
            "lane": self.lane, "mode": self.mode,
        }


def _lane_for(table_format: int | None, release: str | None = None,
              *other_releases: str | None, recorded: str | None = None) -> str:
    """Experimental lanes must never merge into adopted acceptance.

    RL-0102 (auditor F-08): every release of the case is consulted (a stable client
    against the main server is the main lane too), and a lane the manifest recorded
    (e.g. the V3 -> V4 upgrade variant, initial format 3) wins over the format.
    """
    if any(r and str(r).startswith("main-") for r in (release, *other_releases)):
        return "experimental_v4_main"
    if recorded == "experimental_main":
        return "experimental_v4_main"
    if recorded and recorded != "adopted":
        return recorded
    if table_format == 4:
        return "experimental_v4"
    if table_format is not None and table_format > 4:
        return "experimental_synthetic"
    return "adopted"


# --- collectors, one per evidence shape -------------------------------------
# Each gate writes its own structure; rather than guess generically, each shape is
# read explicitly so a change in one cannot silently corrupt the whole report.

def _from_gate3(doc: dict, source: str) -> list[ExecutedCase]:
    fmt = doc.get("table_format")
    cases = [
        ExecutedCase(source, "gate3", g["name"],
                     "PASS_SUPPORTED" if g["passed"] else "FAIL_CORRECTNESS",
                     doc.get("client_release"), doc.get("server_release"), fmt,
                     lane=_lane_for(fmt, doc.get("client_release"), doc.get("server_release")))
        for g in doc.get("gates", [])
    ]
    negative = doc.get("negative_control") or {}
    if not negative.get("skipped"):
        cases.append(ExecutedCase(
            source, "gate3", "negative_control_empty_db",
            "PASS_SUPPORTED" if negative.get("correctly_detected") else "FAIL_CORRECTNESS",
            doc.get("client_release"), doc.get("server_release"), fmt,
            lane=_lane_for(fmt, doc.get("client_release"), doc.get("server_release"))))
    return cases


def _from_lane_doc(doc: dict, gate: str, key: str, source: str) -> list[ExecutedCase]:
    cases = []
    for entry in doc.get(key, []):
        fmt = entry.get("table_format") or doc.get("table_format")
        client = entry.get("client") or entry.get("start", {}).get("client") or doc.get("client")
        server = entry.get("server") or entry.get("start", {}).get("server") or doc.get("server")
        cases.append(ExecutedCase(
            source, gate, entry.get("key") or entry.get("lane") or entry.get("name", "?"),
            entry.get("verdict", "NOT_RUN"), client, server, fmt,
            entry.get("operation_id"), _lane_for(fmt, client, server), entry.get("lane")))
    return cases


def _from_execution(doc: dict, source: str) -> list[ExecutedCase]:
    fmt = doc.get("initial_format")
    recorded = (doc.get("manifest_record") or {}).get("lane")
    lane = _lane_for(fmt, doc.get("client"), doc.get("server"), recorded=recorded)
    run_dir = source.split("/")[1] if source.count("/") >= 2 else ""
    if doc.get("mutation_test") or "mutation" in run_dir or run_dir.endswith("-mutate"):
        # (Phase 3 mutation runs predate the flag; their run directory names them.)
        # RL-0102: a mutation control is meant to fail; it is a control population,
        # never an adopted (or experimental) result.
        lane = "control_mutation"
    if doc.get("injected_fault"):
        lane = "control_fault"  # Step 9 attribution controls: never evidence
    return [ExecutedCase(
        source, "execute", doc.get("kind") or doc.get("candidate_id", "?"),
        doc.get("verdict", "NOT_RUN"), doc.get("client"), doc.get("server"), fmt,
        lane=lane, mode=doc.get("mode"))]


INVALIDATED = "spec/reconciliation/invalidated_results.json"


def invalidated_paths(repo: Path) -> dict[str, str]:
    """Result files that are never evidence (RL-0102), path -> reason."""
    path = repo / INVALIDATED
    if not path.exists():
        return {}
    return {e["path"]: e["reason"] for e in json.loads(path.read_text())["entries"]}


def _from_attestation(doc: dict, source: str) -> list[ExecutedCase]:
    fmt = doc.get("table_format")
    return [ExecutedCase(
        source, "gate2", "pin_attestation",
        "PASS_SUPPORTED" if doc.get("attested") else doc.get("status", "NOT_RUN"),
        doc.get("client_release"), doc.get("server_release"), fmt,
        lane=_lane_for(fmt, doc.get("client_release"), doc.get("server_release")))]


#: The committed V4 experimental ledger (V4-R05). Read by `report` since Phase 4
#: open item O3; before that the aggregate report undercounted the V4 lane.
V4_LEDGER = "v4/V4-R05-experimental-ledger.json"


def _from_v4_ledger(doc: dict, source: str) -> list[ExecutedCase]:
    """One ExecutedCase per V4 ledger case. Lane is always experimental: a pinned-main
    binding on either side is `experimental_v4_main`, otherwise `experimental_v4`."""
    cases = []
    for entry in doc.get("cases") or []:
        client, _, server = str(entry.get("cell") or "").partition(" x ")
        client, server = client.strip() or None, server.strip() or None
        main = any(str(r).startswith("main-") for r in (client, server) if r)
        cases.append(ExecutedCase(
            source, "v4-ledger", entry.get("case_id", "?"),
            entry.get("verdict", "NOT_RUN"), client, server,
            entry.get("table_format", doc.get("table_format")),
            lane="experimental_v4_main" if main else "experimental_v4",
            mode=entry.get("mode"),
        ))
    return cases


def collect_v4_ledger(repo: Path) -> dict | None:
    """The V4 experimental ledger as its own report section, or None if absent.

    Kept apart from `collect`: its cases never enter the overall buckets, the by-gate
    tallies or the adopted compatibility matrix, and the lane is never a pass.
    """
    path = repo / V4_LEDGER
    if not path.exists():
        return None
    doc = json.loads(path.read_text())
    cases = _from_v4_ledger(doc, V4_LEDGER)
    by_lane: dict[str, Counter] = defaultdict(Counter)
    for case in cases:
        by_lane[case.lane][case.bucket] += 1
    return {
        "source": V4_LEDGER,
        "requirement": doc.get("requirement"),
        "is_pass": doc.get("is_pass"),
        "is_pass_note": doc.get("is_pass_note"),
        "separate_from_adopted_results": doc.get("separate_from_adopted_results"),
        "verdict_policy": doc.get("verdict_policy"),
        "expectation_registry": doc.get("expectation_registry"),
        "executed_cases": len(cases),
        "declared_total_cases": doc.get("total_cases"),
        "canonical_verdicts": dict(sorted(Counter(c.canonical_verdict for c in cases).items())),
        "buckets": {b: sum(1 for c in cases if c.bucket == b) for b in BUCKET_ORDER},
        "by_lane": {
            lane: {b: counts.get(b, 0) for b in BUCKET_ORDER}
            for lane, counts in sorted(by_lane.items())
        },
        "contract_violations": len(doc.get("contract_violations") or []),
        "commit_reconciliations": len(doc.get("commit_reconciliations") or []),
        "transition_directions_covered": doc.get("transition_directions_covered"),
        "cases": [c.as_dict() for c in cases],
    }


def collect(repo: Path) -> tuple[list[ExecutedCase], dict]:
    """Walk artifacts/ and read every piece of runtime evidence."""
    artifacts = repo / "artifacts"
    cases: list[ExecutedCase] = []
    planned: dict = {}

    for path in sorted(artifacts.glob("*/coverage-ledger.json")):
        summary = json.loads(path.read_text()).get("summary") or {}
        if summary.get("raw_obligations", 0) >= planned.get("raw_obligations", 0):
            planned = dict(summary)
            planned["source"] = str(path.relative_to(repo))

    readers = {
        "gate3-persistence": _from_gate3,
        "gate4-server-only-upgrade": lambda d, s: _from_lane_doc(d, "gate4", "lanes", s),
        "gate5-upgrade-extensions": lambda d, s: _from_lane_doc(d, "gate5", "paths", s),
        "gate6-cross-version": lambda d, s: _from_lane_doc(d, "gate6", "lanes", s),
        "gate7-operation-granularity": lambda d, s: _from_lane_doc(d, "gate7", "behaviours", s),
        "gate8-physical-state-coverage": lambda d, s: _from_lane_doc(d, "gate8", "cases", s),
        "gate9-failure-semantics": lambda d, s: _from_lane_doc(d, "gate9", "cases", s),
        # Phase 4 O2: REST.BAD_REQUEST_IS_400 on adopted formats.
        "rest-contract-adopted": lambda d, s: _from_lane_doc(d, "rest400", "cases", s),
    }

    for path in sorted(artifacts.glob("*/gates/*.json")):
        name = path.stem
        doc = json.loads(path.read_text())
        source = str(path.relative_to(repo))
        for prefix, reader in readers.items():
            if name.startswith(prefix):
                cases.extend(reader(doc, source))
                break

    invalid = invalidated_paths(repo)
    for path in sorted(artifacts.glob("*/execution/*.json")):
        source = str(path.relative_to(repo))
        if source in invalid:
            continue  # RL-0102: never evidence
        cases.extend(_from_execution(json.loads(path.read_text()), source))
    # Pin attestations are deliberately NOT executed cases: "a plan, compilation or
    # attestation is not a compatibility result". Until Phase 4 they were counted as
    # PASS_SUPPORTED cases in the adopted matrix (RL-0010); `collect_attestations`
    # reports them as their own population.

    return cases, planned


def collect_attestations(repo: Path) -> dict:
    """Pin attestations (`doctor`), as a population of their own.

    An attestation proves that a pin resolves, starts and round-trips a smoke row. It
    is a precondition for running cases on a pair, not evidence that the pair is
    compatible, so it never enters the buckets or the compatibility matrix.
    """
    records = [
        _from_attestation(json.loads(path.read_text()), str(path.relative_to(repo)))[0]
        for path in sorted((repo / "artifacts").glob("*/attestation/*.json"))
    ]
    pairs: dict[tuple, bool] = {}
    for record in records:
        key = (record.client, record.server, record.table_format)
        pairs[key] = pairs.get(key, False) or record.canonical_verdict == "PASS_SUPPORTED"
    return {
        "records": len(records),
        "pairs_with_a_record": len({(c, s) for c, s, _ in pairs}),
        "pairs_attested": len({(c, s) for (c, s, _), ok in pairs.items() if ok}),
        "rows": [
            {"client": c, "server": s, "table_format": f, "attested": ok}
            for (c, s, f), ok in sorted(pairs.items(), key=lambda kv: tuple(map(str, kv[0])))
        ],
        "note": "attestation is a precondition for execution, not a compatibility "
                "result; excluded from executed cases, buckets and the matrix",
    }


def build(repo: Path) -> dict:
    cases, planned = collect(repo)
    by_lane: dict[str, list[ExecutedCase]] = defaultdict(list)
    for case in cases:
        by_lane[case.lane].append(case)

    def tally(items: list[ExecutedCase]) -> dict:
        counts = Counter(c.bucket for c in items)
        return {bucket: counts.get(bucket, 0) for bucket in BUCKET_ORDER}

    # Compatibility matrix: client x server, adopted lane only. Experimental lanes
    # are reported separately and never folded in.
    pair_matrix: dict[str, dict[str, dict]] = defaultdict(dict)
    for case in by_lane.get("adopted", []):
        if not case.client or not case.server:
            continue
        cell = pair_matrix[case.client].setdefault(
            case.server, {bucket: 0 for bucket in BUCKET_ORDER}
        )
        cell[case.bucket] += 1

    operation_matrix: dict[str, dict] = defaultdict(lambda: {b: 0 for b in BUCKET_ORDER})
    for case in cases:
        if case.operation_id:
            operation_matrix[case.operation_id][case.bucket] += 1

    canonical_counts = Counter(c.canonical_verdict for c in cases)
    v4_ledger = collect_v4_ledger(repo)
    attestations = collect_attestations(repo)

    return {
        "report": "coverage-and-compatibility",
        "populations": {
            "planned_obligations": planned.get("raw_obligations", 0),
            "executable_cases": planned.get("admitted", 0),
            "executed_cases": len(cases),
            "note": (
                "planned != executable != executed. Planning registers obligations; "
                "admission makes them executable; only evidence on disk makes them "
                "executed."
            ),
            "planned_source": planned.get("source"),
            "executed_cases_v4_ledger": (v4_ledger or {}).get("executed_cases", 0),
            "v4_ledger_note": (
                "V4 ledger cases are counted in their own experimental section and are "
                "NOT included in executed_cases, the buckets or the adopted matrix"
            ),
        },
        "experimental_v4_ledger": v4_ledger,
        "pin_attestations": attestations,
        "buckets_overall": tally(cases),
        "canonical_verdicts": dict(sorted(canonical_counts.items())),
        "by_lane": {lane: tally(items) for lane, items in sorted(by_lane.items())},
        "by_gate": {
            gate: tally([c for c in cases if c.gate == gate])
            for gate in sorted({c.gate for c in cases})
        },
        "compatibility_matrix_adopted": {
            client: dict(sorted(servers.items())) for client, servers in sorted(pair_matrix.items())
        },
        "by_operation": dict(sorted(operation_matrix.items())),
        "cases": [c.as_dict() for c in cases],
        "caveats": [
            "Executed cases come from a representative Phase 3 subset, not the full "
            "64-cell census. A passing cell is not a claim about the matrix.",
            "Experimental V4 and synthetic lanes are reported separately and are "
            "excluded from adopted-format acceptance.",
            "A PASS_EXPECTED_REJECTION never establishes feature support.",
        ],
    }


def render_markdown(report: dict) -> str:
    populations = report["populations"]
    lines = [
        "# Coverage and compatibility report",
        "",
        "Generated by `iceberg-compat report` from machine-readable results under "
        "`artifacts/`. Display buckets are a projection of the canonical statuses in "
        "`phase2/correctness_verdicts.json`; the canonical verdict is retained for "
        "every case.",
        "",
        "## Populations — deliberately not the same number",
        "",
        "| Population | Count | Meaning |",
        "|---|---|---|",
        f"| Planned obligations | {populations['planned_obligations']} | registered by the planner; not tests |",
        f"| Executable cases | {populations['executable_cases']} | admitted, pins resolved, case id minted |",
        f"| Executed cases | {populations['executed_cases']} | runtime evidence exists on disk |",
        "",
        f"Pin attestations ({report['pin_attestations']['records']} records, "
        f"{report['pin_attestations']['pairs_attested']} client x server pairs attested) "
        "are a precondition for execution, not a compatibility result, and are not "
        "counted above.",
        "",
        "## Overall buckets",
        "",
        "| " + " | ".join(BUCKET_ORDER) + " |",
        "|" + "---|" * len(BUCKET_ORDER),
        "| " + " | ".join(str(report["buckets_overall"][b]) for b in BUCKET_ORDER) + " |",
        "",
        "## Canonical verdicts",
        "",
        "| Canonical verdict | Count |",
        "|---|---|",
    ]
    for verdict, count in report["canonical_verdicts"].items():
        lines.append(f"| `{verdict}` | {count} |")

    lines += ["", "## Lanes — experimental never folds into adopted", "",
              "| Lane | " + " | ".join(BUCKET_ORDER) + " |",
              "|---|" + "---|" * len(BUCKET_ORDER)]
    for lane, counts in report["by_lane"].items():
        lines.append(f"| {lane} | " + " | ".join(str(counts[b]) for b in BUCKET_ORDER) + " |")

    lines += ["", "## By gate", "", "| Gate | " + " | ".join(BUCKET_ORDER) + " |",
              "|---|" + "---|" * len(BUCKET_ORDER)]
    for gate, counts in report["by_gate"].items():
        lines.append(f"| {gate} | " + " | ".join(str(counts[b]) for b in BUCKET_ORDER) + " |")

    matrix = report["compatibility_matrix_adopted"]
    if matrix:
        servers = sorted({s for row in matrix.values() for s in row})
        lines += ["", "## Compatibility matrix (adopted lane, executed cases only)", "",
                  "Cells show PASS / total executed. Empty means **not executed**, which "
                  "is not the same as passing.", "",
                  "| client \\ server | " + " | ".join(servers) + " |",
                  "|---|" + "---|" * len(servers)]
        for client in sorted(matrix):
            row = [f"| {client} "]
            for server in servers:
                cell = matrix[client].get(server)
                if not cell:
                    row.append("| – ")
                else:
                    total = sum(cell.values())
                    good = cell[PASS] + cell[EXPECTED_REJECTION]
                    row.append(f"| {good}/{total} ")
            lines.append("".join(row) + "|")

    v4 = report.get("experimental_v4_ledger")
    if v4:
        lines += [
            "", "## Experimental V4 ledger (separate; never a pass)", "",
            f"Read from `{v4['source']}` ({v4['requirement']}). Reported as pass: "
            f"**{v4['is_pass']}**. These {v4['executed_cases']} cases are not part of "
            "the populations, buckets or matrix above, and never enter an adopted-format "
            "denominator.", "",
            "| Lane | " + " | ".join(BUCKET_ORDER) + " |",
            "|---|" + "---|" * len(BUCKET_ORDER),
        ]
        for lane, counts in v4["by_lane"].items():
            lines.append(f"| {lane} | " + " | ".join(str(counts[b]) for b in BUCKET_ORDER) + " |")
        lines += ["", "| Canonical verdict | Count |", "|---|---|"]
        for verdict, count in v4["canonical_verdicts"].items():
            lines.append(f"| `{verdict}` | {count} |")
        lines += [
            "",
            f"Contract violations recorded: {v4['contract_violations']}; commit "
            f"reconciliations: {v4['commit_reconciliations']}; transition directions "
            f"covered: {', '.join(v4['transition_directions_covered'] or [])}.",
        ]

    lines += ["", "## Caveats", ""] + [f"- {c}" for c in report["caveats"]] + [""]
    return "\n".join(lines)


def render_csv(report: dict) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow([
        "gate", "name", "client", "server", "table_format", "operation_id",
        "lane", "mode", "canonical_verdict", "bucket", "source",
    ])
    v4_cases = (report.get("experimental_v4_ledger") or {}).get("cases") or []
    for case in list(report["cases"]) + list(v4_cases):
        writer.writerow([
            case["gate"], case["name"], case["client"] or "", case["server"] or "",
            case["table_format"] if case["table_format"] is not None else "",
            case["operation_id"] or "", case["lane"], case["mode"] or "",
            case["canonical_verdict"], case["bucket"], case["source"],
        ])
    return buffer.getvalue()
