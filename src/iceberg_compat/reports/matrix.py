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


def _lane_for(table_format: int | None, release: str | None = None) -> str:
    """Experimental lanes must never merge into adopted acceptance."""
    if release and str(release).startswith("main-"):
        return "experimental_v4_main"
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
                     lane=_lane_for(fmt, doc.get("client_release")))
        for g in doc.get("gates", [])
    ]
    negative = doc.get("negative_control") or {}
    if not negative.get("skipped"):
        cases.append(ExecutedCase(
            source, "gate3", "negative_control_empty_db",
            "PASS_SUPPORTED" if negative.get("correctly_detected") else "FAIL_CORRECTNESS",
            doc.get("client_release"), doc.get("server_release"), fmt,
            lane=_lane_for(fmt, doc.get("client_release"))))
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
            entry.get("operation_id"), _lane_for(fmt, client), entry.get("lane")))
    return cases


def _from_execution(doc: dict, source: str) -> list[ExecutedCase]:
    fmt = doc.get("initial_format")
    return [ExecutedCase(
        source, "execute", doc.get("kind") or doc.get("candidate_id", "?"),
        doc.get("verdict", "NOT_RUN"), doc.get("client"), doc.get("server"), fmt,
        lane=_lane_for(fmt, doc.get("client")), mode=doc.get("mode"))]


def _from_attestation(doc: dict, source: str) -> list[ExecutedCase]:
    fmt = doc.get("table_format")
    return [ExecutedCase(
        source, "gate2", "pin_attestation",
        "PASS_SUPPORTED" if doc.get("attested") else doc.get("status", "NOT_RUN"),
        doc.get("client_release"), doc.get("server_release"), fmt,
        lane=_lane_for(fmt, doc.get("client_release")))]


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
    }

    for path in sorted(artifacts.glob("*/gates/*.json")):
        name = path.stem
        doc = json.loads(path.read_text())
        source = str(path.relative_to(repo))
        for prefix, reader in readers.items():
            if name.startswith(prefix):
                cases.extend(reader(doc, source))
                break

    for path in sorted(artifacts.glob("*/execution/*.json")):
        cases.extend(_from_execution(json.loads(path.read_text()), str(path.relative_to(repo))))
    for path in sorted(artifacts.glob("*/attestation/*.json")):
        cases.extend(_from_attestation(json.loads(path.read_text()), str(path.relative_to(repo))))

    return cases, planned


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
        },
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

    lines += ["", "## Caveats", ""] + [f"- {c}" for c in report["caveats"]] + [""]
    return "\n".join(lines)


def render_csv(report: dict) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow([
        "gate", "name", "client", "server", "table_format", "operation_id",
        "lane", "mode", "canonical_verdict", "bucket", "source",
    ])
    for case in report["cases"]:
        writer.writerow([
            case["gate"], case["name"], case["client"] or "", case["server"] or "",
            case["table_format"] if case["table_format"] is not None else "",
            case["operation_id"] or "", case["lane"], case["mode"] or "",
            case["canonical_verdict"], case["bucket"], case["source"],
        ])
    return buffer.getvalue()
