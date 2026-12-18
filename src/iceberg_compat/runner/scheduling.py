"""Configuration-aware scheduling (Phase 4.5 P02, PERF-02).

A *scheduling key* describes what a case needs from a worker; it is kept apart from
the case's identity (``case_id`` never changes and is never derived from it). Only
the order of *whole cases* changes; nothing inside a case (operations, transitions,
placements, fixtures) is ever reordered.

The only infrastructure configuration that differs between cases on one worker is the
catalog server release: the client release is a per-call classpath in one Spark
container. Atomic and stateful cases need the stack on their server for the whole
case; a dynamic case starts on its record's server and may *end* on another one (its
server transitions). The order is a deterministic greedy walk that always prefers a
case starting on the server the stack runs at that moment, grouping clients and
session lanes inside a server (fewer pooled applications for P04), so the number of
server replacements between cases drops without changing any case.

Every case still resets the server it needs and attests it (RL-0090/0094); the
schedule only makes that reset a no-op more often.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

SPARK_RUNTIME = "spark-3.5.x/local[*]/rest-catalog-conf-1"
SUITE_RANK = {"atomic": 0, "stateful": 1, "dynamic": 2}


@dataclass(frozen=True)
class Requirements:
    """What one case needs from a worker. Not part of the case's identity."""

    start_server: str
    end_server: str
    client: str
    spark_runtime: str
    session_lane: str           # fresh | retained | multi_actor
    isolation: str              # sequential-on-worker-stack | exclusive-lifecycle
    special_fixture: str | None
    fault_injection: bool
    suite: str

    def key(self) -> tuple:
        return (self.start_server, self.client, self.session_lane, self.isolation,
                self.special_fixture or "", self.fault_injection, self.spark_runtime)

    def as_dict(self) -> dict:
        return asdict(self)


def _to_pin(step: str) -> str | None:
    """``server_upgrade[1.10.1^1.12.0]`` -> ``1.12.0``."""
    if "[" not in step or "^" not in step:
        return None
    return step.split("[", 1)[1].rstrip("]").split("^", 1)[1]


def end_server(case: dict) -> str:
    server = case["server"]
    for step in case.get("path") or ():
        if step.startswith("server_"):
            server = _to_pin(step) or server
    return server


def requirements(case: dict) -> Requirements:
    """Requirements of one selected case (a `planner.benchmark` selection entry or a
    manifest record carrying the same fields)."""
    suite = case["suite"]
    dynamic = suite == "dynamic"
    return Requirements(
        start_server=case["server"],
        end_server=end_server(case) if dynamic else case["server"],
        client=case["client"],
        spark_runtime=SPARK_RUNTIME,
        session_lane=case.get("session_mode") or "fresh",
        # A dynamic case replaces components of its worker's stack: it needs the
        # worker for its whole lifecycle (it has it anyway: one runner per stack).
        isolation="exclusive-lifecycle" if dynamic else "sequential-on-worker-stack",
        special_fixture=(case.get("root") if case.get("fixture_complexity") == "prepared"
                         else None),
        fault_injection=False,
        suite=suite,
    )


def schedule(cases: list[dict], *, start_server: str | None = None) -> list[dict]:
    """Deterministic greedy order of whole cases minimising server replacements.

    At each point: among cases starting on the current server, take the smallest by
    (fixed-release before dynamic, client, session lane, suite, case id); a dynamic
    case moves the current server to its end server. When none starts on the current
    server, move to the server with the most remaining cases (ties: release order).
    """
    remaining = sorted(cases, key=lambda c: (SUITE_RANK[c["suite"]], c["case_id"]))
    reqs = {c["case_id"]: requirements(c) for c in remaining}
    current = start_server
    out: list[dict] = []

    def rank(c: dict) -> tuple:
        r = reqs[c["case_id"]]
        return (r.end_server != r.start_server, r.client, r.session_lane,
                SUITE_RANK[c["suite"]], c["case_id"])

    while remaining:
        here = [c for c in remaining if reqs[c["case_id"]].start_server == current]
        if not here:
            counts: dict[str, int] = {}
            for c in remaining:
                s = reqs[c["case_id"]].start_server
                counts[s] = counts.get(s, 0) + 1
            current = min(counts, key=lambda s: (-counts[s], s))
            continue
        pick = min(here, key=rank)
        out.append(pick)
        remaining.remove(pick)
        current = reqs[pick["case_id"]].end_server
    return out


def server_changes(order: list[dict], *, start_server: str | None = None) -> int:
    """Server replacements *between* cases that an order implies (the ones a case's own
    transitions perform are part of the case and are not counted)."""
    current, n = start_server, 0
    for c in order:
        r = requirements(c)
        if current is not None and r.start_server != current:
            n += 1
        current = r.end_server
    return n


def client_changes(order: list[dict]) -> int:
    prev, n = None, 0
    for c in order:
        if prev is not None and c["client"] != prev:
            n += 1
        prev = c["client"]
    return n
