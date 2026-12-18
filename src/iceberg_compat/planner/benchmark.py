"""Phase 4.5 benchmark selection and admitted-suite census (P01, P10; PERF-01, PERF-08).

Reads the *frozen* Phase 4 manifests (atomic, stateful, dynamic) and never regenerates
or edits them. Two outputs:

* `census`: the actual admitted denominator, by suite x lane x mode x configuration
  (release pair / transition path) x transition count x initial format x fixture
  complexity x status. This is what a runtime estimate multiplies, not the raw
  Cartesian product.
* `select`: a deterministic, seeded, stratified benchmark selection (~100 cases) of
  *admitted* cases only. Each stratum names a predicate and a quota; inside a stratum
  candidates are spread round-robin over (client, server, initial format) cells, each
  cell ordered by ``sha256(seed + case_id)``. A stratum with fewer admitted cases than
  its quota is recorded as short, and a stratum with none is a *missing stratum*:
  nothing is fabricated for it.

Case identity is the manifest's ``case_id``; the selection stores it verbatim, together
with the manifest checksums, so a later run can prove it ran the same frozen cases.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Iterator

SELECTION_VERSION = "phase45-bench-1"
DEFAULT_SEED = "phase45-p01"
SUITES = ("atomic", "stateful", "dynamic")

ADOPTED, MAIN, V4 = "adopted", "experimental_main", "experimental_v4"
SIMPLE_ROOTS = {"base", "namespace", "empty", None}


@dataclass(frozen=True)
class FrozenSuite:
    """Paths of the frozen manifests (a directory holding all three)."""

    root: Path

    @property
    def atomic(self) -> Path:
        return self.root / "atomic-manifest.jsonl"

    @property
    def stateful(self) -> Path:
        return self.root / "stateful-manifest.jsonl"

    @property
    def dynamic_dir(self) -> Path:
        return self.root / "dynamic"


def is_admitted(r: dict) -> bool:
    return str(r.get("status", "")).startswith("ADMITTED") and bool(r.get("case_id"))


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fingerprints(frozen: FrozenSuite) -> dict:
    """Checksums tying a selection (and later a run) to the exact frozen inputs."""
    index = json.loads((frozen.dynamic_dir / "index.json").read_text())
    return {
        "atomic_manifest_sha256": _sha256(frozen.atomic),
        "stateful_manifest_sha256": _sha256(frozen.stateful),
        "dynamic_index_sha256": index["sha256"],
        "dynamic_lines": index["lines"],
    }


def iter_dynamic(dynamic_dir: Path) -> Iterator[dict]:
    index = json.loads((dynamic_dir / "index.json").read_text())
    for shard in index["shards"]:
        with gzip.open(dynamic_dir / "shards" / shard["file"], "rt") as fh:
            for line in fh:
                yield json.loads(line)


def read_workloads(dynamic_dir: Path) -> dict[str, dict]:
    out = {}
    with open(dynamic_dir / "workloads.jsonl") as fh:
        for line in fh:
            w = json.loads(line)
            out[w["workload_identity"]] = w
    return out


def _jsonl(path: Path) -> Iterator[dict]:
    with open(path) as fh:
        for line in fh:
            yield json.loads(line)


# --------------------------------------------------------------------------- features

def direction(step: str) -> str:
    """``client_upgrade[1.10.1^1.12.0]`` -> ``client_upgrade``."""
    return step.split("[", 1)[0]


def features(suite: str, r: dict, workloads: dict | None = None) -> dict:
    """The stratification features of one manifest record (suite-independent names)."""
    fmt = r.get("initial_format")
    if suite == "atomic":
        root = r.get("inventory_fixture")
        setup = len((r.get("fixture") or {}).get("setup") or ())
        return {"suite": suite, "lane": r["lane"], "mode": "atomic", "family": r["family"],
                "pair": f"{r['client']} x {r['server']}", "transitions": 0,
                "format": "N/A" if fmt is None else f"V{fmt}", "root": root,
                "fixture_complexity": "simple" if root in SIMPLE_ROOTS and not setup
                else "prepared", "status": r["status"], "length": 1,
                "kind": "atomic", "session_mode": "fresh", "path": ()}
    if suite == "stateful":
        root = r.get("root_fixture")
        return {"suite": suite, "lane": r["lane"], "mode": r["mode"],
                "family": r["actions"][-1]["operation_id"].split(".")[0],
                "pair": f"{r['client']} x {r['server']}", "transitions": 0,
                "format": f"V{fmt}", "root": root,
                "fixture_complexity": "simple" if root in SIMPLE_ROOTS
                and not r.get("fixture_steps") else "prepared",
                "status": r["status"], "length": len(r["actions"]), "source": r["source"],
                "kind": "stateful", "session_mode": "fresh", "path": ()}
    wl = (workloads or {}).get(r["workload_identity"]) or {}
    root = wl.get("root_fixture")
    return {"suite": suite, "lane": r["lane"], "mode": "dynamic",
            "family": (wl.get("actions") or [{"operation_id": "?"}])[-1]["operation_id"]
            .split(".")[0],
            "pair": f"{r['client']} x {r['server']}", "transitions": len(r["path"]),
            "format": f"V{fmt}", "root": root,
            "fixture_complexity": "simple" if root in SIMPLE_ROOTS
            and not wl.get("fixture_steps") else "prepared",
            "status": r["status"], "length": len(wl.get("actions") or ()),
            "source": r.get("source"), "kind": r["kind"], "session_mode": r["session_mode"],
            "path": tuple(direction(p) for p in r["path"])}


# --------------------------------------------------------------------------- census

CENSUS_KEYS = ("lane", "mode", "kind", "session_mode", "transitions", "format",
               "fixture_complexity", "status")


def census(frozen: FrozenSuite) -> dict:
    """Admitted counts of the frozen suites (and the non-admitted totals beside them)."""
    out: dict = {"selection_version": SELECTION_VERSION, "inputs": fingerprints(frozen),
                 "suites": {}}
    workloads = read_workloads(frozen.dynamic_dir)
    sources = {"atomic": _jsonl(frozen.atomic), "stateful": _jsonl(frozen.stateful),
               "dynamic": iter_dynamic(frozen.dynamic_dir)}
    for suite, records in sources.items():
        total = 0
        statuses: Counter = Counter()
        admitted = 0
        by: dict[str, Counter] = {k: Counter() for k in CENSUS_KEYS + ("pair", "path",
                                                                      "family", "root")}
        strata: Counter = Counter()
        for r in records:
            total += 1
            statuses[r["status"]] += 1
            if not is_admitted(r):
                continue
            admitted += 1
            f = features(suite, r, workloads)
            for k in by:
                v = f[k]
                by[k][" -> ".join(v) if k == "path" else str(v)] += 1
            strata["|".join(str(f[k]) for k in CENSUS_KEYS)] += 1
        out["suites"][suite] = {
            "obligations": total, "admitted": admitted,
            "by_status_all": dict(sorted(statuses.items())),
            "admitted_by": {k: dict(sorted(v.items())) for k, v in by.items()},
            "admitted_by_stratum": dict(sorted(strata.items())),
            "stratum_key": list(CENSUS_KEYS),
        }
    out["admitted_total"] = sum(s["admitted"] for s in out["suites"].values())
    return out


# --------------------------------------------------------------------------- strata

Pred = Callable[[dict], bool]


def _f(**want) -> Pred:
    def pred(f: dict) -> bool:
        for k, v in want.items():
            got = f[k]
            if callable(v):
                if not v(got):
                    return False
            elif isinstance(v, (set, frozenset, tuple)) and not isinstance(got, tuple):
                if got not in v:
                    return False
            elif got != v:
                return False
        return True
    return pred


def _neg(f: dict) -> bool:
    return "EXPECTED_NEGATIVE" in f["status"]


ATOMIC_FAMILIES = ("CAT", "CDC", "DELETE", "FORMAT", "MAINT", "MERGE", "META", "MIG", "NS",
                   "PART", "READ", "REF", "SCHEMA", "SNAP", "SORT", "STREAM", "TABLE",
                   "TYPE", "UPDATE", "VIEW", "WRITE")


def strata() -> list[tuple[str, str, Pred, int]]:
    """(suite, stratum name, predicate over `features`, quota). Order matters: a case
    is chosen for the first stratum that takes it and never chosen twice."""
    out: list[tuple[str, str, Pred, int]] = []
    # Atomic (40): every adopted family; statuses; both experimental lanes.
    for fam in ATOMIC_FAMILIES:
        out.append(("atomic", f"atomic:adopted:{fam}", _f(lane=ADOPTED, family=fam), 1))
    out += [
        ("atomic", "atomic:adopted:expected_negative",
         lambda f: f["lane"] == ADOPTED and _neg(f), 4),
        ("atomic", "atomic:adopted:probe", _f(lane=ADOPTED, status="ADMITTED_AS_PROBE"), 2),
        ("atomic", "atomic:adopted:prepared_fixture",
         _f(lane=ADOPTED, fixture_complexity="prepared"), 1),
        ("atomic", "atomic:main", _f(lane=MAIN), 6),
        ("atomic", "atomic:v4", _f(lane=V4), 6),
    ]
    # Stateful (20): every lane's multi-step tests; curated single-target histories.
    out += [
        ("stateful", "stateful:adopted:multi_step", _f(lane=ADOPTED, mode="stateful"), 4),
        ("stateful", "stateful:main:multi_step", _f(lane=MAIN, mode="stateful"), 2),
        ("stateful", "stateful:v4:multi_step", _f(lane=V4, mode="stateful"), 3),
        ("stateful", "stateful:adopted:expected_negative",
         lambda f: f["lane"] == ADOPTED and _neg(f), 2),
        ("stateful", "stateful:adopted:single_target", _f(lane=ADOPTED, mode="atomic"), 5),
        ("stateful", "stateful:main:single_target", _f(lane=MAIN, mode="atomic"), 2),
        ("stateful", "stateful:v4:single_target", _f(lane=V4, mode="atomic"), 2),
        ("stateful", "stateful:search_generated", _f(source="search"), 2),
    ]
    # Dynamic (40): every direction, both mixed orders, round trips, every session
    # lane and kind, both experimental lanes; multi-transition paths beyond 2.
    one = (lambda d: _f(lane=ADOPTED, kind="transition", session_mode="fresh",
                        path=(d,)))
    out += [
        ("dynamic", "dynamic:adopted:client_upgrade", one("client_upgrade"), 2),
        ("dynamic", "dynamic:adopted:client_rollback", one("client_rollback"), 2),
        ("dynamic", "dynamic:adopted:server_upgrade", one("server_upgrade"), 2),
        ("dynamic", "dynamic:adopted:server_rollback", one("server_rollback"), 2),
        ("dynamic", "dynamic:adopted:mixed_client_then_server",
         _f(lane=ADOPTED, kind="transition", path=lambda p: len(p) == 2
            and p[0].startswith("client") and p[1].startswith("server")), 2),
        ("dynamic", "dynamic:adopted:mixed_server_then_client",
         _f(lane=ADOPTED, kind="transition", path=lambda p: len(p) == 2
            and p[0].startswith("server") and p[1].startswith("client")), 2),
        ("dynamic", "dynamic:adopted:round_trip_client",
         _f(lane=ADOPTED, kind="transition",
            path=lambda p: set(p) == {"client_upgrade", "client_rollback"}), 2),
        ("dynamic", "dynamic:adopted:round_trip_server",
         _f(lane=ADOPTED, kind="transition",
            path=lambda p: set(p) == {"server_upgrade", "server_rollback"}), 2),
        ("dynamic", "dynamic:adopted:retained_1",
         _f(lane=ADOPTED, session_mode="retained", transitions=1), 2),
        ("dynamic", "dynamic:adopted:retained_2",
         _f(lane=ADOPTED, session_mode="retained", transitions=2), 2),
        ("dynamic", "dynamic:adopted:multi_actor", _f(lane=ADOPTED, kind="multi_actor"), 3),
        ("dynamic", "dynamic:adopted:restart_control",
         _f(lane=ADOPTED, kind="restart_control"), 2),
        ("dynamic", "dynamic:adopted:no_expected_negative",
         _f(lane=ADOPTED, status="ADMITTED"), 2),
        ("dynamic", "dynamic:main:transition_1", _f(lane=MAIN, kind="transition",
                                                    transitions=1), 2),
        ("dynamic", "dynamic:main:transition_2", _f(lane=MAIN, kind="transition",
                                                    transitions=2), 2),
        ("dynamic", "dynamic:main:retained", _f(lane=MAIN, session_mode="retained"), 1),
        ("dynamic", "dynamic:main:multi_actor", _f(lane=MAIN, kind="multi_actor"), 1),
        ("dynamic", "dynamic:main:restart_control", _f(lane=MAIN, kind="restart_control"), 1),
        ("dynamic", "dynamic:v4:transition", _f(lane=V4, kind="transition"), 2),
        ("dynamic", "dynamic:v4:retained", _f(lane=V4, session_mode="retained"), 1),
        ("dynamic", "dynamic:v4:multi_actor", _f(lane=V4, kind="multi_actor"), 1),
        ("dynamic", "dynamic:v4:restart_control", _f(lane=V4, kind="restart_control"), 1),
        ("dynamic", "dynamic:multi_transition_gt2", _f(transitions=lambda n: n > 2), 2),
    ]
    return out


#: Required benchmark content that is not a stratum of the frozen admitted suites
#: (guide section 3). Reported with the selection, never fabricated into it.
OUTSIDE_FROZEN_SUITES = {
    "failure/recovery scenarios": (
        "fault-injection controls (Step 9 `ICEBERG_COMPAT_FAULT` controls, gate9 failure "
        "semantics) are not manifest cases; P07 kill tests cover interruption"),
}


def _rank(seed: str, case_id: str) -> str:
    return hashlib.sha256((seed + case_id).encode()).hexdigest()


def _spread(pool: list[tuple[dict, dict]], seed: str, k: int, *, salt: str,
            used: Counter) -> list[tuple[dict, dict]]:
    """k picks, each from the (pair, format) cell least used so far *across the whole
    selection* (``used`` counts pairs, formats, clients and servers already chosen), ties
    broken by ``sha256(seed + salt + cell)``; inside a cell by ``sha256(seed + case_id)``.
    Deterministic for a given seed and frozen input."""
    cells: dict[tuple, list] = defaultdict(list)
    for item in pool:
        cells[(item[1]["pair"], item[1]["format"])].append(item)
    for v in cells.values():
        v.sort(key=lambda it: _rank(seed, it[0]["case_id"]))

    def load(cell):
        pair, fmt = cell
        client, server = pair.split(" x ")
        return (used[("pair", pair)] * 4 + used[("format", fmt)]
                + used[("client", client)] + used[("server", server)],
                _rank(seed + salt, repr(cell)))

    out: list = []
    while len(out) < k:
        live = [c for c in cells if cells[c]]
        if not live:
            break
        cell = min(live, key=load)
        item = cells[cell].pop(0)
        out.append(item)
        client, server = cell[0].split(" x ")
        used.update([("pair", cell[0]), ("format", cell[1]), ("client", client),
                     ("server", server)])
    return out


def select(frozen: FrozenSuite, *, seed: str = DEFAULT_SEED) -> dict:
    """The seeded stratified benchmark selection over admitted cases."""
    workloads = read_workloads(frozen.dynamic_dir)
    table = strata()
    pools: dict[str, list] = {name: [] for _, name, _, _ in table}
    sources = {"atomic": _jsonl(frozen.atomic), "stateful": _jsonl(frozen.stateful),
               "dynamic": iter_dynamic(frozen.dynamic_dir)}
    for suite, records in sources.items():
        mine = [(name, pred) for s, name, pred, _ in table if s == suite]
        for r in records:
            if not is_admitted(r):
                continue
            f = features(suite, r, workloads)
            for name, pred in mine:
                if pred(f):
                    pools[name].append((r, f))
    chosen: dict[str, dict] = {}
    strata_report = []
    used: dict[str, Counter] = defaultdict(Counter)  # per suite
    for suite, name, _, quota in table:
        available = [it for it in pools[name] if it[0]["case_id"] not in chosen]
        picks = _spread(available, seed, quota, salt=name, used=used[suite])
        for r, f in picks:
            chosen[r["case_id"]] = {
                "suite": suite, "case_id": r["case_id"],
                "candidate_id": r["candidate_id"], "stratum": name,
                "lane": f["lane"], "client": r["client"], "server": r["server"],
                "initial_format": r.get("initial_format"), "status": r["status"],
                "mode": f["mode"], "kind": f["kind"], "session_mode": f["session_mode"],
                "transitions": f["transitions"], "path": list(r.get("path") or ()),
                "family": f["family"], "length": f["length"],
                "fixture_complexity": f["fixture_complexity"], "root": f["root"],
                "operation_id": r.get("operation_id"),
            }
        strata_report.append({
            "suite": suite, "stratum": name, "quota": quota,
            "admitted_in_stratum": len(pools[name]), "selected": len(picks),
            "state": ("MISSING" if not pools[name] else
                      "SHORT" if len(picks) < quota else "OK"),
        })
    cases = list(chosen.values())
    return {
        "selection_version": SELECTION_VERSION, "seed": seed,
        "inputs": fingerprints(frozen),
        "counts": dict(Counter(c["suite"] for c in cases)),
        "total": len(cases),
        "strata": strata_report,
        "missing_strata": [s for s in strata_report if s["state"] == "MISSING"],
        "outside_frozen_suites": OUTSIDE_FROZEN_SUITES,
        "cases": cases,
    }


def selected_records(frozen: FrozenSuite, selection: dict) -> dict[str, dict]:
    """The full manifest records of a selection, keyed by case id (re-read from the
    frozen manifests; a missing case is an error, never skipped)."""
    want = {c["case_id"]: c["suite"] for c in selection["cases"]}
    out: dict[str, dict] = {}
    sources: dict[str, Iterable[dict]] = {
        "atomic": _jsonl(frozen.atomic), "stateful": _jsonl(frozen.stateful),
        "dynamic": iter_dynamic(frozen.dynamic_dir)}
    for suite in SUITES:
        if suite not in want.values():
            continue
        for r in sources[suite]:
            if want.get(r.get("case_id")) == suite:
                out[r["case_id"]] = r
    missing = sorted(set(want) - set(out))
    if missing:
        raise KeyError(f"selected cases not in the frozen manifests: {missing}")
    return out
