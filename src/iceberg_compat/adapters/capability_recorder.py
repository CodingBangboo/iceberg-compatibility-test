"""Record measured capability from atomic execution evidence (D11, A-P4-1).

``iceberg-compat capability-record --run <id>`` reads
``artifacts/<id>/execution/*.json`` (written by ``iceberg-compat execute``) and turns
qualifying atomic probes into ``spec/capability/<family>.json`` entries. It is
deterministic: the same run and the same files always give the same bytes, and a
second invocation records nothing new.

It writes **SUPPORTED only**, and only when every one of these holds for a result
file (each failure is reported as a skip with its reason, never silently):

* the case is atomic: ``mode == "atomic"`` and exactly one step, an operation (no
  transition, no second operation);
* the case and the step are ``PASS_SUPPORTED`` and the independent data oracle
  matched (``comparison.match is True``);
* the root fixture was prepared;
* the catalog saw a request for it (``request_observed_at_server``): a step the
  client settled locally is not evidence about the server;
* it is not a mutation run (``mutation_test`` is recorded and ``False``);
* it was graded against an expected-rejection registry committed at HEAD
  (``expectation_registry.registry_committed_at_head is True``) and planned from
  capability evidence committed at HEAD (``capability_evidence.committed_at_head``).
  Results that do not record either (Phase 3 artifacts) are skipped.

Each entry is keyed fully: operation, client pin, server pin and table format, with
``evidence.basis = measured`` and ``evidence.run`` = the result file's
``artifacts/...`` path, plus its sha256.

It never records a rejection. KNOWN_UNSUPPORTED needs a reviewed basis, and an
observed explicit "unsupported" that nobody predicted stays
``BLOCKED_CAPABILITY_UNKNOWN`` (D9); a client-local rejection in particular says
nothing about the server. Such files are skipped with their reason.

It refuses (``RecorderError``, nothing written) to record over a conflicting
entry: an existing entry with the same key, or a broader key covering it, whose
capability is not SUPPORTED. An identical SUPPORTED key is reported as already
recorded and left untouched. After writing, the files are re-validated with
`capability.load`; on any defect the originals are restored.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from . import capability

PASS_SUPPORTED = "PASS_SUPPORTED"
KEY_FIELDS = ("operation_id", "client", "server", "table_format")


class RecorderError(Exception):
    """The run cannot be recorded as asked. Nothing was written."""


def _skip(name: str, reason: str) -> dict:
    return {"file": name, "reason": reason}


def candidate_entry(payload: dict, name: str, run_id: str, digest: str,
                    run_path: str | None = None) -> dict | str:
    """The entry one result file supports, or the reason it supports none."""
    if payload.get("mode") != "atomic":
        return f"not an atomic case (mode={payload.get('mode')!r}); only atomic probes record"
    steps = payload.get("steps") or []
    if len(steps) != 1 or steps[0].get("kind") != "operation":
        return f"not a single-operation case ({len(steps)} steps); only atomic probes record"
    if payload.get("mutation_test") is not False:
        return "mutation run, or mutation status not recorded"
    registry = payload.get("expectation_registry") or {}
    if registry.get("registry_committed_at_head") is not True:
        return ("graded against an expected-rejection registry not committed at HEAD "
                "(or not recorded)")
    evidence_record = payload.get("capability_evidence") or {}
    if evidence_record.get("committed_at_head") is not True:
        return "capability evidence not committed at HEAD when planned (or not recorded)"
    step = steps[0]
    request = step.get("request_evidence") or {}
    if step.get("verdict") != PASS_SUPPORTED or payload.get("verdict") != PASS_SUPPORTED:
        if step.get("verdict") != PASS_SUPPORTED and not request.get(
                "request_observed_at_server"):
            return (f"step verdict {step.get('verdict')}: client-local outcome, never "
                    "server evidence; the recorder writes SUPPORTED only")
        return (f"verdict {step.get('verdict')}/{payload.get('verdict')}: the recorder "
                "writes SUPPORTED only from PASS_SUPPORTED")
    if (step.get("comparison") or {}).get("match") is not True:
        return "no independent data-oracle match recorded"
    if not request.get("request_observed_at_server"):
        return "no catalog request observed: a client-local step is not server evidence"
    if (payload.get("root_preparation") or {}).get("prepared") is not True:
        return "root fixture not recorded as prepared"
    operation = (step.get("grading") or {}).get("operation")
    client, server = payload.get("client"), payload.get("server")
    # RL-0069: the format at the operation (a fixture may have upgraded the table, e.g.
    # FORMAT.v2_delete_after_upgrade runs at V2 in its V1 cell); older results lack it.
    graded_format = (step.get("grading") or {}).get("table_format")
    table_format = graded_format if isinstance(graded_format, int) else payload.get("initial_format")
    if not operation or not client or not server or not isinstance(table_format, int):
        return "operation, client, server or format missing from the result"
    run_path = run_path or f"artifacts/{run_id}/execution/{name}"
    # RL-0069: a format-independent operation (namespaces, views, catalog config) is
    # not reached by the table format; its atomic cell is N/A and runs on a V2 fixture
    # only because a table must exist. Record it for any format.
    from ..planner.operations import Registry
    adapter = Registry([operation]).get(operation)
    if adapter is not None and getattr(adapter, "format_independent", False):
        table_format = None
    return {
        "key": {"operation_id": operation, "client": client, "server": server,
                "table_format": table_format},
        "capability": "SUPPORTED",
        "reason": (f"PASS_SUPPORTED atomic probe {step.get('label')} on client {client} x "
                   f"server {server} at {'any format' if table_format is None else f'V{table_format}'}: data oracle matched and the "
                   "catalog saw the request"),
        "evidence": {
            "basis": "measured",
            "run": run_path,
            "result_sha256": digest,
            "candidate_id": payload.get("candidate_id"),
            "case_id": payload.get("case_id"),
            "verdict": PASS_SUPPORTED,
        },
    }


def _run_relative(path: Path, artifacts: Path, run_id: str) -> Path:
    """``path`` relative to the artifacts directory. A worker running from another
    worktree records its evidence under that worktree's path (often a symlink to the
    same artifacts directory), so the path is located by its ``run_id`` component."""
    for candidate, root in ((path, artifacts), (path.resolve(), artifacts.resolve())):
        try:
            return candidate.relative_to(root)
        except ValueError:
            pass
    parts = path.parts
    if run_id in parts:
        return Path(*parts[parts.index(run_id):])
    raise RecorderError(f"{path} is not evidence of run {run_id} under {artifacts}")


def _result_files(artifacts: Path, run_id: str) -> list[tuple[Path, str]] | None:
    """The result files of a run: ``execution/*.json`` of an ``execute``-style run, or,
    for a checkpointed Phase 4.5 ``bench run`` (``run.db``), the evidence of each case's
    TERMINAL attempt only (an interrupted or quarantined attempt is never evidence);
    its digest must still match the one committed in the store."""
    base = artifacts / run_id
    if (base / "execution").is_dir():
        return [(p, f"artifacts/{run_id}/execution/{p.name}")
                for p in sorted((base / "execution").glob("*.json"))]
    if not (base / "run.db").is_file():
        return None
    from ..runner import checkpoint

    store = checkpoint.Store(base / "run.db")
    try:
        changed = store.verify_terminal()
        if changed:
            raise RecorderError(f"terminal evidence changed since commit: {changed}")
        out = []
        for rec in store.terminal_records():
            path = Path(rec["evidence"])
            rel = _run_relative(path, artifacts, run_id) if path.is_absolute() else path
            out.append((artifacts / rel if path.is_absolute() else path, f"artifacts/{rel}"))
        return sorted(out, key=lambda x: x[1])
    finally:
        store.close()


def _key(entry: dict) -> tuple:
    key = entry.get("key") or {}
    return tuple(key.get(f) for f in KEY_FIELDS)


def _covers(broad: tuple, specific: tuple) -> bool:
    return broad[0] == specific[0] and all(
        b is None or b == s for b, s in zip(broad[1:], specific[1:]))


def _sort_key(entry: dict) -> tuple:
    return tuple("" if v is None else str(v) for v in _key(entry))


def record_run(repo: Path, artifacts: Path, run_id: str, *, write: bool = True) -> dict:
    """Record every qualifying atomic probe of ``run_id``. See the module docstring."""
    directory = Path(artifacts) / run_id / "execution"
    sources = _result_files(Path(artifacts), run_id)
    if sources is None:
        raise RecorderError(f"{directory} does not exist (expected `iceberg-compat execute` "
                            "output, or a checkpointed `bench run` with run.db)")
    operations = json.loads((repo / "spec/phase1/operations.json").read_text())
    category = {o["operation_id"]: o["category"] for o in operations}
    from ..planner import v4_variants  # V4-R03 variants are recorded in their family file
    category.update(v4_variants.categories(repo))
    try:
        capability.load(repo)  # the existing files must be valid before anything is added
    except capability.CapabilityFileError as exc:
        raise RecorderError(f"existing evidence is malformed: {exc}") from exc

    skipped: list[dict] = []
    candidates: list[tuple[str, dict]] = []
    from ..reports.matrix import invalidated_paths  # RL-0102: never evidence

    invalidated = invalidated_paths(repo)
    for path, run_path in sources:
        if run_path in invalidated:
            skipped.append(_skip(path.name, f"invalidated: {invalidated[run_path]}"))
            continue
        raw = path.read_bytes()
        try:
            payload = json.loads(raw)
        except ValueError as exc:
            raise RecorderError(f"{path.name}: unreadable JSON ({exc})") from exc
        outcome = candidate_entry(payload, path.name, run_id, hashlib.sha256(raw).hexdigest(),
                                  run_path=run_path)
        if isinstance(outcome, str):
            skipped.append(_skip(path.name, outcome))
        else:
            candidates.append((path.name, outcome))

    files: dict[Path, dict] = {}
    recorded: list[dict] = []
    already: list[dict] = []
    seen: set[tuple] = set()
    for name, entry in candidates:
        key = _key(entry)
        family = category.get(key[0])
        if family is None:
            raise RecorderError(f"{name}: {key[0]} is not an inventory operation")
        target = repo / capability.CAPABILITY_DIR / f"{family.lower()}.json"
        if target not in files:
            if not target.is_file():
                raise RecorderError(f"{target.relative_to(repo)} does not exist")
            files[target] = json.loads(target.read_text())
        data = files[target]
        if key in seen:
            already.append({"file": name, "key": dict(entry["key"]), "note": "same run"})
            continue
        seen.add(key)
        duplicate = False
        for existing in data["entries"]:
            existing_key = _key(existing)
            if existing_key == key or _covers(existing_key, key):
                if existing.get("capability") != "SUPPORTED":
                    raise RecorderError(
                        f"{name}: measured SUPPORTED for {dict(entry['key'])} conflicts with "
                        f"existing {existing.get('capability')} entry {existing.get('key')} "
                        f"in {target.relative_to(repo)}; resolve it by review, the recorder "
                        "never overwrites")
                if existing_key == key:
                    duplicate = True
        if duplicate:
            already.append({"file": name, "key": dict(entry["key"])})
            continue
        data["entries"].append(entry)
        recorded.append({"file": str(target.relative_to(repo)), "key": dict(entry["key"]),
                         "run": entry["evidence"]["run"]})

    if write and recorded:
        originals = {path: path.read_bytes() for path in files}
        try:
            for path, data in files.items():
                data["entries"] = sorted(data["entries"], key=_sort_key)
                path.write_text(json.dumps(data, indent=2) + "\n")
            capability.load(repo)
        except Exception as exc:
            for path, content in originals.items():
                path.write_bytes(content)
            raise RecorderError(f"recorded entries failed validation, restored: {exc}") from exc
    return {"recorded": recorded, "already_recorded": already, "skipped": skipped}
