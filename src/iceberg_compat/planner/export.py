"""Deterministic standalone plan export (D20), shared by the Atomic, Stateful and
Dynamic suites.

A manifest line identifies an obligation; an export record *is* the test: everything
the executor needs and everything a reviewer needs to see what will be asserted,
written out from the same adapters and models the executor uses:

* version bindings: client and server release, and their resolved pins;
* the fixture: root (with its SQL), recipe setup steps (with their SQL), and any
  runtime fixture an adapter produces and validates before the step;
* ordered steps: operation and parameters, compiled SQL (runtime identities left as
  ``{{placeholders}}`` the executor binds from the validated fixture), the expected
  outcome, the expected modelled state after the step, and every assertion the
  executor will apply;
* transitions, where the plan has them: component, direction, pins, session policy
  and the persistence checks required before the next mutation.

Materialisation is separate from execution admission. A blocked test that is fully
specified is exported with ``executable: false`` and its blocking reason; an
obligation for which no test can exist is exported with ``test: null`` and its
reason. Nothing here runs anything, and the export never decides admission.

Determinism: records are canonical JSON (sorted keys, no timestamps, no host paths),
streamed in the suite's own order; the export's sha256 is over those lines.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Iterable, Iterator

from ..model.pins import canonical_json
from .operations import Registry
from .state import PlanningState

EXPORT_VERSION = "plan-export/1"

#: Statuses a step can have, mapped to what the step is expected to do once run.
_OUTCOME_BY_STEP_STATUS = {
    "ADMITTED": "success",
    "EXPECTED_NEGATIVE": "expected_rejection",
    "ADMITTED_AS_PROBE": "probe",
    "BLOCKED_PENDING_ATOMIC_EVIDENCE": "success",
}

_PLACEHOLDER = re.compile(r"\{\{([^}]+)\}\}")


class _SymbolicIds(dict):
    """Runtime snapshot ids as placeholders: ``ids['s1'] -> '{{id:s1}}'``."""

    def __missing__(self, key):
        return "{{id:" + str(key) + "}}"

    def __bool__(self) -> bool:  # adapters write ``runtime.get("ids") or {}``
        return True


def _symbolic_runtime() -> dict:
    return {"ids": _SymbolicIds(), "rows_at": {}, "symbolic": True}


def _name(fn) -> str:
    qual = getattr(fn, "__qualname__", None) or getattr(fn, "__name__", None) or repr(fn)
    return qual.replace(".<locals>", "")


def _jsonable(value):
    """Canonicalise model values (sets, tuples, dataclasses) for the export."""
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_jsonable(v) for v in value), key=canonical_json)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def model_summary(state: PlanningState | None, *, max_rows: int = 200) -> dict | None:
    """The modelled table after a step: what the oracles compare against."""
    if state is None:
        return None
    table = state.table
    out = {
        "namespace": state.namespace,
        "table": state.table_name,
        "table_exists": bool(table.exists),
        "namespace_exists": bool(getattr(table, "namespace_exists", False)),
        "format_version": table.format_version,
    }
    if table.exists:
        rows = sorted((canonical_json(_jsonable(r)) for r in table.rows.as_dicts()))
        out.update({
            "schema": [{"id": f.field_id, "name": f.name, "type": f.type,
                        "required": f.required} for f in table.schema.fields],
            "partition_spec": [list(f) for f in table.partition_spec.fields],
            "row_count": len(rows),
            "rows": [json.loads(r) for r in rows[:max_rows]],
            "rows_truncated": len(rows) > max_rows,
            "snapshot_count": len(table.snapshot_history),
        })
    return out


def _compile(adapter, state: PlanningState, args: dict) -> dict:
    """Compiled SQL for a step, with runtime identities as placeholders."""
    surface = "dataframe" if getattr(getattr(adapter, "spec", None), "dataframe", False) \
        else "spark-sql"
    runtime_fixture = getattr(adapter, "prepare_runtime", None) is not None
    try:
        statements = adapter.compile(state, dict(args), "A")
    except Exception as first:  # runtime-bound statements need symbolic identities
        try:
            statements = adapter.compile(state, dict(args, _runtime=_symbolic_runtime()), "A")
        except Exception as second:
            return {
                "surface": surface,
                "sql": None,
                "sql_deferred": (
                    "computed at run time from values the validated fixture records "
                    f"({type(first).__name__}: {first}; symbolic compile: "
                    f"{type(second).__name__}: {second})"),
                "runtime_bindings": [],
                "runtime_prepared": runtime_fixture,
            }
    text = "\n".join(statements)
    return {
        "surface": surface,
        "sql": list(statements),
        "runtime_bindings": sorted(set(_PLACEHOLDER.findall(text))),
        "runtime_prepared": runtime_fixture,
    }


def _fixture_name(adapter, args: dict) -> str | None:
    chooser = getattr(adapter, "_fixture", None)  # binding-dependent fixture (D20)
    if callable(chooser):
        try:
            return str(chooser(args).name)
        except Exception:
            pass
    fixture = getattr(getattr(adapter, "spec", None), "fixture", None)
    if fixture is not None:
        return str(getattr(fixture, "name", fixture))
    if "fixture" in args:
        return str(args["fixture"])
    return None


def assertions(adapter, before: PlanningState, success: PlanningState | None,
               args: dict, outcome: str, *, inventory: dict | None = None,
               rejection_registry: dict | None = None) -> list[dict]:
    """Every assertion the executor applies to this step (runner/execute.py order)."""
    out: list[dict] = []
    op = adapter.operation_id
    if outcome in ("expected_rejection", "probe"):
        out.append({"kind": "safe_rejection",
                    "name": "GLOBAL.NO_COMMIT_ON_REJECTION",
                    "detail": "commit state captured before the attempt (catalog row, "
                              "metadata.json, object listing) must be unchanged"})
        ids = sorted((rejection_registry or {}).get(op, ()))
        out.append({"kind": "expected_rejection_registry",
                    "name": "spec/expected_rejections",
                    "detail": {"matching_entries": ids,
                               "rule": "exception type AND message must match an entry "
                                       "committed at HEAD; otherwise BLOCKED, never a pass"}})
        checks = getattr(getattr(adapter, "spec", None), "reject_checks", ()) or ()
        for check in checks:
            out.append({"kind": "adapter_rejection_check", "name": _name(check)})
        if getattr(adapter, "verify_rejection", None) is not None and not checks:
            out.append({"kind": "adapter_rejection_check",
                        "name": f"{type(adapter).__name__}.verify_rejection"})
    if outcome in ("success", "probe") and success is not None:
        spec = getattr(adapter, "spec", None)
        if getattr(adapter, "observe_success", None) is not None:
            oracles = getattr(spec, "oracles", None)
            if oracles:
                for oracle in oracles:
                    out.append({"kind": "adapter_oracle", "name": _name(oracle)})
            else:
                out.append({"kind": "adapter_oracle",
                            "name": f"{type(adapter).__name__}.observe_success"})
        else:
            out.append({"kind": "row_model",
                        "name": "independently modelled rows vs fresh read-back",
                        "detail": {"row_count": len(success.table.rows.as_dicts())
                                   if success.table.exists else 0}})
        hook = getattr(adapter, "metadata_expectation", None)
        if hook is not None:
            try:
                facts = _jsonable(hook(before, success, args))
            except Exception as exc:  # reported, never hidden
                facts = {"error": f"{type(exc).__name__}: {exc}"}
            out.append({"kind": "metadata_oracle", "name": "metadata_expectation",
                        "detail": facts})
        if getattr(adapter, "verify_runtime", None) is not None:
            out.append({"kind": "state_oracle",
                        "name": f"{type(adapter).__name__}.verify_runtime"})
        if getattr(adapter, "verify_success", None) is not None:
            out.append({"kind": "state_oracle",
                        "name": f"{type(adapter).__name__}.verify_success"})
    if inventory:
        for text in inventory.get("assertions") or ():
            out.append({"kind": "inventory_assertion", "name": text})
    out.append({"kind": "request_boundary",
                "name": "REST requests correlated to the step",
                "detail": "a client-local rejection or no request never establishes "
                          "server behaviour"})
    return out


def operation_step(registry: Registry, state: PlanningState, action, *, index: int,
                   role: str, step_status: str | None, reason: str = "",
                   inventory: dict | None = None, rejection_registry: dict | None = None
                   ) -> tuple[dict, PlanningState]:
    """One exported operation step and the modelled state after it."""
    adapter = registry.get(action.operation_id)
    args = dict(action.args)
    outcome = _OUTCOME_BY_STEP_STATUS.get(step_status or "ADMITTED", "not_run")
    negative = (adapter is not None
                and adapter.structural_precondition(state, args).is_expected_negative)
    if negative and outcome == "success":
        # A structural negative is a safe rejection whatever its admission status.
        outcome = "expected_rejection"
    if adapter is None:
        return ({"index": index, "kind": "operation", "role": role,
                 "operation_id": action.operation_id, "args": _jsonable(args),
                 "status": step_status, "reason": reason, "adapter": None}, state)
    success = adapter.expected_effect(state, args, "success")
    success_state = success.state if (success.state is not None
                                      and not success.is_unknown) else None
    if outcome == "not_run":
        # Blocked or unreached in admission: the test still states what it asserts
        # once admitted. The admission status is kept separately in ``status``.
        outcome = ("expected_rejection" if negative
                   else "success" if success_state is not None else "unspecified")
    rejection = adapter.expected_effect(state, args, "expected_rejection").state
    after = {"success": success_state, "probe": success_state,
             "expected_rejection": rejection}.get(outcome, success_state)
    step = {
        "index": index,
        "kind": "operation",
        "role": role,
        "operation_id": action.operation_id,
        "args": _jsonable(args),
        "adapter": type(adapter).__name__,
        "status": step_status,
        "reason": reason,
        "expected_outcome": outcome,
        "runtime_fixture": _fixture_name(adapter, args)
        if getattr(adapter, "prepare_runtime", None) is not None else None,
        **_compile(adapter, state, args),
        "expected_state": model_summary(after),
        "success_model": success_state is not None,
        "assertions": assertions(adapter, state, success_state, args, outcome,
                                 inventory=inventory, rejection_registry=rejection_registry),
    }
    return step, (after if after is not None else state)


def transition_step(transition, *, index: int, step_status: str | None,
                    verification: Iterable[dict] = ()) -> dict:
    """Transition instructions, as `runner/transitions.py` carries them out."""
    client = transition.component == "client"
    return {
        "index": index,
        "kind": "transition",
        "status": step_status,
        "label": transition.describe(),
        "component": transition.component,
        "direction": transition.direction,
        "adjacent": bool(getattr(transition, "adjacent", True)),
        "from_pin": transition.from_pin,
        "to_pin": transition.to_pin,
        "instructions": {
            "replace": ("client classpath: a new client process and session"
                        if client else "server container image; the client process is "
                        "retained (retained-session lane), with a fresh-session control"),
            "preserve": ["catalog database volume", "warehouse volume", "table UUID",
                         "table format (never changed by a binary replacement)"],
            "forbidden": ["restoring a database or warehouse snapshot (that is disaster "
                          "recovery, not downgrade compatibility)"],
            "guard": ("rollback: isolated guard; an older database or warehouse is never "
                      "restored" if transition.direction.endswith("rollback") else None),
            "verify_before_next_mutation": [dict(v) for v in verification],
        },
    }


def schedule_steps(registry: Registry, root: PlanningState, schedule, step_decisions,
                   *, inventory_by_op: dict | None = None,
                   rejection_registry: dict | None = None,
                   verification_points: Iterable[dict] = ()) -> list[dict]:
    """Export an admitted-or-not stateful/dynamic schedule, step by step."""
    decisions = {d["index"]: d for d in step_decisions}
    points: dict[int, list[dict]] = {}
    for p in verification_points:
        points.setdefault(p.get("after_step"), []).append(p)
    state, out = root, []
    for index, (kind, item) in enumerate(schedule, start=1):
        d = decisions.get(index, {})
        if kind == "transition":
            out.append(transition_step(item, index=index, step_status=d.get("status"),
                                       verification=points.get(index, ())))
            continue
        step, state = operation_step(
            registry, state, item, index=index, role="workload",
            step_status=d.get("status"), reason=d.get("reason", ""),
            inventory=(inventory_by_op or {}).get(item.operation_id),
            rejection_registry=rejection_registry)
        out.append(step)
    return out


def rejection_index(repo: Path) -> dict[str, list[str]]:
    """Expected-rejection registry entry ids by operation (static listing)."""
    out: dict[str, list[str]] = {}
    for path in sorted((repo / "spec" / "expected_rejections").glob("*.json")):
        data = json.loads(path.read_text())
        for entry in data.get("expectations") or []:
            for op in (entry.get("scope") or {}).get("operations") or []:
                out.setdefault(op, []).append(entry["id"])
    return out


def inventory_index(repo: Path) -> dict[str, dict]:
    """Per operation, the inventory's own target assertions (traceability)."""
    ops = json.loads((repo / "spec" / "phase1" / "operations.json").read_text())
    from . import v4_variants  # Step 8: the V4-R03 variants carry their own assertions
    ops = ops + [{"operation_id": e["operation_id"], "expected": e["expected"]}
                 for e in v4_variants.load(repo) if e.get("expected")]
    return {o["operation_id"]: {"assertions": [a for a in o["expected"]["assertions"]],
                                "expected_when_supported": o["expected"].get("when_supported")}
            for o in ops}


def write(records: Iterable[dict], path: Path) -> tuple[str, int]:
    """Stream canonical JSON lines; return (sha256, lines)."""
    digest = hashlib.sha256()
    n = 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        for record in records:
            line = (canonical_json(record) + "\n").encode()
            digest.update(line)
            handle.write(line)
            n += 1
    return digest.hexdigest(), n


def checksum(records: Iterable[dict]) -> tuple[str, int]:
    digest = hashlib.sha256()
    n = 0
    for record in records:
        digest.update((canonical_json(record) + "\n").encode())
        n += 1
    return digest.hexdigest(), n


def read(path: Path) -> Iterator[dict]:
    with path.open() as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)
