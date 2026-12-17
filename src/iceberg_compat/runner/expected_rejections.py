"""The adopted-format expected-rejection registry: ``spec/expected_rejections/``.

Phase 4 generalises the V4 registry (``v4/V4-expected-rejections.json``, decision D9,
ADR-0007) to every format and operation family. One file per family, named after the
inventory category in lower case (``merge.json`` holds ``MERGE.*`` operations). The
rules are the V4 rules, unchanged:

1. ``PASS_EXPECTED_REJECTION`` needs an entry here. Nothing else creates one: not a
   planner's KNOWN_UNSUPPORTED decision, not a structural negative variant, and never
   an observed failure.
2. Each entry has a basis independent of execution: ``spec_text``,
   ``explicit_guard_in_source`` (ref + path + line) or ``feature_audit``.
3. The expected exception type AND message must both match.
4. The registry counts only if it is committed at HEAD when the run starts. The run
   records HEAD, each file's sha256 and a combined sha256. If any file differs from
   HEAD, nothing is expected: every rejection is graded as unpredicted, which can only
   make a verdict less favourable.
5. Adding an entry never relabels an earlier result.

On top of the V4 loader's checks, every operation an entry scopes must exist in
``spec/phase1/operations.json`` and belong to the file's family, so an entry cannot
silently expect a rejection for an operation the inventory does not have.

The V4 registry is not moved here. Its path and sha256 are recorded in the committed
V4 ledger, and moving it would break that provenance.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path

from . import v4_verdicts as verdicts

REGISTRY_DIR = "spec/expected_rejections"
OPERATIONS_PATH = "spec/phase1/operations.json"
REQUIRED_TOP_LEVEL = ("registry", "family", "rules", "expectations")
REQUIRED_ENTRY = ("id", "feature", "scope", "expected_rejection", "basis", "registered")

#: The two forms an expected exception "type" may take (D15, user 2026-12-16):
#: a fully qualified Java class, or a Spark error class in brackets. spark-sql prints
#: an analysis/parse-time rejection as ``[ERROR_CLASS] message`` with no Java class,
#: so for those the error class IS the type. It is still matched exactly, together
#: with the message, and must rest on a source guard that raises it.
JAVA_CLASS = re.compile(r"[A-Za-z_$][\w$]*(\.[A-Za-z_$][\w$]*)+")
SPARK_ERROR_CLASS = re.compile(r"\[[A-Z][A-Z0-9_]*(\.[A-Z0-9_]+)*\]")


def _inventory(repo: Path) -> dict[str, str]:
    """operation_id -> category, from the inventory."""
    data = json.loads((repo / OPERATIONS_PATH).read_text())
    out = {op["operation_id"]: op["category"] for op in data}
    from ..planner import v4_variants  # Step 8: V4-R03 variants belong to a family too
    out.update(v4_variants.categories(repo))
    return out


def _table_formats(scope: dict, entry_id: str) -> tuple[int, ...] | None:
    value = scope.get("table_format", "any")
    if value in (None, "any"):
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return (value,)
    if isinstance(value, list) and value and all(
        isinstance(v, int) and not isinstance(v, bool) for v in value
    ):
        return tuple(sorted(set(value)))
    raise verdicts.RegistryError(
        f"{entry_id}: scope.table_format must be 'any', an int or a list of ints"
    )


def registry_files(repo: Path) -> list[Path]:
    directory = repo / REGISTRY_DIR
    if not directory.is_dir():
        return []
    return sorted(p for p in directory.glob("*.json") if p.is_file())


def load(repo: Path) -> verdicts.Registry:
    """Load and validate every family file. Raises ``RegistryError`` on any defect.

    Does not check git state; `load_for_run` does. A malformed registry is never
    treated as empty.
    """
    inventory = _inventory(repo)
    expectations: list[verdicts.Expectation] = []
    seen: dict[str, str] = {}
    digests: list[str] = []
    for path in registry_files(repo):
        rel = str(path.relative_to(repo))
        raw = path.read_bytes()
        digests.append(f"{rel}\0{hashlib.sha256(raw).hexdigest()}")
        data = json.loads(raw)
        for key in REQUIRED_TOP_LEVEL:
            if key not in data:
                raise verdicts.RegistryError(f"{rel}: lacks top-level {key!r}")
        family = data["family"]
        if path.stem != str(family).lower():
            raise verdicts.RegistryError(
                f"{rel}: file must be named after its family ({str(family).lower()}.json)"
            )
        for entry in data["expectations"] or []:
            entry_id = entry.get("id")
            for key in REQUIRED_ENTRY:
                if key not in entry:
                    raise verdicts.RegistryError(f"{rel}: {entry_id!r} lacks {key!r}")
            if entry_id in seen:
                raise verdicts.RegistryError(
                    f"duplicate expectation id {entry_id} ({seen[entry_id]}, {rel})"
                )
            seen[entry_id] = rel
            basis = entry["basis"]
            if basis.get("class") not in verdicts.ALLOWED_BASIS:
                raise verdicts.RegistryError(
                    f"{entry_id}: basis class {basis.get('class')!r} is not independent "
                    f"of execution; allowed: {sorted(verdicts.ALLOWED_BASIS)}"
                )
            if basis["class"] == "explicit_guard_in_source" and not (
                basis.get("ref") and basis.get("path") and basis.get("line")
            ):
                raise verdicts.RegistryError(
                    f"{entry_id}: a source guard needs ref, path and line"
                )
            rejection = entry["expected_rejection"]
            if not rejection.get("exception") or not rejection.get("message"):
                raise verdicts.RegistryError(
                    f"{entry_id}: expected exception and message required"
                )
            exception = rejection["exception"]
            if SPARK_ERROR_CLASS.fullmatch(exception):
                if basis["class"] != "explicit_guard_in_source":
                    raise verdicts.RegistryError(
                        f"{entry_id}: a Spark error-class type ({exception}) needs an "
                        "explicit_guard_in_source basis that raises it (D15)"
                    )
            elif not JAVA_CLASS.fullmatch(exception):
                raise verdicts.RegistryError(
                    f"{entry_id}: exception {exception!r} is neither a fully qualified "
                    "Java class nor a bracketed Spark error class (D15)"
                )
            scope = entry["scope"]
            operations = tuple(scope.get("operations") or ())
            if not operations:
                raise verdicts.RegistryError(f"{entry_id}: scope.operations is empty")
            for operation in operations:
                if operation not in inventory:
                    raise verdicts.RegistryError(
                        f"{entry_id}: {operation} is not in {OPERATIONS_PATH}"
                    )
                if inventory[operation] != family:
                    raise verdicts.RegistryError(
                        f"{entry_id}: {operation} is category {inventory[operation]}, "
                        f"not this file's family {family}"
                    )
            if not isinstance(entry["registered"], dict) or entry["registered"].get(
                "origin"
            ) not in ("pre_observation", "post_observation"):
                raise verdicts.RegistryError(
                    f"{entry_id}: registered.origin must be pre_observation or "
                    "post_observation, disclosed honestly"
                )
            expectations.append(
                verdicts.Expectation(
                    id=entry_id,
                    feature=entry["feature"],
                    client=scope.get("client", "any"),
                    server=scope.get("server", "any"),
                    operations=operations,
                    exception=rejection["exception"],
                    message=rejection["message"],
                    basis_class=basis["class"],
                    basis=basis,
                    registered=entry["registered"],
                    table_formats=_table_formats(scope, entry_id),
                    source=rel,
                    args=(tuple(sorted((scope.get("args") or {}).items()))
                          if scope.get("args") else None),
                )
            )
    combined = (
        hashlib.sha256("\n".join(digests).encode()).hexdigest() if digests else None
    )
    return verdicts.Registry(expectations=expectations, sha256=combined, path=REGISTRY_DIR)


def provenance(repo: Path) -> dict:
    """Was every registry file committed at HEAD when this run started?"""

    def git(*args: str) -> str | None:
        completed = subprocess.run(
            ["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30,
        )
        return completed.stdout.strip() if completed.returncode == 0 else None

    head = git("rev-parse", "HEAD")
    dirty = git("status", "--porcelain", "--untracked-files=all", "--", REGISTRY_DIR)
    tracked = set((git("ls-files", "--", REGISTRY_DIR) or "").splitlines())
    files = [str(p.relative_to(repo)) for p in registry_files(repo)]
    committed = (
        bool(head) and dirty == "" and all(f in tracked for f in files)
    )
    return {
        "git_head_at_run_start": head,
        "registry_path": REGISTRY_DIR,
        "registry_committed_at_head": committed,
        "files": {
            f: hashlib.sha256((repo / f).read_bytes()).hexdigest() for f in files
        },
    }


def load_for_run(repo: Path) -> tuple[verdicts.Registry, dict]:
    """The registry a run may grade against, and the provenance it records.

    An uncommitted registry yields an EMPTY registry, never a partial one.
    """
    record = provenance(repo)
    registry = load(repo)  # validate even when unused: a defect must surface
    if not record["registry_committed_at_head"]:
        registry = verdicts.Registry(expectations=[], sha256=None, path=REGISTRY_DIR)
    record["registry_sha256"] = registry.sha256
    record["expectations_loaded"] = [e.id for e in registry.expectations]
    return registry, record
