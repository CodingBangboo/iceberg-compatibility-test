"""Typed release-pin objects.

Field names follow the pseudocode contract in
``handover/IMPLEMENTATION_HANDOVER.md`` section 3. Supporting dependencies live in
``dependency_lock``; they are pinned, never treated as independent version axes
(``scope.json#/system_under_test``).

This module must not import from ``iceberg_compat.services`` -- the dependency
boundary in handover section 2 requires that the model stay free of provisioning
concerns.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from enum import Enum


class Status(str, Enum):
    """Canonical statuses.

    The blocked/not-run values are copied verbatim from
    ``phase2/correctness_verdicts.json#/separate_ledger_statuses``. New status
    names must never be invented here; the research package owns this vocabulary.
    """

    RESOLVED = "RESOLVED"
    BLOCKED_ARTIFACT = "BLOCKED_ARTIFACT"
    BLOCKED_CAPABILITY_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
    BLOCKED_FIXTURE = "BLOCKED_FIXTURE"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    NOT_RUN = "NOT_RUN"


#: Statuses that are reported in the coverage ledger and are never a pass.
LEDGER_ONLY_STATUSES = frozenset(
    {
        Status.BLOCKED_ARTIFACT,
        Status.BLOCKED_CAPABILITY_UNKNOWN,
        Status.BLOCKED_FIXTURE,
        Status.NOT_APPLICABLE,
        Status.NOT_RUN,
    }
)


class Role(str, Enum):
    CLIENT = "iceberg_client_release"
    SERVER = "iceberg_catalog_server_release"


@dataclass(frozen=True)
class Artifact:
    """One resolved file, identified by a hash we computed or the registry published."""

    coordinate: str
    url: str
    sha512: str | None = None
    sha256: str | None = None
    sha1: str | None = None
    bytes: int | None = None
    #: Which checksum the upstream repository actually published and we verified
    #: against. Maven Central publishes sha512/sha256/sha1 for Iceberg but only
    #: sha1/md5 for some older artifacts, so this is recorded rather than assumed.
    verified_with: str | None = None

    def strongest(self) -> tuple[str, str] | None:
        for name in ("sha512", "sha256", "sha1"):
            value = getattr(self, name)
            if value:
                return name, value
        return None


@dataclass(frozen=True)
class ReleasePin:
    """An exact, immutable binding of one version axis."""

    role: Role
    iceberg_version: str
    status: Status
    #: Container image reference including digest, e.g. ``repo@sha256:...``.
    image_ref: str | None = None
    image_digest: str | None = None
    #: Git tag/commit the artifact was built from, when we build it ourselves.
    source_tag: str | None = None
    source_commit: str | None = None
    artifacts: tuple[Artifact, ...] = ()
    engine_version: str | None = None
    scala_abi: str | None = None
    java_version: str | None = None
    platform: str | None = None
    dependency_lock: dict[str, str] = field(default_factory=dict)
    #: Populated only when ``status`` is one of LEDGER_ONLY_STATUSES.
    blocker_reason: str | None = None
    blocker_evidence: dict[str, object] = field(default_factory=dict)
    gap_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        blocked = self.status in LEDGER_ONLY_STATUSES
        if blocked and not self.blocker_reason:
            raise ValueError(
                f"{self.role.value} {self.iceberg_version}: status {self.status.value} "
                "requires a blocker_reason -- a blocked pin must carry its evidence"
            )
        if not blocked and self.blocker_reason:
            raise ValueError(
                f"{self.role.value} {self.iceberg_version}: a RESOLVED pin must not "
                "carry a blocker_reason"
            )
        if self.status is Status.RESOLVED and not (self.image_ref or self.artifacts):
            raise ValueError(
                f"{self.role.value} {self.iceberg_version}: RESOLVED requires a digest-"
                "pinned image or at least one hashed artifact"
            )

    @property
    def is_executable(self) -> bool:
        """True only for a fully resolved pin. Never true for a blocked pin."""
        return self.status is Status.RESOLVED


def _plain(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def canonical_json(payload: object) -> str:
    """Deterministic JSON: sorted keys, compact separators, no timestamps.

    This is the serialisation that stable case IDs will later be hashed from
    (``GENERATION_ALGORITHM.md`` "Constraint and identity contract"), so byte
    stability for identical inputs is a requirement, not a nicety.
    """
    return json.dumps(_plain(payload), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def pin_to_dict(pin: ReleasePin) -> dict[str, object]:
    return _plain(asdict(pin))  # type: ignore[return-value]
