"""Catalog-side observations, read over REST rather than through Spark.

Independent of the engine under test: the catalog is asked directly what it holds,
so a Spark read cannot mask a catalog-side loss. Used for the durability oracle,
where "the table is still there" must be established without the client's cache
(handover section 4D: the verifier uses an independent model plus catalog metadata).

This is not a REST conformance suite -- `scope.json` puts that out of scope. It only
reads what the durability and identity assertions need.
"""

from __future__ import annotations

import http.client
import json
import urllib.error
import urllib.parse
import urllib.request

_TIMEOUT = 30


class CatalogError(Exception):
    """A catalog read failed. Carries the HTTP status when there was one."""

    def __init__(self, path: str, detail: str, status: int | None = None) -> None:
        super().__init__(f"{path}: {detail}")
        self.path = path
        self.detail = detail
        self.status = status


def _get(rest_url: str, path: str) -> dict:
    url = f"{rest_url.rstrip('/')}/v1/{path.lstrip('/')}"
    try:
        with urllib.request.urlopen(url, timeout=_TIMEOUT) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise CatalogError(path, f"HTTP {exc.code}", exc.code) from exc
    except urllib.error.URLError as exc:
        raise CatalogError(path, f"unreachable: {exc.reason}") from exc
    except (TimeoutError, ConnectionError, http.client.HTTPException) as exc:
        # Phase 4.5 (RL-0130): a timeout while READING the response is a bare
        # TimeoutError, not a URLError; it escaped every caller and crashed the case
        # without evidence. MEASURED: a 1.12.0 server loading main's V4 metadata
        # retries "Cannot parse missing list: manifests" with backoff and never answers
        # within the timeout. Recorded as an unreadable catalog, like any other.
        raise CatalogError(path, f"no answer: {type(exc).__name__}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise CatalogError(path, f"malformed JSON: {exc}") from exc


def config(rest_url: str) -> dict:
    return _get(rest_url, "config")


def list_namespaces(rest_url: str) -> list[list[str]]:
    return list(_get(rest_url, "namespaces").get("namespaces") or [])


def load_namespace(rest_url: str, namespace: str) -> dict:
    """Namespace properties. Gate 3 requires these to survive a server replacement."""
    encoded = urllib.parse.quote(namespace, safe="")
    body = _get(rest_url, f"namespaces/{encoded}")
    return {
        "namespace": body.get("namespace"),
        "properties": body.get("properties") or {},
    }


def list_tables(rest_url: str, namespace: str) -> list[str]:
    encoded = urllib.parse.quote(namespace, safe="")
    return [
        identifier.get("name")
        for identifier in _get(rest_url, f"namespaces/{encoded}/tables").get("identifiers") or []
    ]


def load_table(rest_url: str, namespace: str, table: str) -> dict:
    """Load a table and project the identity/history fields the oracles compare.

    Snapshot ids and the parent chain are captured as observed -- never assumed.
    SCENARIO_SPECIFICATION.md is explicit that fixed snapshot ids must not be
    presumed and that a no-op need not produce a snapshot.
    """
    ns = urllib.parse.quote(namespace, safe="")
    tbl = urllib.parse.quote(table, safe="")
    body = _get(rest_url, f"namespaces/{ns}/tables/{tbl}")
    metadata = body.get("metadata") or {}
    snapshots = metadata.get("snapshots") or []
    return {
        "metadata_location": body.get("metadata-location"),
        "table_uuid": metadata.get("table-uuid"),
        "format_version": metadata.get("format-version"),
        "location": metadata.get("location"),
        "current_snapshot_id": metadata.get("current-snapshot-id"),
        "snapshot_ids": [s.get("snapshot-id") for s in snapshots],
        "snapshot_parents": {
            s.get("snapshot-id"): s.get("parent-snapshot-id") for s in snapshots
        },
        "snapshot_count": len(snapshots),
        "schema_ids": [s.get("schema-id") for s in metadata.get("schemas") or []],
        "current_schema_id": metadata.get("current-schema-id"),
        "partition_spec_ids": [s.get("spec-id") for s in metadata.get("partition-specs") or []],
        "refs": metadata.get("refs") or {},
        "properties": metadata.get("properties") or {},
    }


def table_exists(rest_url: str, namespace: str, table: str) -> bool:
    try:
        load_table(rest_url, namespace, table)
        return True
    except CatalogError as exc:
        if exc.status == 404:
            return False
        raise
