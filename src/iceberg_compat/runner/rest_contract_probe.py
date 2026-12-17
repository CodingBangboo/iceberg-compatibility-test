"""Client-free probe of a REST catalog's request-validation error semantics.

Finding F-V4-03 showed the pinned-main client getting HTTP 500 from server 1.12.0
for a commit the server could not parse, and therefore raising
``CommitStateUnknownException``. Whether that 500 violates the REST contract is a
question about the **server**, so it is answered here without any Iceberg client:
plain HTTP requests, each one deterministic, each followed by an independent check
that nothing was committed.

The contract (``open-api/rest-catalog-open-api.yaml``, identical at
apache-iceberg-1.12.0 and at the frozen main commit; see
``v4_verdicts.CONTRACTS["REST.BAD_REQUEST_IS_400"]``):

* request-validation failures are ``400 BadRequestErrorResponse``;
* for ``updateTable``, servers "are required to fail with a 400 status code if any
  unknown updates or requirements are received";
* ``500`` on a commit route means "the commit state is unknown";
* every non-2xx body is an ``IcebergErrorResponse`` (``{"error": {...}}``).

Three request bodies are sent to ``updateTable``:

``unknown_update``          an update action that does not exist. The spec says 400
                            in so many words, so this probe needs no V4 at all.
``v4_snapshot_without_manifest_list``
                            an ``add-snapshot`` carrying ``root-manifest`` and no
                            ``manifest-list`` -- the shape a pinned-main v4 writer
                            emits. ``manifest-list`` is a REQUIRED Snapshot field in
                            the OpenAPI at both refs.
``wrong_field_type``        ``snapshot-id`` as a string: plain schema invalidity.

The probe never decides a ledger verdict on its own. It is the client-free
corroboration that the 500 seen by the client is the server's deterministic
handling of an invalid body, not a transient fault.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

PROBES = {
    "unknown_update": {
        "requirements": [],
        "updates": [{"action": "no-such-update"}],
    },
    "v4_snapshot_without_manifest_list": {
        "requirements": [],
        "updates": [{
            "action": "add-snapshot",
            "snapshot": {
                "snapshot-id": 4242,
                "timestamp-ms": 1765000000000,
                "sequence-number": 1,
                "root-manifest": "s3://warehouse/probe/root-probe.parquet",
                "summary": {"operation": "append"},
                "schema-id": 0,
            },
        }],
    },
    "wrong_field_type": {
        "requirements": [],
        "updates": [{"action": "add-snapshot", "snapshot": {"snapshot-id": "x"}}],
    },
}

SCHEMA = {
    "type": "struct",
    "schema-id": 0,
    "fields": [{"id": 1, "name": "id", "required": True, "type": "int"}],
}


def _http(url: str, method: str = "GET", body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return {
                "status": response.status,
                "content_type": response.headers.get("Content-Type"),
                "body": response.read().decode(errors="replace"),
            }
    except urllib.error.HTTPError as exc:
        return {
            "status": exc.code,
            "content_type": exc.headers.get("Content-Type"),
            "body": exc.read().decode(errors="replace"),
        }


def _is_iceberg_error(body: str) -> bool:
    try:
        parsed = json.loads(body)
    except (ValueError, TypeError):
        return False
    return isinstance(parsed, dict) and isinstance(parsed.get("error"), dict)


def _table_state(base: str, namespace: str, table: str) -> dict:
    loaded = _http(f"{base}/namespaces/{namespace}/tables/{table}")
    if loaded["status"] != 200:
        return {"readable": False, "status": loaded["status"]}
    body = json.loads(loaded["body"])
    metadata = body.get("metadata") or {}
    return {
        "readable": True,
        "metadata_location": body.get("metadata-location"),
        "snapshot_ids": [s.get("snapshot-id") for s in metadata.get("snapshots") or []],
    }


def probe(
    base_url: str, *, label: str, prefix: str = "", table_format: int = 4,
) -> dict:
    """Run every probe against one server.

    ``base_url`` is the REST root (e.g. http://localhost:8381, or
    http://localhost:8383/catalog for Lakekeeper); ``prefix`` is the catalog prefix
    from ``/v1/config``, which the REST spec places after ``/v1``.
    """
    base = f"{base_url.rstrip('/')}/v1" + (f"/{prefix.strip('/')}" if prefix else "")
    namespace = f"restprobe_{int(time.time())}"
    table = "t"
    setup = {
        "namespace": _http(f"{base}/namespaces", "POST", {"namespace": [namespace]}),
        "table": _http(
            f"{base}/namespaces/{namespace}/tables", "POST",
            {"name": table, "schema": SCHEMA,
             "properties": {"format-version": str(table_format)}},
        ),
    }
    record: dict = {
        "server": label,
        "base_url": base,
        "namespace": namespace,
        "table_format": table_format,
        "setup_status": {k: v["status"] for k, v in setup.items()},
        "probes": {},
    }
    if setup["table"]["status"] != 200:
        record["error"] = "could not create the probe table; nothing measured"
        record["setup_body"] = setup["table"]["body"][:400]
        return record

    for name, body in PROBES.items():
        before = _table_state(base, namespace, table)
        response = _http(f"{base}/namespaces/{namespace}/tables/{table}", "POST", body)
        after = _table_state(base, namespace, table)
        status = response["status"]
        record["probes"][name] = {
            "http_status": status,
            "content_type": response["content_type"],
            "body_is_iceberg_error_response": _is_iceberg_error(response["body"]),
            "body_excerpt": response["body"][:300],
            "state_unchanged": (
                before.get("readable") and after.get("readable")
                and before.get("metadata_location") == after.get("metadata_location")
                and before.get("snapshot_ids") == after.get("snapshot_ids")
            ),
            "conforms": status == 400 and _is_iceberg_error(response["body"]),
            "expected": "400 with an IcebergErrorResponse body",
        }
    record["all_conform"] = all(p["conforms"] for p in record["probes"].values())
    record["nothing_committed"] = all(
        p["state_unchanged"] for p in record["probes"].values()
    )
    return record
