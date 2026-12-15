"""Warehouse observations read straight from object storage.

Deliberately bypasses both Spark and the catalog: this is the layer that proves the
physical objects a snapshot depends on actually exist, and that lets us parse table
metadata without the code under test interpreting it for us (handover section 4D:
"Parse metadata JSON independently").

Requests run as curl inside a container on the Compose network, because the object
store is not published to the host -- keeping it unpublished is deliberate, since a
test warehouse should not be reachable from outside its own stack.
"""

from __future__ import annotations

import json
import re
import subprocess

_TIMEOUT = 120
#: Default container to run curl in; it is on the network and ships curl for its
#: own healthcheck.
DEFAULT_EXEC_CONTAINER = "object-store"


class StorageError(Exception):
    pass


def _curl(
    container: str,
    url: str,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    head: bool = False,
) -> str:
    command = [
        "curl",
        "-sS",
        "--max-time",
        "60",
        "--aws-sigv4",
        f"aws:amz:{region}:s3",
        "--user",
        f"{access_key}:{secret_key}",
    ]
    if head:
        command += ["-o", "/dev/null", "-w", "%{http_code}", "--head"]
    command.append(url)

    completed = subprocess.run(
        ["docker", "exec", container, *command],
        capture_output=True,
        text=True,
        timeout=_TIMEOUT,
    )
    if completed.returncode != 0:
        raise StorageError(f"curl failed for {url}: {completed.stderr.strip()[:200]}")
    return completed.stdout


def list_objects(
    container: str,
    bucket: str,
    prefix: str = "",
    *,
    access_key: str,
    secret_key: str,
    endpoint: str = "http://localhost:9000",
    region: str = "us-east-1",
) -> list[str]:
    """List object keys under a prefix.

    Pagination is followed so a truncated listing is never mistaken for a complete
    one -- a short listing would silently weaken every reachability assertion.
    """
    keys: list[str] = []
    token: str | None = None
    while True:
        query = f"list-type=2&prefix={prefix}&max-keys=1000"
        if token:
            from urllib.parse import quote

            query += f"&continuation-token={quote(token, safe='')}"
        body = _curl(
            container,
            f"{endpoint}/{bucket}/?{query}",
            access_key,
            secret_key,
            region,
        )
        keys.extend(re.findall(r"<Key>(.*?)</Key>", body))
        truncated = "<IsTruncated>true</IsTruncated>" in body
        match = re.search(r"<NextContinuationToken>(.*?)</NextContinuationToken>", body)
        if not truncated or not match:
            break
        token = match.group(1)
    return sorted(keys)


def fetch_object(
    container: str,
    bucket: str,
    key: str,
    *,
    access_key: str,
    secret_key: str,
    endpoint: str = "http://localhost:9000",
    region: str = "us-east-1",
) -> str:
    return _curl(
        container, f"{endpoint}/{bucket}/{key}", access_key, secret_key, region
    )


def object_exists(
    container: str,
    bucket: str,
    key: str,
    *,
    access_key: str,
    secret_key: str,
    endpoint: str = "http://localhost:9000",
    region: str = "us-east-1",
) -> bool:
    status = _curl(
        container,
        f"{endpoint}/{bucket}/{key}",
        access_key,
        secret_key,
        region,
        head=True,
    ).strip()
    return status.startswith("2")


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """``s3://bucket/key/path`` -> ``("bucket", "key/path")``."""
    if not uri.startswith("s3://"):
        raise StorageError(f"not an s3 URI: {uri}")
    remainder = uri[len("s3://") :]
    bucket, _, key = remainder.partition("/")
    if not bucket or not key:
        raise StorageError(f"incomplete s3 URI: {uri}")
    return bucket, key


def read_table_metadata(
    container: str,
    metadata_location: str,
    *,
    access_key: str,
    secret_key: str,
    endpoint: str = "http://localhost:9000",
    region: str = "us-east-1",
) -> dict:
    """Parse a table metadata JSON directly from storage.

    This is the independent metadata oracle: the bytes are read and parsed without
    Iceberg or Spark in the path, so a client-side misreport cannot hide here.
    """
    bucket, key = parse_s3_uri(metadata_location)
    raw = fetch_object(
        container,
        bucket,
        key,
        access_key=access_key,
        secret_key=secret_key,
        endpoint=endpoint,
        region=region,
    )
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise StorageError(f"metadata at {metadata_location} is not valid JSON: {exc}") from exc


def summarise_metadata(metadata: dict) -> dict:
    """Project the identity and history fields the durability oracle compares."""
    snapshots = metadata.get("snapshots") or []
    return {
        "format_version": metadata.get("format-version"),
        "table_uuid": metadata.get("table-uuid"),
        "location": metadata.get("location"),
        "current_snapshot_id": metadata.get("current-snapshot-id"),
        "snapshot_ids": [s.get("snapshot-id") for s in snapshots],
        "snapshot_count": len(snapshots),
        "last_sequence_number": metadata.get("last-sequence-number"),
        "next_row_id": metadata.get("next-row-id"),
        "schema_ids": [s.get("schema-id") for s in metadata.get("schemas") or []],
        "refs": sorted((metadata.get("refs") or {}).keys()),
        "manifest_lists": [s.get("manifest-list") for s in snapshots],
    }


def flatten_field_ids(metadata: dict, schema_id: int | None = None) -> dict[str, int]:
    """Map dotted field paths to their Iceberg field ids, from the metadata JSON.

    Field id, not name or ordinal, is what governs historical projection
    (RESEARCH.md section 4). A rename must preserve the id; a drop-and-re-add must
    not reuse it. Reading the ids straight from storage means the assertion does not
    depend on the client reporting its own schema correctly.
    """
    schemas = metadata.get("schemas") or []
    if not schemas:
        return {}
    if schema_id is None:
        schema_id = metadata.get("current-schema-id")
    schema = next(
        (s for s in schemas if s.get("schema-id") == schema_id), schemas[-1]
    )

    mapping: dict[str, int] = {}

    def walk(fields: list, prefix: str) -> None:
        for field in fields or []:
            name = field.get("name")
            path = f"{prefix}{name}" if prefix else str(name)
            if "id" in field:
                mapping[path] = int(field["id"])
            field_type = field.get("type")
            if isinstance(field_type, dict):
                kind = field_type.get("type")
                if kind == "struct":
                    walk(field_type.get("fields") or [], f"{path}.")
                elif kind == "list":
                    element = field_type.get("element")
                    if isinstance(element, dict) and element.get("type") == "struct":
                        walk(element.get("fields") or [], f"{path}.element.")
                elif kind == "map":
                    value = field_type.get("value")
                    if isinstance(value, dict) and value.get("type") == "struct":
                        walk(value.get("fields") or [], f"{path}.value.")

    walk(schema.get("fields") or [], "")
    return mapping
