"""Physical-state support for the MAINT and CDC families (Phase 4 Step 4, Batch D).

The leading underscore keeps `adapters/registry.py` from treating this module as a
family. It holds the I/O and the independent parsing that MAINT/CDC oracles need; the
adapters themselves stay declarative.

Why this exists. A maintenance procedure that does nothing still leaves the rows
unchanged, so "rows equal" alone would grade a no-op as PASS_SUPPORTED. Every MAINT
oracle therefore also asserts what the procedure did *physically*, read from sources
the client under test cannot misreport:

* the JDBC catalog row in Postgres (the authoritative metadata pointer), via
  `runner.reconciliation`;
* the ``metadata.json`` it names, parsed from object storage;
* the manifest lists and manifests (Avro), fetched from object storage and decoded
  here by a small standard-library Avro reader, so the live file set of a snapshot
  is derived without Iceberg or Spark in the path;
* the object listing, with each object's LastModified;
* Puffin statistics footers, parsed here.

Executor protocol. The adapters use the executor's opt-in hooks (Batch C, RL-C-001),
implemented once in `_maint_fixtures.PhysicalMixin`:

1. ``prepare_runtime(ctx, state, args, classpath)`` builds the adapter's declared
   fixture (if any), observes it and validates it, before the commit-state capture.
   ``ok`` False means the step is BLOCKED_FIXTURE and is never attempted. It returns
   the modelled post-fixture state, against which a rejection is graded.
2. ``compile`` resolves runtime identities the planner cannot know (snapshot ids,
   commit timestamps) from ``args["_runtime"]`` (``physical_bind``).
3. ``verify_runtime`` observes again after success and runs the pure
   ``physical_verify(before_state, success_state, args, prepared, after, stdout)``.
   A failure makes the data oracle disagree (FAIL_CORRECTNESS); it can never make a
   step pass. The pure part is unit and mutation tested on observations.
"""

from __future__ import annotations

import io
import json
import re
import struct
import subprocess
import uuid
import zlib
from datetime import datetime, timezone

from ...runner import timing
from ...oracles import storage as storage_oracle
from ...runner import reconciliation

# ---------------------------------------------------------------------------
# Avro object-container decoder (standard library only)
# ---------------------------------------------------------------------------


class AvroError(Exception):
    """An Avro file could not be decoded. Never swallowed into an empty result."""


def _read_long(buf: io.BytesIO) -> int:
    shift = 0
    accum = 0
    while True:
        raw = buf.read(1)
        if not raw:
            raise AvroError("truncated varint")
        byte = raw[0]
        accum |= (byte & 0x7F) << shift
        if not byte & 0x80:
            break
        shift += 7
    return (accum >> 1) ^ -(accum & 1)


def _read_bytes(buf: io.BytesIO) -> bytes:
    size = _read_long(buf)
    data = buf.read(size)
    if len(data) != size:
        raise AvroError("truncated bytes")
    return data


def _decode(schema, buf: io.BytesIO, named: dict):
    if isinstance(schema, str):
        if schema == "null":
            return None
        if schema == "boolean":
            return buf.read(1) == b"\x01"
        if schema in ("int", "long"):
            return _read_long(buf)
        if schema == "float":
            return struct.unpack("<f", buf.read(4))[0]
        if schema == "double":
            return struct.unpack("<d", buf.read(8))[0]
        if schema == "bytes":
            return _read_bytes(buf)
        if schema == "string":
            return _read_bytes(buf).decode("utf-8")
        if schema in named:
            return _decode(named[schema], buf, named)
        raise AvroError(f"unknown Avro type {schema!r}")
    if isinstance(schema, list):
        index = _read_long(buf)
        if not 0 <= index < len(schema):
            raise AvroError(f"union index {index} out of range")
        return _decode(schema[index], buf, named)
    kind = schema.get("type")
    if kind == "record":
        named[schema["name"]] = schema
        if schema.get("namespace"):
            named[f"{schema['namespace']}.{schema['name']}"] = schema
        return {f["name"]: _decode(f["type"], buf, named) for f in schema["fields"]}
    if kind == "enum":
        named[schema["name"]] = schema
        return schema["symbols"][_read_long(buf)]
    if kind == "fixed":
        named[schema["name"]] = schema
        return buf.read(schema["size"])
    if kind in ("array", "map"):
        out_list: list = []
        out_map: dict = {}
        while True:
            count = _read_long(buf)
            if count == 0:
                break
            if count < 0:
                count = -count
                _read_long(buf)  # block size in bytes, not needed
            for _ in range(count):
                if kind == "array":
                    out_list.append(_decode(schema["items"], buf, named))
                else:
                    key = _read_bytes(buf).decode("utf-8")
                    out_map[key] = _decode(schema["values"], buf, named)
        return out_list if kind == "array" else out_map
    # A primitive spelled as {"type": "long", "logicalType": ...}
    if isinstance(kind, (str, list, dict)):
        return _decode(kind, buf, named)
    raise AvroError(f"unsupported Avro schema {schema!r}")


def read_avro(data: bytes) -> tuple[dict, list[dict]]:
    """Decode an Avro object container file: (metadata, records)."""
    buf = io.BytesIO(data)
    if buf.read(4) != b"Obj\x01":
        raise AvroError("not an Avro object container file")
    meta = _decode({"type": "map", "values": "bytes"}, buf, {})
    sync = buf.read(16)
    schema = json.loads(meta["avro.schema"].decode("utf-8"))
    codec = (meta.get("avro.codec") or b"null").decode("utf-8")
    records: list[dict] = []
    while True:
        head = buf.read(1)
        if not head:
            break
        buf.seek(-1, io.SEEK_CUR)
        count = _read_long(buf)
        block = _read_bytes(buf)
        if codec == "deflate":
            block = zlib.decompress(block, -15)
        elif codec != "null":
            raise AvroError(f"unsupported Avro codec {codec!r}")
        if buf.read(16) != sync:
            raise AvroError("sync marker mismatch")
        block_buf = io.BytesIO(block)
        for _ in range(count):
            records.append(_decode(schema, block_buf, {}))
    return {k: v.decode("utf-8", "replace") for k, v in meta.items()}, records


# ---------------------------------------------------------------------------
# Puffin footer (statistics files)
# ---------------------------------------------------------------------------

PUFFIN_MAGIC = b"PFA1"


def read_puffin_footer(data: bytes) -> dict:
    """The Puffin footer payload (JSON), per the Puffin spec's file layout.

    Layout: Magic | blobs | Magic FooterPayload FooterPayloadSize(int32 LE) Flags(4)
    Magic. Compressed footers (flag bit 0) are not produced by the pinned writers and
    are refused rather than misread.
    """
    if len(data) < 16 or data[:4] != PUFFIN_MAGIC or data[-4:] != PUFFIN_MAGIC:
        raise AvroError("not a Puffin file (magic missing)")
    flags = data[-8:-4]
    if flags[0] & 0x01:
        raise AvroError("compressed Puffin footer not supported")
    size = struct.unpack("<i", data[-12:-8])[0]
    start = len(data) - 12 - size
    if data[start - 4:start] != PUFFIN_MAGIC:
        raise AvroError("Puffin footer magic missing")
    return json.loads(data[start:start + size].decode("utf-8"))


# ---------------------------------------------------------------------------
# Object storage I/O (curl inside the object-store container)
# ---------------------------------------------------------------------------

ENDPOINT = "http://localhost:9000"


def _curl(ctx, *args: str, binary: bool = False, stdin: bytes | None = None,
          fail: bool = True):
    command = [
        "docker", "exec", "-i", ctx.object_store_container, "curl", "-sS",
        "--max-time", "60", "--aws-sigv4", f"aws:amz:{ctx.region}:s3",
        "--user", f"{ctx.access_key}:{ctx.secret_key}",
        # RL-0100: an S3 error body must not read as an empty listing or an object.
        *(["--fail"] if fail else []), *args,
    ]
    completed = subprocess.run(command, capture_output=True, input=stdin, timeout=120)
    if completed.returncode != 0:
        raise storage_oracle.StorageError(
            f"curl failed: {completed.stderr.decode('utf-8', 'replace')[:200]}")
    return completed.stdout if binary else completed.stdout.decode("utf-8", "replace")


def list_with_mtime(ctx, prefix: str) -> dict[str, dict]:
    """key -> {last_modified, size}, following pagination."""
    out: dict[str, dict] = {}
    token = None
    while True:
        query = f"list-type=2&prefix={prefix}&max-keys=1000"
        if token:
            from urllib.parse import quote
            query += f"&continuation-token={quote(token, safe='')}"
        body = _curl(ctx, f"{ENDPOINT}/{ctx.bucket}/?{query}")
        if "<ListBucketResult" not in body:
            raise storage_oracle.StorageError(
                f"not a bucket listing for {prefix!r}: {body[:200]}")
        for block in re.findall(r"<Contents>(.*?)</Contents>", body, re.S):
            key = re.search(r"<Key>(.*?)</Key>", block)
            modified = re.search(r"<LastModified>(.*?)</LastModified>", block)
            size = re.search(r"<Size>(\d+)</Size>", block)
            if key:
                out[key.group(1)] = {
                    "last_modified": modified.group(1) if modified else None,
                    "size": int(size.group(1)) if size else None,
                }
        truncated = "<IsTruncated>true</IsTruncated>" in body
        match = re.search(r"<NextContinuationToken>(.*?)</NextContinuationToken>", body)
        if not truncated or not match:
            break
        token = match.group(1)
    return out


def fetch_bytes(ctx, key: str) -> bytes:
    return _curl(ctx, f"{ENDPOINT}/{ctx.bucket}/{key}", binary=True)


def put_object(ctx, key: str, data: bytes, *, backdate_to: str | None = None) -> int:
    """Write an object. ``backdate_to`` (RFC 3339) sets its LastModified.

    Backdating uses MinIO's replication headers (``X-Minio-Source-Mtime`` honoured
    when ``X-Minio-Source-Replication-Request: true`` is sent with root credentials).
    MEASURED on the pinned object-store image; the fixture re-lists the object and
    refuses to proceed if the timestamp did not take. It is fixture production, never
    the operation under test.
    """
    # --data-binary, not ``-T -``: MEASURED (run-p4d-smoke-1120, MAINT.orphan_delete
    # BLOCKED_FIXTURE), ``-T -`` streams chunked and MinIO answers 411 Length Required.
    args = ["-X", "PUT", "--data-binary", "@-", "-o", "/dev/null", "-w", "%{http_code}"]
    if backdate_to:
        args = ["-H", "X-Minio-Source-Replication-Request: true",
                "-H", f"X-Minio-Source-Mtime: {backdate_to}", *args]
    code = _curl(ctx, *args, f"{ENDPOINT}/{ctx.bucket}/{key}", stdin=data, fail=False)
    return int(code.strip() or 0)


def key_of(uri: str | None, bucket: str = "warehouse") -> str | None:
    """``s3://warehouse/a/b`` (or s3a/s3n) -> ``a/b``."""
    if not uri:
        return None
    match = re.match(r"^s3[an]?://([^/]+)/(.*)$", uri)
    if not match or match.group(1) != bucket:
        return None
    return match.group(2)


def parse_iso(value: str | None) -> int | None:
    """RFC 3339 -> epoch millis."""
    if not value:
        return None
    text = value.replace("Z", "+00:00")
    return int(datetime.fromisoformat(text).timestamp() * 1000)


def iso_millis(epoch_ms: int) -> str:
    """Epoch millis -> a Spark TIMESTAMP literal body, explicit UTC."""
    moment = datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)
    return moment.strftime("%Y-%m-%d %H:%M:%S.") + f"{epoch_ms % 1000:03d}Z"


# ---------------------------------------------------------------------------
# Observation
# ---------------------------------------------------------------------------

_DATA_FILE_FIELDS = ("content", "file_path", "file_format", "record_count",
                     "file_size_in_bytes", "sort_order_id", "referenced_data_file",
                     "equality_ids")


def _project_entry(entry: dict) -> dict:
    data_file = entry.get("data_file") or {}
    projected = {k: data_file.get(k) for k in _DATA_FILE_FIELDS if k in data_file}
    projected.setdefault("content", 0)  # V1 manifests have no content field
    for bound in ("lower_bounds", "upper_bounds"):
        raw = data_file.get(bound)
        if isinstance(raw, list):  # Avro map encoded as array of {key, value}
            projected[bound] = {str(i["key"]): i["value"].hex() for i in raw}
    partition = data_file.get("partition")
    if isinstance(partition, dict):
        projected["partition"] = {
            k: (v.hex() if isinstance(v, bytes) else v) for k, v in partition.items()
        }
    return {
        "status": entry.get("status"),
        "snapshot_id": entry.get("snapshot_id"),
        "sequence_number": entry.get("sequence_number"),
        "file": projected,
    }


def observe(ctx, namespace: str, table: str, *, all_snapshots: bool = True) -> dict:
    """Everything the MAINT/CDC oracles compare, from client-independent sources.

    Errors are recorded, never raised: an oracle that cannot see is reported as
    unable to see (and then fails), not as passing.
    """
    obs: dict = {"namespace": namespace, "table": table, "errors": []}
    readable, pointer = reconciliation._catalog_db_pointer(ctx, table, namespace)
    if not readable:
        obs["errors"].append("catalog database unreadable")
    obs["pointer"] = pointer
    try:
        obs["objects"] = list_with_mtime(ctx, f"{namespace}/{table}/")
    except storage_oracle.StorageError as exc:
        obs["objects"] = {}
        obs["errors"].append(f"listing failed: {exc}"[:300])
    if not pointer:
        obs["errors"].append("no metadata pointer in the catalog database")
        return obs
    try:
        metadata = json.loads(fetch_bytes(ctx, key_of(pointer) or ""))
    except (storage_oracle.StorageError, ValueError) as exc:
        obs["errors"].append(f"metadata.json unreadable: {exc}"[:300])
        return obs
    snapshots = sorted(
        metadata.get("snapshots") or [],
        key=lambda s: (s.get("sequence-number") or 0, s.get("timestamp-ms") or 0),
    )
    obs["metadata"] = {
        "format_version": metadata.get("format-version"),
        "location": metadata.get("location"),
        "current_snapshot_id": metadata.get("current-snapshot-id"),
        "snapshots": [
            {k: s.get(k) for k in ("snapshot-id", "parent-snapshot-id", "sequence-number",
                                   "timestamp-ms", "manifest-list", "root-manifest",
                                   "summary")}
            for s in snapshots
        ],
        "refs": metadata.get("refs") or {},
        "metadata_log": [e.get("metadata-file") for e in metadata.get("metadata-log") or []],
        "statistics": metadata.get("statistics") or [],
        "partition_statistics": metadata.get("partition-statistics") or [],
        "properties": metadata.get("properties") or {},
        "default_sort_order_id": metadata.get("default-sort-order-id"),
        "default_spec_id": metadata.get("default-spec-id"),
        "partition_specs": metadata.get("partition-specs") or [],
    }
    current = metadata.get("current-snapshot-id")
    wanted = [s for s in snapshots
              if all_snapshots or s.get("snapshot-id") == current]
    lists: dict[str, list[dict]] = {}
    manifests: dict[str, list[dict]] = {}
    parquet: dict[str, tuple[str, bytes]] = {}  # key -> (manifest path, bytes)
    roots: dict[str, str] = {}  # root-manifest key -> its URI (main, format 4)
    for snap in wanted:
        root_uri = (next((s for s in snapshots if s.get("snapshot-id") == snap.get("snapshot-id")),
                         {}) or {}).get("root-manifest") or snap.get("root-manifest")
        if root_uri and not snap.get("manifest-list"):
            # Step 8 (RL-0084): main's V4 snapshot has no manifest list; its Parquet root
            # manifest is the tree, read below with the Parquet leaves.
            lists[str(snap.get("snapshot-id"))] = [
                {"manifest_path": root_uri, "content": 0,
                 "added_snapshot_id": snap.get("snapshot-id"), "root_manifest": True}]
            roots[key_of(root_uri)] = root_uri
            continue
        ml_key = key_of(snap.get("manifest-list"))
        if not ml_key:
            obs["errors"].append(f"snapshot {snap.get('snapshot-id')} has no manifest list")
            continue
        try:
            _, entries = read_avro(fetch_bytes(ctx, ml_key))
        except (storage_oracle.StorageError, AvroError) as exc:
            obs["errors"].append(f"manifest list {ml_key} unreadable: {exc}"[:300])
            continue
        lists[str(snap.get("snapshot-id"))] = [
            {"manifest_path": e.get("manifest_path"),
             "content": e.get("content", 0),
             "added_snapshot_id": e.get("added_snapshot_id")}
            for e in entries
        ]
        for e in entries:
            m_key = key_of(e.get("manifest_path"))
            if not m_key or e.get("manifest_path") in manifests or m_key in parquet:
                continue
            try:
                data = fetch_bytes(ctx, m_key)
            except storage_oracle.StorageError as exc:
                obs["errors"].append(f"manifest {m_key} unreadable: {exc}"[:300])
                continue
            if data[:4] == b"PAR1":
                # Step 8 (RL-0084): format-4 leaf manifests written by 1.12.0 are Parquet.
                parquet[m_key] = (e["manifest_path"], data)
                continue
            try:
                _, rows = read_avro(data)
            except AvroError as exc:
                obs["errors"].append(f"manifest {m_key} unreadable: {exc}"[:300])
                continue
            manifests[e["manifest_path"]] = [_project_entry(r) for r in rows]
    for r_key, r_uri in roots.items():
        if r_uri in manifests or r_key in parquet:
            continue
        try:
            parquet[r_key] = (r_uri, fetch_bytes(ctx, r_key))
        except storage_oracle.StorageError as exc:
            obs["errors"].append(f"root manifest {r_key} unreadable: {exc}"[:300])
    if roots:
        _read_root_trees(ctx, obs, roots, parquet, manifests)
    if parquet:
        try:
            decoded = read_parquet_manifests(ctx, {k: d for k, (_, d) in parquet.items()})
        except ParquetReadError as exc:
            obs["errors"].append(f"Parquet manifests unreadable: {exc}"[:300])
            decoded = {}
        for m_key, (path, _) in parquet.items():
            if m_key not in decoded:
                obs["errors"].append(f"manifest {m_key} unreadable: not decoded by the "
                                     "Parquet reader")
                continue
            manifests[path] = [_project_entry(r) for r in decoded[m_key]]
        obs["manifest_reader"] = {"parquet": "Spark's built-in Parquet reader in the client "
                                             "container (no Iceberg code on the read path)",
                                  "files": sorted(parquet)}
    obs["manifest_lists"] = lists
    obs["manifests"] = manifests
    return obs


def tracked_rows_to_entries(rows: list[dict]) -> list[dict]:
    """Main's V4 tracked-file rows (MEASURED schema of a root manifest at 3c9c63e:
    ``tracking{status, snapshot_id, sequence_number, ...}``, ``content_type``,
    ``location``, ``file_format``, ``record_count``, ``file_size_in_bytes``, typed
    ``content_stats`` keyed by column name) -> the Avro entry shape. Bounds are typed
    per column in V4 (V4-F08), not byte maps, so they are carried under ``content_stats``
    rather than forced into ``lower_bounds``."""
    out = []
    for row in rows:
        tracking = row.get("tracking") or {}
        out.append({
            "status": tracking.get("status"),
            "snapshot_id": tracking.get("snapshot_id"),
            "sequence_number": tracking.get("sequence_number"),
            "data_file": {
                "content": row.get("content_type", 0),
                "file_path": row.get("location"),
                "file_format": str(row.get("file_format") or "").upper(),
                "record_count": row.get("record_count"),
                "file_size_in_bytes": row.get("file_size_in_bytes"),
                "sort_order_id": row.get("sort_order_id"),
            },
            "content_stats": row.get("content_stats"),
        })
    return out


def _is_manifest_location(location: str | None) -> bool:
    return bool(location) and "/metadata/" in location and location.endswith(".parquet")


def _read_root_trees(ctx, obs: dict, roots: dict[str, str], parquet: dict,
                     manifests: dict) -> None:
    """Read main's root manifests into ``manifests``, one flat file list per root.

    A small table's root folds its data files in directly (MEASURED); a row whose
    location is itself a Parquet file under metadata/ is a nested manifest, read the
    same way and flattened into its root, so the live file set is complete either way
    and no manifest is ever mistaken for a data file.
    """
    owner: dict[str, str] = {}  # file key -> the root URI its rows belong to
    pending: dict[str, tuple[str, bytes]] = {}
    for key in list(roots):
        if key in parquet:
            pending[key] = parquet.pop(key)
            owner[key] = roots[key]
            manifests[roots[key]] = []
    seen: set[str] = set()
    for _depth in range(4):
        if not pending:
            break
        try:
            raw = read_parquet_rows(ctx, {k: d for k, (_, d) in pending.items()})
        except ParquetReadError as exc:
            obs["errors"].append(f"root manifest tree unreadable: {exc}"[:300])
            return
        nested: dict[str, tuple[str, bytes]] = {}
        for key in pending:
            seen.add(key)
            root_uri = owner[key]
            for row in raw.get(key, []):
                location = row.get("location")
                if _is_manifest_location(location):
                    c_key = key_of(location)
                    if c_key and c_key not in seen and c_key not in nested:
                        try:
                            nested[c_key] = (location, fetch_bytes(ctx, c_key))
                            owner[c_key] = root_uri
                        except storage_oracle.StorageError as exc:
                            obs["errors"].append(f"nested manifest {c_key} unreadable: "
                                                 f"{exc}"[:300])
                    continue
                (entry,) = tracked_rows_to_entries([row])
                projected = _project_entry(entry)
                projected["file"]["content_stats"] = entry.get("content_stats")
                manifests[root_uri].append(projected)
        pending = nested
    if pending:
        obs["errors"].append("root manifest tree deeper than 4 levels; not fully read")
    obs.setdefault("manifest_reader", {})["root_manifests"] = sorted(roots)


class ParquetReadError(Exception):
    """Parquet manifests could not be decoded. Never swallowed into an empty result."""


def _b64_hex(value):
    import base64
    return base64.b64decode(value).hex() if isinstance(value, str) else value


def parquet_rows_to_entries(rows: list[dict]) -> list[dict]:
    """Spark ``to_json`` rows of a manifest -> the Avro decoder's entry shape.

    Spark renders a binary as base64 and a map as a JSON object; the Avro path
    renders bounds as ``[{key, value: bytes}]``. Both are normalised here to what
    `_project_entry` expects, so one projection serves both encodings. A DATE
    partition value comes back as ``YYYY-MM-DD`` and is restored to days since the
    epoch, the Iceberg representation the Avro path yields.
    """
    from datetime import date
    out = []
    for row in rows:
        entry = dict(row)
        data_file = dict(entry.get("data_file") or {})
        for bound in ("lower_bounds", "upper_bounds"):
            raw = data_file.get(bound)
            if isinstance(raw, dict):
                data_file[bound] = [{"key": int(k), "value": bytes.fromhex(_b64_hex(v))}
                                    for k, v in raw.items()]
        partition = data_file.get("partition")
        if isinstance(partition, dict):
            fixed = {}
            for k, v in partition.items():
                if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
                    v = (date.fromisoformat(v) - date(1970, 1, 1)).days
                fixed[k] = v
            data_file["partition"] = fixed
        entry["data_file"] = data_file
        out.append(entry)
    return out


def read_parquet_manifests(ctx, files: dict[str, bytes]) -> dict[str, list[dict]]:
    """Decode Parquet leaf manifests into the Avro entry shape (see `read_parquet_rows`)."""
    return {k: parquet_rows_to_entries(v) for k, v in read_parquet_rows(ctx, files).items()}


def read_parquet_rows(ctx, files: dict[str, bytes]) -> dict[str, list[dict]]:
    """Read Parquet files with Spark's own Parquet reader (one JVM for all): raw rows.

    The bytes were fetched from object storage by this harness; they are copied into
    the client container and read as plain Parquet files, so Iceberg is not on the
    read path and cannot misreport its own manifests.
    """
    import tempfile
    from pathlib import Path

    staging = f"/tmp/v4-manifests-{uuid.uuid4().hex[:12]}"
    names = {}
    with tempfile.TemporaryDirectory() as tmp:
        for i, (key, data) in enumerate(sorted(files.items())):
            name = f"m{i:04d}.parquet"
            names[name] = key
            (Path(tmp) / name).write_bytes(data)
        made = subprocess.run(["docker", "exec", ctx.spark_container, "mkdir", "-p", staging],
                              capture_output=True, text=True, timeout=60)
        copied = subprocess.run(["docker", "cp", f"{tmp}/.", f"{ctx.spark_container}:{staging}"],
                                capture_output=True, text=True, timeout=120)
        if made.returncode or copied.returncode:
            raise ParquetReadError((made.stderr or copied.stderr)[:200])
    query = (f"SELECT regexp_extract(input_file_name(), '(m[0-9]+\\\\.parquet)', 1), "
             f"to_json(struct(*), map('timestampFormat', "
             f"\"yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX\")) FROM parquet.`{staging}`")
    with timing.client_call(pooled=False):  # own client JVM (Phase 4.5)
        run = subprocess.run(
            ["docker", "exec", ctx.spark_container, "/opt/spark/bin/spark-sql", "--master",
             "local[1]", "--conf", "spark.sql.session.timeZone=UTC", "-S", "-e", query],
            capture_output=True, text=True, timeout=900)
    subprocess.run(["docker", "exec", ctx.spark_container, "rm", "-rf", staging],
                   capture_output=True, text=True, timeout=60)
    if run.returncode != 0:
        raise ParquetReadError(f"spark-sql exited {run.returncode}: {run.stderr[-300:]}")
    out: dict[str, list[dict]] = {key: [] for key in files}
    for line in run.stdout.splitlines():
        name, _, payload = line.partition("\t")
        if name in names and payload.startswith("{"):
            out[names[name]].append(json.loads(payload))
    return out


# ---------------------------------------------------------------------------
# Pure derivations over an observation
# ---------------------------------------------------------------------------

STATUS_DELETED = 2


def snapshot_ids(obs: dict) -> list[int]:
    return [s["snapshot-id"] for s in (obs.get("metadata") or {}).get("snapshots") or []]


def current_id(obs: dict):
    return (obs.get("metadata") or {}).get("current_snapshot_id")


def snapshot(obs: dict, snapshot_id) -> dict | None:
    for s in (obs.get("metadata") or {}).get("snapshots") or []:
        if s["snapshot-id"] == snapshot_id:
            return s
    return None


def live_files(obs: dict, snapshot_id=None) -> dict[str, dict]:
    """file key -> projected data_file, for the live entries of one snapshot."""
    sid = current_id(obs) if snapshot_id is None else snapshot_id
    out: dict[str, dict] = {}
    for manifest in (obs.get("manifest_lists") or {}).get(str(sid)) or []:
        for entry in (obs.get("manifests") or {}).get(manifest["manifest_path"]) or []:
            if entry["status"] == STATUS_DELETED:
                continue
            key = key_of(entry["file"].get("file_path"))
            if key:
                out[key] = dict(entry["file"], sequence_number=entry.get("sequence_number"))
    return out


def live_data(obs: dict, snapshot_id=None) -> dict[str, dict]:
    return {k: v for k, v in live_files(obs, snapshot_id).items() if v.get("content") == 0}


def live_deletes(obs: dict, snapshot_id=None) -> dict[str, dict]:
    return {k: v for k, v in live_files(obs, snapshot_id).items() if v.get("content") != 0}


def manifests_of(obs: dict, snapshot_id=None, content: int | None = None) -> list[str]:
    sid = current_id(obs) if snapshot_id is None else snapshot_id
    return sorted(
        m["manifest_path"] for m in (obs.get("manifest_lists") or {}).get(str(sid)) or []
        if content is None or m.get("content", 0) == content
    )


#: Manifest entry status DELETED: a tombstone recording that the file was removed by
#: the snapshot that wrote it; the file is not part of that snapshot's table state.
ENTRY_DELETED = 2


def reachable_from(obs: dict, snapshot_id, *, live_only: bool = False) -> set[str]:
    """Object keys a snapshot depends on: manifest list, manifests, content files.

    ``live_only``: count a content file only when an entry is ADDED or EXISTING. A
    DELETED tombstone does not keep a file alive, so snapshot expiry may delete it once
    every snapshot where it was live is expired. Phase 4.5 (RL-0136): MAINT.expire_*
    counted tombstones as dependencies and graded a correct expiry FAIL_CORRECTNESS.
    """
    snap = snapshot(obs, snapshot_id) or {}
    keys: set[str] = set()
    if key_of(snap.get("manifest-list")):
        keys.add(key_of(snap.get("manifest-list")))
    for manifest in (obs.get("manifest_lists") or {}).get(str(snapshot_id)) or []:
        if key_of(manifest["manifest_path"]):
            keys.add(key_of(manifest["manifest_path"]))
        for entry in (obs.get("manifests") or {}).get(manifest["manifest_path"]) or []:
            if live_only and entry.get("status") == ENTRY_DELETED:
                continue
            key = key_of(entry["file"].get("file_path"))
            if key:
                keys.add(key)
    return keys


def referenced(obs: dict) -> set[str]:
    """Every object the table metadata references: what orphan cleanup must keep.

    Current metadata.json and the metadata log, every snapshot's manifest list,
    manifests and content files (any entry status, the conservative reading), and
    statistics / partition-statistics files.
    """
    meta = obs.get("metadata") or {}
    keys = {key_of(obs.get("pointer"))}
    keys |= {key_of(m) for m in meta.get("metadata_log") or []}
    for sid in snapshot_ids(obs):
        keys |= reachable_from(obs, sid)
    for stats in (meta.get("statistics") or []) + (meta.get("partition_statistics") or []):
        keys.add(key_of(stats.get("statistics-path")))
    keys.discard(None)
    return keys  # type: ignore[return-value]


def check(passed: bool, expected, actual, note: str = "") -> dict:
    return {"passed": bool(passed), "expected": expected, "actual": actual, "note": note}


def verdict(assertions: dict, obs_errors: list[str] | None = None) -> dict:
    errors = list(obs_errors or [])
    if errors:
        assertions = dict(assertions)
        assertions["observations_complete"] = check(False, [], errors,
                                                    "an oracle that cannot see must fail")
    return {
        "passed": bool(assertions) and all(a["passed"] for a in assertions.values()),
        "assertions": assertions,
    }


def unique_name(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"
