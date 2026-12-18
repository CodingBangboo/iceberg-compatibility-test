"""Shared model and oracle helpers for the evolution families (Batch B).

SCHEMA, TYPE, PART, SORT and FORMAT adapters predict metadata that the planner's
`TableState` does not track: partition specs with their ids and field ids, sort
orders, identifier fields, column docs and the write-distribution property. Rather
than edit the shared state model (``planner/state.py``), this module extends it with
`EvoTableState`, a frozen subclass of `TableState` with defaulted extra fields:

* every other adapter keeps working unchanged, because ``dataclasses.replace`` on an
  `EvoTableState` returns an `EvoTableState` and keeps the extras;
* a plain `TableState` means "nothing evolved yet", which is exactly the base fixture:
  unpartitioned spec 0, unsorted order 0, no identifier fields.

The module name starts with ``_`` so `adapters/registry.py` does not treat it as a
family. Facts are predicted from Iceberg's documented and source-verified behaviour
(reuse of an identical spec / sort order id, partition field id recycling in V2+, V1
void transforms), cited at each rule, never from a read-back.
"""

from __future__ import annotations

import base64
import struct
from dataclasses import dataclass, fields as dc_fields, replace
from datetime import date, datetime, timezone
from decimal import Decimal

from ...planner.state import PartitionModel, PlanningState, SchemaField, SchemaModel, TableState
from ..base import (
    Applicability,
    BaseAdapter,
    Capability,
    CapabilityDecision,
    Decision,
    Effect,
)

SPARK_DOCS = "https://iceberg.apache.org/docs/latest/spark-ddl/"
EVOLUTION_DOCS = "https://iceberg.apache.org/docs/latest/evolution/"

#: Iceberg primitive type name (metadata.json) -> Spark SQL DDL type.
SPARK_TYPE = {
    "int": "INT", "long": "BIGINT", "string": "STRING", "float": "FLOAT",
    "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE", "binary": "BINARY",
    "timestamptz": "TIMESTAMP", "timestamp": "TIMESTAMP_NTZ",
}


def spark_type(iceberg_type: str) -> str:
    if iceberg_type.startswith("decimal("):
        return iceberg_type.upper()
    return SPARK_TYPE[iceberg_type]


def is_known_type(iceberg_type: str) -> bool:
    return iceberg_type in SPARK_TYPE or iceberg_type.startswith("decimal(")


def decimal_parts(iceberg_type: str) -> tuple[int, int] | None:
    if not iceberg_type.startswith("decimal("):
        return None
    precision, scale = iceberg_type[len("decimal("):-1].split(",")
    return int(precision), int(scale)


# ---------------------------------------------------------------------------
# Extended table state
# ---------------------------------------------------------------------------

#: A partition field: (name, transform, source field id, partition field id).
PField = tuple[str, str, int, int]
#: A sort field: (source field id, transform, direction, null order).
SField = tuple[int, str, str, str]


@dataclass(frozen=True)
class EvoTableState(TableState):
    #: Every partition spec, (spec_id, fields). Empty = only the unpartitioned spec 0.
    specs: tuple[tuple[int, tuple[PField, ...]], ...] = ()
    default_spec_id: int = 0
    #: Iceberg starts partition field ids at 1000 (``last-partition-id`` 999 when
    #: unpartitioned; PartitionSpec.PARTITION_DATA_ID_START).
    last_partition_id: int = 999
    #: len(snapshot_history) when the current default spec was set; an append after
    #: this point wrote files under the current spec.
    spec_marker: int | None = None
    #: Every sort order, (order_id, fields). Empty = only the unsorted order 0.
    sort_orders: tuple[tuple[int, tuple[SField, ...]], ...] = ()
    default_sort_order_id: int = 0
    identifier_ids: tuple[int, ...] = ()
    docs: tuple[tuple[int, str], ...] = ()
    properties: tuple[tuple[str, str], ...] = ()


def evo(table: TableState) -> EvoTableState:
    """The table as an `EvoTableState` (a plain one has the base-fixture defaults)."""
    if isinstance(table, EvoTableState):
        return table
    values = {f.name: getattr(table, f.name) for f in dc_fields(TableState)}
    return EvoTableState(**values)


def all_specs(table: TableState) -> dict[int, tuple[PField, ...]]:
    table = evo(table)
    specs = {0: ()}
    specs.update(dict(table.specs))
    return specs


def current_spec(table: TableState) -> tuple[PField, ...]:
    table = evo(table)
    return all_specs(table)[table.default_spec_id]


def partition_tracked(table: TableState) -> bool:
    """Partition facts are only predicted when this module owns them.

    A plain `TableState` whose `PartitionModel` was changed by an adapter outside
    this module has a spec we did not model: asserting the base defaults there would
    be a false failure, so its partition facts are left unchecked (and say so).
    """
    return isinstance(table, EvoTableState) or not table.partition_spec.fields


def field_id(table: TableState, name: str) -> int | None:
    found = table.schema.by_name(name)
    return found.field_id if found else None


def name_of(table: TableState, fid: int) -> str | None:
    for f in table.schema.fields:
        if f.field_id == fid:
            return f.name
    return None


def set_spec(table: TableState, fields: tuple[PField, ...], fmt: int | None) -> EvoTableState:
    """Make ``fields`` the default spec, reusing an identical existing spec id.

    TableMetadata.Builder.reuseOrCreateNewSpecId (1.10.1-1.12.0): a spec
    ``compatibleWith`` an existing one (same source ids, transforms and names) reuses
    its id; otherwise the id is one more than the highest.
    """
    table = evo(table)
    specs = all_specs(table)
    shape = tuple((n, t, s) for n, t, s, _ in fields)
    spec_id = None
    for sid, existing in sorted(specs.items()):
        if tuple((n, t, s) for n, t, s, _ in existing) == shape:
            spec_id = sid
            break
    if spec_id is None:
        spec_id = max(specs) + 1
        specs[spec_id] = fields
    last = max([table.last_partition_id] + [f[3] for f in fields])
    model = PartitionModel(
        fields=tuple((name_of(table, s) or n, t) for n, t, s, _ in fields),
        spec_id=spec_id,
        historical_spec_ids=tuple(sorted(i for i in specs if i != spec_id)),
    )
    return replace(
        table,
        specs=tuple(sorted((k, v) for k, v in specs.items() if k != 0 or v)),
        default_spec_id=spec_id,
        last_partition_id=last,
        spec_marker=len(table.snapshot_history),
        partition_spec=model,
    )


def new_partition_field(table: TableState, name: str, transform: str, source_id: int,
                        fmt: int | None) -> PField:
    """A new partition field, recycling a historical field id in V2+.

    BaseUpdatePartitionSpec.recycleOrCreatePartitionField: in V2+ a historical field
    with the same source id and transform (and the same name, when one is given) is
    reused; in V1, or when none matches, the next id after last-partition-id.
    """
    table = evo(table)
    if (fmt or 1) >= 2:
        for _sid, spec in sorted(all_specs(table).items()):
            for n, t, s, fid in spec:
                if s == source_id and t == transform and n == name:
                    return (n, t, s, fid)
    return (name, transform, source_id, table.last_partition_id + 1)


def set_sort_order(table: TableState, order: tuple[SField, ...]) -> EvoTableState:
    """TableMetadata.Builder.reuseOrCreateNewSortOrderId: unsorted is always 0; an
    order with the same fields reuses its id; otherwise one more than the highest."""
    table = evo(table)
    if not order:
        return replace(table, default_sort_order_id=0)
    orders = {0: ()}
    orders.update(dict(table.sort_orders))
    for oid, existing in sorted(orders.items()):
        if existing == order:
            return replace(table, default_sort_order_id=oid)
    oid = max(orders) + 1
    orders[oid] = order
    return replace(
        table,
        sort_orders=tuple(sorted((k, v) for k, v in orders.items() if k != 0)),
        default_sort_order_id=oid,
    )


def set_property(table: TableState, key: str, value: str | None) -> EvoTableState:
    table = evo(table)
    props = dict(table.properties)
    if value is None:
        props.pop(key, None)
    else:
        props[key] = value
    return replace(table, properties=tuple(sorted(props.items())))


# ---------------------------------------------------------------------------
# Predicted facts
# ---------------------------------------------------------------------------

def facts_from_state(state: PlanningState | None) -> dict | None:
    """Every metadata fact the model can predict for ``state``'s table.

    Field types are asserted only for types this module knows the metadata spelling
    of. Partition facts only when `partition_tracked`. Docs only for docs the model
    set. Returns ``None`` when there is no table.
    """
    if state is None or not state.table.exists:
        return None
    table = state.table
    facts: dict = {"format_version": table.format_version}
    out_fields = []
    for f in table.schema.fields:
        entry = {"name": f.name, "id": f.field_id, "required": bool(f.required)}
        if is_known_type(f.type):
            entry["type"] = f.type
        out_fields.append(entry)
    docs = dict(evo(table).docs)
    for entry in out_fields:
        if entry["id"] in docs:
            entry["doc"] = docs[entry["id"]]
    facts["fields"] = out_fields
    facts["last_column_id"] = table.schema.next_field_id - 1
    ext = evo(table)
    facts["identifier_field_ids"] = sorted(ext.identifier_ids)
    if partition_tracked(table):
        facts["default_spec_id"] = ext.default_spec_id
        facts["spec_ids"] = sorted(all_specs(ext))
        facts["current_spec_fields"] = [
            {"name": n, "transform": t, "source-id": s, "field-id": fid}
            for n, t, s, fid in current_spec(ext)
        ]
    facts["default_sort_order_id"] = ext.default_sort_order_id
    orders = {0: ()}
    orders.update(dict(ext.sort_orders))
    facts["sort_order_ids"] = sorted(orders)
    facts["sort_order_fields"] = [
        {"source-id": s, "transform": t, "direction": d, "null-order": n}
        for s, t, d, n in orders[ext.default_sort_order_id]
    ]
    if ext.properties:
        facts["properties"] = dict(ext.properties)
    return facts


class EvolutionAdapter(BaseAdapter):
    """Base for Batch B adapters: documented-DDL capability claim + metadata oracle.

    ``metadata_expectation`` is the opt-in hook `runner/execute.py` calls for a
    successful step: ``before`` validates the real pre-state (the fixture) against the
    model, ``after`` is the predicted effect. Subclasses add operation-specific facts
    in `extra_after_facts`.
    """

    minimum_format = 1
    claim_reason = "documented Spark DDL"
    claim_evidence = SPARK_DOCS

    def declare_capability(self, state, args, evidence) -> CapabilityDecision:
        return CapabilityDecision(Capability.SUPPORTED, self.claim_reason,
                                  evidence=self.claim_evidence)

    def extra_after_facts(self, before: PlanningState, after: PlanningState,
                          args: dict) -> dict:
        return {}

    def metadata_expectation(self, before: PlanningState, after: PlanningState,
                             args: dict) -> dict:
        after_facts = facts_from_state(after) or {}
        after_facts.update(self.extra_after_facts(before, after, args))
        if before is not None and before.table.exists:
            after_facts.setdefault("table_uuid_unchanged", True)
            if (after is not None and after.table.exists and len(
                    after.table.snapshot_history) == len(before.table.snapshot_history)):
                # RL-0112 (auditor C-05): a step the model says commits no snapshot
                # (pure DDL) must not commit one, nor advance V3+ row lineage.
                # (next-row-id is not asserted: not validated against every release.)
                after_facts.setdefault("snapshot_count_delta", 0)
        return {"before": facts_from_state(before), "after": after_facts}


def negative_effect(state, outcome: str, reason: str) -> Effect:
    """A structural negative: the rejection leaves the state unchanged, and there is
    no success model (a success is capability drift, never a pass)."""
    if outcome == "expected_rejection":
        return Effect(state, outcome="expected_rejection")
    return Effect(None, unknown=True, reason=reason)


def needs_table(state) -> Decision | None:
    if not state.table.exists:
        return Decision(Applicability.NOT_APPLICABLE, "table does not exist")
    return None


def with_schema(state: PlanningState, schema: SchemaModel, rows=None, **extra) -> PlanningState:
    table = evo(state.table)
    table = replace(table, schema=schema, **({"rows": rows} if rows is not None else {}),
                    **extra)
    return state.with_table(table)


def schema_with_fields(schema: SchemaModel, fields: tuple[SchemaField, ...], *,
                       next_id: int | None = None, bump: int = 1) -> SchemaModel:
    return replace(schema, fields=fields,
                   next_field_id=schema.next_field_id if next_id is None else next_id,
                   schema_id=schema.schema_id + bump)


def add_column_to_rows(rows, name: str, value=None):
    return type(rows).from_dicts([dict(r, **{name: value}) for r in rows.as_dicts()])


def drop_column_from_rows(rows, name: str):
    return type(rows).from_dicts(
        [{k: v for k, v in r.items() if k != name} for r in rows.as_dicts()])


def append_rows(state: PlanningState, new_rows: list[dict], kind: str = "append") -> PlanningState:
    table = state.table
    table = replace(table, rows=table.rows.append(new_rows))
    table = table.with_snapshot(kind, len(table.snapshot_history) + 1)
    return state.with_table(table)


# ---------------------------------------------------------------------------
# Partition transforms, computed independently (Iceberg spec, "Partition Transforms"
# and Appendix B, 32-bit Murmur3 hash)
# ---------------------------------------------------------------------------

def murmur3_32(data: bytes, seed: int = 0) -> int:
    """MurmurHash3 x86 32-bit, as Appendix B of the Iceberg spec requires."""
    c1, c2 = 0xCC9E2D51, 0x1B873593
    h = seed & 0xFFFFFFFF
    length = len(data)
    rounded = length - (length % 4)
    for i in range(0, rounded, 4):
        k = struct.unpack_from("<I", data, i)[0]
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        k = (k * c2) & 0xFFFFFFFF
        h ^= k
        h = ((h << 13) | (h >> 19)) & 0xFFFFFFFF
        h = (h * 5 + 0xE6546B64) & 0xFFFFFFFF
    k = 0
    tail = length & 3
    if tail == 3:
        k ^= data[rounded + 2] << 16
    if tail >= 2:
        k ^= data[rounded + 1] << 8
    if tail >= 1:
        k ^= data[rounded]
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        k = (k * c2) & 0xFFFFFFFF
        h ^= k
    h ^= length
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    return h - (1 << 32) if h & 0x80000000 else h


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATE = date(1970, 1, 1)


def _micros(value: datetime) -> int:
    """Microseconds from the epoch. A naive datetime is a timestamp without zone
    (Iceberg ``timestamp``): its fields are taken as they are, never shifted."""
    aware = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    delta = aware - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _decimal_bytes(value: Decimal) -> bytes:
    """Spec Appendix B: the minimum-length two's-complement big-endian bytes of the
    unscaled value."""
    unscaled = int(value.scaleb(-value.as_tuple().exponent))
    length = max(1, (unscaled + (unscaled < 0)).bit_length() // 8 + 1)
    return unscaled.to_bytes(length, "big", signed=True)


def bucket_hash(value) -> int:
    """Iceberg spec Appendix B (32-bit hash requirements), by source type:

    int / long -> hashLong (8-byte little-endian); decimal -> hashBytes of the minimal
    two's-complement unscaled value; date -> hashInt(days) == hashLong(days);
    timestamp / timestamptz -> hashLong(micros from epoch); string -> UTF-8 bytes;
    binary / fixed -> the bytes. Verified against the spec's own test vectors in
    tests/unit/test_d20_step5.py.
    """
    if isinstance(value, bool):
        raise TypeError("boolean is not bucketable")
    if isinstance(value, int):
        return murmur3_32(struct.pack("<q", value))
    if isinstance(value, str):
        return murmur3_32(value.encode("utf-8"))
    if isinstance(value, Decimal):
        return murmur3_32(_decimal_bytes(value))
    if isinstance(value, datetime):
        return murmur3_32(struct.pack("<q", _micros(value)))
    if isinstance(value, date):
        return murmur3_32(struct.pack("<q", (value - _EPOCH_DATE).days))
    if isinstance(value, (bytes, bytearray)):
        return murmur3_32(bytes(value))
    raise TypeError(f"unsupported bucket source {type(value).__name__}")


def bucket(value, n: int) -> int:
    return (bucket_hash(value) & 0x7FFFFFFF) % n


def truncate_int(value: int, width: int) -> int:
    """Spec: v - (((v % W) + W) % W), so negatives round towards negative infinity."""
    return value - (((value % width) + width) % width)


def truncate_decimal(value: Decimal, width: int) -> Decimal:
    """Spec: the unscaled value truncated like an integer, at the same scale."""
    exponent = value.as_tuple().exponent
    unscaled = int(value.scaleb(-exponent))
    return Decimal(truncate_int(unscaled, width)).scaleb(exponent)


def _local(value: datetime) -> datetime:
    """Fields of a timestamp as the transforms see them: UTC for timestamptz, the
    stored local fields for a timestamp without zone."""
    return value.astimezone(timezone.utc) if value.tzinfo is not None else value


def human_partition_value(transform: str, value) -> str | None:
    """Transform.toHumanString of a source value (None stays None -> "null")."""
    if value is None:
        return None
    if transform == "identity":
        if isinstance(value, datetime):
            raise ValueError("identity of a timestamp source: human string not modelled")
        if isinstance(value, date):
            return value.isoformat()  # TransformUtil.humanDay
        if isinstance(value, (bytes, bytearray)):
            return base64.b64encode(bytes(value)).decode("ascii")
        return str(value)
    if transform.startswith("bucket["):
        return str(bucket(value, int(transform[7:-1])))
    if transform.startswith("truncate["):
        width = int(transform[9:-1])
        if isinstance(value, str):
            return value[:width]
        if isinstance(value, (bytes, bytearray)):
            # Truncate.toHumanString for binary: base64 of the first W bytes.
            return base64.b64encode(bytes(value)[:width]).decode("ascii")
        if isinstance(value, Decimal):
            return str(truncate_decimal(value, width))
        return str(truncate_int(value, width))
    if isinstance(value, datetime):
        local = _local(value)
        if transform == "year":
            return f"{local.year:04d}"
        if transform == "month":
            return f"{local.year:04d}-{local.month:02d}"
        if transform == "day":
            return f"{local.year:04d}-{local.month:02d}-{local.day:02d}"
        if transform == "hour":
            return f"{local.year:04d}-{local.month:02d}-{local.day:02d}-{local.hour:02d}"
    if isinstance(value, date):
        if transform == "year":
            return f"{value.year:04d}"
        if transform == "month":
            return f"{value.year:04d}-{value.month:02d}"
        if transform == "day":
            return value.isoformat()
    raise ValueError(f"no human string for {transform} of {value!r}")


def partition_path(name: str, transform: str, value) -> str:
    """PartitionSpec.partitionToPath for one field: ``name=URL-escaped human value``."""
    from urllib.parse import quote_plus

    human = human_partition_value(transform, value)
    return f"{name}={'null' if human is None else quote_plus(human)}"


def json_timestamp_utc(value: datetime) -> str:
    """Spark 3.5 to_json of a TIMESTAMP in a UTC session: ``yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]``
    (JSONOptions.timestampFormatInWrite; optional sections are printed; millisecond
    precision; ``Z`` for a zero offset)."""
    utc = value.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def json_timestamp_ntz(value: datetime) -> str:
    """Spark 3.5 to_json of a TIMESTAMP_NTZ: ``yyyy-MM-dd'T'HH:mm:ss[.SSS]``."""
    return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}"


def json_binary(value: bytes) -> str:
    """Jackson writeBinary: Base64 (MIME-no-linefeeds variant, i.e. standard)."""
    return base64.b64encode(value).decode("ascii")
