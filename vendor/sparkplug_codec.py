"""Sparkplug B (Eclipse Tahu, spBv1.0) on MQTT: payload decoding and edge-node session state.

Payloads are protocol buffers. The schema is small and stable, so it is decoded here directly rather
than through a generated module: no protobuf dependency, and nothing to regenerate.

Addresses for tags look like ``group/edge_node:metric`` for an edge node's own metrics and
``group/edge_node/device:metric`` for a device's. Metric names may contain '/', hence the ':'.

The gateway only listens. It never publishes a rebirth request, because that is a command to the
plant; when it sees an alias it has no birth certificate for, it reports the metric as missing and
says that a birth certificate is needed.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


NAMESPACE = "spBv1.0"

# Sparkplug B data types (tahu sparkplug_b.proto, DataType enum).
INT8, INT16, INT32, INT64 = 1, 2, 3, 4
UINT8, UINT16, UINT32, UINT64 = 5, 6, 7, 8
FLOAT, DOUBLE, BOOLEAN, STRING, DATETIME, TEXT, UUID = 9, 10, 11, 12, 13, 14, 15
DATASET, BYTES, FILE, TEMPLATE = 16, 17, 18, 19
_SIGNED_BITS = {INT8: 8, INT16: 16, INT32: 32, INT64: 64}
_INTEGER = {INT8, INT16, INT32, INT64, UINT8, UINT16, UINT32, UINT64}
_TEXT = {STRING, TEXT, UUID}

# Array types (Sparkplug 3.0): packed little-endian into bytes_value.
INT8_ARRAY, INT16_ARRAY, INT32_ARRAY, INT64_ARRAY = 22, 23, 24, 25
UINT8_ARRAY, UINT16_ARRAY, UINT32_ARRAY, UINT64_ARRAY = 26, 27, 28, 29
FLOAT_ARRAY, DOUBLE_ARRAY, BOOLEAN_ARRAY, STRING_ARRAY, DATETIME_ARRAY = 30, 31, 32, 33, 34
_PACKED = {
    INT8_ARRAY: "b",
    INT16_ARRAY: "h",
    INT32_ARRAY: "i",
    INT64_ARRAY: "q",
    UINT8_ARRAY: "B",
    UINT16_ARRAY: "H",
    UINT32_ARRAY: "I",
    UINT64_ARRAY: "Q",
    FLOAT_ARRAY: "f",
    DOUBLE_ARRAY: "d",
    DATETIME_ARRAY: "q",
}
ARRAYS = {*_PACKED, BOOLEAN_ARRAY, STRING_ARRAY}
# The scalar type each array type holds, for the plant model.
ARRAY_ELEMENT = {
    **{a: s for a, s in zip(range(INT8_ARRAY, UINT64_ARRAY + 1), range(INT8, UINT64 + 1), strict=True)},
    FLOAT_ARRAY: FLOAT,
    DOUBLE_ARRAY: DOUBLE,
    BOOLEAN_ARRAY: BOOLEAN,
    STRING_ARRAY: STRING,
    DATETIME_ARRAY: DATETIME,
}


class SparkplugError(ValueError):
    pass


# -- protobuf wire format ------------------------------------------------------------------


def _varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = shift = 0
    while True:
        if pos >= len(buf):
            raise SparkplugError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not b & 0x80:
            return result, pos
        shift += 7
        if shift > 63:
            raise SparkplugError("varint too long")


def _fields(buf: bytes):
    """Yield (field number, wire type, value) for each field of one message."""
    pos = 0
    while pos < len(buf):
        key, pos = _varint(buf, pos)
        num, wire = key >> 3, key & 7
        if wire == 0:
            value, pos = _varint(buf, pos)
        elif wire == 1:
            if pos + 8 > len(buf):
                raise SparkplugError("truncated fixed64")
            value, pos = buf[pos : pos + 8], pos + 8
        elif wire == 2:
            length, pos = _varint(buf, pos)
            if pos + length > len(buf):
                raise SparkplugError("truncated field")
            value, pos = buf[pos : pos + length], pos + length
        elif wire == 5:
            if pos + 4 > len(buf):
                raise SparkplugError("truncated fixed32")
            value, pos = buf[pos : pos + 4], pos + 4
        else:
            raise SparkplugError(f"unsupported wire type {wire}")
        yield num, wire, value


@dataclass
class Metric:
    name: str | None = None
    alias: int | None = None
    timestamp: int | None = None  # ms since the epoch
    datatype: int | None = None
    value: Any = None
    is_null: bool = False
    is_historical: bool = False
    is_transient: bool = False
    supported: bool = True  # False (as a scalar plant value) for datasets, templates, bytes, files
    malformed: str | None = None  # why the value could not be decoded
    dataset: DataSet | None = None  # decoded DataSet, when datatype is DATASET
    template: Template | None = None  # decoded Template, when datatype is TEMPLATE


@dataclass
class Payload:
    timestamp: int | None = None
    seq: int | None = None
    metrics: list[Metric] = field(default_factory=list)


@dataclass
class DataSet:
    """A Sparkplug DataSet metric value: named, typed columns and their rows."""

    columns: list[str] = field(default_factory=list)
    types: list[int] = field(default_factory=list)  # Sparkplug DataType per column
    rows: list[list[Any]] = field(default_factory=list)


@dataclass
class TemplateParameter:
    name: str | None = None
    type: int | None = None  # Sparkplug DataType
    value: Any = None


@dataclass
class Template:
    """A Sparkplug Template metric: a UDT definition (``is_definition``) or an instance of one."""

    version: str | None = None
    template_ref: str | None = None  # definition this instance refers to; None/"" for a definition
    is_definition: bool = False
    parameters: list[TemplateParameter] = field(default_factory=list)
    metrics: list[Metric] = field(default_factory=list)  # member metrics


def _metric(buf: bytes) -> Metric:
    m = Metric()
    raw: Any = None
    for num, _wire, v in _fields(buf):
        if num == 1:
            m.name = v.decode("utf-8")
        elif num == 2:
            m.alias = v
        elif num == 3:
            m.timestamp = v
        elif num == 4:
            m.datatype = v
        elif num == 5:
            m.is_historical = bool(v)
        elif num == 6:
            m.is_transient = bool(v)
        elif num == 7:
            m.is_null = bool(v)
        elif num in (10, 11):
            raw = v
        elif num == 12:
            raw = struct.unpack("<f", v)[0]
        elif num == 13:
            raw = struct.unpack("<d", v)[0]
        elif num == 14:
            raw = bool(v)
        elif num == 15:
            raw = v.decode("utf-8")
        elif num == 16:
            raw = v
        elif num == 17:
            m.dataset = _decode_dataset(v)  # dataset_value
            m.supported = False
        elif num == 18:
            m.template = _decode_template(v)  # template_value
            m.supported = False
        elif num == 19:
            m.supported = False  # extension_value: not a plant value
    if m.is_null:
        return m
    dt = m.datatype
    if dt in ARRAYS:
        if not isinstance(raw, bytes):
            m.supported = False
            return m
        try:
            m.value = _unpack_array(dt, raw)
        except SparkplugError as e:
            m.malformed = str(e)  # only this metric is lost, not the rest of the message
        return m
    if isinstance(raw, bytes):
        m.supported = False  # Bytes and File metrics: binary data, not a plant value
        return m
    if dt in _SIGNED_BITS and isinstance(raw, int):
        bits = _SIGNED_BITS[dt]
        raw &= (1 << bits) - 1
        if raw >= 1 << (bits - 1):  # two's complement, as the spec stores signed values unsigned
            raw -= 1 << bits
    elif dt in (UINT8, UINT16, UINT32, UINT64, DATETIME) and isinstance(raw, int):
        pass
    elif dt is not None and dt not in _INTEGER | _TEXT | {FLOAT, DOUBLE, BOOLEAN, DATETIME}:
        m.supported = False
    m.value = raw
    return m


def _unpack_array(dt: int, raw: bytes) -> list[Any]:
    if dt == STRING_ARRAY:
        if raw and not raw.endswith(b"\0"):
            raise SparkplugError("string array is not null-terminated")
        return [p.decode("utf-8") for p in raw.split(b"\0")[:-1]]
    if dt == BOOLEAN_ARRAY:
        if len(raw) < 4:
            raise SparkplugError("truncated boolean array")
        (count,) = struct.unpack_from("<I", raw)
        bits = raw[4:]
        if len(bits) * 8 < count:
            raise SparkplugError("truncated boolean array")
        return [bool(bits[i // 8] & (0x80 >> (i % 8))) for i in range(count)]
    code = _PACKED[dt]
    size = struct.calcsize(code)
    if len(raw) % size:
        raise SparkplugError(f"array of {len(raw)} bytes does not hold whole {size}-byte values")
    return list(struct.unpack(f"<{len(raw) // size}{code}", raw))


def _pack_array(dt: int, values: list[Any]) -> bytes:
    if dt == STRING_ARRAY:
        return b"".join(v.encode() + b"\0" for v in values)
    if dt == BOOLEAN_ARRAY:
        bits = bytearray((len(values) + 7) // 8)
        for i, v in enumerate(values):
            if v:
                bits[i // 8] |= 0x80 >> (i % 8)
        return struct.pack("<I", len(values)) + bytes(bits)
    return struct.pack(f"<{len(values)}{_PACKED[dt]}", *values)


def _as_signed(raw: int, dt: int | None) -> int:
    """Interpret a Sparkplug integer, stored unsigned on the wire, per its column/parameter type."""
    if dt in _SIGNED_BITS:
        bits = _SIGNED_BITS[dt]
        raw &= (1 << bits) - 1
        if raw >= 1 << (bits - 1):  # two's complement
            raw -= 1 << bits
    return raw


def _unpack_varints(buf: bytes) -> list[int]:
    out: list[int] = []
    pos = 0
    while pos < len(buf):
        val, pos = _varint(buf, pos)
        out.append(val)
    return out


def _decode_dataset_value(buf: bytes, dt: int | None) -> Any:
    val: Any = None
    for num, _wire, v in _fields(buf):
        if num in (1, 2):  # int_value / long_value
            val = _as_signed(v, dt)
        elif num == 3:  # float_value
            val = struct.unpack("<f", v)[0]
        elif num == 4:  # double_value
            val = struct.unpack("<d", v)[0]
        elif num == 5:  # boolean_value
            val = bool(v)
        elif num == 6:  # string_value
            val = v.decode("utf-8")
    return val


def _decode_dataset_row(buf: bytes, types: list[int]) -> list[Any]:
    values: list[Any] = []
    for num, _wire, v in _fields(buf):
        if num == 1:  # repeated DataSetValue
            dt = types[len(values)] if len(values) < len(types) else None
            values.append(_decode_dataset_value(v, dt))
    return values


def _decode_dataset(buf: bytes) -> DataSet:
    fields = list(_fields(buf))
    columns: list[str] = []
    types: list[int] = []
    for num, wire, v in fields:
        if num == 2:  # repeated string columns
            columns.append(v.decode("utf-8"))
        elif num == 3:  # repeated uint32 types (packed or unpacked)
            types.extend(_unpack_varints(v)) if wire == 2 else types.append(v)
    rows = [_decode_dataset_row(v, types) for num, _w, v in fields if num == 4]
    return DataSet(columns=columns, types=types, rows=rows)


def _decode_parameter(buf: bytes) -> TemplateParameter:
    fields = list(_fields(buf))
    pr = TemplateParameter()
    for num, _wire, v in fields:  # read the type first; the value is interpreted against it
        if num == 2:
            pr.type = v
    for num, _wire, v in fields:
        if num == 1:  # name
            pr.name = v.decode("utf-8")
        elif num in (3, 4):  # int_value / long_value
            pr.value = _as_signed(v, pr.type)
        elif num == 5:  # float_value
            pr.value = struct.unpack("<f", v)[0]
        elif num == 6:  # double_value
            pr.value = struct.unpack("<d", v)[0]
        elif num == 7:  # boolean_value
            pr.value = bool(v)
        elif num == 8:  # string_value
            pr.value = v.decode("utf-8")
    return pr


def _decode_template(buf: bytes) -> Template:
    t = Template()
    for num, _wire, v in _fields(buf):
        if num == 1:  # version
            t.version = v.decode("utf-8")
        elif num == 2:  # repeated Metric (member metrics)
            t.metrics.append(_metric(v))
        elif num == 3:  # repeated Parameter
            t.parameters.append(_decode_parameter(v))
        elif num == 4:  # template_ref
            t.template_ref = v.decode("utf-8")
        elif num == 5:  # is_definition
            t.is_definition = bool(v)
    return t


def decode_payload(buf: bytes) -> Payload:
    p = Payload()
    for num, _wire, v in _fields(buf):
        if num == 1:
            p.timestamp = v
        elif num == 2:
            p.metrics.append(_metric(v))
        elif num == 3:
            p.seq = v
    return p


def _key(num: int, wire: int) -> bytes:
    return _put_varint((num << 3) | wire)


def _put_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _bytes_field(num: int, data: bytes) -> bytes:
    return _key(num, 2) + _put_varint(len(data)) + data


def encode_metric(
    name: str | None = None,
    value: Any = None,
    datatype: int | None = None,
    alias: int | None = None,
    timestamp: int | None = None,
    is_null: bool = False,
) -> bytes:
    """One metric, encoded. For tests and simulators; the gateway itself never publishes."""
    out = b""
    if name is not None:
        out += _bytes_field(1, name.encode())
    if alias is not None:
        out += _key(2, 0) + _put_varint(alias)
    if timestamp is not None:
        out += _key(3, 0) + _put_varint(timestamp)
    if datatype is not None:
        out += _key(4, 0) + _put_varint(datatype)
    if is_null:
        return out + _key(7, 0) + b"\x01"
    if value is None:
        return out
    if datatype in ARRAYS:
        out += _bytes_field(16, _pack_array(datatype, list(value)))
    elif datatype in (INT8, INT16, INT32, UINT8, UINT16, UINT32):
        out += _key(10, 0) + _put_varint(value & 0xFFFFFFFF)
    elif datatype in (INT64, UINT64, DATETIME):
        out += _key(11, 0) + _put_varint(value & 0xFFFFFFFFFFFFFFFF)
    elif datatype == FLOAT:
        out += _key(12, 5) + struct.pack("<f", value)
    elif datatype == DOUBLE:
        out += _key(13, 1) + struct.pack("<d", value)
    elif datatype == BOOLEAN:
        out += _key(14, 0) + (b"\x01" if value else b"\x00")
    elif datatype in _TEXT:
        out += _bytes_field(15, value.encode())
    else:
        raise ValueError(f"cannot encode datatype {datatype}")
    return out


def encode_payload(metrics: list[bytes], timestamp: int | None = None, seq: int | None = None) -> bytes:
    out = b""
    if timestamp is not None:
        out += _key(1, 0) + _put_varint(timestamp)
    for m in metrics:
        out += _bytes_field(2, m)
    if seq is not None:
        out += _key(3, 0) + _put_varint(seq)
    return out


# -- session state -------------------------------------------------------------------------


@dataclass
class _Node:
    online: bool = False
    bd_seq: int | None = None
    aliases: dict[int, tuple[str | None, str]] = field(default_factory=dict)  # alias -> (device, name)
    dead_devices: set[str] = field(default_factory=set)


