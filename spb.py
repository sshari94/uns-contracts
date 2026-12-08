"""Sparkplug B encode/decode helpers for the UNS-contracts study.

Reuses the protobuf-free decoder of factory-mcp-gateway and adds metric properties
(PropertySet, Sparkplug field 9), which carry the engineering unit ("engUnit").
"""
from __future__ import annotations

import os
import struct
import sys

# Protobuf-free Sparkplug B codec, vendored from factory-mcp-gateway (Apache-2.0, same author).
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))
import sparkplug_codec as sp  # noqa: E402

_cache: dict = {}


def decode_payload(payload: bytes):
    """Decode with a small cache so several checkers fed the same message decode it once.
    Callers must not mutate the result."""
    r = _cache.get(payload)
    if r is None:
        if len(_cache) > 512:
            _cache.clear()
        r = _cache[payload] = sp.decode_payload(payload)
    return r


encode_payload = sp.encode_payload
_key, _put_varint, _bytes_field, _fields = sp._key, sp._put_varint, sp._bytes_field, sp._fields
DT = {"float": sp.FLOAT, "double": sp.DOUBLE, "int32": sp.INT32, "uint64": sp.UINT64,
      "string": sp.STRING, "boolean": sp.BOOLEAN, "int64": sp.INT64}


def _propertyset(props: dict[str, str]) -> bytes:
    out = b""
    for k in props:
        out += _bytes_field(1, k.encode())
    for v in props.values():
        pv = _key(1, 0) + _put_varint(sp.STRING) + _bytes_field(8, str(v).encode())
        out += _bytes_field(2, pv)
    return out


def encode_metric(name=None, value=None, datatype=None, alias=None, timestamp=None,
                  props: dict[str, str] | None = None, is_null=False) -> bytes:
    raw = sp.encode_metric(name=name, value=value, datatype=datatype, alias=alias,
                           timestamp=timestamp, is_null=is_null)
    if props:
        raw += _bytes_field(9, _propertyset(props))
    return raw


def metric_properties(payload: bytes) -> list[dict[str, str]]:
    """Properties of each metric in payload order (empty dict when absent)."""
    out = []
    for num, wire, val in _fields(payload):
        if num != 2:
            continue
        props: dict[str, str] = {}
        for mnum, _w, mval in _fields(val):
            if mnum != 9:
                continue
            keys, vals = [], []
            for pnum, _pw, pval in _fields(mval):
                if pnum == 1:
                    keys.append(pval.decode())
                elif pnum == 2:
                    s = None
                    for vnum, _vw, vv in _fields(pval):
                        if vnum == 8:
                            s = vv.decode()
                    vals.append(s)
            props = dict(zip(keys, vals))
        out.append(props)
    return out
