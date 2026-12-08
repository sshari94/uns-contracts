"""Checkers that watch Sparkplug B traffic and raise alerts.

Alert = (t_ms, rule, edge, device, metric_or_None).

* NoCheck         - accepts everything.
* ProtoSchema     - what broker-side schema validation offers: the payload must decode as a
                    Sparkplug B protobuf and the topic must follow the namespace.
* TypedRegistry   - ProtoSchema plus a per-metric datatype registry and required metric names
                    in each DBIRTH, i.e. a typed schema registry applied to decoded payloads.
* Contracts       - data contracts: datatype, unit, physical range, max step, staleness,
                    flatline, monotonic counters, alias stability, timestamp skew and
                    sequence continuity.
"""
from __future__ import annotations

from collections import defaultdict

import spb

TOPIC_TYPES = {"NBIRTH", "NDEATH", "DBIRTH", "DDEATH", "NDATA", "DDATA", "NCMD", "DCMD", "STATE"}


def _parse_topic(topic: str):
    parts = topic.split("/")
    if len(parts) < 4 or parts[0] != "spBv1.0" or parts[2] not in TOPIC_TYPES:
        return None
    return parts[1], parts[2], parts[3], (parts[4] if len(parts) > 4 else None)


class NoCheck:
    name = "none"

    def feed(self, t, topic, payload):
        return []

    def tick(self, t):
        return []


class ProtoSchema(NoCheck):
    name = "protobuf-schema"

    def feed(self, t, topic, payload):
        p = _parse_topic(topic)
        if p is None:
            return [(t, "topic", None, None, None)]
        try:
            spb.decode_payload(payload)
        except Exception:
            return [(t, "decode", p[2], p[3], None)]
        return []


class TypedRegistry(ProtoSchema):
    name = "typed-registry"

    def __init__(self, required: dict[str, int] | None = None):
        self.required = required  # metric name -> datatype; learned from first births if None
        self.alias_name: dict = {}
        self.first: dict = {}

    def feed(self, t, topic, payload):
        out = super().feed(t, topic, payload)
        if out:
            return out
        _g, mtype, edge, dev = _parse_topic(topic)
        pl = spb.decode_payload(payload)
        if mtype == "DBIRTH":
            names = {}
            for m in pl.metrics:
                names[m.name] = m.datatype
                self.alias_name[(edge, dev, m.alias)] = m.name
            ref = self.required or self.first.setdefault((edge, dev), names)
            for n, dt in ref.items():
                if n not in names:
                    out.append((t, "required-missing", edge, dev, n))
            for n, dt in names.items():
                if n not in ref:
                    out.append((t, "unknown-metric", edge, dev, n))
                elif ref[n] != dt:
                    out.append((t, "datatype", edge, dev, n))
        elif mtype == "DDATA":
            ref = self.required or self.first.get((edge, dev), {})
            for m in pl.metrics:
                n = m.name or self.alias_name.get((edge, dev, m.alias))
                if n in ref and m.datatype is not None and m.datatype != ref[n]:
                    out.append((t, "datatype", edge, dev, n))
        return out


class Contracts(TypedRegistry):
    name = "contracts"

    def __init__(self, contract: dict, period_ms: int):
        """contract: metric -> dict(datatype, unit, lo, hi, max_step, kind)."""
        super().__init__({n: c["datatype"] for n, c in contract.items()})
        self.c = contract
        self.period = period_ms
        self.stale_ms = 5 * period_ms
        self.flat_n = 30
        self.skew_ms = 60_000
        self.alias_of: dict = {}            # (edge, dev, name) -> alias, from first birth
        self.last_seen: dict = {}           # (edge, dev, name) -> t
        self.last_val: dict = {}
        self.same_count: dict = defaultdict(int)
        self.seq: dict = {}
        self.live: set = set()
        self.stale_flagged: set = set()

    def feed(self, t, topic, payload):
        out = super().feed(t, topic, payload)
        p = _parse_topic(topic)
        if p is None:
            return out
        _g, mtype, edge, dev = p
        try:
            pl = spb.decode_payload(payload)
        except Exception:
            return out
        if pl.seq is not None and mtype in ("NBIRTH", "DBIRTH", "NDATA", "DDATA", "DDEATH"):
            if mtype == "NBIRTH":
                self.seq[edge] = pl.seq
            else:
                prev = self.seq.get(edge)
                if prev is not None and pl.seq != (prev + 1) % 256:
                    out.append((t, "seq", edge, None, None))
                self.seq[edge] = pl.seq
        if mtype == "DBIRTH":
            props = spb.metric_properties(payload)
            for m, pr in zip(pl.metrics, props):
                if m.name not in self.c:
                    continue
                key = (edge, dev, m.name)
                c = self.c[m.name]
                if c.get("unit") and pr.get("engUnit") != c["unit"]:
                    out.append((t, "unit", edge, dev, m.name))
                a0 = self.alias_of.setdefault(key, m.alias)
                if a0 != m.alias:
                    out.append((t, "alias-changed", edge, dev, m.name))
                self.last_seen[key] = t
                self.live.add(key)
                self.stale_flagged.discard(key)
                self.last_val.pop(key, None)
                self.same_count[key] = 0
            for n in self.c:
                if n not in {m.name for m in pl.metrics}:
                    self.live.discard((edge, dev, n))
        elif mtype == "DDATA":
            for m in pl.metrics:
                n = m.name or self.alias_name.get((edge, dev, m.alias))
                if n not in self.c:
                    continue
                key, c = (edge, dev, n), self.c[n]
                self.last_seen[key] = t
                self.stale_flagged.discard(key)
                if m.timestamp is not None and abs(m.timestamp - t) > self.skew_ms:
                    out.append((t, "timestamp-skew", edge, dev, n))
                v = m.value
                if not isinstance(v, (int, float)) or isinstance(v, bool):
                    continue
                if c.get("lo") is not None and not (c["lo"] <= v <= c["hi"]):
                    out.append((t, "range", edge, dev, n))
                prev = self.last_val.get(key)
                if prev is not None:
                    if c["kind"] == "counter" and v < prev:
                        out.append((t, "monotonic", edge, dev, n))
                    if c.get("max_step") is not None and abs(v - prev) > c["max_step"]:
                        out.append((t, "step", edge, dev, n))
                    if c["kind"] == "analog":
                        self.same_count[key] = self.same_count[key] + 1 if v == prev else 0
                        if self.same_count[key] == self.flat_n:
                            out.append((t, "flatline", edge, dev, n))
                self.last_val[key] = v
        return out

    def tick(self, t):
        out = []
        for key in self.live:
            if key in self.stale_flagged:
                continue
            if t - self.last_seen.get(key, t) > self.stale_ms:
                self.stale_flagged.add(key)
                out.append((t, "stale", key[0], key[1], key[2]))
        return out


def authored_contract():
    """Contract written from the plant specification (the engineer's view)."""
    from sim import METRICS
    c = {}
    for (n, dt, u, nom, noise, lo, hi, kind) in METRICS:
        c[n] = {"datatype": spb.DT[dt], "unit": u or None, "kind": kind, "lo": lo, "hi": hi,
                "max_step": (12 * noise) if kind == "analog" else None}
    return c


def learned_contract(trace, margin=0.10, step_factor=3.0):
    """Contract inferred from a clean trace: observed ranges with a margin, observed max step."""
    from sim import METRICS
    vals = defaultdict(list)
    steps = defaultdict(float)
    last = {}
    names = {}
    for msg in trace:
        p = _parse_topic(msg.topic)
        pl = spb.decode_payload(msg.payload)
        if p[1] == "DBIRTH":
            for m in pl.metrics:
                names[(p[2], p[3], m.alias)] = m.name
        elif p[1] == "DDATA":
            for m in pl.metrics:
                n = names.get((p[2], p[3], m.alias))
                if isinstance(m.value, (int, float)) and not isinstance(m.value, bool):
                    vals[n].append(m.value)
                    k = (p[2], p[3], n)
                    if k in last:
                        steps[n] = max(steps[n], abs(m.value - last[k]))
                    last[k] = m.value
    c = {}
    for (n, dt, u, nom, noise, lo, hi, kind) in METRICS:
        entry = {"datatype": spb.DT[dt], "unit": u or None, "kind": kind, "lo": None, "hi": None, "max_step": None}
        if vals.get(n) and kind == "analog":
            a, b = min(vals[n]), max(vals[n])
            span = max(b - a, 1e-9)
            entry.update(lo=a - margin * span, hi=b + margin * span, max_step=step_factor * steps[n])
        c[n] = entry
    return c
