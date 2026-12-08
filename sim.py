"""Simulated Sparkplug B plant with labelled fault injection.

The plant has edge nodes with devices; each device publishes a fixed set of metrics
(DBIRTH with names, aliases, datatypes and engineering units, then DDATA by alias).
Time is simulated in milliseconds so detection latency is exact and runs are seeded.

A fault starts at t0 on one (edge, device, metric) and is labelled with that target, so a
checker's alert can be attributed to it.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field

import spb

GROUP = "plant1"

# name, datatype, unit, nominal, noise, lo, hi (physical range), kind
METRICS = [
    ("Temperature", "double", "degC", 65.0, 0.4, 20.0, 110.0, "analog"),
    ("Pressure", "double", "bar", 6.0, 0.05, 0.0, 12.0, "analog"),
    ("SpindleSpeed", "int32", "rpm", 1500, 6, 0, 3000, "analog"),
    ("Vibration", "float", "mm/s", 2.0, 0.15, 0.0, 20.0, "analog"),
    ("PartCount", "uint64", "count", 0, 0, 0, 10**12, "counter"),
    ("State", "string", "", "RUNNING", 0, None, None, "enum"),
    ("Alarm", "boolean", "", False, 0, None, None, "bool"),
]
STATES = ["RUNNING", "IDLE", "SETUP"]

FAULTS = [
    "type_change",        # datatype of a metric changes in DDATA
    "rename_on_rebirth",  # metric renamed in a new DBIRTH
    "unit_change_declared",  # engUnit changes degC->degF in DBIRTH and values follow
    "unit_change_silent",    # values switch to degF, unit property unchanged
    "alias_reuse",        # after rebirth an alias points to a different metric
    "frozen_value",       # analog value stops changing
    "out_of_range",       # physically impossible value
    "seq_gap",            # Sparkplug seq numbers skip / reorder
    "clock_skew",         # metric timestamps 10 minutes ahead (edge clock drift)
    "missing_in_birth",   # a required metric is absent from DBIRTH
    "counter_reset",      # monotonic counter goes backwards without a rebirth
    "rate_drop",          # one metric stops being reported while the device stays alive
]
# graded faults for the severity sweep (take a numeric param)
GRADED = [
    "rescale",            # values jump to param x nominal (e.g. a wrong scale factor), unit unchanged
    "drift",              # set point drifts by param noise-sigmas per minute (sensor drift)
]


@dataclass
class Msg:
    t: int              # ms
    topic: str
    payload: bytes
    edge: str
    device: str | None


@dataclass
class Device:
    name: str
    alias_base: int
    values: dict = field(default_factory=dict)
    names: dict = field(default_factory=dict)   # metric -> published name
    units: dict = field(default_factory=dict)
    types: dict = field(default_factory=dict)
    aliases: dict = field(default_factory=dict)  # metric -> alias
    omit: set = field(default_factory=set)


class Plant:
    def __init__(self, edges=4, devices=5, period_ms=1000, seed=0):
        self.rng = random.Random(seed)
        self.period = period_ms
        self.edges = [f"edge{e}" for e in range(edges)]
        self.devs: dict[str, list[Device]] = {}
        self.seq = {e: 0 for e in self.edges}
        for e in self.edges:
            ds = []
            for d in range(devices):
                dev = Device(f"cell{d}", alias_base=100 * (d + 1))
                for i, (n, dt, u, nom, *_r) in enumerate(METRICS):
                    dev.values[n] = nom if not isinstance(nom, (int, float)) or isinstance(nom, bool) else (
                        nom + (self.rng.random() - 0.5) * 2 * (METRICS[i][4] * 5))
                    if dt == "int32":
                        dev.values[n] = int(dev.values[n])
                    dev.names[n], dev.units[n], dev.types[n] = n, u, dt
                    dev.aliases[n] = dev.alias_base + i
                ds.append(dev)
            self.devs[e] = ds
        self.fault: dict | None = None
        self.clock_ms = 0

    # -- fault plumbing ------------------------------------------------------------------
    def inject(self, kind: str, t0: int, edge: str | None = None, device: str | None = None,
               metric: str | None = None, param: float | None = None):
        edge = edge or self.rng.choice(self.edges)
        want = device or self.rng.choice(self.devs[edge]).name
        dev = next(d for d in self.devs[edge] if d.name == want)
        defaults = {"type_change": "Pressure", "rename_on_rebirth": "Vibration",
                    "unit_change_declared": "Temperature", "unit_change_silent": "Temperature",
                    "alias_reuse": "Pressure", "frozen_value": "Vibration", "out_of_range": "Pressure",
                    "seq_gap": None, "clock_skew": "Temperature", "missing_in_birth": "Vibration",
                    "counter_reset": "PartCount", "rate_drop": "SpindleSpeed",
                    "rescale": "Pressure", "drift": "Pressure"}
        self.fault = {"kind": kind, "t0": t0, "edge": edge, "device": dev.name,
                      "metric": metric or defaults[kind], "applied": False, "param": param}
        return self.fault

    def _apply_fault_state(self, t: int) -> list[Msg]:
        """Called once when t >= t0. Returns extra messages (e.g. a rebirth)."""
        f = self.fault
        f["applied"] = True
        dev = next(d for d in self.devs[f["edge"]] if d.name == f["device"])
        k, m = f["kind"], f["metric"]
        if k == "rename_on_rebirth":
            dev.names[m] = m.lower() + "_rms"
            return [self._dbirth(f["edge"], dev, t)]
        if k == "unit_change_declared":
            dev.units[m] = "degF"
            dev.values[m] = dev.values[m] * 1.8 + 32
            return [self._dbirth(f["edge"], dev, t)]
        if k == "unit_change_silent":
            dev.values[m] = dev.values[m] * 1.8 + 32
        if k == "alias_reuse":
            # swap aliases of Pressure and Vibration; republish birth with swapped aliases
            a, b = dev.aliases["Pressure"], dev.aliases["Vibration"]
            dev.aliases["Pressure"], dev.aliases["Vibration"] = b, a
            return [self._dbirth(f["edge"], dev, t, keep_names=True)]
        if k == "missing_in_birth":
            dev.omit.add(m)
            return [self._dbirth(f["edge"], dev, t)]
        if k == "counter_reset":
            dev.values[m] = max(0, int(dev.values[m]) - 5000)
        if k == "type_change":
            dev.types[m] = "string"
        if k == "rescale":
            dev.values[m] = dev.values[m] * f["param"]
        return []

    # -- encoding ------------------------------------------------------------------------
    def _value_for_wire(self, dev: Device, m: str):
        dt = dev.types[m]
        v = dev.values[m]
        if dt == "string":
            return v if isinstance(v, str) else f"{v:.3f}"
        if dt in ("int32", "int64", "uint64"):
            return int(round(v)) if not isinstance(v, str) else 0
        if dt == "boolean":
            return bool(v)
        if dt in ("float", "double"):
            return float(v) if not isinstance(v, str) else 0.0
        return v

    def _dbirth(self, edge, dev: Device, t, keep_names=False) -> Msg:
        ms = []
        for n, *_ in METRICS:
            if n in dev.omit:
                continue
            props = {"engUnit": dev.units[n]} if dev.units[n] else None
            ms.append(spb.encode_metric(name=dev.names[n], value=self._value_for_wire(dev, n),
                                        datatype=spb.DT[dev.types[n]], alias=dev.aliases[n],
                                        timestamp=t, props=props))
        return self._wrap(edge, dev.name, "DBIRTH", ms, t)

    def _wrap(self, edge, device, mtype, metrics, t) -> Msg:
        seq = self.seq[edge]
        self.seq[edge] = (seq + 1) % 256
        if self.fault and self.fault["applied"] and self.fault["kind"] == "seq_gap" and edge == self.fault["edge"]:
            if self.rng.random() < 0.3:
                self.seq[edge] = (self.seq[edge] + self.rng.randint(2, 9)) % 256
        topic = f"spBv1.0/{GROUP}/{mtype}/{edge}" + (f"/{device}" if device else "")
        return Msg(t, topic, spb.encode_payload(metrics, timestamp=t, seq=seq), edge, device)

    def _step_values(self, dev: Device, t: int, faulted: dict | None):
        for (n, dt, u, nom, noise, lo, hi, kind) in METRICS:
            frozen = faulted and faulted["kind"] == "frozen_value" and faulted["metric"] == n
            if kind == "analog" and not frozen:
                target = nom * (1.8 if (faulted and n == faulted["metric"] and
                                        faulted["kind"] in ("unit_change_silent", "unit_change_declared")) else 1)
                target += 32 if (faulted and n == faulted["metric"] and
                                 faulted["kind"] in ("unit_change_silent", "unit_change_declared")) else 0
                if faulted and n == faulted["metric"] and faulted["kind"] == "rescale":
                    target = nom * faulted["param"]
                if faulted and n == faulted["metric"] and faulted["kind"] == "drift":
                    target = nom + faulted["param"] * noise * (t - faulted["t0"]) / 60_000
                v = dev.values[n] if isinstance(dev.values[n], (int, float)) else nom
                v = v + 0.05 * (target - v) + self.rng.gauss(0, noise)
                if not (faulted and n == faulted["metric"]):
                    v = min(max(v, lo), hi)   # a healthy sensor reports within its physical range
                dev.values[n] = int(round(v)) if dt == "int32" else v
            elif kind == "counter":
                dev.values[n] = int(dev.values[n]) + self.rng.randint(0, 3)
            elif kind == "enum" and self.rng.random() < 0.002:
                dev.values[n] = self.rng.choice(STATES)
            elif kind == "bool" and self.rng.random() < 0.001:
                dev.values[n] = not dev.values[n]

    def run(self, duration_ms: int):
        """Yield messages in time order: births at t=0, then one DDATA per device per period."""
        for e in self.edges:
            yield self._wrap(e, None, "NBIRTH", [spb.encode_metric(name="bdSeq", value=0, datatype=spb.DT["int64"])], 0)
            for dev in self.devs[e]:
                yield self._dbirth(e, dev, 0)
        t = self.period
        while t <= duration_ms:
            for e in self.edges:
                for dev in self.devs[e]:
                    f = self.fault
                    hit = f and f["edge"] == e and f["device"] == dev.name
                    if hit and not f["applied"] and t >= f["t0"]:
                        yield from self._apply_fault_state(t)
                    active = f if (hit and f["applied"]) else None
                    self._step_values(dev, t, active)
                    if active and active["kind"] == "out_of_range":
                        dev.values[active["metric"]] = 250.0 if self.rng.random() < 0.2 else dev.values[active["metric"]]
                    ms = []
                    for n, *_ in METRICS:
                        if active and active["kind"] == "rate_drop" and n == active["metric"]:
                            continue
                        ts = t + 600_000 if (active and active["kind"] == "clock_skew" and n == active["metric"]) else t
                        ms.append(spb.encode_metric(alias=dev.aliases[n], value=self._value_for_wire(dev, n),
                                                    datatype=spb.DT[dev.types[n]], timestamp=ts))
                    yield self._wrap(e, dev.name, "DDATA", ms, t)
            t += self.period
