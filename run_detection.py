"""Detection experiment: each fault type x N seeded trials x each checker; plus clean runs for false alarms.

Usage: python run_detection.py [trials] [out.json]
"""
from __future__ import annotations

import json
import random
import statistics
import sys
import time

import checkers as C
from sim import FAULTS, Plant

PERIOD = 1000
DUR = 20 * 60 * 1000
EDGES, DEVICES = 4, 5


def make_checkers(learned):
    return [C.NoCheck(), C.ProtoSchema(), C.TypedRegistry(),
            ("contracts-learned", learned), ("contracts-authored", C.authored_contract())]


def instantiate(spec):
    if isinstance(spec, tuple):
        ch = C.Contracts(spec[1], PERIOD)
        ch.name = spec[0]
        return ch
    return spec.__class__()


def run_traces(msgs, chs):
    """Feed every checker in lockstep (so the decode cache is shared); alerts per checker."""
    alerts = [[] for _ in chs]
    last_tick = 0
    for m in msgs:
        tick = m.t - last_tick >= PERIOD
        if tick:
            last_tick = m.t
        for i, ch in enumerate(chs):
            alerts[i] += ch.feed(m.t, m.topic, m.payload)
            if tick:
                alerts[i] += ch.tick(m.t)
    return alerts


def matches(alert, f):
    t, rule, edge, dev, metric = alert
    if t < f["t0"] or edge != f["edge"]:
        return False
    if rule == "seq":
        return f["kind"] == "seq_gap"
    return dev == f["device"]


def main():
    trials = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    out_path = sys.argv[2] if len(sys.argv) > 2 else "detection.json"
    learn_trace = list(Plant(EDGES, DEVICES, PERIOD, seed=999).run(10 * 60 * 1000))
    learned = C.learned_contract(learn_trace)
    specs = make_checkers(learned)
    names = [s[0] if isinstance(s, tuple) else s.name for s in specs]
    res = {"config": {"edges": EDGES, "devices": DEVICES, "period_ms": PERIOD, "duration_ms": DUR,
                      "trials": trials}, "learned_contract": learned, "faults": {}, "clean": {}}
    t_start = time.time()
    import os
    only = os.environ.get("ONLY_FAULTS")
    kinds = only.split(",") if only else FAULTS
    for kind in kinds:
        per = {n: {"detected": 0, "latency_s": [], "rules": {}} for n in names}
        for i in range(trials):
            seed = 1000 * (FAULTS.index(kind) + 1) + i
            plant = Plant(EDGES, DEVICES, PERIOD, seed=seed)
            rng = random.Random(seed)
            f = plant.inject(kind, t0=rng.randint(5, 10) * 60 * 1000 + rng.randint(0, 999))
            msgs = list(plant.run(DUR))
            for al, n in zip(run_traces(msgs, [instantiate(s) for s in specs]), names):
                hit = [a for a in al if matches(a, f)]
                if hit:
                    per[n]["detected"] += 1
                    per[n]["latency_s"].append((hit[0][0] - f["t0"]) / 1000)
                    r = hit[0][1]
                    per[n]["rules"][r] = per[n]["rules"].get(r, 0) + 1
        for n in names:
            lat = per[n]["latency_s"]
            per[n]["rate"] = per[n]["detected"] / trials
            per[n]["median_latency_s"] = statistics.median(lat) if lat else None
        res["faults"][kind] = per
        print(kind, {n: (per[n]["rate"], per[n]["median_latency_s"]) for n in names}, flush=True)
    # clean runs: false alarms
    n_clean = int(os.environ.get("CLEAN_RUNS", "5"))
    clean_ms = 60 * 60 * 1000
    for n in names:
        res["clean"][n] = {"alerts": 0, "device_hours": 0, "rules": {}}
    clean_off = int(os.environ.get("CLEAN_OFFSET", "0"))
    for i in range(clean_off, clean_off + n_clean):
        msgs = list(Plant(EDGES, DEVICES, PERIOD, seed=50_000 + i).run(clean_ms))
        for al, n in zip(run_traces(msgs, [instantiate(s) for s in specs]), names):
            res["clean"][n]["alerts"] += len(al)
            res["clean"][n]["device_hours"] += EDGES * DEVICES
            for a in al:
                res["clean"][n]["rules"][a[1]] = res["clean"][n]["rules"].get(a[1], 0) + 1
    for n in names:
        c = res["clean"][n]
        c["alerts_per_device_hour"] = c["alerts"] / c["device_hours"] if c["device_hours"] else None
    print("clean", {n: res["clean"][n]["alerts_per_device_hour"] for n in names})
    res["wall_s"] = time.time() - t_start
    json.dump(res, open(out_path, "w"), indent=1)


if __name__ == "__main__":
    main()
