"""Severity sweep: graded faults (rescale factor, drift rate) and the learned-contract margin trade-off.

Usage: python run_sweep.py [trials] [out.json]
"""
from __future__ import annotations

import json
import random
import statistics
import sys

import checkers as C
from run_detection import PERIOD, matches, run_traces
from sim import Plant

EDGES, DEVICES = 2, 5
T0_MIN, DUR = 5, 35 * 60 * 1000
FACTORS = [0.8, 0.9, 0.95, 0.98, 1.02, 1.05, 1.1, 1.2, 1.5, 2.0, 2.5]
RATES = [0.25, 0.5, 1, 2, 5, 10]           # noise sigmas per minute
MARGINS = [0.0, 0.1, 0.25, 0.5, 1.0, 2.0]   # learned-contract range margin (fraction of span)


def trial(kind, param, seed, contracts):
    plant = Plant(EDGES, DEVICES, PERIOD, seed=seed)
    rng = random.Random(seed)
    f = plant.inject(kind, t0=T0_MIN * 60_000 + rng.randint(0, 59_999), param=param)
    msgs = list(plant.run(DUR))
    out = {}
    for (name, c), al in zip(contracts, run_traces(msgs, [C.Contracts(c, PERIOD) for _, c in contracts])):
        hit = [a for a in al if matches(a, f) and a[4] == f["metric"]]
        out[name] = (hit[0][0] - f["t0"]) / 1000 if hit else None
    return out


def summarize(lat):
    det = [x for x in lat if x is not None]
    return {"rate": len(det) / len(lat), "median_latency_s": statistics.median(det) if det else None}


def main():
    trials = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    out = sys.argv[2] if len(sys.argv) > 2 else "sweep.json"
    learn = list(Plant(4, 5, PERIOD, seed=999).run(10 * 60 * 1000))
    contracts = [("authored", C.authored_contract())] + [
        (f"learned-m{m}", C.learned_contract(learn, margin=m)) for m in MARGINS]
    res = {"config": {"factors": FACTORS, "rates": RATES, "margins": MARGINS, "trials": trials,
                      "duration_min": DUR / 60000, "t0_min": T0_MIN}, "rescale": {}, "drift": {}, "clean": {}}
    import os
    only = os.environ.get("ONLY")
    plan = [("rescale", FACTORS), ("drift", RATES)]
    if only:
        k, idx = only.split(":")
        full = dict(plan)[k]
        plan = [(k, [full[int(i)] for i in idx.split(",")])]
    for kind, params in plan:
        for p in params:
            lats = {n: [] for n, _ in contracts}
            for i in range(trials):
                r = trial(kind, p, 70_000 + 100 * dict([('rescale', FACTORS), ('drift', RATES)])[kind].index(p) + i + (0 if kind == "rescale" else 5000), contracts)
                for n in lats:
                    lats[n].append(r[n])
            res[kind][str(p)] = {n: summarize(v) for n, v in lats.items()}
            print(kind, p, {n: (v["rate"], v["median_latency_s"]) for n, v in res[kind][str(p)].items()}, flush=True)
    # false alarms per device-hour for each contract on clean runs (2 h)
    if os.environ.get("NO_CLEAN"):
        json.dump(res, open(out, "w"), indent=1)
        return
    cnt = {n: 0 for n, _ in contracts}
    hours = 0
    for i in range(2):
        msgs = list(Plant(EDGES, DEVICES, PERIOD, seed=90_000 + i).run(60 * 60 * 1000))
        for (n, _), al in zip(contracts, run_traces(msgs, [C.Contracts(c, PERIOD) for _, c in contracts])):
            cnt[n] += len(al)
        hours += EDGES * DEVICES
    res["clean"] = {n: cnt[n] / hours for n in cnt}
    print("clean", res["clean"], flush=True)
    json.dump(res, open(out, "w"), indent=1)


if __name__ == "__main__":
    main()
