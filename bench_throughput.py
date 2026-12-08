"""Overhead of each checker: (1) offline per-message cost; (2) end-to-end through a local mosquitto
broker with a paho subscriber that runs the checker in its message callback.

Usage: python bench_throughput.py [out.json]   (starts mosquitto on port 18830 itself)
"""
from __future__ import annotations

import json
import statistics
import subprocess
import sys
import threading
import time

import paho.mqtt.client as mqtt

import checkers as C
import spb
from sim import Plant

PERIOD = 1000
PORT = 18830


def specs(learned):
    return {"none": lambda: C.NoCheck(), "protobuf-schema": lambda: C.ProtoSchema(),
            "typed-registry": lambda: C.TypedRegistry(),
            "contracts-learned": lambda: C.Contracts(learned, PERIOD),
            "contracts-authored": lambda: C.Contracts(C.authored_contract(), PERIOD)}


def offline(msgs, make, reps=3):
    """Microseconds per message, decode cache disabled so each checker pays its own decode."""
    best = None
    for _ in range(reps):
        ch = make()
        spb._cache.clear()
        t0 = time.perf_counter()
        last = 0
        for m in msgs:
            spb._cache.clear()
            ch.feed(m.t, m.topic, m.payload)
            if m.t - last >= PERIOD:
                ch.tick(m.t)
                last = m.t
        dt = (time.perf_counter() - t0) / len(msgs) * 1e6
        best = dt if best is None else min(best, dt)
    return best


def end_to_end(msgs, make):
    """Publish the trace as fast as possible (QoS 1); subscriber runs the checker.
    Returns delivered msgs/s at the subscriber and median publish->checked latency (ms)."""
    ch = make()
    n = len(msgs)
    got, lat, last = [0], [], [time.time()]
    done = threading.Event()

    def on_msg(_c, _u, msg):
        up = getattr(msg.properties, "UserProperty", None) if msg.properties else None
        sent = float(up[0][1]) if up else None
        m = msgs[got[0]] if got[0] < n else None
        ch.feed(m.t if m else 0, msg.topic, msg.payload)
        spb._cache.clear()
        if sent is not None:
            lat.append((time.time() - sent) * 1000)
        got[0] += 1
        last[0] = time.time()
        if got[0] >= n:
            done.set()

    sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
    sub.on_message = on_msg
    sub.connect("127.0.0.1", PORT)
    sub.subscribe("spBv1.0/#", qos=1)
    sub.loop_start()
    time.sleep(0.5)
    pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
    pub.max_inflight_messages_set(1000)
    pub.connect("127.0.0.1", PORT)
    pub.loop_start()
    from paho.mqtt.packettypes import PacketTypes
    from paho.mqtt.properties import Properties
    t0 = time.time()
    for i, m in enumerate(msgs):
        props = None
        if i % 50 == 0:
            props = Properties(PacketTypes.PUBLISH)
            props.UserProperty = ("sent", repr(time.time()))
        info = pub.publish(m.topic, m.payload, qos=1, properties=props)
        if i % 500 == 0:
            info.wait_for_publish(10)
    while not done.wait(1.0):          # stop at completion or after 5 s without a delivery
        if time.time() - last[0] > 5:
            break
    ok = done.is_set()
    el = last[0] - t0
    pub.loop_stop(); sub.loop_stop(); pub.disconnect(); sub.disconnect()
    return {"delivered": got[0], "sent": n, "complete": ok, "msgs_per_s": got[0] / el,
            "median_latency_ms": statistics.median(lat) if lat else None}


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else "throughput.json"
    learned = C.learned_contract(list(Plant(4, 5, PERIOD, seed=999).run(10 * 60 * 1000)))
    msgs = list(Plant(4, 5, PERIOD, seed=7).run(5 * 60 * 1000))  # 6,000+ messages
    res = {"n_msgs": len(msgs), "mean_payload_bytes": statistics.mean(len(m.payload) for m in msgs),
           "offline_us_per_msg": {}, "end_to_end": {}}
    sp = specs(learned)
    for name, make in sp.items():
        res["offline_us_per_msg"][name] = offline(msgs, make)
        print("offline", name, round(res["offline_us_per_msg"][name], 1), flush=True)
    import tempfile
    conf = tempfile.NamedTemporaryFile("w", suffix=".conf", delete=False)
    conf.write(f"listener {PORT} 127.0.0.1\nallow_anonymous true\nmax_queued_messages 0\nmax_inflight_messages 0\n")
    conf.close()
    res["broker_config"] = "max_queued_messages 0 (unlimited), max_inflight_messages 0 (unlimited), QoS 1"
    broker = subprocess.Popen(["mosquitto", "-c", conf.name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1)
    try:
        ver = subprocess.run(["mosquitto", "-h"], capture_output=True, text=True).stdout.splitlines()[0]
        res["broker"] = ver
        for name, make in sp.items():
            runs = [end_to_end(msgs, make) for _ in range(3)]
            res["end_to_end"][name] = {"runs": runs,
                                       "median_msgs_per_s": statistics.median(r["msgs_per_s"] for r in runs)}
            print("e2e", name, round(res["end_to_end"][name]["median_msgs_per_s"]), flush=True)
    finally:
        broker.terminate()
    json.dump(res, open(out, "w"), indent=1)


if __name__ == "__main__":
    main()
