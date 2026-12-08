# uns-contracts

Data contracts for Sparkplug B / Unified Namespace telemetry: a seeded Sparkplug B plant
simulator with labelled fault injection, four checkers (protobuf schema, typed metric
registry, authored contract, learned contract) and the scripts that produce every number
in the accompanying article.

All data are synthetic. No plant or company data are used.

## Files

| File | What it does |
| --- | --- |
| `spb.py` | Sparkplug B encode/decode helpers, including metric properties (`engUnit`) |
| `sim.py` | Plant simulator (edge nodes, devices, 7 metrics) and the 12 fault types, plus 2 graded faults |
| `checkers.py` | `NoCheck`, `ProtoSchema`, `TypedRegistry`, `Contracts`; `authored_contract()`, `learned_contract()` |
| `run_detection.py` | 12 faults x N trials x all checkers; false alarms on clean runs |
| `run_sweep.py` | Severity sweep (rescale factor, drift rate) and learned-contract margin trade-off |
| `bench_throughput.py` | Per-message cost and end-to-end throughput through a local mosquitto broker |
| `make_tables.py` | Turns the JSON results into the article's tables |

## Reproduce

```bash
pip install paho-mqtt==2.1.0      # mosquitto 2.0.x must be on PATH for the throughput benchmark
python run_detection.py 20 results/detection.json
python run_sweep.py 10 results/sweep.json
python bench_throughput.py results/throughput.json
python make_tables.py results/ ./
```

`vendor/sparkplug_codec.py` is the protobuf-free Sparkplug B codec from the author's
factory-mcp-gateway project (Apache-2.0), vendored so this repository has no other dependencies.

## License

Apache-2.0
