# `tests/` — what is tested and why

The tests protect the hard rules of the project, not only the code paths.

| File | Marker | What it guarantees |
|---|---|---|
| `test_forbidden_columns.py` | fast | Identifiers (IPs, ports, Flow ID, timestamp, row index, …) can never be model features; the guard raises if they appear. |
| `test_io.py` | fast | CSV → Parquet ingestion and day merge on synthetic CIC-like files (`conftest.py`). |
| `test_simulator.py` | fast | The two extremes (classify all / filter only) behave as expected; **causality** (changing the future does not change past decisions); a contaminated reference hurts a long attack; replay ratios are right; entropy ablation runs; epoch-batched driving (as in Spark) equals window-by-window driving; warm start equals continuation. |
| `test_bench.py` | fast | RQ2 harness logic: density matching (thinning, replication, seeding, **no leakage across the warm-start split**), monotone and label-free streams, lag slope, sustained rule, latency and delay computation, cgroup parsing, flow-weighted f, μ summaries, reference warm start. |
| `test_figures.py` | fast | Number formatting (rounding) and table generation. |
| `test_streaming_equivalence.py` | `spark` | The Spark `StreamEngine` reproduces the simulator's per-window decisions exactly (also with shuffled arrival within the lateness), counts late records, works in every engine mode and with forced routing, and cleans the per-window store. |
| `test_real_data.py` | `slow` | On the real processed data: counts match the paper, no identifier among the features, the stream is sorted and record ids are contiguous. |

```bash
make test                                                     # fast tests (also run by CI and by the edit hook)
JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest -m spark # Spark equivalence (local Spark, Java 17)
uv run pytest -m slow                                         # real data (needs data/processed/)
```

`synth.py` and `conftest.py` build small synthetic CIC-DDoS2019-like streams so that no real data is
needed in CI.
