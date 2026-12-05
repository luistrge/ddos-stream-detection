# `streaming/` — Kafka + Spark Structured Streaming (RQ2)

The detector running as a real streaming system: a producer replays flow records into Kafka, a Spark
Structured Streaming job reads them, computes window statistics on the executors, runs the shared
`ddos.filter.Detector` on the driver, and classifies the flagged windows on the executors.

```
 Parquet stream ──► producer.py ──► Kafka topic (8 partitions; rid, t, 77 features — NO labels)
                                          │
                                          ▼
                            job.py (spark-submit, foreachBatch)
                                          │
                                   engine.StreamEngine
        executors: per-record stats → per-window partial sums (one pass) + per-window Parquet store
        driver:    accumulate sums → close windows on the watermark → Detector.decide / close (epoch)
        executors: classify ONLY windows the detector sends (read back from the store) → alarm, labels
```

## Files

| File | What it is |
|---|---|
| `engine.py` | `StreamEngine`: Spark-side driver of the shared detector with **exactly** the simulator's semantics and O(1) work per record. Each micro-batch is one Spark job (`mapInPandas`, no shuffle) that computes per-flow statistics and per-window partial sums, accumulated in the driver; late rows (window already closed) are dropped and counted. In two-stage mode the rows are also written to a per-window store (`k=<window>/*.parquet` on a shared volume), read back only if the closed window is sent to the classifier, and deleted on close. Modes: `two_stage`, `classify_all` (the RQ2 baseline: classifies every record in the same single pass, no store), `filter_only`, `inverted`. `force_send_fraction` sends windows by a hash instead of the filter (used only for the cost model). |
| `job.py` | The Spark Structured Streaming application (`spark-submit`): reads the Kafka topic with the schema written by the producer, parses only the feature columns, and calls `StreamEngine.process` in `foreachBatch`; writes per-window decisions and timings. |
| `producer.py` | Host-side Kafka producer: reads a label-free Parquet stream (it asserts that no `y`/`label` column exists), sends records in event time at a target rate (`--speedup 1` = real pace) with several processes; logs what was sent and when (`producer.jsonl`). |
| `bench.py` | The RQ2 benchmark harness (`make bench CONFIG=…`): builds the density-matched stream, starts the cluster with N workers, runs real-time and saturation runs, samples CPU and memory of every container from cgroups, checks agreement with the simulator, and writes `results/runs/bench_*` and `results/tables/bench_*.csv`. |
| `Dockerfile` | Official Spark 3.5.3 image (Java 17, Python 3) plus pinned Python dependencies (numpy, pandas, pyarrow, LightGBM, scikit-learn, polars) and the Kafka connector jars; the project folder is mounted into the containers by `docker-compose.yml`. |
| `smoke.py`, `smoke.sh` | End-to-end smoke test on a synthetic stream: the job's `windows.csv` must match the simulator. |

The cluster is defined in `../docker-compose.yml`: Kafka 3.9.1 in KRaft mode (official image), Spark
3.5.3 standalone master, workers with 2 cores each (`make up WORKERS=N`), and a driver container. Docker
Desktop was limited to 10 CPUs and about 12 GB.

## How RQ2 is measured (and why this way)

| Quantity | Definition |
|---|---|
| **μ_sat** (throughput) | *Saturation run*: Kafka is first filled with 5 minutes of event time at 32,000 records/s; the job starts afterwards; μ_sat = records processed per second between 30 s after the first batch and the moment 90% of the backlog is processed. |
| **C** (cost) | CPU-seconds of all Spark containers (driver, master, workers; from cgroups) per million records over the same interval. |
| **M** (memory) | Sum over Spark containers of the peak memory sampled every second. |
| **Delay** | *Real-time run* (producer at 8,000 or 16,000 records/s, event-time pace): wall time a window's decision is taken minus wall time its last record was sent. Includes the 2-s watermark lateness. |
| **Sustained** | Kafka lag grows by ≤ 5% of λ per second and the delay of the second half is ≤ the first half + 10 s. |
| **sim_agreement** | Fraction of windows whose (flagged, sent, alarm) decisions equal those of the offline simulator on the same records. |

**Density-matched replay.** A slice of the day has a fixed density ρ0 of records per second of event
time. To offer a rate λ without compressing time (which would change window statistics and the
reference), each record is replicated k = λ/ρ0 times with a small random time shift (or thinned when
k < 1), and the reference is warm-started on the 5 minutes before the slice scaled the same way. This is
declared as synthetic scaling in the paper.

**Why saturation runs.** On one laptop the producer shares CPUs with Kafka and Spark and could not deliver
more than about 14,000 records/s, far below Spark's capacity (μ_sat ≥ 55,418 records/s, median). Raising
the producer's rate would have measured the load generator, so μ is measured from a prefilled topic
(D-018 in `docs/DECISIONS.md`).

**Cost model.** Forcing the fraction of windows classified to f ∈ {0, 0.25, 0.5, 1} on a benign stream
gives C(f) = 109.7 ± 3.4 + (10.5 ± 5.8) f CPU-s per 10⁶ records: classification is ≈9% of Spark's
per-record cost, which is why the filter does not raise throughput on this platform.

## Running

```bash
make up WORKERS=2                                          # Kafka + Spark (2 workers)
make bench CONFIG=experiments/configs/p5_bench_smoke.yaml  # short end-to-end check
bash experiments/run_rq2_campaign.sh                       # full RQ2 campaign (~9 h, plugged in)
uv run python -m ddos.rq2                                  # tables and summary
make down
JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest -m spark   # equivalence tests with local Spark
```
