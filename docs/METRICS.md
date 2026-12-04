# METRICS — single definitions (implemented once in `src/ddos/metrics.py`)

Notation: stream time is replay/event time (seconds). Window k covers [k·w, (k+1)·w).

| Metric | Definition | Unit |
|---|---|---|
| **R_flow** | attack flows labeled attack / attack flows | fraction |
| **FPR_flow** | benign flows labeled attack / benign flows | fraction |
| **R_episode** | episodes with ≥1 alarm in [t_a, t_e + grace] / episodes | fraction |
| **D** (per episode) | τ − t_a, where t_a = time of the **first attack record** of the episode and τ = time the first alarm in [t_a, t_e+grace] is emitted. In the simulator τ = end of the alarming window (the window must close). In Spark, τ additionally includes processing latency (reported separately, wall-clock and in replay seconds). Undetected episodes: D = ∞, reported as missed, never averaged. | s |
| **False alarms/h** | alarms raised in windows with **no attack flow**, divided by the benign-only hours in the replay | 1/h |
| **f** (fraction sent) | flows sent to the classifier / all flows | fraction |
| **C** | CPU-seconds per million records (filter + classifier), measured with `time.process_time` in the simulator and from container cgroup CPU usage in Spark | CPU·s / 10⁶ rec |
| **μ** | highest input rate λ (rec/s) at which the Kafka consumer lag does not grow over the measurement window (slope test, see Phase 5) | rec/s |
| **M** | peak memory (simulator: peak RSS; Spark: peak container memory, sum over executors + driver) | MB |

Episode = maximal interval of a single attack label, split where no attack flow of that label arrives
for more than `episode_gap` s (default 60 s). Grace = `w` + 10 s.

Per-flow metrics are computed within each class, so they are insensitive to the benign:attack ratio;
precision and alarm counts are not (Limitation 3).
