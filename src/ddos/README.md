# `src/ddos/` — detection logic and experiment code

This package is the **single implementation** of the detector. The offline simulator (`sim/`) and the
Spark job (`streaming/`) both import it, so a decision taken in an experiment is, by construction, the
decision the streaming system would take (checked by `tests/test_streaming_equivalence.py`).

## Modules by role

### Data
| Module | What it does |
|---|---|
| `schema.py` | Canonical column names and the **forbidden-feature guard**. `model_feature_columns()` is an allow-list of the 77 CICFlowMeter statistics; identifiers (IPs, ports, Flow ID, timestamp, row index, `SimillarHTTP`) and the excluded `Protocol` and `Inbound` columns (D-006) and trivial derivatives can never be model inputs. `assert_no_forbidden()` raises if they appear. |
| `io.py` | CSV → Parquet without ever loading a full CSV in memory (polars lazy/streaming): extracts the zips, casts to reduced dtypes, replaces ±inf by null, merges each day into one chronological stream (10-minute buckets), removes exact duplicates (key excludes the row index and the label) and assigns a contiguous record id `rid`. Availability time `t` = flow start + duration. |
| `data_report.py` | Phase 1 verification: counts vs the Entrega 2 figures, per-minute rates, label profiles, flood episodes → `docs/DATA_REPORT.md` and `results/tables/data_*.csv`. |
| `replay.py` | Offline ground truth and replay scenarios: `ratio_scenario`/`apply_scenario` (1:10, 1:1, 10:1 by thinning attack records and reusing benign records with jitter), `flood_intervals` and `episodes` (flood phases ≥ 1,000 attack records/min, per-second onset), `episodes_in` (drops minor episodes). Labels are used **only** here and in `metrics.py`. |

### Detector (online path — no labels, no identifiers)
| Module | What it does |
|---|---|
| `features.py` | Per-flow transforms and the 7-value **window vector**: log(1 + rate), window means of log(1+·) of forward/backward packets, forward bytes, duration and average packet size, SYN share. Address entropies exist only for the ablation. |
| `reference.py` | The **reference of normal**: EWMA mean/variance per 60-s epoch (α = 0.1), variance floor, Huber clipping at ±3 sd, admission policies (contaminated, protected, sanitized, max-freeze) and a warm-start state (`ref_init`). |
| `filter.py` | `DetectorConfig` (every knob of the design) and `Detector`: scores a window (z-max, rate-z, CUSUM, static threshold, causal quartile rule), decides whether it is flagged and sent to the classifier, raises an alarm from the classifier's labels (≥ 3 records, or a share q post hoc), and closes the epoch by updating the reference with the admission rule (`alarm_hold`: exclude alarmed windows, hold until 12 calm windows). Its `decide / needs_classifier / close` contract is epoch-batched so Spark can call it once per epoch. |
| `classifier.py` | Stage 2: LightGBM and cheaper alternatives (small, top-8 features, no TCP fingerprint, shallow tree, logistic regression), balanced training sample, and the **measured inference cost** in CPU-seconds per million records. |

### Evaluation
| Module | What it does |
|---|---|
| `metrics.py` | Single source of the metric definitions (documented in `docs/METRICS.md`): per-flow R and FPR, true-alarm episode detection R_ep, delay D from the first attack record at the onset, false alarms per hour of attack-free windows, chance-detection probability P_ch, fraction sent f, cost C = c_f + f·c_c. |
| `experiments.py` | Experiment kinds called by the runner: `classifier`, `classifier_novelty`, `sim_sweep` (threshold sweeps × scenarios × seeds), `rq3` (attack-duration, profile and intensity grid; legitimate rate changes). Contains the **test-day guard** (`check_test_access`: refuses non-frozen configs, logs every access) and an integer data fingerprint stored with each run. |
| `run.py` | `python -m ddos.run <config.yaml>`: creates `results/runs/<name>-<UTC timestamp>/` with the config, git commit, hardware description, `metrics.json` and the log. |
| `analysis.py` | The explicit **design-selection criterion**: per candidate, the threshold that minimizes the mean fraction sent subject to equal episode recall, ≤ 3% relative per-flow recall loss and FPR ≤ classify-all + 0.1 pp in every ratio (`--seeds` uses seed means) → `results/tables/rq1_selection*.csv`. |
| `rq2.py` | RQ2 analysis of the Spark benchmark tables: saturation throughput per (scenario, detector, workers), real-time delay summaries and the cost-model fit C(f) = a + b·f with 95% intervals → `results/tables/rq2_*.csv`, `rq2_summary.json`, `paper/final/tables/tab_rq2.tex`. |
| `figures.py` | Every figure and LaTeX table of the paper (`make figures`), read from the latest run of each name; also dumps the plotted numbers to `results/tables/figures_data.json` so they can be verified. |

## Rules the code follows

- Window statistics and filter decisions at time t use only records with availability time ≤ t
  (tested in `tests/test_simulator.py::test_causality_future_does_not_change_past`).
- Labels (`y`, `label`) appear only in offline code (ingestion, data report, training, ground-truth
  episodes, metrics, and the evaluation counts of the simulator), never in `features.py`, `reference.py`
  or `filter.py`; the streaming producer drops them before anything is sent to Kafka.
- No number in the paper is typed by hand: tables are generated by `figures.py` and `rq2.py`.
