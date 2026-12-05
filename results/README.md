# `results/` — everything the paper's numbers come from

| Folder | Content | Versioned |
|---|---|---|
| `runs/<name>-<UTC timestamp>/` | One folder per run: `config.yaml` (exact config), `commit.txt` (git commit), `hardware.json`, `metrics.json` (all metrics of the run), `run.log`, and per-kind tables (`sweep.csv`, `episodes.csv`, `flood_intervals.csv`, …). Spark benchmark runs (`bench_*`) also hold `windows.csv` (per-window decisions), `lag.csv` (Kafka lag), `cgroup.csv` (CPU/memory samples per container), `summary.json` and the job/producer configs. | yes, except large files (predictions, Parquet replays, `*.jsonl` batch and producer logs, `*.log`) |
| `tables/` | Summary tables built from the runs: data report (`data_*.csv`, `episodes_*.csv`, `floods_*.csv`, `per_minute_*.csv`), design selection (`rq1_selection*.csv`), Spark benchmarks (`bench_<name>.csv` one row per run; `_mu`/`_sat` summaries), RQ2 analysis (`rq2_saturation.csv`, `rq2_realtime.csv`, `rq2_summary.json`), and `figures_data.json` (every number plotted in the paper's figures). | yes |
| `figures/` | Copies of the paper figures (PDF) produced by `make figures`. | yes |
| `logs/` | Console logs of long runs (e.g. the RQ2 campaign) and done-markers of earlier chains. | logs no (`*.log`), markers yes |
| `markers/` | `.started` / `.done` files of the RQ2 campaign chain. | yes |

## Which runs answer which question

| Paper item | Runs / tables |
|---|---|
| Table I, Fig. 2 (dataset) | `tables/data_files.csv`, `tables/per_minute_*.csv`, `tables/floods_*.csv` (`python -m ddos.data_report`) |
| Tables III–IV (classifiers) | `runs/p2_classifiers-20261204T235223Z`, `runs/p6_classifier_final-20261205T002117Z`, `runs/p6_novelty_test-*` |
| RQ1 (Tables V–VII, Figs. 6–9) | `runs/p3_sweep_val_seeds-*`, `runs/p6_sweep_test_seeds-*`, `runs/p6_sweep_test_top8_seeds-*`, `runs/p3_ablation_*_seeds-*`, `runs/p7_posthoc_alarmfrac_*`, `tables/rq1_selection_seeds.csv` |
| RQ2 (Table VIII, Fig. 10) | `runs/bench_p5_rq2_*`, `tables/bench_p5_rq2_*.csv`, `tables/rq2_*.csv`, `tables/rq2_summary.json` |
| RQ3 (Table IX, Figs. 11–13) | `runs/p6_rq3_test_s0` … `s4` (testing day), `runs/p4_rq3_val*` (validation) |

When several runs share a name, the figures use the latest one (`latest()` in `src/ddos/figures.py`);
superseded runs are kept so that every decision in `docs/EXPERIMENTS.md` can be traced back to its data.

## Checking a number

Every number in the paper can be traced: find it in `tables/figures_data.json` or in the run's
`metrics.json`, and the run's `config.yaml` + `commit.txt` reproduce it. The verification of the paper's
numbers against these files is recorded in `docs/RESULTS_VERIFICATION.md`.
