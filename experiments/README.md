# `experiments/` — one YAML file per experiment

Every result of the project comes from a configuration file in `configs/`, run by a versioned script,
and stored with its code version. Nothing was run "by hand" with parameters that are not written down.

## How an experiment is run

1. **Config.** `configs/<name>.yaml` declares the experiment `kind`, the data (day, time range), the
   scenarios, the detector settings, and a `seed` (or `seeds`). Comments at the top state why it exists.
2. **Hypothesis first.** Before running, an entry with the hypothesis is appended to
   [`docs/EXPERIMENTS.md`](../docs/EXPERIMENTS.md); after running, the result (with the run id) and the
   decision taken are appended to the same entry. This is the `run-experiment` skill in `.claude/skills/`.
3. **Run.** Offline experiments: `make sim CONFIG=experiments/configs/<name>.yaml`
   (= `uv run python -m ddos.run …`). Spark benchmarks: `make bench CONFIG=…`.
4. **Output.** `results/runs/<name>-<UTC timestamp>/` with `config.yaml`, `commit.txt`, `hardware.json`,
   `metrics.json`, `run.log` and per-kind tables (sweeps, episodes, windows). Benchmarks also append
   rows to `results/tables/bench_<name>*.csv`.
5. **Test day.** A config that reads 03-11 must contain `frozen: true`, otherwise the runner refuses it;
   each access is logged automatically as **[TEST-DAY ACCESS]** in `docs/EXPERIMENTS.md`.

## Naming: the prefix is the phase

| Prefix | Phase | Day | What the configs do |
|---|---|---|---|
| `p2_` | 2 — baselines | 01-12 (split) | `p2_classifiers`: six classifiers trained before 12:36:57 and validated after it; quality and inference cost per record. |
| `p3_` | 3 — design exploration (RQ1) | 01-12 validation | `p3_sweep_val*`: threshold sweeps of every filter/reference candidate under real, 1:10, 1:1 and 10:1 replays (`_v3`, `_robust`, `_hold_*` are the successive design iterations; `_seeds` is the final 20-seed run after the methodology review). `p3_ablation_*`: window length (2, 5, 10 s), address entropies, cheap top-8 classifier. |
| `p4_` | 4 — reference of normal (RQ3) | 01-12 validation | `p4_rq3_val*`: attack duration 5–240 min, intensities, legitimate rate changes, for every reference policy (`_v2` alarm-based protection, `_v3` hold, `_final`). |
| `p5_bench*` | 5 — Spark development | 01-12 | Smoke tests and profiling of the harness and the engine (`_smoke*`, `_prof`, `_flood_scan*`, `_flood_store`), plus the first RQ2 campaign configs (`p5_bench`, `p5_bench_rq2_*`, `p5_bench_{benign,flood,costmodel}`) that were superseded when the density confound and the engine's re-scanning were found (D-018). Kept for traceability. |
| `p5_rq2_` | 5 — RQ2 final campaign | 01-12 | `p5_rq2_costmodel` (forced fraction classified f ∈ {0, .25, .5, 1}, 2 workers), `p5_rq2_benign` (benign-dominant slice, 1/2/4 workers, real time 8k/16k + saturation, 3 repeats), `p5_rq2_flood` (DNS flood slice, saturation, real time 8k at 1 worker). Run in sequence by `run_rq2_campaign.sh`. |
| `p6_` | 6 — frozen evaluation | **03-11** | `p6_classifier_final` (refit on all of 01-12, tested on 03-11), `p6_novelty_test` (recall on feature vectors never seen in training), `p6_sweep_test*` (RQ1, 20 seeds; `_top8` cheap classifier), `p6_rq3_test_s0…s4` (RQ3, 5 seeds). |
| `p7_` | post hoc (separate) | 01-12 and 03-11 | `p7_posthoc_alarmfrac_{val,test}`: volume-relative alarm rule, studied only after seeing the test day and reported apart from the frozen results. |

## The RQ2 campaign script

`run_rq2_campaign.sh` runs the three `p5_rq2_*` configs in sequence as a background process independent
of any interactive session: it keeps the laptop awake (`caffeinate`), writes one log per config to
`results/logs/`, and leaves `.started` / `.done` markers (with exit code and end time) in
`results/markers/`, so that progress can be checked and a failure located without reading the logs.
The full campaign took about 9 hours (≈ 0.9 h cost model, 5.8 h benign-dominant, 2.2 h flood).
