# Early and Adaptive DDoS Detection on Kafka + Spark

Final project of the course *Sistemas de Procesamiento de Big Data* (Universidad Diego Portales).
Authors: Mateo Solari López, Isidora Bravo Ortiz, Luis Trigueros Espada.

The repository holds everything behind the final paper, **"Early and Adaptive DDoS Attack Detection in
High-Volume Network Flows Using Distributed Stream Processing and Machine Learning"**: the detector, the
offline simulator, the Kafka + Spark Structured Streaming pipeline, every experiment configuration and
result, the decision log, and the paper itself in English and Spanish.

| What | Where |
|---|---|
| Final paper (English, IEEEtran, 17 pp) | [`paper/final/paper_final.pdf`](paper/final/paper_final.pdf) |
| Spanish version (faithful translation) | [`paper/final/paper_final_es.pdf`](paper/final/paper_final_es.pdf) |
| Graded state-of-the-art draft (Entrega 2, read-only) | [`paper/entrega2/`](paper/entrega2) |
| Where the project stands | [`docs/STATUS.md`](docs/STATUS.md) |
| Every design decision, with alternatives and reasons | [`docs/DECISIONS.md`](docs/DECISIONS.md) |
| Every experiment, with its hypothesis written before running | [`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md) |

---

## 1. The problem in one paragraph

A stream of flow records (CICFlowMeter, 77 statistical features per flow) arrives at a rate λ(t). A
detector must raise an alarm soon after an attack starts and label each record, using only past
records and never the labels. Analyzing every flow with a classifier is accurate but costly, so the
paper formulates detection as a trade-off between delay D, false positives (FPR), missed attacks
(1−R) and processing cost per record C, under throughput (μ ≥ λ) and memory constraints, and asks:

- **RQ1** — how far can C be reduced (by classifying less) before quality degrades?
- **RQ2** — how do throughput, delay and memory scale on Kafka + Spark as the load grows?
- **RQ3** — how reliable is a "reference of normal" learned from recent traffic when an attack is part of it?

## 2. The solution

A **two-stage detector** (`src/ddos/filter.py`):

1. **Window statistics.** Records are grouped in tumbling windows of 10 s of availability time (flow start
   + duration). Each window becomes 7 identifier-free statistics: log record rate, window means of
   log(1+·) of forward/backward packets, forward bytes, duration, average packet size, and SYN share.
2. **Filter.** A z-max score against a **reference of normal** (EWMA mean/variance per 60-s epoch,
   Huber-clipped). Windows with score > θ = 1.5 are *flagged*; the rest are labeled benign at no cost.
3. **Classifier.** A LightGBM model (200 trees, 63 leaves, 65 features) labels the records of flagged
   windows only. A window with ≥ 3 records labeled attack raises an **alarm**.
4. **Protected reference.** A window that raised a confirmed alarm never enters the reference, and after
   an alarm the reference stays closed (*hold*) until 12 calm windows (2 min). This was chosen after we
   found that protecting with the filter's own flag freezes the reference (truncation bias), and that no
   protection lets a flood become "normal" within minutes (decisions D-013, D-014).

The same pure functions drive an **offline causal simulator** (`sim/`) and the **Spark job**
(`streaming/`); a test checks, window by window, that both take identical decisions.

## 3. Main results (all numbers come from `results/`, see the paper for the full picture)

| RQ | Answer | Key number | Source runs |
|---|---|---|---|
| RQ1 | Analyzing less only saves when traffic is mostly benign **and** the classifier transfers. | Validation, 10:1 benign:attack: −34% classification cost (C 3.26 → 2.14 CPU-s/10⁶), recall 0.926 → 0.913. Test day: the classifier's FPR rises from 0.02% to 3%, its false alarms keep the reference closed and the detector sends 98% of records. | `p3_sweep_val_seeds-20261205T050443Z`, `p6_sweep_test_seeds-20261205T050902Z` |
| RQ2 | Throughput scales sub-linearly with workers; the filter does not raise Spark throughput. | μ_sat 61,051 → 125,433 rec/s (1 → 4 workers, ×2.05); 8k rec/s sustained in 24/24 runs with 2.3–3.3 s added delay; classification is ≈9% of Spark's per-record cost (C(f) = 109.7 + 10.5 f). | `bench_p5_rq2_*`, `results/tables/rq2_summary.json` |
| RQ3 | An unprotected reference absorbs a flood; protection by the two-stage decision + hold keeps recall. | Contaminated: recall 0.06–0.27 after 240 min. Alarm + hold: 0.98–1.00 (high intensity, step/ramp/pulse), 0.78–0.87 at low intensity, except slow low-intensity ramps (0.52). | `p6_rq3_test_s0` … `s4` |

Negative results are reported as such: the test-day failure of the filter (RQ1) and the absence of a
throughput gain on Spark (RQ2) are findings of the paper, not omissions.

---

## 4. How we worked (philosophy)

These principles were fixed before any code was written (`docs/PROMPT_CLAUDE_CODE.md`, `CLAUDE.md`)
and enforced by tests, hooks and independent audits:

1. **Correct and honest over fast.** A well-measured negative result is worth as much as a positive one.
   Accuracy near 100% is treated as a symptom of leakage first, not as success.
2. **No invented or rounded-up numbers.** Every figure in the paper comes from `results/` and a versioned
   script (`src/ddos/figures.py`, `src/ddos/rq2.py`, `src/ddos/analysis.py`), and was checked by a
   read-only `results-verifier` agent (`docs/RESULTS_VERIFICATION.md`).
3. **Strict out-of-time protocol.** All training and design choices use the training day (01-12), split
   in time at 12:36:57. The testing day (03-11) is used only with frozen configurations; every access is
   logged automatically as **[TEST-DAY ACCESS]** in `docs/EXPERIMENTS.md`, and the runner refuses any
   test-day run whose config is not marked `frozen: true` (`src/ddos/experiments.py`).
4. **No identifiers as features, no labels online.** IPs, ports, Flow ID, timestamps and derivatives are
   blocked by an allow-list (`src/ddos/schema.py`) and a test (`tests/test_forbidden_columns.py`). Labels
   never travel through Kafka, the filter, the reference or the alarm; the producer sends only a record
   id, the availability time and the feature columns.
5. **One implementation of the detection logic.** Pure functions in `src/ddos/`, driven by both the
   simulator and Spark; equivalence tests (`tests/test_streaming_equivalence.py`) and a per-run
   `sim_agreement` check in every Spark benchmark (1.0 in all saturation runs).
6. **Hypothesis before experiment.** Every experiment is a YAML file with a seed; its hypothesis is written
   in `docs/EXPERIMENTS.md` *before* it runs, and its result and the decision taken are appended after.
   Each run is stored in `results/runs/<run_id>/` with config, git commit, hardware and metrics.
7. **Decisions are written down.** `docs/DECISIONS.md` (D-001 … D-019) records what was decided, the
   alternatives and why. Limitations that cannot be fixed are declared in `docs/LIMITATIONS.md`.
8. **Fair comparisons.** Baselines are tuned by the same selection criterion as our detector (static
   threshold, inverted hand-off of Pandey & Mishra with a non-freezing reference, causal quartile rule),
   randomized experiments use 20 seeds, and performance runs use ≥ 3 repeats with median and range.
9. **Claims are scoped to evidence.** The professor's feedback on Entrega 2 was to control unsupported
   generalizations; every claim of the paper was audited against the cited PDFs and our results
   (`docs/CLAIMS_AUDIT.md`, 142 claims).

### What went wrong and how it was corrected (kept on purpose)

- The first leakage audit found the train/validation split boundary 0.37 s too late → fixed and re-run.
- An independent methodology review (`docs/METHOD_REVIEW.md`, 3 blockers, 11 major issues) found that the
  first episode metric credited alarms that were not caused by attack records, that baselines were not
  tuned fairly, and that single-seed results were optimistic → new metrics, fair baselines, 20 seeds
  (D-017); the design selection was re-run and chose the same configuration.
- The first RQ2 campaign confounded load with replay density and the first Spark engine re-scanned
  pending rows (cost grew with window size) → density-matched replay and an O(1)-per-record engine
  (D-018). The laptop also went to sleep mid-campaign once → `caffeinate` and per-run container checks.
- On a single host the load generator could not exceed ≈14k rec/s, far below Spark's capacity → μ is
  measured from a prefilled Kafka topic (saturation runs) and the 16k real-time runs are reported as a
  load-generator limit.

---

## 5. How the work was organized (agents)

The project was carried out with **Claude Code** acting as an orchestrator under the supervision of the
authors, with a team of specialized sub-agents (`.claude/agents/`, details in
[`.claude/README.md`](.claude/README.md)):

| Role | Model / effort | Job | Writes? |
|---|---|---|---|
| Main session (orchestrator) | Opus / high | Plans phases, designs experiments, interprets results, decides, writes the paper | yes |
| `implementer` | Sonnet / medium | Implements one fully specified milestone with its tests | yes |
| `Explore` | Haiku / low | Finds code and facts, answers with `file:line` | no |
| `log-reader` | Haiku / low | Summarizes long Spark/Kafka/experiment logs in ≤ 15 lines | no |
| `results-verifier` | Sonnet / medium | Checks every number of a text against `results/` | no |
| `leakage-auditor` | Opus / high | Audits train/test leakage, forbidden features, labels online, test-day tuning | no |
| `claim-auditor` | Opus / high | Audits every claim of the paper against the cited PDFs and our results | no |

Why this split: the expensive model is kept for judgment (design, interpretation, writing, audits), the
cheaper ones do bounded work, and the auditors are **read-only and independent** of the code they audit.
Heavy outputs (logs, big files) never enter the main context: they go to files and are summarized by an
agent. Two **hooks** enforce the hard rules mechanically (writes to `data/raw/`, `paper/entrega2/` and
`refs/` are blocked; every Python edit is linted and, under `src/`, triggers the fast tests), and two
**skills** standardize the routine steps (`run-experiment`, `phase-close`).

### Phases

Each phase ended with tests, an audit, a `docs/STATUS.md` update, a pull request merged into `main`
and a git tag.

| Phase | Content | Tag / PR |
|---|---|---|
| 0 | Infrastructure: uv project, Docker (Kafka KRaft + Spark), agents, hooks, CI, `docs/SPEC.md` | `phase-0` / #1 |
| 1 | Data: CSV → Parquet, global chronological merge, de-duplication, counts vs the paper, `docs/DATA_REPORT.md` | `phase-1` / #2 |
| 2 | Classifier baselines (quality and per-record inference cost) + Kafka/Spark pipeline and equivalence test | `phase-2` / #3 |
| 3 | Design exploration in the simulator: filters, references, windows, thresholds, selection criterion | `phase-3` / #4 |
| 4 | RQ3 on validation: contaminated vs protected references, freezing, recovery | `phase-4` / #4 |
| 5 | RQ2 on Kafka + Spark: O(1) engine, density-matched bench, saturation and real-time runs, cost model | `phase-5` / #5 |
| 6 | Frozen evaluation on the testing day (RQ1, RQ3), novelty analysis, post-hoc diagnosis | `phase-6` / #5 |
| 7 | Final paper (EN + ES), claim audit, results verification, layout review | `phase-7` / #5–#8 |

---

## 6. Repository map

```
├── src/ddos/        detection logic and experiment code (shared by sim and streaming) → src/ddos/README.md
├── sim/             offline causal simulator                                          → sim/README.md
├── streaming/       Kafka producer, Spark job/engine, RQ2 benchmark harness            → streaming/README.md
├── experiments/     one YAML per experiment + the RQ2 campaign script                  → experiments/README.md
├── results/         runs, summary tables, figures, logs                                → results/README.md
├── paper/           final paper (EN/ES) and the graded Entrega 2                       → paper/README.md
├── docs/            spec, decisions, experiments log, metrics, limitations, audits     → docs/README.md
├── tests/           fast, Spark and real-data tests                                    → tests/README.md
├── data/            raw zips, interim and processed Parquet (not versioned)            → data/README.md
├── models/          trained classifiers (not versioned; rebuilt by the classifier runs)
├── refs/            PDFs of the reviewed works (read-only, not versioned)
├── .claude/         agents, skills, hooks and permissions used to build the project    → .claude/README.md
├── docker-compose.yml, streaming/Dockerfile   Kafka 3.9.1 (KRaft) + Spark 3.5.3
├── Makefile, pyproject.toml, uv.lock          commands and pinned environment
└── CLAUDE.md        working rules for the AI agents (hard rules, commands, agent policy)
```

## 7. Reproducing

Requirements: macOS or Linux, [uv](https://docs.astral.sh/uv/), Docker (≥ 10 CPUs and ~12 GB for RQ2),
Java 17 for local Spark tests, a TeX distribution with `latexmk`.

```bash
uv sync --group dev                       # Python 3.10–3.11 environment from uv.lock
make test && make lint                    # fast tests (synthetic fixtures) and ruff

# 1. data: put CSV-01-12.zip and CSV-03-11.zip (CIC-DDoS2019, UNB) in data/raw/, then
make data                                 # → data/processed/{01-12,03-11}/*.parquet
uv run python -m ddos.data_report         # → docs/DATA_REPORT.md, results/tables/data_*.csv

# 2. experiments (offline): any config in experiments/configs/
make sim CONFIG=experiments/configs/p2_classifiers.yaml      # classifiers → models/, results/runs/
make sim CONFIG=experiments/configs/p3_sweep_val_seeds.yaml  # RQ1 on validation (20 seeds)
uv run python -m ddos.analysis --seeds                       # design selection table

# 3. RQ2 on Kafka + Spark (plugged in, ~9 h for the full campaign)
make up WORKERS=4
bash experiments/run_rq2_campaign.sh     # or: make bench CONFIG=experiments/configs/p5_rq2_benign.yaml
uv run python -m ddos.rq2                 # → results/tables/rq2_*.csv, paper/final/tables/tab_rq2.tex
make down

# 4. figures, tables and paper
make figures                              # → paper/final/{figures,tables}, results/tables/figures_data.json
make paper && make paper-es               # → paper/final/paper_final.pdf, paper_final_es.pdf
```

Test-day configurations (`p6_*`, `p7_*_test`) refuse to run unless they are frozen; each run appends its
**[TEST-DAY ACCESS]** line to `docs/EXPERIMENTS.md`.

## 8. Data and license notes

CIC-DDoS2019 belongs to the Canadian Institute for Cybersecurity (UNB) and is not redistributed here;
download it from the official page. The PDFs of the reviewed works (`refs/`) are not versioned.
