# SPEC — solution design, hypotheses and experiments

Status: living document. Decisions with alternatives go to `DECISIONS.md`; metric definitions to
`METRICS.md`; experiment log to `EXPERIMENTS.md`.

## 1. Detector (to be explored; finalists chosen in Phase 3)

Online path (labels never used):

```
flows ──► [window aggregation, w s, event time] ──► [filter: score vs reference] ──flagged──► [classifier] ──► ŷ_i, alarm
                                   │                         ▲                    └─not flagged──► ŷ_i = benign (no work)
                                   └──── stats of admitted traffic ──► [reference of normal, updated every U s]
```

- **Stream time.** t_i = record availability time (see DECISIONS D-004). Tumbling windows of `w` s.
- **Window statistics (no identifiers).** count n (rate), and means of log-transformed flow features
  (packets, bytes, duration, packet size, SYN flag share, …). Address/port entropies exist only as an
  **ablation** (Limitation 1).
- **Filter.** Score s_k of window k against the reference R (e.g. max |z| over statistics with EWMA
  mean/variance; CUSUM on log-rate; static rate threshold baseline). Flag if s_k > θ. θ is the RQ1 knob.
- **Classifier.** Per-flow binary model on flow features only (LightGBM / decision tree / logistic
  regression, full vs reduced feature sets). Applied only to flows of flagged windows.
- **Alarm.** Window k raises an alarm if flagged and the classifier labels ≥ a flows (and fraction ≥ q)
  as attack. Filter-only variant: alarm = flagged, all flows of flagged windows labeled attack.
- **Reference of normal (RQ3).** Updated every U s of event time from the statistics of the windows
  closed in that epoch. Policies: `contaminated` (all windows), `protected` (exclude flagged/alarmed
  windows), `protected+maxfreeze` (resume after T_max frozen), `sanitized` (use only flows the
  classifier labels benign), optional Cretu-style micro-model vote.
- **Pandey inverted hand-off (baseline).** Windows with extreme score are declared attack directly;
  only "normal-looking" windows go to the classifier. Causal thresholds (rolling quantiles), not
  whole-day ones.
- **One implementation.** Pure functions in `src/ddos/` used by the offline causal simulator (`sim/`)
  and by the Spark job (`streaming/`). Equivalence test on a small slice.

## 2. Hypotheses per RQ (stated before running)

- **H1 (RQ1).** Quality vs fraction sent `f` has a knee: R and D stay near the classify-all extreme until
  `f` approaches the share of traffic in attack windows; below that, per-flow recall falls roughly in
  proportion to the attack flows in un-flagged windows and D grows. The achievable saving in C equals
  roughly the benign share of traffic: ≈0 at the real CIC-DDoS2019 ratio, large at 10:1 benign:attack.
  FPR *drops* with smaller f (benign flows outside flagged windows are never classified).
  The inverted (Pandey) hand-off saves only when attack dominates; at 10:1 it classifies almost
  everything.
- **H2 (RQ2).** μ grows sub-linearly with workers (shared laptop, Python UDF serialization); the
  two-stage detector sustains a higher λ than classify-all in benign-dominant scenarios, and the same
  in attack-dominant ones. D grows sharply once λ > μ (backlog). M stays bounded (watermarks).
- **H3 (RQ3).** A contaminated reference absorbs a long attack: per-flow recall decays with time since
  t_a, and more so for longer attacks; protected references keep recall but can freeze after a
  legitimate level shift (cost/FPR stays high); sanitized and max-freeze limit freezing.

## 3. Milestones and end-to-end verification

| Phase | Milestone | Verification |
|---|---|---|
| 0 | Repo, env, CI, agents, hooks, skills, SPEC | `make test` green; hooks tested; GitHub repo private; CI green |
| 1 | Data → Parquet, chronological stream | counts vs paper Table I; forbidden-column test; `DATA_REPORT.md` |
| 2 | Offline classifier baselines | temporal-split val on 01-12; frozen test on 03-11; quality + inference cost per record |
| 3 | Simulator + filter exploration | RQ1 curves for ≥3 benign:attack ratios; entropy ablation; Pandey comparison; finalists picked by explicit criterion |
| 4 | Reference policies (RQ3) | R, D, FPR vs attack duration; legitimate-shift tracking; freeze risk measured |
| 5 | Kafka + Spark pipeline (RQ2) | sim↔Spark equivalence test; μ, D, M, C for 1/2/4 workers and growing λ; ≥3 repeats |
| 6 | Final frozen runs on 03-11 | tables/figures via `make figures`; every number traceable to `results/` |
| 7 | Final paper (+ Spanish version) | tectonic compiles; claim audit; results-verifier on every number |

## 4. Experiment design (summary)

- **Splits.** 01-12 temporal split: train = earliest part (first attacks), validation = later part
  (incl. SYN, TFTP). All tuning on 01-12. 03-11 only with frozen configs, each access logged in
  `EXPERIMENTS.md`. Final classifier refit on all 01-12 with frozen hyper-parameters.
- **Replay scenarios.** Benign:attack ratio ρ ∈ {real, 1:10, 1:1, 10:1}, implemented by uniform random
  subsampling of attack flows (temporal shape preserved) and, where needed, declared reuse of benign
  flows with time jitter. Seeded.
- **RQ1.** Sweep θ per filter × ratio → curves of R (flow, episode), FPR, D, false alarms/h vs f and vs
  C. Extremes: classify-all; filter-only.
- **RQ2.** Spark standalone with 1, 2, 4 workers (fixed cores each); prefilled-topic max-rate test and
  rate-controlled replay at increasing λ until the Kafka lag grows; median and spread of ≥3 repeats with
  cool-down pauses; plugged-in laptop.
- **RQ3.** Long attacks without in-sample leakage: SYN on 03-11 (classifier from 01-12), TFTP on 01-12
  with a classifier trained without TFTP; attack duration varied by truncating the long attack; recall
  vs time since t_a; injected legitimate level shift (declared synthetic) to measure freezing.

## 5. Out of scope
Payload inspection, application-layer attacks, mitigation, multi-class attack-type identification
(binary benign/attack only), real multi-node network cluster (local workers measure parallelism only),
online re-training of the classifier, adversarial adaptation.
