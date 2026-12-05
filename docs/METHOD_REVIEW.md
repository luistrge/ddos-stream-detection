# METHOD REVIEW — methodology and evaluation audit (read-only, 2026-12-05)

Reviewer stance: program-committee member (networking / ML / stream processing). Scope: everything except the
already-known RQ2 replay-density flaw (its fix is commented in §4). Evidence = files in this repo; every number
below comes from `results/` (queries reproducible with the polars one-liners noted). No computation heavier than
reading CSVs was run.

Abbreviations: S1 = `results/runs/p6_sweep_test-20261205T002310Z/{sweep,episodes}.csv`; V10 =
`results/runs/p3_sweep_val_hold_w10-20261205T001627Z/{sweep,episodes}.csv`; R3 =
`results/runs/p6_rq3_test-20261205T002332Z/{duration,shift}.csv`; BF = `results/tables/bench_p5_bench_flood.csv`
(aborted, confounded campaign — used only for orders of magnitude).

What is done well (so the criticism is read in proportion): strict train-day/test-day protocol with logged test
access; allow-list + leakage audit; one detection implementation for sim and Spark; honest reporting of the 130x
FPR shift; flood-phase episodes instead of label spans; the freezing of flag-protected references is a real,
well-shown finding. The problems below are mostly about *what the headline numbers measure*.

---------------------------------------------------------------------------------------------------------------

## 1. BLOCKERS

### B1. Episode recall and delay are degenerate: they are reached by chance in benign-dominant scenarios and are a window-phase artifact at the real ratio
- **Where.** `src/ddos/metrics.py:72-74` (an episode is detected by *any* alarm in [t_a, t_e+grace]);
  `src/ddos/replay.py:103-113` (t_a = first attack record inside a minute-aligned flood interval);
  claims in `front.tex:2` ("finds every flood episode ... median delay of about 10 s, as classifying all traffic
  does"), `evaluation.tex:50-52`, `conclusion.tex:5`, Tab. rq1 (`R_ep`, `D~`).
- **Evidence (chance detection).** S1, 10:1, classify-all: 1,291 alarms in 2,921 windows (44% of all windows
  alarm), 995 of them false (136/h). With alarms in ~44% of windows, an episode of 48–70 windows (all five test
  episodes last 480–720 s) is "detected" with probability ≈1 by a detector that alarms at random with the same
  rate, and its expected D is ≈ w/p ≈ 13–23 s. The frozen detector at 10:1 has 859 false alarms (118/h). R_ep = 1.0
  at 10:1/1:1 is therefore not evidence of detection. It is even reported as "detected" when the attack is
  essentially missed: S1 episodes, 10:1, `final_D014` θ=4: LDAP detected with R_flow_ep = 0.020, MSSQL with
  0.118 (D = 116 s and 267 s), i.e. benign FPs (≥3 per window at 176 benign flows/window × 3% FPR) fire the alarm.
  On validation (V10) the SYN episode counts as detected with R_flow_ep = 0.093 at every θ.
- **Evidence (D artifact).** At the real ratio the per-episode D of classify-all, static (θ=2) and D-014 are
  identical: {1.5, 12.4, 9.65, 9.92, 7.48} s (S1 episodes). Two of the five t_a fall 0.08 s and 0.35 s after a
  minute boundary (MSSQL, UDP): t_a is the first *trickle* record after the 1000/min minute starts, not the flood
  onset, so D = 10 − 0.35 = 9.65 s is just "window end minus minute-grid phase". The reported median (9.65 ≈
  "about 10 s") is literally the MSSQL value of that artifact. D cannot discriminate designs: every method that
  alarms in the first window gets D = (k+1)w − t_a. At 1:1/10:1 the thinned stream moves t_a to the first *kept*
  record, which is why D "improves" to 4–6 s when the attack becomes 400x weaker (Tab. rq1: 10 s real vs 6 s
  10:1) — an artifact, not a property of the detector.
- **Also.** `D_start` (from the earliest flow start of the episode) is computed and stored but never reported:
  at the real ratio it is 54.6 / 113.4 / 13.3 / 41.5 / 118.0 s (median 54.6 s) for D-014 (S1 episodes).
- **Fix.** (a) Attributable detection: count an episode as detected only by an alarm whose window has
  `la_A ≥ alarm_min` (attack flows labeled attack), and report R_ep both ways. (b) Null baseline: circularly shift
  the alarm sequence (e.g. 1,000 random offsets outside episodes) and report P(R_ep, D | random alarms with the same
  rate); report "excess" detection over chance. (c) Report D as `D_excess = D − ((k_a+1)w − t_a)` (0 = first
  possible window) plus D in windows, plus D_start, and define onset from per-second counts (first second where
  the attack rate exceeds, e.g., 10× the benign median) instead of a minute grid. (d) Rephrase the abstract: "alarm
  in the first window that contains flood records" is the honest (and still positive) statement.
- **Compute.** Re-run S1 + V10 with the new metrics: ≈10 s–3 min per sweep (S1 took 9.6 s wall); null baseline
  is post-processing of window decisions (needs `run_detector` outputs saved; add a `save_windows` flag). ~15 min.

### B2. The "inverted hand-off" is not a faithful stand-in for Pandey & Mishra and its 27–97% FPR is mostly the freeze the paper itself diagnoses
- **Where.** `src/ddos/filter.py:151-152` (in `inverted` and `filter_only` modes, alarm ≡ flag) combined with
  `filter.py:156-164` (alarm_hold: every alarm opens the hold, so **every flagged window is excluded from the
  reference** = flag-based protection); configs `p6_sweep_test.yaml` (inverted with `protect_on: alarm_hold`);
  claims `front.tex:19`, `evaluation.tex:54`, `conclusion.tex:5`.
- **Evidence.** Fraction of windows flagged at θ=1.5, S1, 10:1: inverted 2,752/2,921 = 94%, protected-flag
  2,685 = 92%, D-014 two-stage 2,331 = 80%, contaminated 1,152 = 39%. Real ratio: inverted flags 75% of windows,
  same as filter-only. The inverted detector behaves exactly like the flag-protected reference that
  `design.tex:46` and RQ3 show to freeze through truncation bias. Its FPR therefore measures "frozen reference +
  label-whole-window", not "direction of the hand-off". Further departures from Pandey & Mishra
  (`related.tex:87`): 40,000-flow count windows vs 10-s time windows; address/port entropy vs rate + 6 means;
  two-sided quartile rule vs one-sided z on rate; one θ shared by "suspicious" and "extreme"; SPEC §1 promised
  "causal thresholds (rolling quantiles)" — not implemented.
- **Fix.** Call it "inverted hand-off on our filter" and add, as baselines: (i) inverted with a **contaminated**
  reference (no protection; no confirmation signal exists for extreme windows); (ii) inverted with a **static**
  rate score (non-adaptive, like Pandey's day-level quartiles); (iii) inverted with a causal rolling-quantile rule
  (flag if window rate < Q1 or > Q3 of the last N windows — the literal Pandey rule made causal); (iv) two
  thresholds (θ_suspicious for two-stage, θ_extreme ≫ θ for inverted). Only if all of these still give FPR ≫ the
  classifier's can the paper keep "the direction of the hand-off matters".
- **Compute.** 4 extra detector variants × 13 θ × 4 scenarios on the test day (post-hoc, clearly labeled) and on
  validation: < 10 min. The rolling-quantile score needs ~30 lines in `Detector.score`.

### B3. The adaptive filter is never shown to beat a fairly calibrated static rate threshold; on the test day a single static threshold matches or dominates the frozen design under the paper's own criterion
- **Where.** `design.tex:49` ("the static threshold needed to send 98% of the traffic"), `DECISIONS.md` D-013,
  `src/ddos/analysis.py:43-57` (one θ shared by four scenarios whose benign rates differ 10x).
- **Evidence (test day, S1, post-hoc).** Static θ = 10 flows/s meets both constraints (R_ep = classify-all's,
  R_flow ≥ 0.97·R_all) in all four scenarios with f = 0.998 / 0.946 / 0.704 / 0.926 (mean 0.893) vs D-014
  0.9998 / 0.984 / 0.910 / 0.892 (mean 0.946), and fewer false alarms in three of four scenarios (1.4 vs 5.1/h
  real; 4.9 vs 11.4 1:10; 5.2 vs 12.6 1:1; 119.8 vs 117.7 10:1). At 10:1, static θ = 15 dominates the frozen
  point outright (f 0.799 vs 0.892, R 0.9994 vs 0.9996, FA/h 96 vs 118).
- **Why static lost on validation (V10).** At 1:10 every static θ misses exactly one episode that classify-all
  detects: **UDP-lag, which after thinning has 21 records over 103 s** (V10 episodes). That single 21-record
  "episode" in one random thinning is what eliminates the static family at w = 10 s (see M3).
- **Fix.** Add a deployable static baseline: θ_static per scenario = high quantile (p99, p99.9) of the
  attack-free window rate in the *validation* period of the same scenario (an operator calibrates on their own
  normal traffic; this uses no test data), then freeze and run on test. Report it next to D-014 in Tab. rq1 and
  Fig. rq1. If static wins on the test day, say so: the contribution then becomes "protection/hold is what matters
  for adaptivity under drift (RQ3)", not "the z-max filter saves more".
- **Compute.** Calibration from V10 windows + 4 test runs: < 5 min.

---------------------------------------------------------------------------------------------------------------

## 2. MAJOR

### M1. The RQ1 cost model C = c_f + f·c_c does not describe the system the paper is about
- **Where.** `evaluation.tex:9,50-56` (C lower by 9–10%; cheaper classifier −82%); `metrics.py:66`;
  `experiments.py:196-208` (c_f), `classifier.py:109-118` (c_c).
- **Evidence.** BF (aborted runs, confounded in latency but CPU accounting is valid): linear fit of Spark CPU-s on
  processed records, 1 worker: **marginal 58 CPU-s per 10⁶ records, intercept 231 CPU-s per 90-s run** (≈2.6 cores
  busy with zero records). The model's C at f=1 is 3.46. The classifier is ≈6% of the marginal per-record cost and
  <1% of the ratio C reported by the bench (187–1,272 CPU-s/10⁶). A 10% reduction of f then saves ≈0.6% of marginal
  Spark CPU; the "82% cheaper classifier" ≈5%. The per-record cost in Spark is dominated by CSV parsing of Kafka
  values (`job.py:77-80`), Arrow/pandas transfer, and per-micro-batch Spark jobs (`engine.py:126-174`: `first()`,
  `count()`, `collect()` per batch and one `_classify` job per epoch).
- **Also.** `C_cpu_s_per_1e6` in the bench (`bench.py:678`) = total CPU / records, so it falls as 1/λ by
  construction (fixed overhead) and "C at μ" depends on μ. c_f is labeled "single-thread" (`evaluation.tex:9`) but
  is measured on multi-threaded polars (`process_time` sums threads) and includes offline-only columns
  (A, B, TP, FP, n_pb, sumpb_*: `sim/simulator.py:34-44`).
- **Fix.** Keep C as "algorithmic cost" but state it explicitly as a lower bound and validate it: at a fixed λ
  well below μ, run Spark with forced routing fractions f ∈ {0, 0.25, 0.5, 1} (add a `mode: fixed_f` that sends a
  deterministic subset of windows) and with lgbm_full vs lgbm_top8; regress CPU-s on records → report marginal
  C_spark(f) = a + b·f and compare b with c_c. Report bench C as marginal (slope over λ), not ratio.
- **Compute.** 4 f × 2 models × 3 repeats × ~3 min ≈ 1.2 h (Spark).

### M2. False alarms/h is deflated ~3x at the real ratio by the trickle exemption
- **Where.** `metrics.py:92-98`; METRICS.md "False alarm"; `evaluation.tex:50` ("false alarms per hour (5.1)").
- **Evidence.** S1 real, classify-all: 1,187 alarms outside episodes, only 37 counted as false; 1,150 are excused
  because the window contains a labeled trickle flow (12,787 attack-labeled records outside episodes, mostly the
  6-h SYN trickle at ~10/min ≈ 1.7 per window). With the *same* 51,600 benign flows but trickle thinned away
  (1:1), FA/h is 15.9 (classify-all) / 12.6 (D-014), not 5.1. The paper itself says it does not know what the
  trickle records are (LIMITATIONS 9), yet uses them to excuse alarms.
- **Fix.** Report three numbers: alarms outside episodes/h (164/h real), FA/h with exemption, and FA/h where an
  alarm is excused only if `la_A ≥ alarm_min` (the trickle alone, not trickle + benign FPs, triggers it).
- **Compute.** Post-processing of window decisions; with the re-run of B1: +0 min.

### M3. Selection criterion is decided by a 21-record "episode" in a single random thinning, on 4 validation episodes, in a regime with zero false alarms
- **Where.** `src/ddos/analysis.py:43-57`; `rq1_selection.csv`; D-013/D-014.
- **Evidence.** V10: θ = 2.0 fails at 1:10 only because the thinned UDP-lag episode (21 records) is missed; at
  1:1/10:1 the same "episode" has ~2 records and even classify-all misses it. The feasible set (θ ≤ 1.5) and the
  static elimination (B3) hinge on it. The R_ep constraint has granularity 0.25 (4 episodes, of which SYN and
  UDP-lag are unseen and caught with R_flow 0.09 / via ≥3 records). FA/h on validation is 0.0 in every scenario
  (validation FPR 0.022%: P(≥3 FP in a 17-flow window) ≈ 0), so neither `alarm_min` nor the hold's sensitivity to
  false alarms was ever exercised during selection; on the test day FPR is 3.0% and the hold dominates behavior
  (f on attack-free windows 0.78 at 10:1, `evaluation.tex:52`).
- **Fix.** (a) Minimum episode size in thinned streams (e.g. ≥ 100 records, or ≥ 10·alarm_min) or episodes
  recomputed on the scenario stream; (b) select over ≥ 10 thinning/jitter seeds and pick θ that satisfies the
  constraints in ≥ 90% of seeds; (c) robustness check of the *frozen* selection under injected FPR: flip benign
  predictions to attack on validation at 1% / 3% in time-correlated blocks (per minute) and report which θ/policy
  the same criterion would have chosen. Present (c) as post-hoc sensitivity, not re-selection.
- **Compute.** 10 seeds × V10 (~1–3 min each) ≈ 30 min; FPR injection 2 levels ≈ 10 min.

### M4. `alarm_min = 3` is an absolute count; false alarms, hold and "freezing risk" scale with window volume and with duplicated FPs
- **Where.** `filter.py:49,154`; SPEC §1 promised "≥ a flows **and fraction ≥ q**" (q dropped); RQ3 shift
  `experiments.py:393-419`; claims `evaluation.tex:106`, `conclusion.tex:9` (80-min recovery).
- **Evidence.** At 1.76 benign rec/s and w = 10 s, a benign window has ~17.6 flows → P(≥3 FP | 3%) ≈ 1.6%; at
  10:1 ~176 flows → expected 5.3 FPs → almost every flagged benign window alarms. In the shift experiment the extra
  ×2/×3 traffic is made of **jittered copies of the same benign flows** (`experiments.py:398-401`), which carry the
  same classifier output: FPs are duplicated, so FP flows after the shift go 3,589 (contaminated) → 6,107
  (alarm+hold) (R3 shift.csv). The 80-min recovery is a property of (absolute alarm_min) × (FP duplication), not of
  "legitimate change" per se. Same for the 10:1 scenario (each FP benign flow appears 10 times): FA/h and its
  variance are computed as if 516,133 benign flows were independent; they are 51,600.
- **Fix.** Post-hoc sensitivity on test (separate table, labeled post-hoc): alarm_min ∈ {1, 3, 5, 10, 20} and a
  relative rule (npred ≥ max(3, q·n), q ∈ {1, 2, 5, 10%}); shift experiment with copies whose predictions are
  **resampled** at the day's FPR (independent FPs) vs duplicated; cluster-robust CIs (cluster = original benign
  flow) for FPR and FA/h at 10:1.
- **Compute.** ≈ 10 min (sweeps) + 1 min (RQ3 shift variants).

### M5. Replay scenarios confound "benign share" with attack intensity
- **Where.** `src/ddos/replay.py:27-34`; `evaluation.tex:7,52` ("The saving grows with the benign share").
- **Evidence.** keep(1:1) = keep(10:1) = n_benign/n_attack ≈ 0.0026 (S1: n_attack 52,481 in both). Going real →
  1:10 → 1:1 changes only the **attack intensity** (floods from ~8k rec/s to ~20 rec/s); going 1:1 → 10:1 changes
  only the benign volume. Most of the f reduction (1.0 → 0.91) happens real → 1:1, i.e. because floods are 400x
  weaker, not because benign is more common. Bernoulli-thinned reflection floods at 20 rec/s are also not a
  realistic low-rate attack (same per-flow vectors, same timing envelope).
- **Fix.** Present the two axes separately (attack intensity at fixed benign; benign volume at fixed attack) — the
  4 existing scenarios already allow it; reword the claim accordingly. Optionally add a 10:1 variant with
  keep = 1 (full floods, benign ×10) to isolate benign share at full intensity.
- **Compute.** 1 extra scenario: ~1 min.

### M6. No uncertainty anywhere; n = 5 test episodes
- **Where.** All tables. One seed for thinning/jitter (`replay.py:39`, `experiments.py:216-217`), one for RQ3
  thinning and one insertion time (`experiments.py:324,359`), one classifier training seed.
- **Evidence.** R_ep = 5/5 has a 95% Clopper–Pearson interval [0.48, 1.00]; the five episodes are the same floods
  in every scenario (not independent replications). RQ3 "no decay with duration" rests on six single values
  0.819 / 0.851 / 0.872 / 0.837 / 0.819 / 0.809; contaminated at 12 rec/s is non-monotone (0.705 → 0.130 → 0.288)
  — that is noise of one realization.
- **Fix.** (a) 20 seeds for scenario thinning/jitter (test + validation) → median and 2.5–97.5% percentile bands
  on every Tab. rq1 cell and on the curves; (b) RQ3: 10 seeds × 10 insertion offsets spread over the 16.6-h
  background → mean ± 95% CI per cell and a trend test (slope of R vs log-duration with CI); (c) classifier FPR:
  minute-block bootstrap CI on the test day (FPs are clustered in time/hosts) and 5 training seeds.
- **Compute.** (a) 20 × ~10 s–3 min ≈ 20–60 min; (b) 100 × ~10 s ≈ 20 min; (c) bootstrap seconds, 5 retrains ≈
  15–25 min.

### M7. RQ3 construct validity: only step onsets, tiled stationary attacks, a floored recovery metric and an unsupported mechanism
- **Where.** `experiments.py:303-307,359-363` (tiling), `411-416` (recovery), `reference.py:61-63` (sanitized),
  `evaluation.tex:106`.
- **Evidence / issues.**
  (a) Every attack starts at full level in one window (D_attack = 2.2 s at full, 11.6 s at 2.5 rec/s, identical
  for all policies and durations). The protected-with-hold reference is only safe if the *first* windows alarm;
  a slow ramp ("boiling frog") or pulse-wave attack is the textbook way to poison such a reference and is not
  tested. The 1:1 test sweep shows the cliff: D-014 R_flow 0.975 at θ = 2.5 → 0.031 at θ = 3 (S1), i.e. once the
  first windows are missed the attack is absorbed.
  (b) Tiling repeats identical window aggregates; once in hold, the hold cannot exit during a contiguous attack, so
  "no decay with duration" is close to true by construction.
  (c) `minutes_to_recover` cannot be below 10 min (rolling 10-min mean, index offset 600/w): the "sanitized adapted
  in 10 minutes" and contaminated/alarm "10" in Tab. rq3 are the metric floor, not measurements.
  (d) "Sanitization ... failed at 2.5 records/s because it admits every attack record the classifier misses"
  (`evaluation.tex:106`) is contradicted by the data: the final classifier labels 99.98% of test SYN records as
  attack, and sanitized already sends only 10% of attack windows in the first 5 min (f_during_attack 0.10 vs
  0.73 for alarm+hold, R3) — before contamination could act. Its attack-free flag rate is also lower (0.27 vs
  0.41). The mechanism is probably the reference's variance built from sub-window vectors, and note
  `reference.py:61-63`: for sent windows the sanitized vector is admitted **even during the hold**, so
  "sanitized_alarm_hold" is not hold-protected.
- **Fix.** Add ramp (linear 0 → full over 5/15/30 min) and pulse (on/off 2–5 min) attack shapes, cheap at window
  level; recovery metric with a 2-min rolling window and report the floor; diagnose sanitized with the reference
  trajectory (`ref_mean_rate_end` is not enough — log mean/var per epoch) and either fix the explanation or drop it.
- **Compute.** RQ3 runs in ~10 s; 3 shapes × 3 intensities × seeds ≈ 5–10 min.

### M8. Delay ignores the exporter: records are "available" at start + duration, not when CICFlowMeter emits them
- **Where.** D-005; `evaluation.tex:9`.
- **Issue.** CICFlowMeter terminates flows on FIN/RST or timeouts (idle/active, flow timeout); a record is emitted
  only then. t = start + duration is a lower bound on availability, so every D in the paper is optimistic by up to
  the exporter timeout. Not mentioned in threats.
- **Fix.** State it as a threat with the CICFlowMeter timeout values; optionally report D under t = start +
  duration + idle-timeout (re-sort the stream; one sweep, ~3 min).

### M9. Test-day episode evidence covers only attack types seen in training
- **Where.** DATA_REPORT 03-11 flood phases; `evaluation.tex:14`.
- **Evidence.** The PortMap flood occupies one flood minute and is merged into the NetBIOS episode ("NetBIOS;
  Portmap"); all five test episodes are NetBIOS, LDAP, MSSQL, UDP, SYN — all in the training day. Generalization to
  unseen attacks is shown only per flow (PortMap 0.9997), and on validation the unseen SYN/UDP-lag are caught at
  9–21% per flow while still counting as "detected" episodes (B1).
- **Fix.** Say it explicitly; report PortMap's flood minute separately (split the episode at the label change).

### M10. RQ2 benchmark — remaining design problems (beyond the density flaw) and comments on the fix
- **Fix design (`bench.py:99-188`, `density_match`, `build_matched_stream`).** Matching event-time density to λ is
  the right idea, and matching the prefix (`ref_init`) is correct. Problems:
  (a) **λ-dependent detector workload.** k = λ/ρ0 copies (benign stream: ρ0 ≈ 2.3 rec/s → k ≈ 870 at 2k and ≈ 14,000
  at 32k) shrink window-statistic variance toward `var_floor`; the flagged fraction, alarms and hold therefore change
  with λ. two_stage vs classify_all μ then compares different f at each λ. Report f (flow-weighted and windows) per
  run and verify that the simulator on the *same* replay gives the same decisions (see (f)).
  (b) **The "benign" bench stream is ~17% attack-labeled trickle** (0.4 of 2.3 rec/s; `p5_bench_benign.yaml`),
  replicated k times → ≥3 predicted-attack records in every window → permanent alarm/hold. Drop y = 1 records when
  building that stream (offline construction, declared) or use the 10:1 test-day mix.
  (c) **classify_all in Spark still pays the full statistics pass** (`engine.py:174` `_sum_fn` over every record,
  then `_classify` re-reads and recomputes `flow_stats`): a real classify-all needs one Python pass, not two. This
  biases RQ2 in favor of two-stage. Implement classify_all with a single fused pass (predictions + counts).
  (d) Producer `--rate` sends uniformly in wall time (`producer.py:72-73`) while event-time density varies inside the
  slice; event time ≈ wall only on average. Either use speedup = 1 on the matched stream or check stationarity
  (CV of per-second counts) of the chosen slices; the DNS slice warm prefix (10:57–11:07) contains three flood
  sub-episodes.
  (e) 90-s runs = 9 windows and one epoch boundary; sustain test on 45 s of lag (`SUSTAIN_FRAC = 0.05`,
  `bench.py:47`): a 4.9%·λ backlog growth passes as "sustained". Use ≥ 5 min runs for at least the rates around μ
  and report μ as an interval [last sustained, first unsustained] (grid is ×2).
  (f) **No decision-equivalence check under load.** `tests/test_streaming_equivalence.py` uses a synthetic 3,000-s
  stream at ≤ 40 rec/s (`synth.py`). For each bench run, run the simulator on `replay.parquet` + the same
  `ref_init` and report % windows with identical (flag, sent, alarm). `ref_init` (`filter.py:85-88`) carries
  mean/var/n_updates but not `_hold`/`_calm`/`cusum`, so Spark starts outside the hold that the simulator would be
  in after a flood prefix.
  (g) Report end-to-end delay D_e2e = D_event (simulator, same stream) + processing delay (`window_delays`,
  `bench.py:297`), p50/p95, per λ and N — this is the number an operator cares about.
  (h) M (= JVM heap settings, LIMITATIONS 6) should be presented as configuration, not as a scaling result.
- **Compute.** (a)/(f)/(g) offline post-processing per run (minutes); (b)/(c) small code changes; (e) the main cost:
  focus 5-min runs on 2 rates around μ per N → 3 N × 2 rates × 3 reps × 2 detectors × ~6 min ≈ 3.6 h.

### M11. Claims not backed (or over-stated) in the current draft
| claim (file:line) | problem | rewrite |
|---|---|---|
| `front.tex:2` "finds every flood episode ... median delay of about 10 s" | B1: D is the window phase; R_ep at 10:1 reachable by chance | "alarms in the first window that contains flood records at the real ratio; D from the first exported record, D_start median 55 s" |
| `front.tex:19`, `evaluation.tex:54`, `conclusion.tex:5` "inverted hand-off ... FPR 27% or more" | B2: inherits a frozen reference | qualify or re-run with fair variants |
| `design.tex:49` "static threshold needed 98%" | B3: w = 5 s run; at w = 10 s no static θ feasible only because of a 21-record episode; on test static θ = 10 matches | report calibrated static |
| `evaluation.tex:50` "false alarms per hour (5.1)" | M2: 164 alarms/h outside episodes; 15.9/h without trickle | report all three |
| `evaluation.tex:52` "The saving grows with the benign share" | M5: real → 1:1 is attack intensity | split axes |
| `evaluation.tex:56`, `conclusion.tex:5` cost −10% / −82% | M1: model cost, ≈6% of Spark marginal cost | "algorithmic cost; in Spark ..." |
| `evaluation.tex:106` sanitized "admits every attack record the classifier misses"; "adapted in 10 minutes" | M7(c,d) | remove / measure |
| `front.tex:17` "verified decision by decision" | M10(f): synthetic slice only | "on a synthetic slice" or add the real-data check |
| `evaluation.tex:9` c_f "single-thread" | M1 | "total CPU (polars, multi-threaded)" |
| `conclusion.tex:9` "independently of duration" | M6/M7(b): one realization, tiled attack, hold cannot exit | "no trend within the six durations tested (single realization)" |

---------------------------------------------------------------------------------------------------------------

## 3. MINOR

- m1. **In-sample predictions shape the validation reference.** `p2_classifiers` writes split-model predictions for
  the *whole* 01-12 day; `sim_sweep` only asserts `eval_t0 ≥ t_split` (`experiments.py:237-239`), so the detector
  runs 09:17–12:37 on in-sample (near-perfect) predictions and enters validation with a reference/hold state built
  from them. Effect decays in ~30 min (α = 0.1 per minute) but the first validation episode is 17 min after the
  split. Fix: start the detector at t_split − warm-up with out-of-sample predictions only, or mask predictions
  before t_split (sent windows → npred from a cross-fitted model). ~5 min.
- m2. **c_c measured on the training sample** (`experiments.py:141`), whose class/label mix differs from the
  stream; LightGBM path length differs by class. Measure on a slice of the evaluated stream. 1 min.
- m3. **Mode comparisons of D conflate alarm rules**: filter-only/inverted alarm on the flag (no alarm_min), so
  their D (4–7 s) is not comparable with two-stage's (Tab. rq1).
- m4. **Grace = w + 10 s** lets alarms up to 20 s after the last record count as detection; harmless for 8–12-min
  floods, but for thinned episodes of a few records it decides R_ep (M3).
- m5. **Stale config comment**: `p6_rq3_test.yaml:3-5` describes the TFTP attack and DrDoS_UDP probe but the run
  uses SYN/UDP; also SYN is *seen* by the final classifier, so the test RQ3 does not test an unseen attack.
- m6. **Per-flow R is non-discriminative at the real ratio** (all methods incl. filter-only ≥ 0.999); say that RQ1
  quality at the real ratio is carried by FPR and FA/h only.
- m7. **Classifier threshold 0.5, one training seed**; report test FPR vs threshold (0.5/0.9/0.99, post-hoc) to show
  whether the 3% FPR is made of confident errors (if so, no threshold fixes it — supports the "benign does not
  transfer" claim).
- m8. **Validation R_ep baseline itself is 0.75** at 1:1 and 10:1 (classify-all misses the 2-record UDP-lag), so the
  "same R_ep as classify-all" constraint is satisfied by missing the same episode.
- m9. **μ uses "sustained in ≥ 2 of 3 repeats"** on a ×2 grid; with thermal throttling on a fanless laptop, report
  per-repeat order and chip temperature/frequency if available (`powermetrics` needs sudo; at least record
  `pmset -g therm`).
- m10. **Spark C excludes Kafka CPU** (reported separately) — fine, but say so; and the CSV-in-Kafka encoding is a
  design choice that dominates per-record cost (threat).

---------------------------------------------------------------------------------------------------------------

## 4. Comment on the RQ2 density fix (EXPERIMENTS.md, last entry)
The diagnosis is correct and the fix (thinning/replication to λ, matched prefix) removes the event-time/wall-time
mismatch on average. It introduces two new confounds that must be controlled before results are interpreted:
detector workload f(λ) through replication-induced variance collapse (M10a) and an attack-contaminated "benign"
stream (M10b). Add a per-run assertion that the measured f equals the simulator's f on the same replay (±1 pp), log
k and ρ0 per run (already in meta), and keep the original fixed-density runs out of every table.

---------------------------------------------------------------------------------------------------------------

## 5. Best evaluation within ~1 day of compute (prioritized; post-hoc analyses on 03-11 must be in a separate,
clearly labeled table/section and logged as [TEST-DAY ACCESS])

1. **Fix the detection metrics and add a chance baseline (B1, M2).** Save per-window decisions in `sim_sweep`;
   add attributable detection, circular-shift null for R_ep and D, D_excess / D in windows / D_start, onset from
   per-second counts, FA/h three ways. Re-run S1, S1-top8, V10. **~30 min** (code) + **~10 min** compute.
2. **Multi-seed everything that is random (M6, M3).** 20 thinning/jitter seeds for V10 and S1 → percentile bands
   on Tab. rq1 and Fig. rq1; re-apply the selection criterion per seed and report how often θ = 1.5 is chosen;
   minimum episode size in thinned streams. **~1 h**.
3. **Fair baselines (B2, B3).** Static threshold calibrated per scenario on validation (p99/p99.9 of attack-free
   window rate), inverted hand-off with contaminated / static / causal rolling-quartile scores and a separate
   θ_extreme. Add to Tab. rq1/Fig. rq1. **~20 min** code + **~10 min** compute.
4. **Spark validation of the cost model (M1).** At a fixed λ below μ, forced f ∈ {0, 0.25, 0.5, 1} × {lgbm_full,
   top8}, 3 repeats, 3-min runs; regress CPU on records → marginal Spark C vs c_f + f·c_c. This is the single
   experiment that links RQ1 to RQ2. **~1.5 h** Spark.
5. **RQ2 with the controls of M10.** Density-matched stream, trickle-free benign stream, fused classify-all, f and
   decision-equivalence per run, D_e2e = D_event + processing delay (p50/p95), μ as an interval; 5-min runs only
   near μ. **~4 h** Spark (can run overnight).
6. **Alarm-rule and FPR robustness (M3c, M4).** Validation with injected block-correlated FPR (1%, 3%): would the
   criterion still choose θ = 1.5 / alarm+hold? Test post-hoc: alarm_min ∈ {1,3,5,10,20} and relative q ∈
   {1,2,5,10%}; RQ3 shift with resampled (independent) FPs. **~30 min**.
7. **RQ3 robustness (M6b, M7).** 10 seeds × 10 insertion offsets; ramp and pulse attacks; 2-min recovery
   resolution; per-epoch reference trajectory to explain sanitized. Report mean ± 95% CI and slope of R vs
   log(duration). **~30 min**.
8. **Ablation table (post-hoc on test, plus validation).** Remove one component at a time from D-014: no Huber
   clipping; no hold (alarm only); hold_exit ∈ {6, 12, 24}; rate-only score; contaminated; alarm_min = 1; w = 5.
   Shows which component earns its keep. **~15 min**.
9. **Classifier uncertainty (M6c, m7).** Minute-block bootstrap CI of test FPR/R; 5 training seeds; FPR vs decision
   threshold; FPR by hour (are FPs one host/period?). **~30 min**.
10. **Delay realism (M8, B1).** Re-sort the stream with t = start + duration + idle timeout and report D shift; D vs
    episode threshold (500 / 1,000 / 5,000 records/min). **~15 min**.

Items 1–3 change what the paper may claim for RQ1 and should be done before any text is finalized; 4–5 decide
whether RQ1's cost conclusions carry over to the platform at all.
