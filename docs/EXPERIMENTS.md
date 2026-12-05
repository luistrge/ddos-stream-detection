# EXPERIMENTS log

Each entry: run_id · config · **hypothesis (written before running)** · result · decision.
Every access to the test day (03-11) is marked **[TEST-DAY ACCESS]**.

### p1_ingest — 2026-12-04
- **Hypothesis:** counts match the paper (Sec. III); data contain NaN/inf and constant columns.
- **Result:** 01-12 matches exactly (50,063,112 / 56,863 / 50,006,249). Table I sizes do not match (see
  DATA_REPORT). 03-11: 482,799 exact duplicates removed. Labels = short floods + long trickles.
- **Decision:** D-007, D-009, D-010; paper Table I to be corrected with measured values.

- **[TEST-DAY ACCESS] (retroactive, logged after the leakage audit F3):** `ddos.io` and `ddos.data_report`
  read 03-11 labels to count rows/duplicates and to profile labels per minute. The flood threshold of D-009
  (1000 records/min ≈ 10× the 01-12 benign median of 99.5/min) was set after these tables (both days) had
  been seen. No model or detector parameter was fitted on 03-11.

### p2_classifiers — 2026-12-04 (first run superseded: split 0.37 s late, audit F2)
- **Config:** experiments/configs/p2_classifiers.yaml (5 candidates; 01-12 split at 12:36:58).
- **Hypothesis (written at launch, before results):** all LightGBM variants reach R > 0.99 on the
  validation floods; FPR on benign will be the differentiator (a few %); validation includes unseen Syn and
  TFTP, so some per-label recall may drop. Inference cost differs by ~10–100× between lgbm_full and
  tree/logreg. A near-100% result on everything will be checked for leakage first.
- **Run:** `p2_classifiers-20261204T235223Z` (t_split 45417.0).
- **Result (validation 01-12, t ≥ 45417):** cost CPU·s/10⁶ rec (single thread) / R / FPR:
  lgbm_full 3.137 / 0.9261 / 0.000222; lgbm_small 0.557 / 0.9183 / 0.000317; lgbm_top8 0.486 / 0.9228 /
  0.000286; lgbm_no_tcpfp 2.893 / 0.9266 / 0.000762; tree_d8 0.275 / 0.9182 / 0.000317; logreg 8.109 /
  0.9170 / 0.001143. Per label (lgbm_full): SSDP 1.0, UDP 0.9999, TFTP 0.9931, WebDDoS 0.9909, **UDP-lag
  0.2082, Syn 0.0949** (both unseen in training). On feature vectors unseen in training (55.1% of attack,
  89.6% of benign validation rows): R 0.8659, FPR 0.0001. 96.3% of lgbm_full's gain is on
  `min_packet_length`. Removing TCP fingerprints triples FPR (0.000222 → 0.000762).
- **Decision:** hypothesis partly refuted: recall is not >0.99 (unseen Syn/UDP-lag are missed); FPR is the
  differentiator as expected; cost spans 0.28–8.1 CPU·s/10⁶ (30×). Primary stage-2 classifier:
  `lgbm_full` (best R and FPR); cheap alternative `lgbm_top8` (6.5× cheaper, −0.003 R). D-012.

### p3_sweep_val — 2026-12-04
- **Config:** experiments/configs/p3_sweep_val.yaml (01-12 validation, w = 5 s, 4 ratio scenarios).
- **Hypothesis (before running):** H1. At the real ratio, f stays ≈ 1 for every threshold that keeps
  R_episode = 1 (attack windows are almost all traffic), so C barely drops. At 10:1, f drops to roughly the
  share of traffic inside floods while R_flow stays near classify-all; FPR falls with f. Filter-only has
  the lowest C but a high FPR within flagged windows. The inverted hand-off sends ~everything at 10:1.
  Static thresholds work at the real ratio but do not transfer across scenarios.
- **Run:** `p3_sweep_val-20261205T000315Z`. **Result:** real ratio: every detector that keeps R_episode = 1
  has f ≥ 0.957 (H1 confirmed: no saving when ~99.9% of records are in floods). 10:1: CUSUM (k = 2, θ = 16)
  sends f = 0.501 with R_flow 0.926 (= classify-all), θ = 32 collapses (R 0.041). Unexpected: z-score
  references drift: with protection, sub-threshold pre-flood windows (DNS 10:54–11:03, 20–100 rec/s) are
  admitted, inflate the log-rate sd to ≈1 and by 11:30 the "normal" rate is ≈500 rec/s (θ = 6); thresholds
  ≥ 6 then flag nothing. Contaminated collapses already at θ ≥ 1.5 (real ratio).
- **Decision:** add a guard band (only windows with score ≤ admit_max enter the reference) and Huber
  clipping of admitted values; re-sweep (p3_sweep_val_robust). Hypothesis: robust protected references
  keep flagging floods at θ ∈ [4, 16] at the real ratio; at 10:1 the f–R curve shifts left.
- **Run:** `p3_sweep_val_robust-20261205T000635Z`. **Result:** with guard band + clipping the protected
  z-max filter detects every validation flood at the real ratio for θ ≤ 16 (f ≥ 0.998). At 10:1 it gives a
  smooth curve: θ 2.5 → f 0.559 / R 0.887; θ 3 → 0.464 / 0.856; θ 4 → 0.315 / 0.750; θ 5 → 0.199 / 0.594
  (classify-all R 0.926). CUSUM + protection (+guard) freezes: f = 1.000 for every θ at 10:1. Sanitized is
  worse than protected at the real ratio (θ ≥ 3: R_episode 0.75): flows of unseen attacks that the
  classifier labels benign enter the reference.
- **Decision:** ablations next (w = 2/10 s, address entropies, cheap classifier lgbm_top8). Hypotheses:
  larger w lowers noise (shifts the curve up) at the cost of D; entropies add little beyond rate (attacker
  and victim sets are tiny and fixed); lgbm_top8 lowers C ~6× at −0.003 R.
- **Ablations:** `p3_ablation_w2-20261205T000858Z`, `p3_ablation_w10-20261205T000920Z`,
  `p3_ablation_entropy-20261205T000932Z`, `p3_ablation_top8-*`. **Result (10:1):** w = 10 s improves the
  curve (θ 3: f 0.509 / R 0.897 vs w = 5 s θ 2.5: 0.559 / 0.887) at higher D; w = 2 s is worse (θ 2.5: f 0.504 /
  R 0.758). Entropy stats: θ 8 → f 0.290 / R 0.811 vs no entropy θ 4 → f 0.315 / R 0.750. lgbm_top8: same
  curve, R −0.003, C_clf 0.486 vs 3.137. **Decision:** D-013 (selection script `ddos.analysis`).

### p4_rq3_val — 2026-12-04
- **Config:** experiments/configs/p4_rq3_val.yaml (selected design; TFTP flood extended to 5–240 min).
- **Hypothesis (before running):** H3. Contaminated: recall over the attack decays within minutes at
  high intensity (the variance inflates) and the post-attack probe is missed or delayed; the longer the
  attack, the worse. Protected (basic): keeps detecting during the attack; robust protected same, and the
  probe is detected. Max-freeze: recall drops after T_max = 10 min of freezing. Sanitized ≈ protected here
  (TFTP is well classified). Legitimate ×2/×3 shift: protected references freeze (f stays ≈ 1 after the
  shift), max-freeze recovers after ≈ T_max, contaminated recovers fastest.
- **Run:** `p4_rq3_val-20261205T001057Z`. **Result:** on the benign-only background (before any attack) the
  fraction of windows sent is 0.20 (contaminated), 0.55 (protected basic), 0.88 (protected robust): flag-based
  protection **freezes without any attack** (truncation bias: excluding every window above θ shrinks the
  variance, which flags more windows). Contaminated absorbs the full-intensity flood: R 1.00 (5 min) → 0.30
  (15 min) → 0.03 (240 min); the probe 60 min later is caught with R 0.40. At ~6× and ~1× benign intensity
  contaminated never detects well (R ≤ 0.07). Protected basic at ~1× intensity is contaminated by a 240-min
  attack (R 0.50, probe R 0.03). Sanitized fails at low intensity (R 0.02–0.27): misclassified flows
  admitted. Legitimate ×3 shift: protected robust never recovers (f = 1.0 after the shift).
- **Decision:** the selected design (D-013) is invalid: it hides a freeze. New candidate: protection judged
  by the two-stage outcome (window excluded only if it raised an alarm), no guard band, Huber clipping.
  Re-run the Phase 3 sweep (`p3_sweep_val_v3`) and RQ3. Hypothesis: alarm-based protection keeps the
  benign-only flag rate near the contaminated one (~0.2 at θ 2.5) while excluding flood windows.
- **Runs:** `p4_rq3_val_v2-*` (alarm-based), `p4_rq3_val_v3-20261205T001524Z` (hold), sweeps
  `p3_sweep_val_hold_w5/_w10-*`, `p4_rq3_val_final-20261205T001701Z` (θ = 1.5). **Result:** alarm-based
  protection does not freeze (benign-only f equals the contaminated reference's) and is robust at full
  intensity; without hysteresis it fails at low intensity (R ≤ 0.09 at θ 2.5). With hysteresis and θ = 1.5:
  R_attack ≥ 0.93 for every duration (5–240 min) and intensity (≈1×, ≈6×, full); contaminated decays
  (full: 1.00 → 0.26; ≈1×: 0.84 → 0.24); flag-based: f after a legitimate ×2/×3 shift stays 0.997–1.0.
- **Decision:** D-014 (final design). Hypothesis H3 confirmed for contamination and freezing; the
  remedy is to judge "attack" with the full two-stage decision plus hysteresis rather than the filter flag.

### Phase 6 — frozen configurations on the test day (03-11)
- Frozen before any 03-11 detector run: classifier specs D-012, detector D-014, selection criterion
  (`ddos.analysis`), metrics (METRICS.md). Each run below logs its own **[TEST-DAY ACCESS]** line.
- **Hypotheses (before running):** classifier R on 03-11 lower than on validation for the unseen Portmap
  (but Syn is now in training); detector D-014 reaches the same R_episode as classify-all with f ≈ 1 at the
  real ratio and f < 1 at 10:1; RQ3 on the Syn flood reproduces the validation ordering of policies.

- **[TEST-DAY ACCESS]** run `p6_classifier_final-20261205T002117Z`: final classifier lgbm_full evaluated on 03-11

- **[TEST-DAY ACCESS]** run `p6_classifier_final-20261205T002117Z`: final classifier lgbm_top8 evaluated on 03-11

- **[TEST-DAY ACCESS]** run `p6_classifier_final-20261205T002117Z`: final classifier lgbm_no_tcpfp evaluated on 03-11

- **[TEST-DAY ACCESS]** run `p6_sweep_test-20261205T002310Z`: sim_sweep on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

- **[TEST-DAY ACCESS]** run `p6_sweep_test_top8-20261205T002321Z`: sim_sweep on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_top8

- **[TEST-DAY ACCESS]** run `p6_rq3_test-20261205T002332Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full
- **Run:** `p6_classifier_final-20261205T002117Z`. **Result:** 03-11 R / FPR: lgbm_full 0.9999 / 0.029642;
  lgbm_top8 0.9997 / 0.034493; lgbm_no_tcpfp 0.9998 / 0.015886. Unseen Portmap: 0.9997 (lgbm_full). FPR is
  ~130× the validation value (0.000222): the benign class does not transfer across days; TCP-fingerprint
  features make it worse. Hypothesis on recall refuted (Portmap is caught), FPR is the real gap.
- **Run:** `p6_sweep_test-20261205T002310Z` (+ `_top8`). **Result (D-014, θ 1.5):** real f 1.000 / R 1.000 /
  FPR 0.02928 / R_episode 1.00 / D_median 10 s; 1:1 f 0.910 / R 0.998; 10:1 f 0.892 / R 1.000 / 117.7 false
  alarms/h (classifier FPR × benign volume). Contaminated (θ 1.5, real): R 0.351. Inverted hand-off at 10:1
  saves only with FPR ≥ 27% (θ 3: f 0.705, FPR 27.3%).
- **Run:** `p6_rq3_test-20261205T002332Z` (Syn flood extended). **Result:** D-014 policy R_attack 1.00
  (full and ≈6× intensity, 5–240 min), 0.81–0.87 at ≈1× (no decay with duration); contaminated decays to
  0.20–0.29. Freezing risk measured: with the cross-day classifier FPR, false alarms re-enter the hold and
  after a legitimate ×3 shift D-014 needs 80.3 min to return to its pre-shift level (×2: 22.5 min);
  sanitized 10 min but R 0.06–0.10 at ≈1×; flag-based never recovers within 2 h (×3).

### p5_bench_flood / p5_bench_benign — 2026-12-05 (RQ2, plugged in)
- **Config:** experiments/configs/p5_bench_{flood,benign}.yaml; D-014 detector (and classify-all on the benign
  stream); workers 1/2/4 (2 cores each); rates 2.5k–40k rec/s; 60-s runs, 3 repeats, cool-down 20 s; reference
  warm-started from the offline simulator on the 10-min prefix (ref_init).
- **Hypothesis (before running):** H2. μ grows sub-linearly with workers (one host, Python UDF serialization);
  on the flood stream f ≈ 1 so two-stage ≈ classify-all; on the benign-dominant stream two-stage sustains a higher
  λ than classify-all; latency grows sharply once λ > μ; memory stays bounded.
- **Aborted (2026-12-05):** first p5_bench_flood campaign after 1 worker × 5 rates (+ part of repeat 2). Reason (found
  in the run files, before any result was used): the replay stream has a fixed event-time density (7,650 rec/s) so at
  λ = 2,000 event time advances 4× slower than wall time (one window closed per 90-s run; latency dominated by the
  watermark wait) and at 32,000 4× faster (more windows/epochs per micro-batch). Throughput and latency were confounded
  with the replay speed. Fix: density matched to λ (thinning/replication per rate), so event time ≈ wall time.

- **[TEST-DAY ACCESS]** run `p6_novelty_test-20261205T045554Z`: novelty breakdown of p6_classifier_final-20261205T002117Z/lgbm_full on 03-11

- **[TEST-DAY ACCESS]** run `p6_sweep_test_seeds-20261205T050902Z`: sim_sweep on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

### Methodology review response (2026-12-05) — docs/METHOD_REVIEW.md (3 BLOCKER, 11 MAJOR)
- **Metric changes (before re-running anything):** an episode is detected only by a *true* alarm (alarming window
  contains attack records labeled attack); t_a = first attack record at or after the per-second flood onset (≥ 16.7
  attack rec/s, same threshold as per minute); episodes with < 50 records in a thinned stream are minor; delay also
  reported in windows and from flow start; false alarms reported three ways (unjustified outside episodes; all outside
  episodes; in attack-free windows) plus a chance-detection baseline; recovery measured with a 2-min rolling mean.
- **Baselines:** static rate threshold selected by the same criterion; inverted hand-off with a non-freezing
  (contaminated) reference; causal Pandey-style quartile rule (rolling 1-h history; log-rate and dst-IP entropy).
- **p3_sweep_val_seeds-20261205T050443Z (validation, 20 seeds).** Hypothesis: D-014 θ = 1.5 stays selected; static is
  competitive only at the real ratio. **Result:** selection (rq1_selection_seeds.csv) again picks D-014 θ = 1.5
  (mean C 2.837) before static θ = 4 (3.091). 10:1: D-014 f 0.642 / R 0.913 vs static θ 4 f 0.991 / R 0.925;
  inverted (contaminated) FPR 2–58%; quartile rules FPR 51–64%; D-014 chance-detection probability ≤ 0.035.
- **p6_sweep_test_seeds / p6_rq3_test_s0..4 [TEST-DAY ACCESS] — hypotheses (before running):** on 03-11 D-014 keeps
  R_episode = 1 with true alarms in all scenarios; static θ = 4 sends more at 10:1 and its false alarms grow with the
  benign volume; quartile/inverted baselines have FPR ≥ 10× D-014's. RQ3: a ramp attack contaminates the
  contaminated reference more slowly but still; D-014 holds with ramps (the first alarm opens the hold) and pulses;
  the static threshold does not adapt to a ×3 legitimate shift (f stays high).

- **[TEST-DAY ACCESS]** run `p6_rq3_test_s0-20261205T051127Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

- **[TEST-DAY ACCESS]** run `p6_rq3_test_s1-20261205T051206Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

- **[TEST-DAY ACCESS]** run `p6_rq3_test_s2-20261205T051307Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

- **[TEST-DAY ACCESS]** run `p6_rq3_test_s3-20261205T051419Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full

- **[TEST-DAY ACCESS]** run `p6_rq3_test_s4-20261205T051525Z`: rq3 on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full
- **p6_sweep_test_seeds-20261205T050902Z [TEST-DAY ACCESS], 20 seeds. Result:** D-014 θ 1.5, f mean (sd): real 0.9998;
  1:10 0.984 (0.001); 1:1 0.910 (0.001); 10:1 0.985 (0.025) — the earlier single-seed 0.892 at 10:1 was the most
  favorable of 20 seeds. Chance-detection probability per episode 0.84–1.0 for every detector incl. classify-all on
  the test day (attack-free-window alarm rate 12–137/h): with the cross-day FPR and the absolute alarm rule, episode
  recall on the test day is not evidence of detection. Static θ 4: f 0.999 / 0.974 / 0.860 / 0.989. Quartile rules
  FPR 52–73%; inverted (contaminated, θ 3) FPR 5–16%. **Hypotheses:** D-014 true-alarm R_episode = 1 confirmed but
  uninformative; static vs D-014 similar on the test day (refutes "static sends more at 10:1").
- **p6_rq3_test_s0..s4 [TEST-DAY ACCESS], 5 seeds, step/ramp/pulse. Result:** alarm+hold R 1.00 (full, 12 rec/s;
  ramp at 12 rec/s 0.98), 0.78–0.87 at 2.5 rec/s step/pulse, 0.49–0.68 for a slow ramp at 2.5 rec/s; contaminated
  0.06–0.30 for ≥ 30 min; static θ 4 0.25–0.69 at 2.5 rec/s; ×3 legitimate shift: recovery 22.5 min (alarm+hold),
  26.2 min (static, f 0.22 → 0.77), 2 min (contaminated), never within the run for flag protection (376.7 min).
  Hypotheses: ramp contamination confirmed; D-014 robust except slow low-intensity ramps (partly refuted).

- **[TEST-DAY ACCESS]** run `p7_posthoc_alarmfrac_test-20261205T051902Z`: sim_sweep on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_full
- **p7_posthoc_alarmfrac_{val,test} — POST HOC [TEST-DAY ACCESS], 20 seeds.** Question (asked after seeing the test day):
  is the test-day failure caused by the absolute alarm rule combined with the cross-day FPR? **Result (test, 10:1):**
  with an alarm requiring ≥ 20% of the window's records labeled attack (q 0.2), two-stage θ 1.5 sends f 0.617 and θ 2
  0.344 with R_episode 1.0 (true alarms), 0.87 and 0.65 attack-free-window alarms/h, chance probability 0.13 and 0.10;
  static θ 4 sends 0.989. **Cost on validation:** q 0.2 lowers R_episode at 10:1 to 0.667 (floods of attack types unseen
  by the validation classifier are labeled attack too rarely to reach 20%). Not part of the frozen evaluation.

- **[TEST-DAY ACCESS]** run `p6_sweep_test_top8_seeds-20261205T053253Z`: sim_sweep on 03-11 with preds p6_classifier_final-20261205T002117Z/lgbm_top8
- **Seeded ablations (validation 10:1, 20 seeds):** `p3_ablation_w2_seeds`, `p3_ablation_w5_seeds`, `p3_ablation_entropy_seeds`;
  at R ≈ 0.91: f 0.73 / 0.65 / 0.64 and D 13 / 16 / 19 s for w = 2 / 5 / 10 s; + entropies: R 0.914 at f 0.568 (vs 0.642
  without). **Cheap classifier [TEST-DAY ACCESS]** `p6_sweep_test_top8_seeds`: classify-all C 0.61 vs 3.46 (lgbm_full),
  R 0.9997, FPR 3.50%.

- **p5_rq2 campaign (RQ2, Kafka + Spark, O(1)-per-record engine, store on a Docker named volume) — hypotheses written BEFORE
  running.** Configs `experiments/configs/p5_rq2_{costmodel,benign,flood}.yaml`, chain `experiments/run_rq2_campaign.sh`
  (logs `results/logs/`, done markers `results/markers/`). Real-time runs (speedup 1) give latency and the sustained test;
  saturation runs (topic prefilled with a density-matched stream, job started afterwards, large maxOffsetsPerTrigger) give
  mu_sat, C, M, f, sim_agreement without the single-host producer limit. All streams are DECLARED synthetic density scaling.
  **H2:** (i) mu grows sub-linearly with workers on one host (shared 10-core Docker VM, Kafka and producer on the same host);
  (ii) two_stage sustains more than classify_only only when f is well below 1 (at f = 1 the per-window store costs about as
  much as the fused classification: 147.6 vs 139.6 CPU-s/10^6 at 8k rec/s, flood slice, N = 1); (iii) window latency stays near
  window + lateness until lambda approaches mu; (iv) memory M stays bounded (does not grow with the run length).
  **Cost model (M1):** Spark CPU is linear in classified records with slope b close to the standalone classifier cost (~3
  CPU-s/10^6) and an intercept dominated by parsing/Arrow/job overhead; check b from forced f in {0, .25, .5, 1}.
  Decision check: sim_agreement (fraction of windows with identical flag/sent/alarm vs the offline simulator on the same
  replay) expected 1.0 except when late rows are dropped.
- **p5_rq2 results (2026-12-05, campaign ended 14:27Z; analysis `uv run python -m ddos.rq2` → results/tables/rq2_*.csv,
  rq2_summary.json, paper/final/tables/tab_rq2.tex).** Saturation (36 runs, all drained, sim_agreement 1.0, 0 late):
  two_stage mu_sat 61,051 / 91,484 / 125,433 rec/s (benign-dominant, f 0.50) and 55,418 / 80,543 / 113,859 (flood,
  f 1.0) for N = 1 / 2 / 4 (speed-up 2.05 at N = 4); classify_only 62,407 / 96,006 / 137,484 and 63,085 / 91,436 /
  134,441. two_stage/classify_only mu ratio 0.91–0.98 (benign) and 0.85–0.88 (flood). Steady-state C 34–38 CPU-s/1e6
  at N = 1, 53–58 at N = 4; M 3.1–3.2 GiB (N = 1) to 8.6–9.2 GiB (N = 4). Real time 8k: 24/24 sustained, per-run
  delay p50 2.3–3.3 s (processing 0.3–1.3 s beyond the 2-s lateness), p95 ≤ 3.5 s, 0 late, agreement 1.0. Real time
  16k: producer-limited (10,077–14,485 delivered, ≤155 s behind, 2.6% late-dropped; 17 runs, 1 producer failure),
  not used for mu. Cost model (12 runs, N = 2, ~13,545 rec/s): C(f) = 109.7 ± 3.4 + (10.5 ± 5.8) f, classification
  8.7% of C at f = 1. **H2:** (i) confirmed (sub-linear); (ii) refuted: two_stage never sustained more than
  classify_only (classification is ~9% of Spark's per-record cost; the window store costs about as much);
  (iii) confirmed at 8k (window end + lateness + ≤1.3 s); (iv) not tested separately (M grows with N, not measured
  against run length). Cost-model slope b = 10.5 is above the ~3 CPU-s/1e6 standalone estimate (H refuted on b).
  **Decision:** RQ2 answered with saturation mu, 8k latency and the cost model (D-018); 16k reported as a load-generator
  limit.
  *Note (results-verifier):* the replayed portion is [t_from, t_from + dur) — 300 s (240 s for the real-time flood) —
  not the config's t_to: benign-dominant 14:30–14:35 (390 benign + 136 TFTP records, rho0 1.7533), flood 11:07–11:12
  (2,559,785 DrDoS_DNS + 425 benign, rho0 8,534). Paper text corrected accordingly.
  *Note (leakage audit, 2026-12-05):* no BLOCKER/MAJOR. The flood slice is before t_split (in-sample for the split
  model; D-011 guard deviation) — RQ2 reports only mu, delay, M, C from it; stated in the paper and LIMITATIONS.
