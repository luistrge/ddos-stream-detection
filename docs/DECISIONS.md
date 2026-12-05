# DECISIONS

Format: **what** was decided · **alternatives discarded** · **why**.

## D-001 Platform: Kafka 3.9.1 (KRaft) + Spark 3.5.3 Structured Streaming, official images
- What: `apache/kafka:3.9.1` (KRaft, single broker) and `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`
  (standalone master + N workers), both multi-arch with arm64 (checked with `docker manifest inspect`).
- Discarded: Bitnami images (not official), Spark 4.x (newer API churn, fewer tested Kafka connectors),
  Flink (paper commits to Kafka + Spark).
- Why: paper commitment; official images; Spark 3.5 is the latest 3.x line with stable Kafka source.

## D-002 Python 3.10 + uv; LightGBM 4.5.0 pinned in host and Spark image
- What: local env Python 3.10 (same minor as the Spark image's Ubuntu 22.04 Python), pyspark==3.5.3,
  lightgbm==4.5.0 in both.
- Discarded: newer Python (mismatched with executors' Python → pandas UDF failures).
- Why: identical inference code and model files in simulator and Spark executors (Limitation 7).

## D-003 Local Java: Homebrew openjdk@17 (keg-only, no sudo)
- What: `/opt/homebrew/opt/openjdk@17`, used via `JAVA_HOME` only for local PySpark tests.
- Discarded: system-wide JDK install (needs admin password).
- Why: Spark 3.5 supports Java 17; keeps the equivalence test runnable without Docker.

## D-004 Raw data acquisition by the user
- What: the CIC download page requires a registration form; the user downloaded the two CSV sets and
  placed them already extracted in `data/raw/01-12/` and `data/raw/03-11/`; ingestion reads them in place
  (read-only). Development proceeded on synthetic fixtures meanwhile.
- Discarded: scripting around the form (not appropriate: the form is the provider's access condition).

## D-005 Stream time = record availability time (flow start + flow duration)
- What: records are replayed in order of `t = Timestamp + Flow Duration` (seconds since midnight).
  D is measured from the arrival of the first attack record (`t_a`); `D_start` (from the earliest flow
  start of the episode) is also reported.
- Discarded: ordering by `Timestamp` (flow start) — a flow record cannot exist before the flow ends
  (CICFlowMeter exports at flow end/timeout), so start-ordering would let the detector see the future.
- Why: causality of the online path (Sec. II-A: a decision at t uses only records with t_i ≤ t).

## D-006 `Protocol` and `Inbound` excluded from per-flow features
- What: forbidden set = addresses, ports, Flow ID, Timestamp, Protocol, Inbound, SimillarHTTP, index.
- Discarded: keeping Protocol (it is part of the 5-tuple the paper lists among identifiers); Inbound is
  derived from the testbed addressing.
- Why: Limitation 1 (learn the attack, not the testbed); conservative reading of the paper's Sec. III-C.

## D-007 Cleaning: keep every row; ±inf → null; constant columns dropped; exact duplicates removed
- What: rows with NaN/inf are kept (a live stream contains them); ±inf (Flow Bytes/s, Flow Packets/s,
  where duration = 0) become null; LightGBM handles nulls natively, tree uses −1, logistic regression
  median imputation. Constant columns are computed on the fitting period only. Exact duplicate rows
  (identical in every column incl. Flow ID and timestamp) appearing in more than one file are removed
  once; counts are reported in DATA_REPORT.md.
- Discarded: dropping invalid rows (removes attack records from the stream, biasing R and D).
- Why: the detector must run on the stream as it arrives.

## D-008 Window filter on non-identifier statistics; address entropy only as ablation
- What: window vector = log1p(rate) + window means of log1p(fwd packets, bwd packets, fwd bytes,
  duration, average packet size) and SYN share. Score = max z (one-sided for rate) against an EWMA
  reference updated per epoch; alternatives CUSUM, rate-only z, static rate threshold.
- Discarded: address/port entropy as the main signal (Idhammad, Pandey): it can learn the testbed
  (attackers and victims are a handful of fixed IPs in CIC-DDoS2019).
- Why: Limitation 1; the entropy variant is kept as an ablation to measure what it adds.

## D-009 Episodes = flood phases (≥1000 attack records/min), not label spans
- What: ground-truth episodes are the stream-time minutes with ≥1000 attack records/min, any label (≈10×
  the median benign records/min), contiguous minutes only (a quiet minute ends the episode), named by the dominant label. (A first
  per-label version produced 1–2-minute fragments at file boundaries, where a flood continues under the
  next file's label; total attack rate avoids them.) D is measured from the first record of the flood
  phase. Attack-labeled records outside floods ("trickle") count in per-flow recall and are reported
  separately.
- Discarded: label spans (gap-based). In CIC-DDoS2019 each label spans its whole file slice (e.g.
  DrDoS_NTP labeled from 09:17 while its flood is 10:36–10:48; TFTP labeled 13:34–17:16 but 20.07M of
  20.08M records fall in 13:34–14:05; 03-11 Syn 11:28–17:36 but 4.41M of 4.41M in 11:29–11:37 + a 6 h
  trickle of ~10 records/min). D from label onset would measure the labeling rule, not the detector.
- Why: D must refer to the attack's onset as visible in the traffic; the threshold is fixed a priori
  from the benign rate and reported (`results/tables/per_minute_*.csv`).

## D-010 Temporal split of 01-12 at t = 45417.0 s (12:36:57; first DrDoS_UDP record at 45417.628)
- What: train = records with t < 45417.0 (NTP, DNS, LDAP, MSSQL, NetBIOS, SNMP, SSDP floods + benign);
  validation = t ≥ 45417.0 (UDP, UDP-lag, WebDDoS, Syn, TFTP + benign). Final models refit on all 01-12.
- Discarded: random split (leaks near-duplicate flows across sets); split inside a flood.
- Why: out-of-time validation that also contains attack types unseen in training (Syn, TFTP, UDP-lag),
  mirroring the test day's unseen Portmap. (A first version used 45418.0, which put 2,492 DrDoS_UDP
  records in training and dropped the UDP flood episode from evaluation — leakage audit F2; corrected and
  re-run; the earlier run p2_classifiers-20261204T234039Z is superseded.) TFTP being in validation keeps the RQ3 TFTP study
  out-of-sample with the split model.

## D-011 Process guards after the leakage audit (2026-12-04)
- What: feature allow-list of the 77 CICFlowMeter features; test-day access only with `frozen: true` and
  an automatic [TEST-DAY ACCESS] log line; prediction files carry metadata (run, split, final flag, data
  fingerprint) checked before use; train-day simulations must start at/after t_split and may not use
  final-model predictions; dedupe key excludes the per-file row index and the label; validation also
  reported on feature vectors unseen in training.
- Discarded: deny-list only; trusting config discipline.
- Why: leakage-auditor findings F1–F8.

## D-012 Stage-2 classifier: LightGBM (200 trees, 63 leaves) on 65 features; cheap alternative top-8
- What: `lgbm_full` from run p2_classifiers-20261204T235223Z is the classifier of the two-stage detector;
  `lgbm_top8` is used as a second cost lever in RQ1. Threshold 0.5 (not tuned).
- Discarded: logreg (most expensive and worst FPR), tree_d8 (cheapest, but recall 0.0004 on unseen Syn),
  no-TCP-fingerprint model as primary (3× FPR; kept as ablation).
- Why: explicit criterion = lowest validation FPR at the highest recall, then cost; all choices on 01-12.

## D-013 Selected detector design (Phase 3, 01-12 validation only)
- What: window w = 10 s; statistics = log-rate + window means of 6 log flow features (no identifiers);
  score = max z (one-sided on rate) against an EWMA reference (α = 0.1 per 60-s epoch); flag if score >
  θ = 2.5; reference **protected** (flagged windows excluded) with a guard band (only windows with score ≤ 2
  enter) and Huber clipping (±3 sd); stage 2 = lgbm_full on flagged windows only; alarm if ≥ 3 flows of a
  flagged window are labeled attack.
- Criterion (src/ddos/analysis.py, results/tables/rq1_selection.csv): one θ per family minimizing the mean
  fraction sent over the four ratio scenarios, subject to R_episode = classify-all's and ≤ 3% relative
  per-flow recall loss in every scenario. Families compared: z-max (protected/sanitized/contaminated,
  basic/robust), rate-only z, CUSUM, static rate threshold, each at w ∈ {2, 5, 10} where run.
- Discarded: CUSUM (no θ satisfies the constraints except f = 1; with protection it freezes), static
  threshold (f 0.98), sanitized (unseen attacks misclassified as benign contaminate the reference),
  contaminated (collapses at θ ≥ 1.5 on the real ratio), address entropies (improve the 10:1 curve by up
  to ~0.06 R at f ≈ 0.3 but cannot be shown not to learn the testbed; Limitation 1), w = 2 s (noisier).
- Why: lowest cost that keeps detection equal to classifying everything, chosen on validation only.

## D-014 Final detector design (supersedes D-013) — policy chosen by RQ3, θ by the RQ1 criterion
- What: w = 10 s; z-max score over log-rate + 6 window means; EWMA reference (α = 0.1 per 60-s epoch),
  Huber clipping ±3 sd; **protection judged by the two-stage outcome with hysteresis** (`alarm_hold`): a
  window is kept out of the reference if it raised a confirmed alarm (≥ 3 flows labeled attack by the
  classifier) or while the detector is in "attack hold" (entered on an alarm, left after 12 consecutive
  calm windows = 2 min with score ≤ 2 and no flag); θ = 1.5 (src/ddos/analysis.py over
  p3_sweep_val_hold_w10 / _w5 and earlier sweeps; results/tables/rq1_selection.csv).
- Discarded: flag-based protection (D-013): freezes through truncation bias even without attack (sends
  86–88% of benign-only windows) and never recovers after a legitimate level shift; plain alarm-based
  protection: contaminated by sub-threshold windows of low-intensity attacks; max-freeze: forced
  re-admission contaminates attacks longer than T_max; sanitized: admits flows of unseen attacks that the
  classifier mislabels; contaminated: absorbs floods within 5–15 min.
- Why: among non-freezing policies, the only one whose recall does not decay with attack duration at
  every tested intensity (RQ3 validation runs p4_rq3_val_final-20261205T001701Z); θ then chosen by the
  fixed RQ1 criterion. Price: at θ = 1.5 about 44% of benign-only windows are sent to the classifier.

## D-015 RQ3 intensities on the test day (logged after audit 2)
- What: keeps [1.0, 0.0015, 0.0003] for the 03-11 Syn flood, chosen to reproduce the validation intensities
  (full; ≈12 rec/s; ≈2.5 rec/s) from the flood's rate (≈8.2k rec/s, computed from labels of the test day when the
  config was written, before the RQ3 test run).
- Why: same relative design as validation (D-014 runs). The choice uses the test day's label-based flood rate;
  no detector parameter depends on it.

## D-016 Test-day recall reported with a novelty breakdown
- What: run p6_novelty_test (exact feature-vector match against the training day). 70.1% of 03-11 attack records
  (99.5% of PortMap) have a training-day twin; novel-vector recall 0.9998 overall, 0.943 for PortMap (914 records).
- Why: audit 2 finding 1; the PortMap claim of generalization was overstated.

## D-017 Evaluation protocol after the methodology review (2026-12-05)
- What: (1) episode detection requires a true alarm; t_a from the per-second flood onset; minor episodes (< 50
  records) excluded; chance-detection baseline and three false-alarm rates reported. (2) 20 seeds for every
  thinned/reused scenario; results as mean ± sd. (3) Selection criterion adds an FPR constraint (≤ classify-all +
  0.1 pp) and is applied to seed means (src/ddos/analysis.py --seeds; results/tables/rq1_selection_seeds.csv).
  (4) Fair baselines: static threshold (θ = 4 rec/s, selected by the same criterion), inverted hand-off with a
  non-freezing reference (θ = 8 under the criterion), causal Pandey-style quartile rules (eliminated by the FPR
  constraint). (5) RQ3 adds ramp and pulse attacks and the static baseline, 5 seeds; recovery with a 2-min window.
  (6) The volume-relative alarm rule (alarm_frac) is evaluated only post hoc, separated from frozen results.
- Result of re-running the selection on validation: D-014 (θ = 1.5) is selected again under both the old and the
  corrected criterion, so the frozen design stands.
- Why: METHOD_REVIEW B1–B3, M (uncertainty, false alarms, RQ3 realism).

## D-018 RQ2 measured by saturation runs; O(1) Spark engine; cost model (2026-12-05)
- What: (1) The Spark engine computes window statistics in one pass per record (driver-accumulated partial sums)
  and writes records to a per-window store (Docker named volume) read back only for windows sent to the
  classifier; classify-all is a single-pass job without store or filter. (2) mu is measured from a topic prefilled
  with a density-matched stream (saturation runs: steady-state rate after 30 s until 90% processed), not by raising
  the producer rate. (3) Real-time runs (8k, 16k rec/s, event-time pace) give the delay and the sustained test.
  (4) Marginal Spark cost of classification from forced routing fractions f in {0, .25, .5, 1} (linear fit).
  (5) Streams are DECLARED density scaling (k = lambda / rho0 replicas with jitter), warm-started reference.
- Alternatives: raising the producer rate until Spark falls behind (the original plan, discussion Sec. V practice 3);
  compressing event time (changes window statistics and the reference); a separate load-generator host (not available).
- Why: the producer on the same host could not deliver more than ~14k rec/s (falls behind, bursts, late drops), far
  below Spark's capacity (mu_sat >= 55k), so the ramp would measure the load generator; the first engine re-scanned
  pending rows (cost grew with window size), which would have penalized the two-stage design unfairly.

## D-019 Exclusion reasons for LUCID, Gumaste and SSK-DDoS (2026-12-05)
- What: the three works meet the stated inclusion criteria; they are excluded because they add no evidence on our
  questions beyond the included works. LUCID: per-packet input that flow records lack; cost of one model on
  class-balanced test sets without a streaming platform. Gumaste: KDD Cup 99 + one own ICMP flood; only time to
  process stored captures vs 1-3 nodes, no sustained rate or delay. SSK-DDoS: same authors and design as KS-DDoS
  (per-flow type classification of CIC-DDoS2019, complexity argument instead of measurement, own predictions stored
  for retraining) and destination port as a feature.
- Alternatives: include SSK-DDoS instead of KS-DDoS (it uses Kafka + Spark like us); also cite that its deployment test
  re-classifies the training day's flows (Table 4).
- Why: KS-DDoS is already analyzed throughout (comparison table, gaps); swapping would rewrite several sections for no
  new evidence. Sources: LUCID Alg. 1, Sec. IV, V, VII; Gumaste Table 3, Figs. 7-9; SSK-DDoS Table 1, Sec. 5.1.
