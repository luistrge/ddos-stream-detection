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
