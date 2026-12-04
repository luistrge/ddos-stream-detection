# LIMITATIONS (feeds "Threats to validity")

Each entry: **what it is** · **how it is mitigated** · **what cannot be resolved**. Measured effects are
linked to run ids.

1. **Leakage / testbed artifacts.** *What:* identifiers (addresses, ports, Flow ID, timestamp, protocol,
   Inbound) could let a model learn the testbed; some allowed flow features are TCP-stack fingerprints
   (Init_Win_bytes, min_seg_size_forward, header lengths); validation flows often share an exact feature
   vector with training flows (single-packet reflection floods), so per-flow recall partly measures
   memorization; the classifier relies on one shortcut feature (Fwd Packet Length Min) for most gain.
   *Mitigation:* allow-list of 77 flow features + forbidden-column tests; ablation without TCP
   fingerprints (`lgbm_no_tcpfp`); validation metrics also on unseen feature vectors (`val_novel`); entropy
   statistics only as an ablation. *Cannot resolve:* the benign traffic is synthetic (25 profiled users),
   so any feature may still separate testbed-benign from testbed-attack better than in a real network.
2. Out-of-time evaluation — _pending_
3. Class imbalance (≈900:1) — _pending_
4. RQ3 in-sample trap — _pending_
5. Single machine (MacBook Air M5, 24 GB, arm64, fanless) — _pending_
6. Memory — _pending_
7. Offline ↔ streaming equivalence — _pending_
8. Metric definitions — see METRICS.md
9. **Data integrity.** *What:* (a) 01-12 counts match the paper exactly (50,063,112 / 56,863 benign /
   50,006,249 attack), but the paper's Table I file sizes do not match the CSVs (paper total 2,327,678 KB,
   measured 21,787,966 KB; per-file ratios 6–15×). (b) 03-11 has 482,799 exact duplicate rows across files
   (4,404 benign); after removal the test stream has 19,881,726 rows, 52,561 benign. (c) Labels span whole
   file slices: each attack label has a short flood plus long low-rate "trickle" phases; the "long" TFTP
   and Syn attacks are ~30 min and ~9 min floods followed by hours of trickle. *Mitigation:* Table I is
   replaced by measured sizes in the final paper; duplicates removed and reported; episodes defined as
   flood phases (D-009), trickle recall reported separately. *Cannot resolve:* what the trickle records
   are (the dataset's labeling rule is IP/time based); we report but do not relabel them.
10. Reproducibility — _pending_
