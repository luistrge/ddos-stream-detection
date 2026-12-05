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
2. **Out-of-time evaluation.** *What:* tuning on the test day would inflate results. *Mitigation:* all
   tuning on 01-12 with a temporal split (t = 45417 s; D-010); 03-11 only with `frozen: true` configs and
   an automatic [TEST-DAY ACCESS] log (D-011); the detector design was frozen (D-014) before any 03-11
   detector run. The test day was nevertheless *looked at* during data profiling (counts, per-minute label
   profile) before D-009 was fixed — logged retroactively. *Cannot resolve:* one test day only; the large
   cross-day FPR change (0.022% → 2.96%) shows that two days do not bound how a model transfers.
3. **Class imbalance.** *What:* 01-12 has 56,863 benign vs 50,006,249 attack records; precision and
   alarm counts depend on the ratio. *Mitigation:* per-class R and FPR; replay scenarios with benign:attack
   ratio real / 1:10 / 1:1 / 10:1 (attack thinning; benign reuse with ±60 s jitter, declared); results
   reported per scenario. *Cannot resolve:* at 10:1 benign flows are reused 10× (the same 25 profiled
   users), so benign variety does not grow with volume; false alarms/h at 10:1 are driven by reused flows.
4. **RQ3 in-sample trap and short real floods.** *What:* TFTP is in the training day; and the real
   floods are short (TFTP ≈ 27 min, 03-11 Syn ≈ 9 min) although their labels span 3 h 42 min and ≈ 6 h.
   *Mitigation:* validation RQ3 uses the split classifier (TFTP unseen); test RQ3 uses the 03-11 Syn flood
   with the classifier trained on 01-12; duration is varied by repeating the real flood (window aggregates
   are additive, so repetition is exact at window level) — declared synthetic; three intensities via
   thinning. *Cannot resolve:* a repeated flood is stationary; real long attacks may change vectors over
   time; the low-and-slow "trickle" phases are reported but not modeled as separate attacks.
5. **Single machine.** *What:* all measurements on one fanless MacBook Air (Apple M5, 10 cores, 24 GB;
   Docker Desktop limited to 10 CPUs / ≈12 GB). Scaling Spark workers on one host measures parallelism,
   not a networked cluster; thermal throttling under sustained load. *Mitigation:* plugged in, cool-down
   pauses, ≥ 3 repeats with median and range, fixed cores per worker (2), hardware stored per run.
   *Cannot resolve:* network and disk effects of a real cluster; absolute throughput is hardware-specific.
   *RQ2 specifics (D-018):* the producer shares the host and cannot exceed ~14k rec/s (16k runs: 10,077–14,485
   delivered, up to 155 s behind, 2.6% of records dropped as late), so mu comes from prefilled-topic saturation runs;
   streams are density-scaled copies of 5-min slices (benign-dominant 14:30-14:35, rho0 1.75 rec/s, k up to ~18,000;
   DNS flood 11:07-11:12), so record diversity is far below real traffic at those rates; one 16k run (two_stage N=2
   rep 1) failed in the producer (send errors) and that condition has 2 repeats instead of 3.
   The flood slice (11:02–11:12 incl. warm prefix) is before t_split, i.e. in the validation classifier's training
   part (deviation from the D-011 guard, accepted because RQ2 reports no quality metric from it; the per-window
   decisions there may depend on in-sample predictions). Density-scaled copies are shifted up to ±30 s (±2 s flood),
   so detection timing must not be read from these runs.
6. **Memory.** *Mitigation:* polars lazy/streaming ingestion (peak RSS 8.3 GB for 30 GB of CSV); window
   state bounded by the watermark (pending flows only for open windows); M measured from container cgroups
   (sampled max of memory.current; lifetime memory.peak reported separately). *Cannot resolve:* JVM memory
   is dominated by fixed heap settings, so M mostly reflects configuration, not detector state.
7. **Offline ↔ streaming equivalence.** *Mitigation:* one implementation (src/ddos Detector, flow_stats,
   window_vector) driven by the simulator and by the Spark engine; `pytest -m spark` asserts identical
   per-window flag/sent/alarm and npred, incl. the final design and shuffled arrival within the lateness
   (7 tests). *Cannot resolve:* records later than the lateness are dropped and counted in Spark but never
   occur in the simulator; window sums differ at ~1e-16 (summation order).
8. **Metric definitions.** Single definitions in src/ddos/metrics.py (METRICS.md). D is measured from the
   first record of a *flood phase* (D-009); for the labeling reasons in item 9 a label-onset D would mostly
   measure the dataset's labeling rule. The flood threshold (1000 records/min) was set after seeing both
   days' label profiles (logged).
9. **Data integrity.** *What:* (a) 01-12 counts match the paper exactly (50,063,112 / 56,863 benign /
   50,006,249 attack), but the paper's Table I file sizes do not match the CSVs (paper total 2,327,678 KB,
   measured 21,787,966 KB; per-file ratios 6–15×). (b) 03-11 has 482,799 exact duplicate rows across files
   (4,404 benign); after removal the test stream has 19,881,726 rows, 52,561 benign. (c) Labels span whole
   file slices: each attack label has a short flood plus long low-rate "trickle" phases; the "long" TFTP
   and Syn attacks are ~30 min and ~9 min floods followed by hours of trickle. *Mitigation:* Table I is
   replaced by measured sizes in the final paper; duplicates removed and reported; episodes defined as
   flood phases (D-009), trickle recall reported separately. *Cannot resolve:* what the trickle records
   are (the dataset's labeling rule is IP/time based); we report but do not relabel them.
10. **Reproducibility.** Every experiment is a YAML with seed → `results/runs/<run_id>/` (config, commit +
   git status, hardware, metrics.json, logs, tables); predictions carry a data fingerprint; figures and
   tables are produced by `make figures` from these files only.
