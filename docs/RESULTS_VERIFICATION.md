# RESULTS VERIFICATION (paper/final numbers vs results/)

Scope: paper/final/parts/{front,dataset,related,discussion,design,evaluation,conclusion}.tex and paper/final/tables/*.tex.
Skipped: PLACEHOLDER (RQ2) text and numbers attributed to cited works. Line numbers are file lines (front.tex intro = lines 8+).
Abbrev: EV = evaluation.tex, DS = dataset.tex, DI = discussion.tex, DG = design.tex, CO = conclusion.tex, FR = front.tex.
S1 = results/runs/p6_sweep_test-20261205T002310Z/sweep.csv; S8 = p6_sweep_test_top8-.../sweep.csv; CT = p6_classifier_final-.../metrics.json;
CV = p2_classifiers-20261204T235223Z/metrics.json; R3 = p6_rq3_test-.../duration.csv, shift.csv.

## Verdict: MISMATCH (4)

| # | claim | location | source | source value | verdict |
|---|---|---|---|---|---|
| M1 | "recall 0.36--0.56" for alarm-only protection at 2.5 rec/s | EV:106 | R3 duration.csv, keep=0.0003, protected_alarm, R_attack (6 durations) | min 0.35497 (30 min), max 0.55484 (5 min) -> 0.35--0.55. Both ends rounded up (the text seems to have been taken from Tab. rq3's 3-decimal 0.355/0.555 and rounded a second time) | MISMATCH |
| M2 | "median delay at the chosen threshold was 13, 15 and 15 s for windows of 2, 5 and 10 s" (validation, 10:1) | EV:65 | p3_ablation_w2 / p3_sweep_val_robust / p3_ablation_w10 sweep.csv, 10:1, zmax_prot_robust; rq1_selection.csv chosen theta | D_med at theta=1.5: 13.49 / 15.49 / 15.49 (matches 13/15/15) but the chosen theta per window is 1.5 / 2.0 / 2.5, where 10:1 D_med is 13.49 / 17.70 / 22.70. Also these rows are the flag-protected detector, not the final alarm+hold one (final policy at theta=1.5: w5 17.70, w10 22.70, p3_sweep_val_hold_w5/w10). 13/15/15 is true only for a common theta=1.5 with flag protection | MISMATCH |
| M3 | "every detector that finds all floods classifies 99.98% of the records or more" (real ratio) | CO:5 | S1 real, final_D014 and static rows with R_episode=1.0 | f_sent = 0.99981 only at theta=1.5. At theta=8 f=0.99698 and static theta=100 f=0.99677, both R_episode=1.0. EV:50's version ("almost all records"; frozen detector 99.98%) is fine; the "every ... or more" generalisation is not | MISMATCH |
| M4 | "a higher threshold would have halved the classified records with recall 0.994" (10:1) | CO:5 | S1 10:1 final_D014 theta=2 | f_sent 0.5407 (vs 0.8920 frozen), R_flow 0.9936. Recall OK, but 89.2% -> 54.1% is a 39% reduction, not a halving (EV:52 states it correctly: "sends 54%") | MISMATCH (wording) |

## Verdict: NO SOURCE (0)
No numeric claim lacks a source. Non-numeric statements not checked: "same ordering of policies on validation" (EV:78), "audit found no identifier or label on the online path" (EV:116).

## Notes on OK rows that a reader may question (not mismatches)
- 130-fold / "about 130 times" (EV:14, EV:116, EV:118, CO:11): CV val FPR 0.000222 -> CT test FPR 0.029642 = 133.5x. LIMITATIONS says 0.022% -> 2.96%. "about 130" is a 2-s.f. rounding; EV:116/118 and CO drop "about". Rounding to 133 would be the strict form.
- Two FPR bases for the test day: Tab. clf (full day, 52,561 benign) gives 2.96% (lgbm_full) and 3.45% (top8); EV:56 gives 3.01% and 3.50% (sweep, eval window t>=34,200 s, 51,600 benign, S1/S8 classify_all). Each matches its own source; the paper does not say the bases differ.
- Tab. clf cost for lgbm_top8 is 0.49 (validation run CV 0.4863); the test-run measurement CT is 0.4843 (-> 0.48). Caption says single-thread inference per million records; OK against CV.
- "23 minutes" after two-fold rise (EV:106): source 22.5 -> 23 by round-half-up.
- 3 h 40 min (DS:5) is attributed to the dataset page (cited); measured TFTP label span is 03:42:11 (DI:8 uses 3 h 42 min, matches DATA_REPORT).

## Full table (all numeric claims checked; OK unless stated)

| claim | location | source | source value | verdict |
|---|---|---|---|---|
| median delay ~10 s (real ratio) | FR:2 | S1 real classify_all/final_D014 D_median | 9.65 s | OK |
| ~11% classification avoided at 10:1 | FR:2 | S1 10:1 final_D014 th=1.5 f_sent | 0.8920 -> 10.8% | OK |
| cross-day FPR 3.0% vs 0.02% | FR:2 | CT test FPR / CV val FPR | 2.964% / 0.0222% | OK |
| recall falls to 0.20--0.29 for long attacks | FR:2, CO:9 | R3 contaminated, 240 min, 3 intensities | 0.1952, 0.2879, 0.2107 | OK |
| recall 1.00 for 5--240 min at full intensity | FR:2, FR:21, CO:9 | R3 protected_alarm_hold keep=1 | 0.9999 all durations | OK |
| nearly every record is flood at real ratio; none saved | FR:2 | S1 real f_sent 0.9998 | OK |
| false-positive rate 27% or more (inverted) | FR:19 | S1 inverted, min FPR | 27.27% (10:1, th=3) | OK |
| floods of about 9 and 28 min | FR:23, DI:8, EV:78 | floods_*.csv n_flood minutes | Syn 9, TFTP 28 | OK |
| 12 train / 7 test attack types, 8 DrDoS, web DDoS 439 | DS:5 | DATA_REPORT label tables | 12 / 7 / 8 / 439 | OK |
| train 50,063,112 rows, 56,863 benign (0.11%), 50,006,249 attack; 11 files | DS:8 | data_summary.json, DATA_REPORT | identical; 0.1136% | OK |
| train CSV 21,787,966 KB; old 2,327,678 KB | DS:8 | data_files.csv sum; DATA_REPORT "paper Tab. I" column | 21,787,966; sum of old = 2,327,678 | OK |
| test 20,364,525 raw; 482,799 dupes; 19,881,726; 52,561 benign (0.26%); 7 files | DS:8 | data_summary.json 03-11 | identical; 0.2644% | OK |
| Tab. data, 11 files x (KB, rows, benign, attack) + total | tab_data.tex | data_files.csv 01-12 (programmatic compare) | all 55 cells equal | OK |
| 12 constant columns dropped; 77 features; 65 non-constant | DS:18, DG:38 | CV/CT constant_dropped=12, features=65 | OK |
| TFTP label 13:34--17:16 | DS:22 | DATA_REPORT | 13:34:27--17:16:39 | OK |
| TFTP 20,074,256 of 20,082,580 (99.96%) in 28 min | DS:22 | label_profile_01-12.csv | n_flood 20,074,256; 0.99959; 28 | OK |
| rest of TFTP median 33 rec/min | DS:22 | per_minute_01-12.csv (non-flood minutes, 195) | 33.0 | OK |
| SYN test 4,406,748 of 4,413,105 (99.86%) in 9 min; label ~6 h | DS:22, DI:8 | label_profile_03-11.csv; DATA_REPORT | 0.99856; 9; 11:30--17:36 | OK |
| NTP label starts 09:17; flood 10:36--10:49 | DS:22 | DATA_REPORT flood phases | 09:17:16; 10:36--10:49 | OK |
| episode threshold 1,000/min, ~10x benign median 99.5 | DS:22 | DATA_REPORT; per_minute | 99.5 -> 10.05x | OK |
| 14 train / 5 test episodes | DS:22 | floods_*.csv | 14 / 5 | OK |
| 0.04% of TFTP outside episodes | DS:22 | 1-0.99959 | 0.041% | OK |
| UDPLag test 1,873 records, no episode | DS:22 | label_profile_03-11 | 1,873; n_flood 0 | OK |
| ~880 / 377 attack per benign | DS:32, EV:7 | 50,006,249/56,863; 19,829,165/52,561 | 879.4; 377.3 | OK |
| >99.7% of CIC-DDoS2019 flows are attack | DI:4 | benign 0.114% / 0.264% | attack 99.89% / 99.74% | OK |
| TFTP/SYN labels 3 h 42 / ~6 h | DI:8 | DATA_REPORT label runs | 03:42:11; 11:30:26--17:36:42 | OK |
| LightGBM 200 trees, 63 leaves; 200,000 per attack label | DG:38 | p2 config.yaml | 200/63; per_label 200000 | OK |
| alarm if >=3 records | DG:38 | DECISIONS D-014 | 3 | OK |
| w=10 s, lateness 2 s, theta=1.5, alpha=0.1, clip 3s, epoch 60 s, 5 warm-up epochs, hold 12 windows/2 min, score<=2 | DG:32-41 | configs, filter.py, streaming/job.py, D-014 | identical | OK |
| last 4.7 h from 12:36:57 | DG:44, EV:5 | t_split 45417 s; stream ends 17:16:39 | 4.66 h | OK |
| <=3% relative recall loss; static sends 98%; CUSUM sends all | DG:44-49 | D-013; rq1_selection.csv | 0.9808; cusum f=1.0 | OK |
| flag protection sends 86--88% on attack-free (validation) | DG:46 | p4_rq3_val_final shift.csv f_before | 0.857 / 0.882 | OK |
| split at 12:36:57 | EV:5, EV:14 | t_split 45417.0 | OK |
| benign reuse x10 with +-60 s; ratios 1:10,1:1,10:1 | EV:7 | replay.py jitter 60; sweep config | OK |
| alarm window = first record to +20 s; D to window end | EV:9 | metrics.py grace = w+10 | 20 s | OK |
| c_f=0.12, c_c=3.34 | EV:9 | S1 metrics filter_cost 0.1205; CT cost 3.3406 | OK |
| Apple M5, 10 cores, 24 GB, Docker 10 CPUs/~12 GB, Python 3.10, LightGBM 4.5.0, Kafka 3.9.1, Spark 3.5.3 | EV:11 | hardware.json (bench runs), pyproject, docker-compose | 10; 24; docker 10 / 12.48e9 B; 3.10.20; ==4.5.0; 3.9.1; 3.5.3 | OK |
| val R 0.917--0.927; val FPR 0.02--0.11% | EV:14 | CV val | R .9170-.9266; FPR .0222-.1143% | OK |
| cost spans factor 30 | EV:14 | CV 8.109 / 0.2751 | 29.5 | OK |
| SYN 9.5%, UDP-lag 20.8% labelled attack; 96% gain on min packet length | EV:14 | CV lgbm_full | .0949; .2082; .9630 | OK |
| test recall 1.000, PortMap 0.9997; FPR 2.96%; no_tcpfp 1.59% | EV:14 | CT | .9999; .99970; 2.964%; 1.589% | OK |
| Tab. clf: cost, val R, val FPR, test R, test FPR (6 models) | tab_classifiers.tex | CV / CT | all cells round correctly (see notes) | OK |
| Tab. unseen: val R Syn/UDP-lag (6 models) | tab_unseen.tex | CV per_label | .095/.208, .000/.134, .056/.178, .105/.211, .000/.134, .003/.133 | OK |
| Tab. rq1: 4 scenarios x 5 methods x 8 metrics | tab_rq1_test.tex | S1 (all cells compared) | all equal at stated rounding | OK |
| frozen detector sends 99.98%, C 3.46, recall 1.00, delay 10 s, FA/h 5.1 (real) | EV:50 | S1 real | .99981; 3.4609; 1.0; 9.65; 5.10 | OK |
| filter-alone/inverted C 0.12, labels 95% of benign | EV:50 | S1 real | 0.1205--0.1231; FPR 95.2--95.3% | OK |
| 91.0% (1:1), 89.2% (10:1); C lower by 9% and 10%; recall 0.998, 1.000 | EV:52, CO:5 | S1 | .9097/.8920; 8.7%/10.4%; .9983/.9996 | OK |
| attack-free windows flagged 37% (1:1), 78% (10:1) | EV:52 | S1 f_windows_attack_free | .3739; .7781 | OK |
| 10:1 theta=2: 54%, recall 0.994, all episodes; theta>=3.5 misses | EV:52 | S1 10:1 | .5407; .9936; R_ep 1.0; th=3.5 R_ep 0.8 | OK |
| outside-episode recall 0.886 -> 0.614 | EV:52 | S1 10:1 | .8864; .6136 | OK |
| inverted 10:1: 2.5% sent/FPR 97%; theta=3: 70.5%/27% | EV:54 | S1 | .0251/97.28%; .7051/27.27% | OK |
| top8 3.46 -> 0.61 (82%), recall 0.9997, FPR 3.50% vs 3.01% | EV:56 | S8/S1 classify_all | .6072; 82.5%; .9997; .0350/.0301 | OK |
| 10:1 delay 6 s, recall 1.000 | CO:5 | S1 | 5.65 s; .9996 | OK |
| attack inserted 45 min after start; probe 60 min after; durations 5..240 | EV:78 | p6_rq3_test config | 45; 60; list | OK |
| full intensity ~8,200 rec/s; ~12 and 2.5 rec/s = 7 and 1.4x of 1.76 | EV:78 | 4,413,105/540 s = 8,172; x0.0015 = 12.3; x0.0003 = 2.45; /1.76 = 7.0, 1.4 | derived | OK |
| 1.00 / 0.27 / 0.20 (contaminated, full, 5/30/240) | EV:95 | R3 | .9999/.2669/.1952 | OK |
| probe recall 0.62--0.67 (contaminated, full) | EV:95 | R3 R_probe | .6235--.6748 | OK |
| 0.47--0.71 at 5 min, lower intensity | EV:95 | R3 contaminated 5 min | .4710; .7055 | OK |
| flag protection: recall 1.00; 84% vs 40% sent attack-free; never recovers | EV:104 | R3 duration / shift.csv | min .9992; .8373 vs .4039; NaN | OK |
| hold: 1.00 at full and 12 rec/s; 0.81--0.87 at 2.5; probe 0.88--1.00 | EV:106, CO:9 | R3 protected_alarm_hold | .9992+; .8093--.8717; probe .8848--.9999 | OK |
| 80 min after 3x rise; 23 min after 2x | EV:106, CO:9 | R3 shift.csv | 80.33; 22.5 | OK |
| sanitized: 10 min; recall 0.06--0.10 at 2.5 | EV:106 | R3 | 10.0; .0595--.1032 | OK |
| max-freeze 0.455 at 240 min, 12 rec/s | EV:106 | R3 | .4548 | OK |
| Tab. rq3: 6 policies x (3 intensities x 3 durations) + f benign + recov. | tab_rq3_test.tex | R3 duration.csv, shift.csv | all 11 columns equal | OK |
| 45% of validation attack records share exact vector | EV:116 | CV val_novel share_novel_attack | 0.5509 novel -> 44.9% shared | OK |
| split boundary 0.37 s late | EV:116 | EXPERIMENTS.md p2 header | 0.37 s | OK |
| validation recall 0.866 vs 0.926 on unseen vectors | EV:116 | CV val_novel / val | .8659 / .9261 | OK |
| 130-fold FPR change | EV:118, CO:11 | CV vs CT | 133x (see notes) | OK (hedge) |
| 3% FPR across days | CO:9 | CT | 2.96% | OK |
| inverted FPR 27--97% | CO:5 | S1 | 27.27--97.28% | OK |
| cheaper classifier cut cost 82% | CO:5 | S8 | 82.5% | OK |

## Counts
Numeric claims checked (grouped as above, tables counted by cell sets): about 110.
OK: 106 (incl. 1 with hedge note) | MISMATCH: 4 (M1--M4) | NO SOURCE: 0
