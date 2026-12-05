# STATUS (2026-12-05)

- **Phase:** 7 closed (PR #5 merged, tags phase-5/6/7): all RQs answered; paper EN (17 pp) and ES (18 pp) complete, no placeholders.
- **Done since last status:** O(1) Spark engine + density-matched bench (D-018); RQ2 campaign p5_rq2_{costmodel,
  benign,flood} finished 2026-12-05 14:27Z (36 saturation, 41 real-time, 12 cost-model runs; 1 producer failure);
  `python -m ddos.rq2` tables/summary; fig_rq2 rewritten; RQ2 text in EN and ES; D-018, LIMITATIONS, EXPERIMENTS.
- **RQ2 key results:** mu_sat two-stage 61,051 -> 125,433 rec/s (N 1 -> 4, benign-dominant), speed-up 2.05;
  8k rec/s sustained in 24/24 runs, delay p50 2.3-3.3 s; classification ~9% of Spark per-record cost
  (C(f) = 109.7 + 10.5 f), so the filter does not raise Spark throughput (0.85-0.98 x classify-all).
- **Next:** only the search-engine TODO (below) and a final read of the PDF. READMEs in every folder (2026-12-05).
- **TODO(Luis):** search engines/databases, search strings and dates (paper/final/parts/related.tex). Exclusion reasons for LUCID, Gumaste, SSK-DDoS written from the PDFs (2026-12-05).
- **Resume:** `claude --continue`; re-read CLAUDE.md, this file, docs/DECISIONS.md (D-014..D-018).
