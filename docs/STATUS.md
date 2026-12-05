# STATUS (2026-12-04, session paused: usage limit)

- **Done:** Phases 0–4 merged (tags phase-0..phase-4). Phase 6 frozen test-day runs (classifier, RQ1 sweep, RQ3)
  on branch `phase-5-6-final`. Figures/tables (`make figures`). Paper draft `paper/final/paper_final.tex`
  (compiles with tectonic, 13 pages) with claim-audit fixes applied (docs/CLAIMS_AUDIT.md).
- **Pending:**
  1. RQ2 bench campaign — needs the Mac PLUGGED IN: `make bench CONFIG=experiments/configs/p5_bench_flood.yaml`
     then `p5_bench_benign.yaml` (~2–4 h each; check printed density first), then `make figures`.
  2. Fill RQ2 placeholders in paper/final/parts/{front,evaluation,conclusion}.tex (search "PLACEHOLDER").
  3. results-verifier on the .tex; recompile; Spanish translation paper_final_es.tex.
  4. PR for phase-5-6-final, merge, tags phase-5/6/7.
- **TODO(Luis):** search engines/strings/dates and exclusion reasons (paper/final/parts/related.tex).
