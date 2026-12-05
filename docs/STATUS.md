# STATUS (2026-12-05)

- **Phase:** 5 (RQ2 Kafka + Spark bench) — campaign RUNNING unattended (started 2026-12-05):
  `p5_bench_flood` (~2.3 h) then `p5_bench_benign` (~4.5 h); logs `results/logs/p5_bench_{flood,benign}.log`,
  done-marker `results/logs/p5_bench.done`; tables `results/tables/bench_p5_bench_{flood,benign}{,_mu}.csv`.
  Needs AC power (caffeinate prevents sleep). Stop with: `pkill -f streaming.bench; docker compose down -v`.
  Smoke (N=1, flood): μ ≈ 3.4k rec/s, C ≈ 721 CPU·s/10⁶ (platform overhead dominates), M ≈ 3.3 GB.
- **Closed:** Phases 0–4 (tags phase-0..4). Phase 6 frozen 03-11 runs done (classifier, RQ1, RQ3).
  Paper `paper/final/paper_final.tex` compiles (13 pp); claim audit (docs/CLAIMS_AUDIT.md) and number check
  (docs/RESULTS_VERIFICATION.md: 110/110 OK after fixes) applied.
- **Next (after the campaign, ~1–1.5 h):**
  1. Check campaign logs for RUN FAILED; adapt `fig_rq2` in src/ddos/figures.py to the two bench tables
     (flood: two_stage; benign: two_stage vs classify_all); `make figures`.
  2. Fill "PLACEHOLDER" (RQ2) in paper/final/parts/{front,evaluation,conclusion}.tex; results-verifier on them.
  3. Recompile; Spanish version paper_final_es.tex/.pdf; flatten parts if needed.
  4. Commit; PR phase-5-6-final → main; tags phase-5, phase-6, phase-7.
- **TODO(Luis):** search engines/strings/dates and exclusion reasons (paper/final/parts/related.tex).
- **Resume:** `claude --continue`; re-read CLAUDE.md, this file, docs/DECISIONS.md.
