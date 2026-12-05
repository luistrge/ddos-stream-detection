# STATUS

- **Phase:** 3 (design exploration) and 4 (RQ3 on validation) closed → 5 (Spark RQ2 bench) and 6 (frozen
  test-day runs) next.
- **Final design:** D-014 (w 10 s, z-max θ 1.5, alarm-triggered hold protection, Huber clip, lgbm_full).
- **Key validation results:** see docs/EXPERIMENTS.md (p3_* and p4_rq3_val_* runs); selection table
  results/tables/rq1_selection.csv (`uv run python -m ddos.analysis`).
- **Works:** simulator + Spark engine equivalent for the final design (`pytest -m spark`: 7 passed).
- **Running:** RQ2 bench harness being written (streaming/bench.py).
- **Missing:** RQ2 measurements, frozen 03-11 runs, figures, paper.
