---
name: run-experiment
description: Run one experiment from a YAML config, save the run under results/runs/<run_id>/ and log it in docs/EXPERIMENTS.md with the hypothesis written before running, the result and the decision.
---
1. Pick/write the config in `experiments/configs/<name>.yaml` (must include `seed`, `kind`, data split,
   scenario). If it touches 03-11 (test day), the config must be frozen and the entry must say
   **[TEST-DAY ACCESS]**.
2. BEFORE running, append to `docs/EXPERIMENTS.md`: `### <name> — <date>` with **Hypothesis:**.
3. Run: `uv run python -m ddos.run experiments/configs/<name>.yaml > results/logs/<name>.log 2>&1`
   (background if > 2 min). The runner writes `results/runs/<run_id>/{config.yaml,commit.txt,
   hardware.json,metrics.json,run.log}` and appends a row to the summary CSVs.
4. Read only `metrics.json` (and summary rows). Use the `log-reader` agent for logs.
5. Append **Result:** (numbers copied from metrics.json with the run_id) and **Decision:** to the entry.
