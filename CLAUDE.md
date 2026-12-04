# DDoS stream detection — final paper project (UDP, Big Data course)

Goal: design, implement and evaluate a two-stage DDoS detector (lightweight filter → classifier,
protected reference of normal) on Kafka + Spark, answer RQ1–RQ3, and write `paper/final/paper_final.tex`.
Talk to the user in Spanish; code/commits/paper in English.

## Commands
- `make test` (fast tests) · `make lint` · `make data` (CSV→Parquet) · `make sim CONFIG=…`
- `make up` / `make down` (Kafka + Spark in Docker) · `make stream CONFIG=…` · `make figures` · `make paper`
- Local PySpark tests: `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest -m spark`

## Hard rules
- IMPORTANT: never use IPs, ports, Flow ID, Timestamp (or trivial derivatives) as per-flow features;
  `tests/test_forbidden_columns.py` must stay green. Address entropies only in the ablation.
- IMPORTANT: labels never on the online path (filter, reference, alarm, Spark job, Kafka payload).
- IMPORTANT: all tuning on 01-12 (temporal split). 03-11 only with frozen configs; log every access
  as **[TEST-DAY ACCESS]** in docs/EXPERIMENTS.md.
- IMPORTANT: never invent or round-up a number: every figure comes from `results/` + a versioned script.
- One implementation of detection logic (pure functions in `src/ddos/`), used by `sim/` and `streaming/`.
- Never load a full CSV into pandas; polars lazy/streaming → Parquet with reduced dtypes.
- Every experiment = YAML with seed → `results/runs/<run_id>/` (config, commit, hardware, metrics.json, logs).
- Perf: plugged in, ≥3 repeats, median + spread, cool-down pauses; no single run > ~45 min.
- Read-only: `data/raw/`, `paper/entrega2/`, `refs/` (hook-enforced).
- Decisions → docs/DECISIONS.md (what / alternatives / why). Limitations → docs/LIMITATIONS.md.

## Models and agents
- Main session: Opus, high effort — plans, decides, interprets, writes the paper.
- `.claude/agents/`: implementer (sonnet/medium), Explore (haiku/low), log-reader (haiku/low),
  results-verifier (sonnet/medium, RO), leakage-auditor (opus/high, RO), claim-auditor (opus/high, RO).
- Context hygiene: no `cat` of big files/logs; long outputs to files; delegate heavy reading.
- Skills: `run-experiment`, `phase-close`.
- Note (tested 2026-12-04): project agents load only at session start. In a session where they are
  missing, use `general-purpose` with explicit `model`/`effort` and paste the agent file's instructions.
  The model override is verified (haiku reported claude-haiku-5-5); effort is not observable from inside.

## Compaction
When compacting, keep: current phase, the experiment in progress, its config, and the files modified.
After compaction re-read CLAUDE.md, docs/STATUS.md, docs/DECISIONS.md before continuing.

@docs/CONTEXT.md
