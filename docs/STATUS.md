# STATUS

- **Phase:** 0 — infrastructure (closing) → next: 1 (data)
- **Works:** uv env (py3.10, lightgbm 4.5.0, pyspark 3.5.3), Java 17 (brew, keg-only), Docker images
  (apache/kafka:3.9.1, apache/spark:3.5.3-scala2.12-java17-python3-ubuntu, arm64), private GitHub repo,
  CI (ruff + fast tests), hooks (read-only guard, ruff, tests after src edits; all tested), agents and
  skills in `.claude/`, core detection code (`src/ddos/{schema,io,features,reference,filter,replay,metrics}`,
  `sim/simulator.py`) with 21 synthetic tests.
- **Blocked on user:** CIC-DDoS2019 CSVs (`CSV-01-12.zip`, `CSV-03-11.zip`) into `data/raw/` (web form).
- **Missing:** classifier module, YAML runner, docker-compose, Spark job.
- **Resume:** `uv sync --group dev --group spark && make test`.
