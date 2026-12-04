# STATUS

- **Phase:** 1 — data (closed) → 2 (offline classifier baselines, running)
- **Works:** processed streams `data/processed/{01-12,03-11}/part-*.parquet` (sorted by availability time,
  `rid` contiguous); `docs/DATA_REPORT.md` (counts match the paper for 01-12; Table I sizes do not;
  03-11 de-duplicated); flood-phase episodes (D-009); leakage-audit fixes (D-011); Kafka+Spark pipeline
  (`streaming/`, equivalence test 5/5, Docker smoke OK — to be committed in phase 2/5 branch).
- **Commands:** `make data` (≈3 min), `uv run python -m ddos.data_report`, `make test`, `uv run pytest -m slow`,
  `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest -m spark`, `make sim CONFIG=…`.
- **Missing:** Phase 2 results; Phases 3–7.
