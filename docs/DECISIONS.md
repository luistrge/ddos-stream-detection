# DECISIONS

Format: **what** was decided · **alternatives discarded** · **why**.

## D-001 Platform: Kafka 3.9.1 (KRaft) + Spark 3.5.3 Structured Streaming, official images
- What: `apache/kafka:3.9.1` (KRaft, single broker) and `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`
  (standalone master + N workers), both multi-arch with arm64 (checked with `docker manifest inspect`).
- Discarded: Bitnami images (not official), Spark 4.x (newer API churn, fewer tested Kafka connectors),
  Flink (paper commits to Kafka + Spark).
- Why: paper commitment; official images; Spark 3.5 is the latest 3.x line with stable Kafka source.

## D-002 Python 3.10 + uv; LightGBM 4.5.0 pinned in host and Spark image
- What: local env Python 3.10 (same minor as the Spark image's Ubuntu 22.04 Python), pyspark==3.5.3,
  lightgbm==4.5.0 in both.
- Discarded: newer Python (mismatched with executors' Python → pandas UDF failures).
- Why: identical inference code and model files in simulator and Spark executors (Limitation 7).

## D-003 Local Java: Homebrew openjdk@17 (keg-only, no sudo)
- What: `/opt/homebrew/opt/openjdk@17`, used via `JAVA_HOME` only for local PySpark tests.
- Discarded: system-wide JDK install (needs admin password).
- Why: Spark 3.5 supports Java 17; keeps the equivalence test runnable without Docker.

## D-004 Raw data acquisition by the user
- What: the CIC download page requires a registration form; the user downloads `CSV-01-12.zip` and
  `CSV-03-11.zip` into `data/raw/`. Development proceeds on synthetic fixtures meanwhile.
- Discarded: scripting around the form (not appropriate: the form is the provider's access condition).
