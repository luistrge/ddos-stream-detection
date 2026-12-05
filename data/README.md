# `data/` — not versioned (only this file is)

CIC-DDoS2019 is not redistributed. To rebuild this folder:

1. Download `CSV-01-12.zip` (training day) and `CSV-03-11.zip` (testing day) from the official
   CIC-DDoS2019 page (Canadian Institute for Cybersecurity, UNB) and place them in `data/raw/`.
2. Run `make data` (= `uv run python -m ddos.io --raw data/raw --interim data/interim --out data/processed`).

| Folder | Content |
|---|---|
| `raw/` | The zips and the extracted CSVs (`raw/01-12/*.csv`, `raw/03-11/*.csv`). **Read-only**: a hook blocks any write and the permissions deny deleting `data/`. |
| `interim/parquet/` | One Parquet file per CSV, with reduced dtypes and ±inf replaced by null (polars streaming; no CSV is ever loaded whole). |
| `processed/01-12/`, `processed/03-11/` | Each day as one chronological stream (`part-*.parquet`): sorted by availability time `t` (flow start + duration), exact duplicates removed, contiguous record id `rid`. This is the input of every experiment. |
| `interim/preds/<classifier run>/` | Per-record classifier predictions for each day, cached by the classifier runs and reused by the simulator. |
| `interim/bench/`, `interim/smoke/` | Streams prepared for the Spark benchmarks and smoke tests. |

What we measured in the data (counts, duplicates, label spans versus flood phases) is in
`docs/DATA_REPORT.md`; the training day matches the published counts exactly (50,063,112 records,
56,863 benign).
