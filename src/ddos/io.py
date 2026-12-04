"""CIC-DDoS2019 CSV -> Parquet ingestion (Limitations 6 and 9).

Pipeline (never loads a full CSV in memory):
1. unzip data/raw/CSV-<day>.zip into data/interim/csv/<day>/ (raw stays untouched);
2. per CSV file: polars lazy scan -> canonical names, float32 features, +/-inf -> null, timestamps
   parsed, identifiers hashed (kept only for ablations), written to data/interim/parquet/<day>/;
3. per day: global chronological merge by time buckets (bucket -> sort -> append), optional exact-
   duplicate removal, a global record id `rid` in stream order, written to data/processed/<day>/.

Stream time `t` = record availability time = flow start + flow duration (CICFlowMeter exports a flow
record when the flow ends; see DECISIONS D-005). `t_start` keeps the flow start. Both in seconds since
midnight of the capture day.
"""

from __future__ import annotations

import argparse
import json
import zipfile
from pathlib import Path

import polars as pl

from .schema import canon

TS_FMT = "%Y-%m-%d %H:%M:%S%.f"
ID_STR = {"flow_id", "source_ip", "destination_ip", "timestamp", "label", "simillarhttp"}
ID_INT = {"unnamed_0", "source_port", "destination_port", "protocol", "inbound"}
BUCKET_S = 600


def extract(raw: Path, interim: Path) -> list[Path]:
    out = []
    for z in sorted(raw.glob("*.zip")):
        with zipfile.ZipFile(z) as zf:
            for m in zf.namelist():
                if not m.lower().endswith(".csv"):
                    continue
                day = "01-12" if "01-12" in m else ("03-11" if "03-11" in m else z.stem.replace("CSV-", ""))
                dst = interim / "csv" / day / Path(m).name
                if not dst.exists() or dst.stat().st_size != zf.getinfo(m).file_size:
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    with zf.open(m) as src, open(dst, "wb") as f:
                        while chunk := src.read(1 << 24):
                            f.write(chunk)
                out.append(dst)
    return out


def _lazy_csv(path: Path) -> pl.LazyFrame:
    header = pl.read_csv(path, n_rows=0).columns
    overrides = {}
    for h in header:
        c = canon(h)
        if c in ID_STR:
            overrides[h] = pl.Utf8
        elif c in ID_INT:
            overrides[h] = pl.Float64  # some files store ints as floats
        else:
            overrides[h] = pl.Float64
    lf = pl.scan_csv(path, schema_overrides=overrides, infer_schema=False, low_memory=True)
    return lf.rename({h: canon(h) for h in header})


def csv_to_parquet(path: Path, out: Path, day: str) -> dict:
    """Convert one CSV to a typed Parquet; returns per-file stats."""
    lf = _lazy_csv(path)
    cols = lf.collect_schema().names()
    feats = [c for c in cols if c not in ID_STR and c not in ID_INT]
    ts = pl.col("timestamp").str.strptime(pl.Datetime("us"), TS_FMT, strict=False)
    midnight = ts.dt.truncate("1d")
    t_start = (ts - midnight).dt.total_microseconds().cast(pl.Float64) / 1e6
    dur_s = pl.col("flow_duration").clip(lower_bound=0) / 1e6
    exprs = [
        t_start.alias("t_start"),
        (t_start + dur_s).alias("t"),
        pl.col("label").str.strip_chars().alias("label"),
        (pl.col("label").str.strip_chars().str.to_uppercase() != "BENIGN").cast(pl.Int8).alias("y"),
        pl.col("source_ip").hash(seed=7).mod(4294967291).cast(pl.UInt32).alias("src_ip_h"),
        pl.col("destination_ip").hash(seed=7).mod(4294967291).cast(pl.UInt32).alias("dst_ip_h"),
        pl.col("source_port").cast(pl.Int32).alias("src_port"),
        pl.col("destination_port").cast(pl.Int32).alias("dst_port"),
        pl.col("protocol").cast(pl.Int8).alias("protocol"),
        # dedupe key: every raw column except the per-file row index and the label (audit F5)
        pl.struct(pl.exclude("unnamed_0", "label")).hash(seed=11).alias("row_hash"),
        pl.lit(path.stem).alias("source_file"),
        ts.dt.date().cast(pl.Utf8).alias("date"),
    ]
    feat_exprs = [
        pl.when(pl.col(c).is_infinite()).then(None).otherwise(pl.col(c)).cast(pl.Float32).alias(c)
        for c in feats
    ]
    out.parent.mkdir(parents=True, exist_ok=True)
    lf.select(exprs + feat_exprs).sink_parquet(out, compression="zstd")

    raw = _lazy_csv(path)
    stats = (
        raw.select(
            pl.len().alias("rows"),
            pl.col("timestamp").null_count().alias("ts_null"),
            *[pl.col(c).is_nan().sum().alias(f"nan__{c}") for c in feats],
            *[pl.col(c).is_infinite().sum().alias(f"inf__{c}") for c in feats],
            *[pl.col(c).is_null().sum().alias(f"null__{c}") for c in feats],
        )
        .collect(engine="streaming")
        .row(0, named=True)
    )
    p = pl.scan_parquet(out)
    summ = p.select(
        pl.col("t_start").min().alias("t_start_min"),
        pl.col("t_start").max().alias("t_start_max"),
        pl.col("t_start").null_count().alias("t_unparsed"),
        pl.col("date").unique().sort().str.join(",").alias("dates"),
    ).collect().row(0, named=True)
    labels = p.group_by("label").len().collect().sort("label")
    return {
        "file": path.name,
        "size_kb": round(path.stat().st_size / 1024),
        "rows": stats["rows"],
        "labels": dict(zip(labels["label"].to_list(), labels["len"].to_list(), strict=True)),
        "nan": {k[5:]: v for k, v in stats.items() if k.startswith("nan__") and v},
        "inf": {k[5:]: v for k, v in stats.items() if k.startswith("inf__") and v},
        "null": {k[6:]: v for k, v in stats.items() if k.startswith("null__") and v},
        **summ,
    }


def merge_day(parts: list[Path], out_dir: Path, dedupe: bool = True) -> dict:
    """Global chronological merge of one day's per-file Parquets, by time buckets."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("part-*.parquet"):
        old.unlink()
    lf = pl.scan_parquet(parts).filter(pl.col("t").is_not_null())
    buckets = (
        lf.select((pl.col("t") // BUCKET_S).cast(pl.Int32).alias("b")).unique().collect()["b"].sort().to_list()
    )
    offset, n_dup, n_dup_benign, n_rows, n_conflict = 0, 0, 0, 0, 0
    for b in buckets:
        df = (
            lf.filter((pl.col("t") // BUCKET_S).cast(pl.Int32) == b)
            .collect()
            .sort(["t", "t_start", "source_file", "row_hash"])
        )
        n_rows += df.height
        if dedupe:
            dup = df.select(pl.col("row_hash").is_duplicated() & ~pl.col("row_hash").is_first_distinct())
            mask = dup.to_series()
            conf = df.group_by("row_hash").agg(pl.col("label").n_unique().alias("nl")).filter(pl.col("nl") > 1)
            n_conflict += conf.height
            n_dup += int(mask.sum())
            n_dup_benign += int((mask & (df["y"] == 0)).sum())
            df = df.filter(~mask)
        df = df.with_columns((pl.arange(0, df.height, dtype=pl.Int64) + offset).alias("rid"))
        offset += df.height
        df.write_parquet(out_dir / f"part-{b:04d}.parquet", compression="zstd", row_group_size=500_000)
    return {"rows_in": n_rows, "rows_out": offset, "exact_duplicates_removed": n_dup,
            "benign_duplicates_removed": n_dup_benign, "duplicate_groups_with_conflicting_labels": n_conflict,
            "buckets": len(buckets)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--interim", default="data/interim")
    ap.add_argument("--out", default="data/processed")
    ap.add_argument("--no-dedupe", action="store_true")
    ap.add_argument("--days", default="")
    a = ap.parse_args()
    raw, interim, out = Path(a.raw), Path(a.interim), Path(a.out)
    csvs = sorted(raw.glob("*/*.csv"))  # already-extracted CSVs in data/raw/<day>/ (read in place)
    if not csvs:
        csvs = extract(raw, interim)
    report: dict = {"files": [], "days": {}}
    only = set(a.days.split(",")) if a.days else None
    for c in csvs:
        day = c.parent.name
        if only and day not in only:
            continue
        pq = interim / "parquet" / day / f"{c.stem}.parquet"
        st = csv_to_parquet(c, pq, day)
        st["day"] = day
        report["files"].append(st)
        print(json.dumps({k: st[k] for k in ("day", "file", "rows")}), flush=True)
    for day in sorted({f["day"] for f in report["files"]}):
        parts = sorted((interim / "parquet" / day).glob("*.parquet"))
        report["days"][day] = merge_day(parts, out / day, dedupe=not a.no_dedupe)
        print(day, report["days"][day], flush=True)
    Path("results").mkdir(exist_ok=True)
    Path("results/data_report.json").write_text(json.dumps(report, indent=1, default=str))


if __name__ == "__main__":
    main()
