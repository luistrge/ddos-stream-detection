import polars as pl

from ddos.io import csv_to_parquet, merge_day


def test_ingest_and_merge(cic_csvs):
    root, csvs = cic_csvs
    parts = []
    for c in csvs:
        out = root / "interim" / "parquet" / "01-12" / f"{c.stem}.parquet"
        st = csv_to_parquet(c, out, "01-12")
        assert st["rows"] > 0 and st["inf"].get("flow_bytes_per_s", 0) > 0
        parts.append(out)
    rep = merge_day(parts, root / "processed" / "01-12")
    df = pl.read_parquet(root / "processed" / "01-12" / "*.parquet")
    assert rep["exact_duplicates_removed"] == 3 and rep["benign_duplicates_removed"] == 3
    assert df.height == rep["rows_out"]
    assert df["t"].is_sorted() and df["rid"].to_list() == list(range(df.height))
    assert (df["t"] >= df["t_start"]).all()
    assert not df["flow_bytes_per_s"].is_infinite().any()
    assert set(df["y"].unique()) == {0, 1}
    assert df.schema["total_fwd_packets"] == pl.Float32
