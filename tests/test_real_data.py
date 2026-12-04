"""Checks on the real processed data (run with `pytest -m slow`)."""

from pathlib import Path

import polars as pl
import pytest

from ddos.schema import FORBIDDEN, model_feature_columns

pytestmark = pytest.mark.slow
P = Path("data/processed")


@pytest.mark.skipif(not (P / "01-12").exists(), reason="no processed data")
def test_real_counts_match_paper():
    n = pl.scan_parquet(str(P / "01-12" / "*.parquet")).select(pl.len(), (pl.col("y") == 0).sum()).collect().row(0)
    assert n == (50_063_112, 56_863)


@pytest.mark.skipif(not (P / "01-12").exists(), reason="no processed data")
@pytest.mark.parametrize("day", ["01-12", "03-11"])
def test_real_features_have_no_identifiers(day):
    cols = pl.scan_parquet(str(P / day / "*.parquet")).collect_schema().names()
    feats = model_feature_columns(cols)
    assert not set(feats) & FORBIDDEN
    for bad in ("source_ip", "destination_port", "flow_id", "timestamp", "protocol", "inbound", "src_ip_h", "t", "rid"):
        assert bad not in feats
    assert len(feats) == 77


@pytest.mark.skipif(not (P / "03-11").exists(), reason="no processed data")
def test_stream_sorted_and_rid_contiguous():
    for day in ("01-12", "03-11"):
        d = pl.scan_parquet(str(P / day / "*.parquet")).select("t", "rid").collect()
        assert d["t"].is_sorted()
        assert d["rid"][0] == 0 and d["rid"][-1] == d.height - 1
