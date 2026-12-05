import numpy as np
import polars as pl

from streaming import bench


def test_tile_monotone_and_labels_free():
    base = pl.DataFrame({"rid": [0, 1, 2], "t": [1.0, 2.0, 4.0], "a": [1, 2, 3]})
    out = bench.tile_stream(base, 8)
    assert out.height == 8 and out["t"].is_sorted() and out["rid"].n_unique() == 8
    assert bench.tile_stream(base, 2).height == 2


def test_replicas_sorted_and_count():
    base = pl.DataFrame({"t": np.arange(100.0), "y": [0] * 100})
    out = bench.make_replicas(base, 3, 2.0, 0)
    assert out.height == 300 and out["t"].is_sorted()


def test_lag_slope_growing_and_flat():
    pw = np.array([0, 10.0, 20.0])
    ps = np.array([0, 1000.0, 2000.0])  # 100 rec/s
    bw = np.arange(1.0, 21.0)
    bc = bw * 50.0                             # 50 rec/s processed
    ls = bench.lag_series(pw, ps, bw, bc, 0.0, 20.0)
    assert abs(bench.lag_slope(ls, 10, 20) - 50.0) < 1.0
    bc2 = bw * 100.0
    ls2 = bench.lag_series(pw, ps, bw, bc2, 0.0, 20.0)
    assert abs(bench.lag_slope(ls2, 10, 20)) < 1.5


def test_window_latency():
    t = np.arange(0.0, 20.0, 0.5)             # 2 records/s of stream time, record i sent at wall i/10
    pw = np.array([0.0, 4.0])
    ps = np.array([0.0, 40.0])
    lat = bench.window_latencies([0, 1], [6.0, 7.0], [10, 10], t, 5.0, pw, ps)
    assert np.allclose(lat, [6.0 - 1.0, 7.0 - 2.0])  # window 0 ends after 10 records -> wall 1.0


def test_parse_cgroup_and_summary():
    d = bench.parse_cgroup("usage_usec 5000000\ncur 1048576\npeak 2097152\n")
    assert d == {"usage_usec": 5000000, "cur": 1048576, "peak": 2097152}
    s = [{"wall": 0, "c": "a#0", **d}, {"wall": 10, "c": "a#0", "usage_usec": 7000000, "cur": 3 * 2**20, "peak": 4 * 2**20}]
    r = bench.cpu_mem_summary(s, 0.0)
    assert abs(r["a#0"]["cpu_s"] - 2.0) < 1e-9 and r["a#0"]["mem_peak_mb"] == 4.0


def test_summarize_mu():
    rows = []
    for rep in (1, 2, 3):
        for lam, slope in ((1000, 0.0), (2000, 5.0), (4000, 900.0)):
            rows.append({"workers": 1, "repeat": rep, "lambda_target": lam, "lag_slope": slope,
                         "sustained": slope < 0.02 * lam, "mu_processed": min(lam, 2500)})
    s = bench.summarize_mu(rows)[0]
    assert s["mu_median_of_repeats"] == 2000 and s["mu_rep_min"] == 2000


def test_compute_ref_init_epoch_aligned():
    from ddos.classifier import Classifier, ClfSpec
    from ddos.features import SOURCE_COLS
    from tests.synth import synth_stream

    df = synth_stream(seed=3, span=700.0, attacks=())
    clf = Classifier(ClfSpec("t", "lgbm", {"n_estimators": 5, "num_leaves": 4}, list(SOURCE_COLS)),
                     list(SOURCE_COLS)).fit(synth_stream(seed=4, span=600.0, attacks=(("T", 200, 100, 20.0),)))
    pre = df.filter(pl.col("t") < 360.0).with_columns((pl.col("t") + 0.0).alias("t"))
    ri = bench.compute_ref_init(pre, {"w": 10.0, "epoch": 60.0, "warmup_epochs": 3}, clf, 360.0, 360.0)
    assert ri["n_updates"] == 6 and len(ri["mean"]) == len(ri["var"])
