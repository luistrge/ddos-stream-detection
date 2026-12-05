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


def _base(n=4000, span=100.0, p_att=0.3, seed=0):
    rng = np.random.default_rng(seed)
    return pl.DataFrame({"t": np.sort(rng.uniform(0, span, n)), "y": (rng.random(n) < p_att).astype(np.int64),
                         "a": rng.random(n)})


def test_density_match_thinning():
    b = _base()
    out = bench.density_match(b, 0.25, 5.0, np.random.default_rng(1))
    assert abs(out.height / b.height - 0.25) < 0.03
    assert out["t"].is_sorted() and out["rid"].n_unique() == out.height
    assert abs(out["y"].mean() - b["y"].mean()) < 0.04          # class mix preserved
    assert set(out["t"].to_list()) <= set(b["t"].to_list())      # no jitter when thinning


def test_density_match_replication():
    b = _base()
    out = bench.density_match(b, 3.5, 5.0, np.random.default_rng(2))
    assert abs(out.height / b.height - 3.5) < 0.08
    assert out["t"].is_sorted() and out["rid"].n_unique() == out.height and out["rid"].min() == 0
    assert abs(out["y"].mean() - b["y"].mean()) < 0.03
    assert set(b["t"].to_list()) <= set(out["t"].to_list())      # copy 0 = every original, unjittered
    assert bench.density_match(b, 1.0, 5.0, np.random.default_rng(3)).height == b.height


def test_density_match_seeded():
    b = _base()
    a1 = bench.density_match(b, 2.3, 1.0, np.random.default_rng([0, 8000]))
    a2 = bench.density_match(b, 2.3, 1.0, np.random.default_rng([0, 8000]))
    assert a1.equals(a2)


def test_density_match_no_leak_across_split():
    b = _base(n=6000, span=100.0)
    out = bench.density_match(b, 4.0, 10.0, np.random.default_rng(5), t_split=50.0)
    n_pre = b.filter(pl.col("t") < 50.0).height
    assert out["t"].is_sorted() and out["rid"].n_unique() == out.height
    pre = out.filter(pl.col("t") < 50.0)
    assert 3.5 * n_pre < pre.height <= 4.0 * n_pre  # only copies of original-prefix records (some dropped at the edge)
    # a replay-only base (all t >= split) must produce no record before the split
    r = bench.density_match(b.filter(pl.col("t") >= 50.0), 3.0, 10.0, np.random.default_rng(6), t_split=50.0)
    assert r["t"].min() >= 50.0


def test_sustained_rule():
    assert bench.is_sustained(100.0, 4000, 3.0, 6.0)["sustained"]
    r = bench.is_sustained(300.0, 4000, 3.0, 6.0)               # slope 7.5% > 5%
    assert not r["sustained"] and not r["sustained_slope"] and r["sustained_delay"]
    r = bench.is_sustained(0.0, 4000, 3.0, 13.5)                # delay grows > 10 s
    assert not r["sustained"] and r["sustained_slope"] and not r["sustained_delay"]
    assert not bench.is_sustained(0.0, 4000, 3.0, float("nan"))["sustained"]


def test_window_delays_and_halves():
    k = np.arange(4002, 4010)                                    # t_from 40020, w 10 -> window ends at +10..+80
    d = bench.window_delays(k, 100.0 + (k + 1) * 10 - 40020 + 3.0, 100.0, 40020.0, 10.0)
    assert np.allclose(d, 3.0)
    d2 = d.copy()
    d2[4:] += 12
    assert bench.delay_halves(k, d2, 40020.0, 10.0, 80.0) == (3.0, 15.0)


def test_flow_weighted_f():
    W = pl.DataFrame({"n": [100, 900, 1000], "sent": [1, 0, 0]})
    f, wf = bench.flow_weighted_f(W)
    assert abs(f - 0.05) < 1e-12 and abs(wf - 1 / 3) < 1e-12


def test_summarize_mu():
    rows = []
    sus = {1000: [1, 1, 1], 2000: [1, 1, 0], 4000: [1, 0, 0]}
    for rep in (1, 2, 3):
        for lam, v in sus.items():
            rows.append({"workers": 1, "repeat": rep, "lambda_target": lam, "sustained": bool(v[rep - 1]),
                         "mu_processed": min(lam, 2500), "C_cpu_s_per_1e6": 10.0 + lam / 1000})
    s = bench.summarize_mu(rows)[0]
    assert s["mu"] == 2000 and s["mu_saturation"] == 2500 and s["C_at_mu"] == 12.0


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


def test_det_fields_and_duration_by_rate():
    d = {"name": "x", "w": 10.0, "force_send_fraction": 0.5, "mode": "two_stage"}
    assert bench.det_fields_of(d) == {"w": 10.0, "mode": "two_stage"}
    cfg = {"duration_s": 90, "duration_by_rate": {4000: 300}}
    assert bench.dur_for(cfg, 4000.0) == 300.0 and bench.dur_for(cfg, 2000.0) == 90.0


def test_stage_summary():
    B = [{"rows_in": 10, "rows_classified": 4, "wall_s": 1.0, "stages": {"ingest": 0.6, "close": 0.2}},
         {"rows_in": 0, "rows_classified": 0, "wall_s": 0.1, "stages": {"ingest": 0.1}},
         {"rows_in": 5, "rows_classified": 0, "wall_s": 3.0, "stages": {"ingest": 1.0}}]
    s = bench.stage_summary(B)
    assert s["stage_batches"] == 2 and abs(s["stage_ingest_s"] - 1.6) < 1e-9 and s["records_classified"] == 4
    assert abs(s["stage_batch_wall_sum_s"] - 4.0) < 1e-9


def test_sim_agreement_identical_and_perturbed():
    from ddos.features import SOURCE_COLS, WINDOW_STATS
    from sim.simulator import aggregate_windows, run_detector
    from tests.synth import synth_stream
    df = synth_stream(seed=3, span=900.0, attacks=(("A", 400, 200, 40.0),))
    p = (df["t"].to_numpy() % 400 > 250).astype(float) * (df["t"].to_numpy() > 400)  # fake classifier output
    fields = dict(w=5.0, epoch=60.0, mode="two_stage", policy="sanitized", warmup_epochs=2, theta=4.0)
    from ddos.filter import DetectorConfig
    cfg = DetectorConfig(**fields)
    Wn = aggregate_windows(df.select(["t", *SOURCE_COLS]).with_columns(pl.Series("p", p), pl.Series("y", np.zeros(df.height, np.int64))),
                           5.0, "p", 0.5)
    Wd, _ = run_detector(Wn, cfg, WINDOW_STATS)
    job = Wd.select(["k", "n", "flag", "sent", "alarm", "score"])
    r = bench.sim_agreement(df.select(["t", *SOURCE_COLS]), p, job, fields, 0.5)
    assert r["sim_agreement"] == 1.0 and r["sim_abs_df"] == 0.0 and r["sim_score_maxabs"] < 1e-12
    bad = job.with_columns(pl.when(pl.col("k") == job["k"][10]).then(~pl.col("alarm").cast(pl.Boolean))
                           .otherwise(pl.col("alarm").cast(pl.Boolean)).alias("alarm"))
    r2 = bench.sim_agreement(df.select(["t", *SOURCE_COLS]), p, bad, fields, 0.5)
    assert abs(r2["sim_agreement"] - (1 - 1 / job.height)) < 1e-9


def test_sat_window_and_cpu():
    # 100 batches, 1 s apart, 1000 records each; total prefilled 100k -> done at 90k records (batch 90)
    B = [{"wall": 1000.0 + i, "rows_in": 1000} for i in range(100)]
    smp = [{"wall": 990.0 + i, "c": "spark-worker#0", "usage_usec": int(2e6 * i), "cur": 1, "peak": 1}
           for i in range(120)] + [{"wall": 990.0 + i, "c": "kafka#0", "usage_usec": int(1e6 * i), "cur": 1, "peak": 1}
                                   for i in range(120)]
    r = bench.sat_window(B, 0.0, 100000.0, smp)
    assert abs(r["mu_sat"] - 1000.0) < 1e-6 and r["sat_window_s"] > 50
    assert abs(r["C_sat_cpu_s_per_1e6"] - 2.0 / 1000 * 1e6) < 1.0      # 2 CPU-s per 1000 records
    assert abs(r["sat_cpu_kafka_per_1e6"] - 1000.0) < 1.0
    assert bench.sat_window(B[:1], 0.0, 100000.0, smp)["mu_sat"] is None


def test_rates_for_and_estimate():
    cfg = {"workers": [1, 2], "rates": [8000], "rates_by_workers": {2: []}, "duration_s": 90, "repeats": 3,
           "saturation": {"rho": 24000, "dur_s": 240, "repeats": 3}, "detectors": [1, 2]}
    assert bench.rates_for(cfg, 1) == [8000.0] and bench.rates_for(cfg, 2) == []
    assert bench.estimate_wall_s(cfg) > 3600
