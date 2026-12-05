import numpy as np
import polars as pl

from ddos.features import WINDOW_STATS
from ddos.filter import DetectorConfig
from ddos.metrics import evaluate, recall_vs_time
from ddos.replay import Scenario, apply_scenario, episodes, ratio_scenario
from sim.simulator import aggregate_windows, run_detector
from tests.synth import synth_stream


def _run(df, **kw):
    cfg = DetectorConfig(**kw)
    W = aggregate_windows(df, cfg.w)
    Wd, info = run_detector(W, cfg, WINDOW_STATS)
    ep = episodes(df)
    return evaluate(Wd, ep, cfg.w, t0=1800, t1=df["t"].max()), Wd, ep


def test_extremes_and_two_stage():
    df = synth_stream()
    m_all, *_ = _run(df, mode="classify_all")
    m_two, *_ = _run(df, mode="two_stage", theta=4.0)
    m_fo, *_ = _run(df, mode="filter_only", theta=4.0)
    assert m_all["f_sent"] == 1.0
    assert m_two["f_sent"] < 0.9 and m_two["R_episode"] == 1.0
    assert m_fo["f_sent"] == 0.0
    # filtering cannot raise per-flow recall above classify-all; it lowers FPR
    assert m_two["R_flow"] <= m_all["R_flow"] + 1e-12
    assert m_two["FPR_flow"] <= m_all["FPR_flow"] + 1e-12


def test_causality_future_does_not_change_past():
    df = synth_stream(seed=3)
    cut = 6000.0
    _, W1, _ = _run(df, mode="two_stage")
    df2 = df.filter(pl.col("t") < cut)
    _, W2, _ = _run(df2, mode="two_stage")
    k_cut = int(cut // 5.0) - 1
    a = W1.filter(pl.col("k") < k_cut).select("k", "flag", "alarm", "sent")
    b = W2.filter(pl.col("k") < k_cut).select("k", "flag", "alarm", "sent")
    assert a.equals(b)


def test_contamination_hurts_long_attack():
    df = synth_stream(seed=1)
    res = {}
    for pol in ("contaminated", "protected", "sanitized"):
        _, Wd, ep = _run(df, mode="two_stage", policy=pol, alpha=0.3)
        long = ep.filter(pl.col("label") == "LONG").row(0, named=True)
        rv = recall_vs_time(Wd, long["t_a"], long["t_e"], 5.0, bin_s=900)
        res[pol] = rv["R_flow"].to_numpy()
    assert res["contaminated"][-1] < res["protected"][-1]
    assert res["sanitized"][-1] > res["contaminated"][-1]


def test_scenarios_ratio():
    df = synth_stream(seed=2)
    nb, na = int((df["y"] == 0).sum()), int((df["y"] == 1).sum())
    for name, target in (("1:1", 1.0), ("10:1", 10.0)):
        sc = ratio_scenario(name, nb, na, seed=0)
        s = apply_scenario(df, sc)
        r = (s["y"] == 0).sum() / (s["y"] == 1).sum()
        assert abs(r / target - 1) < 0.1
        assert s["t"].is_sorted()
    s = apply_scenario(df, Scenario("x", 1.0, 1))
    assert s.height == df.height


def test_entropy_ablation_runs():
    df = synth_stream(seed=4)
    cfg = DetectorConfig(stats=WINDOW_STATS + ("H_src_ip_h",))
    W = aggregate_windows(df, cfg.w, entropy=True)
    Wd, _ = run_detector(W, cfg, WINDOW_STATS + ("H_src_ip_h", "H_dst_ip_h", "H_src_port", "H_dst_port"),
                         entropy=True)
    assert np.isfinite(Wd["score"].to_numpy()).all()


def test_epoch_batched_driving_matches_alternating():
    from ddos.filter import Detector
    from sim.simulator import window_matrices

    df = synth_stream(seed=5)
    for pol in ("sanitized", "maxfreeze"):
        cfg = DetectorConfig(policy=pol, mode="two_stage", max_freeze_epochs=3)
        W = aggregate_windows(df, cfg.w)
        Wd, _ = run_detector(W, cfg, WINDOW_STATS)
        X, Xs = window_matrices(W, cfg.w, cfg.min_n)
        npred, ks = W["npred"].to_numpy(), W["k"].to_list()
        det, out = Detector(cfg), []
        i = 0
        while i < len(ks):  # group by epoch: decide all, then close all
            j = i
            while j < len(ks) and ks[j] // det.wpe == ks[i] // det.wpe:
                det.decide(ks[j], X[j])
                j += 1
            for q in range(i, j):
                sent = det.needs_classifier(ks[q])
                out.append(det.close(ks[q], int(npred[q]) if sent else None, Xs[q] if sent else None, X[q]))
            i = j
        assert [o["alarm"] for o in out] == Wd["alarm"].to_list()
        assert [o["flag"] for o in out] == Wd["flag"].to_list()


def test_ref_init_warm_start_matches_continuation():
    """Starting from a saved reference state reproduces the decisions of an uninterrupted run (epoch-aligned)."""
    from ddos.filter import Detector
    from sim.simulator import window_matrices

    df = synth_stream(seed=6)
    cfg = DetectorConfig(w=10.0, theta=1.5, policy="contaminated", clip_c=3.0)
    W = aggregate_windows(df, cfg.w)
    X, Xs = window_matrices(W, cfg.w, cfg.min_n)
    ks, npred = W["k"].to_list(), W["npred"].to_numpy()
    det = Detector(cfg)
    cut = next(i for i, k in enumerate(ks) if i > len(ks) // 2 and k % det.wpe == 0)
    full = []
    for i, k in enumerate(ks):
        det.decide(k, X[i])
        s = det.needs_classifier(k)
        full.append(det.close(k, int(npred[i]) if s else None, Xs[i] if s else None, X[i]))
        if i == cut - 1:
            state = det.ref.state()
    det2 = Detector(DetectorConfig(w=10.0, theta=1.5, policy="contaminated", clip_c=3.0, ref_init=state))
    for i in range(cut, len(ks)):
        det2.decide(ks[i], X[i])
        s = det2.needs_classifier(ks[i])
        o = det2.close(ks[i], int(npred[i]) if s else None, Xs[i] if s else None, X[i])
        assert (o["flag"], o["alarm"]) == (full[i]["flag"], full[i]["alarm"])
