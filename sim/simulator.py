"""Offline causal simulator.

Turns a (scenario) stream into closed-window aggregates and drives the shared `Detector` over them
in stream order. Causality: window k only aggregates records with k*w <= t < (k+1)*w, and the
detector's decision for k uses only windows < k (reference as of the last finished epoch) plus k.
Classifier outputs are a pure per-flow function, so they are precomputed per record (`p` column) and
only *counted* for the windows the detector actually sends to the classifier.
"""

from __future__ import annotations

import time

import numpy as np
import polars as pl

from ddos.features import ENTROPY_COLS, SOURCE_COLS, STAT_NAMES, flow_stats, window_vector
from ddos.filter import Detector, DetectorConfig


def add_flow_stats(df: pl.DataFrame) -> pl.DataFrame:
    S = flow_stats({c: df[c].to_numpy() for c in SOURCE_COLS})
    return df.with_columns([pl.Series(f"s_{n}", S[:, j]) for j, n in enumerate(STAT_NAMES)])


def aggregate_windows(df: pl.DataFrame, w: float, p_col: str | None = "p", thr: float = 0.5,
                      entropy: bool = False, t_col: str = "t") -> pl.DataFrame:
    """Per-window online sums (+ offline evaluation counts). Empty windows are included (n = 0)."""
    if "s_" + STAT_NAMES[0] not in df.columns:
        df = add_flow_stats(df)
    pred = (pl.col(p_col) >= thr) if p_col else pl.lit(False)
    sc = [f"s_{n}" for n in STAT_NAMES]
    d = df.with_columns((pl.col(t_col) // w).cast(pl.Int64).alias("k"), pred.alias("pred"))
    W = d.group_by("k").agg(
        pl.len().alias("n"),
        *[pl.col(c).sum().alias(f"sum_{c[2:]}") for c in sc],
        (~pl.col("pred")).sum().alias("n_pb"),
        *[pl.col(c).filter(~pl.col("pred")).sum().alias(f"sumpb_{c[2:]}") for c in sc],
        pl.col("pred").sum().alias("npred"),
        (pl.col("y") == 1).sum().alias("A"),
        (pl.col("y") == 0).sum().alias("B"),
        ((pl.col("y") == 1) & pl.col("pred")).sum().alias("TP"),
        ((pl.col("y") == 0) & pl.col("pred")).sum().alias("FP"),
    )
    if entropy:
        for c in ENTROPY_COLS:
            h = (
                d.group_by(["k", c]).len()
                .with_columns((pl.col("len") / pl.col("len").sum().over("k")).alias("p_"))
                .group_by("k").agg((-(pl.col("p_") * pl.col("p_").log(2))).sum().alias(f"H_{c}"))
            )
            W = W.join(h, on="k", how="left")
    kmin, kmax = int(W["k"].min()), int(W["k"].max())
    full = pl.DataFrame({"k": np.arange(kmin, kmax + 1, dtype=np.int64)})
    W = full.join(W, on="k", how="left").fill_null(0).sort("k")
    if entropy:  # entropy of an empty window is undefined
        W = W.with_columns([pl.when(pl.col("n") > 0).then(pl.col(f"H_{c}")).otherwise(None).alias(f"H_{c}")
                            for c in ENTROPY_COLS])
    return W


def window_matrices(W: pl.DataFrame, w: float, min_n: int, entropy: bool = False):
    sums = W.select([f"sum_{n}" for n in STAT_NAMES]).to_numpy()
    sums_pb = W.select([f"sumpb_{n}" for n in STAT_NAMES]).to_numpy()
    n, npb = W["n"].to_numpy(), W["n_pb"].to_numpy()
    X = np.vstack([window_vector(n[i], sums[i], w, min_n) for i in range(len(n))])
    Xs = np.vstack([window_vector(npb[i], sums_pb[i], w, min_n) for i in range(len(n))])
    if entropy:
        H = W.select([f"H_{c}" for c in ENTROPY_COLS]).to_numpy().astype(float)
        X = np.hstack([X, H])
        Xs = np.hstack([Xs, H])  # entropies are not sanitized (ablation only)
    return X, Xs


def run_detector(W: pl.DataFrame, cfg: DetectorConfig, all_stats: tuple, entropy: bool = False):
    """Drive the detector over all windows in order; returns W with decision columns + timing."""
    X, Xs = window_matrices(W, cfg.w, cfg.min_n, entropy)
    npred = W["npred"].to_numpy()
    det = Detector(cfg, all_stats=all_stats)
    rows = []
    t0 = time.process_time()
    for i, k in enumerate(W["k"].to_list()):
        det.decide(k, X[i])
        sent = det.needs_classifier(k)
        rows.append(det.close(k, int(npred[i]) if sent else None, Xs[i] if sent else None, X[i]))
    cpu = time.process_time() - t0
    dec = pl.DataFrame(rows).drop("k")
    return pl.concat([W, dec], how="horizontal"), {"detector_cpu_s": cpu, "ref": det.ref.state()}
