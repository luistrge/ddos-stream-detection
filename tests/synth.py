"""Synthetic flow stream with the processed-schema columns (for simulator tests)."""

from __future__ import annotations

import numpy as np
import polars as pl


def synth_stream(seed=0, span=4 * 3600.0, benign_rate=2.0, attacks=(("A1", 3600, 600, 40.0), ("LONG", 7200, 3600, 30.0)),
                 p_noise=0.02):
    rng = np.random.default_rng(seed)
    nb = rng.poisson(benign_rate * span)
    tb = np.sort(rng.uniform(0, span, nb))
    parts = [("BENIGN", tb, 0)]
    for lab, a0, dur, rate in attacks:
        na = rng.poisson(rate * dur)
        parts.append((lab, np.sort(rng.uniform(a0, a0 + dur, na)), 1))
    rows = []
    for lab, t, y in parts:
        n = len(t)
        if y:
            fwd, dur_us, size = rng.integers(1, 3, n), rng.integers(1, 500, n), rng.normal(700, 30, n)
            p = np.clip(rng.normal(0.9, 0.1, n), 0, 1)
        else:
            fwd, dur_us, size = rng.integers(2, 40, n), rng.integers(1000, 3_000_000, n), rng.normal(300, 150, n)
            p = np.clip(rng.normal(0.05, 0.05, n), 0, 1)
        flip = rng.random(n) < p_noise
        p = np.where(flip, 1 - p, p)
        rows.append(pl.DataFrame({
            "t_start": t, "t": t + dur_us / 1e6, "y": np.full(n, y, np.int8), "label": [lab] * n,
            "total_fwd_packets": fwd.astype(np.float32), "total_backward_packets": (fwd * (1 - y)).astype(np.float32),
            "total_length_of_fwd_packets": (fwd * np.abs(size)).astype(np.float32),
            "flow_duration": dur_us.astype(np.float32), "average_packet_size": np.abs(size).astype(np.float32),
            "syn_flag_count": (rng.random(n) < (0.1 if y == 0 else 0.0)).astype(np.float32),
            "src_ip_h": rng.integers(0, 50 if y == 0 else 3, n).astype(np.uint32),
            "dst_ip_h": rng.integers(0, 10, n).astype(np.uint32),
            "src_port": rng.integers(1024, 65535, n).astype(np.int32),
            "dst_port": rng.choice([80, 443, 53], n).astype(np.int32),
            "p": p.astype(np.float32),
        }))
    df = pl.concat(rows).sort("t")
    return df.with_columns(pl.arange(0, df.height).alias("rid"))
