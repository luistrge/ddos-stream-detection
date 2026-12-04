"""Per-flow transforms used by the filter's window statistics (no identifiers, no labels).

`flow_stats` is a pure numpy function used by both the offline simulator and the Spark job
(inside mapInPandas), so both compute exactly the same window statistics.
"""

from __future__ import annotations

import numpy as np

# name -> (source column, transform)
STAT_SOURCES = {
    "l_fwd_pkts": "total_fwd_packets",
    "l_bwd_pkts": "total_backward_packets",
    "l_fwd_bytes": "total_length_of_fwd_packets",
    "l_dur": "flow_duration",
    "l_pkt_size": "average_packet_size",
    "syn": "syn_flag_count",
}
STAT_NAMES = tuple(STAT_SOURCES)  # per-flow statistics averaged per window
SOURCE_COLS = tuple(dict.fromkeys(STAT_SOURCES.values()))
# window-level vector = [rate] + means of STAT_NAMES
WINDOW_STATS = ("rate",) + STAT_NAMES
# address/port entropies: ONLY for the ablation (Limitation 1)
ENTROPY_COLS = ("src_ip_h", "dst_ip_h", "src_port", "dst_port")
ENTROPY_STATS = tuple(f"H_{c}" for c in ENTROPY_COLS)


def flow_stats(cols: dict[str, np.ndarray]) -> np.ndarray:
    """Per-flow statistic matrix (n, len(STAT_NAMES)) from raw feature columns. NaN -> 0."""
    out = []
    for name, src in STAT_SOURCES.items():
        x = np.nan_to_num(np.asarray(cols[src], dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
        x = np.clip(x, 0.0, None)
        out.append((x > 0).astype(np.float64) if name == "syn" else np.log1p(x))
    return np.stack(out, axis=1) if out else np.zeros((0, 0))


def window_vector(n: float, sums: np.ndarray, w: float, min_n: int = 1) -> np.ndarray:
    """Window statistic vector [log1p(rate), mean stats...]; means are NaN if n < min_n."""
    rate = np.log1p(n / w)
    means = sums / n if n >= min_n and n > 0 else np.full(len(sums), np.nan)
    return np.concatenate([[rate], means])


def entropy_from_counts(counts: np.ndarray) -> float:
    c = np.asarray(counts, dtype=np.float64)
    c = c[c > 0]
    if c.size == 0:
        return np.nan
    p = c / c.sum()
    return float(-(p * np.log2(p)).sum())
