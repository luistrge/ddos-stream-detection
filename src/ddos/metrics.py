"""Metric definitions (single source; documented in docs/METRICS.md).

Inputs are window-level: per closed window k (end time tau_k = (k+1)*w) the evaluation counts
A (attack flows), B (benign flows), TP/FP (flows the classifier would label attack, for attack/benign),
and the detector decision (flag, sent, alarm, label_all). Labels are used here only, offline.
"""

from __future__ import annotations

import numpy as np
import polars as pl


def flow_outcomes(W: pl.DataFrame) -> pl.DataFrame:
    """Add la_A / la_B: attack/benign flows labeled attack by the detector in each window."""
    return W.with_columns(
        pl.when(pl.col("label_all")).then(pl.col("A")).when(pl.col("sent")).then(pl.col("TP")).otherwise(0)
        .alias("la_A"),
        pl.when(pl.col("label_all")).then(pl.col("B")).when(pl.col("sent")).then(pl.col("FP")).otherwise(0)
        .alias("la_B"),
    )


def _intervals(ep: pl.DataFrame, grace: float) -> list[tuple[float, float]]:
    return list(zip(ep["t_a"].to_list(), (ep["t_e"] + grace).to_list(), strict=True))


def _union_len(iv: list[tuple[float, float]], lo: float, hi: float) -> float:
    iv = sorted((max(a, lo), min(b, hi)) for a, b in iv if b > lo and a < hi)
    tot, cur_a, cur_b = 0.0, None, None
    for a, b in iv:
        if cur_b is None or a > cur_b:
            if cur_b is not None:
                tot += cur_b - cur_a
            cur_a, cur_b = a, b
        else:
            cur_b = max(cur_b, b)
    if cur_b is not None:
        tot += cur_b - cur_a
    return tot


def evaluate(W: pl.DataFrame, ep: pl.DataFrame, w: float, t0: float, t1: float, grace: float | None = None,
             c_filter: float = 0.0, c_clf: float = 0.0) -> dict:
    """All detection metrics over windows with end time in (t0, t1].

    c_filter / c_clf: measured CPU-seconds per 10^6 records for the filter path and the classifier.
    """
    grace = w + 10.0 if grace is None else grace
    W = flow_outcomes(W).with_columns(((pl.col("k") + 1) * w).alias("tau"))
    We = W.filter((pl.col("tau") > t0) & (pl.col("tau") <= t1))
    A, B = int(We["A"].sum()), int(We["B"].sum())
    n = int(We["n"].sum())
    sent = int(We.filter(pl.col("sent"))["n"].sum())
    out = {
        "n_flows": n, "n_attack": A, "n_benign": B,
        "R_flow": float(We["la_A"].sum() / A) if A else float("nan"),
        "FPR_flow": float(We["la_B"].sum() / B) if B else float("nan"),
        "f_sent": sent / n if n else float("nan"),
        "n_windows": We.height, "n_flagged": int(We["flag"].sum()), "n_alarms": int(We["alarm"].sum()),
    }
    af = We.filter(pl.col("A") == 0)
    out["f_windows_attack_free"] = float(af["sent"].mean()) if af.height else float("nan")  # cost with no attack
    out["precision_flow"] = (float(We["la_A"].sum() / (We["la_A"].sum() + We["la_B"].sum()))
                             if (We["la_A"].sum() + We["la_B"].sum()) else float("nan"))
    out["C"] = c_filter + out["f_sent"] * c_clf if n else float("nan")

    alarms = We.filter(pl.col("alarm"))["tau"].to_numpy()
    # a TRUE alarm is one whose window contains attack flows labeled attack (METHOD_REVIEW B1): an episode is
    # detected only by a true alarm inside [t_a, t_e + grace]
    true_alarms = We.filter(pl.col("alarm") & (pl.col("la_A") > 0))["tau"].to_numpy()
    ep_all = ep.filter((pl.col("t_e") + grace > t0) & (pl.col("t_a") < t1))
    major = ep_all.filter(~pl.col("minor") & (pl.col("t_a") >= t0))
    rows = []
    for r in major.iter_rows(named=True):
        hit = true_alarms[(true_alarms >= r["t_a"]) & (true_alarms <= r["t_e"] + grace)]
        tau = float(hit.min()) if hit.size else None
        inw = We.filter((pl.col("tau") > r["t_a"]) & (pl.col("tau") <= r["t_e"] + w))
        a_ep = int(inw["A"].sum())
        rows.append({"label": r["label"], "t_a": r["t_a"], "t_e": r["t_e"], "dur_s": r["t_e"] - r["t_a"],
                     "n_flows": r["n_flows"], "detected": tau is not None,
                     "D": (tau - r["t_a"]) if tau is not None else None,
                     "D_windows": ((tau - r["t_a"]) / w) if tau is not None else None,
                     "D_start": (tau - r["t_a_start"]) if tau is not None else None,
                     "R_flow_ep": float(inw["la_A"].sum() / a_ep) if a_ep else None})
    out["episodes"] = rows
    det = [r for r in rows if r["detected"]]
    out["R_episode"] = len(det) / len(rows) if rows else float("nan")
    Ds = np.array([r["D"] for r in det], dtype=float)
    out["D_median"] = float(np.median(Ds)) if Ds.size else float("nan")
    out["D_max"] = float(Ds.max()) if Ds.size else float("nan")
    Dst = np.array([r["D_start"] for r in det], dtype=float)
    out["D_start_median"] = float(np.median(Dst)) if Dst.size else float("nan")
    Rep = np.array([r["R_flow_ep"] for r in rows if r["R_flow_ep"] is not None], dtype=float)
    out["R_flow_ep_min"] = float(Rep.min()) if Rep.size else float("nan")
    out["n_episodes"] = len(rows)

    iv = _intervals(ep_all, grace)
    benign_h = ((t1 - t0) - _union_len(iv, t0, t1)) / 3600.0
    # false alarm: alarm outside every episode interval whose window has no attack flow labeled attack
    al = We.filter(pl.col("alarm")).select("tau", "la_A")
    false_alarms = 0
    for tau, la in al.iter_rows():
        if la == 0 and not any(a <= tau <= b for a, b in iv):
            false_alarms += 1
    out["alarms_outside_episodes"] = int(sum(1 for tau in alarms if not any(a <= tau <= b for a, b in iv)))
    tau = We["tau"].to_numpy()
    inside = np.zeros(len(tau), dtype=bool)
    for a, b in iv:
        inside |= (tau > a) & (tau <= b)
    Wi, Wo = We.filter(pl.Series(inside)), We.filter(pl.Series(~inside))
    out["R_flow_in_episodes"] = float(Wi["la_A"].sum() / Wi["A"].sum()) if Wi["A"].sum() else float("nan")
    out["R_flow_outside_episodes"] = float(Wo["la_A"].sum() / Wo["A"].sum()) if Wo["A"].sum() else float("nan")
    out["n_attack_outside_episodes"] = int(Wo["A"].sum())
    out["FPR_flow_outside_episodes"] = float(Wo["la_B"].sum() / Wo["B"].sum()) if Wo["B"].sum() else float("nan")
    out["false_alarms"] = false_alarms
    out["benign_hours"] = benign_h
    out["false_alarms_per_h"] = false_alarms / benign_h if benign_h > 0 else float("nan")
    out["alarms_outside_episodes_per_h"] = out["alarms_outside_episodes"] / benign_h if benign_h > 0 else float("nan")
    # alarms raised in windows that contain no attack-labeled record at all (pure benign evidence)
    af_h = af.height * w / 3600.0
    n_af_alarms = int(af["alarm"].sum()) if af.height else 0
    out["alarms_attack_free_windows_per_h"] = n_af_alarms / af_h if af_h > 0 else float("nan")
    # chance baseline: probability that alarms occurring at the attack-free rate hit each episode by chance
    r_chance = out["alarms_attack_free_windows_per_h"]
    if rows and np.isfinite(r_chance):
        pc = [1 - np.exp(-r_chance * (e["dur_s"] + grace) / 3600.0) for e in rows]
        out["P_detect_by_chance_mean"] = float(np.mean(pc))
    else:
        out["P_detect_by_chance_mean"] = float("nan")
    return out


def recall_vs_time(W: pl.DataFrame, t_a: float, t_e: float, w: float, bin_s: float = 600.0) -> pl.DataFrame:
    """Per-flow recall in bins of time since t_a, over windows inside [t_a, t_e] (RQ3)."""
    W = flow_outcomes(W).with_columns(((pl.col("k") + 1) * w).alias("tau"))
    x = W.filter((pl.col("tau") > t_a) & (pl.col("tau") <= t_e + w))
    return (
        x.with_columns(((pl.col("tau") - t_a) // bin_s * bin_s).alias("since"))
        .group_by("since")
        .agg(pl.col("A").sum(), pl.col("la_A").sum(), pl.col("sent").mean().alias("frac_windows_sent"),
             pl.col("flag").mean().alias("frac_flagged"))
        .with_columns((pl.col("la_A") / pl.col("A")).alias("R_flow"))
        .sort("since")
    )
