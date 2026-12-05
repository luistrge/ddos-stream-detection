"""Replay scenarios (Limitation 3) and attack episodes (ground truth, offline only).

A scenario changes the benign:attack ratio of a recorded day while preserving the temporal shape of
the attacks:
- attacks are thinned by independent Bernoulli sampling with probability `attack_keep`;
- benign flows are reused `benign_copies` times; copy c>=1 is shifted in time by U(-jitter, jitter)
  seconds (declared synthetic reuse). Copies share features (and classifier outputs) with the original.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import polars as pl


@dataclass(frozen=True)
class Scenario:
    name: str = "real"
    attack_keep: float = 1.0
    benign_copies: int = 1
    jitter: float = 60.0
    seed: int = 0


def ratio_scenario(name: str, n_benign: int, n_attack: int, seed: int = 0, jitter: float = 60.0) -> Scenario:
    """Scenario hitting a global benign:attack ratio. name in {real, 1:10, 1:1, 10:1} (benign:attack)."""
    if name == "real":
        return Scenario("real", 1.0, 1, jitter, seed)
    b, a = (float(v) for v in name.split(":"))
    copies = max(1, int(round(b / a))) if b > a else 1
    keep = min(1.0, (n_benign * copies) * a / b / n_attack)
    return Scenario(name, keep, copies, jitter, seed)


def apply_scenario(df: pl.DataFrame, sc: Scenario, t_col: str = "t") -> pl.DataFrame:
    """Return the scenario stream sorted by stream time. Adds column `copy` (0 = original)."""
    rng = np.random.default_rng(sc.seed)
    y = df["y"].to_numpy()
    keep = np.ones(df.height, dtype=bool)
    if sc.attack_keep < 1.0:
        keep[y == 1] = rng.random(int((y == 1).sum())) < sc.attack_keep
    base = df.filter(pl.Series(keep)).with_columns(pl.lit(0, dtype=pl.Int16).alias("copy"))
    parts = [base]
    benign = df.filter(pl.col("y") == 0)
    for c in range(1, sc.benign_copies):
        shift = rng.uniform(-sc.jitter, sc.jitter, benign.height)
        cols = [(pl.col(t_col) + pl.Series(shift)).alias(t_col), pl.lit(c, dtype=pl.Int16).alias("copy")]
        if "t_start" in df.columns and t_col != "t_start":
            cols.append((pl.col("t_start") + pl.Series(shift)).alias("t_start"))
        parts.append(benign.with_columns(cols))
    out = pl.concat(parts, how="vertical_relaxed") if len(parts) > 1 else base
    return out.sort([t_col, "copy"], maintain_order=True)


def episodes(df: pl.DataFrame, gap: float = 60.0, min_flows: int = 50, t_col: str = "t") -> pl.DataFrame:
    """Attack episodes per label: maximal runs with inter-arrival gaps <= `gap` s.

    Returns label, t_a (first attack record arrival), t_a_start (earliest flow start), t_e (last
    arrival), n_flows. Runs with fewer than `min_flows` flows are reported with `minor=True`.
    """
    a = df.filter(pl.col("y") == 1).select("label", t_col, "t_start").sort(["label", t_col])
    if a.height == 0:
        return pl.DataFrame(schema={"label": pl.Utf8, "ep": pl.Int32, "t_a": pl.Float64,
                                    "t_a_start": pl.Float64, "t_e": pl.Float64, "n_flows": pl.UInt32,
                                    "minor": pl.Boolean})
    a = a.with_columns(
        (pl.col(t_col).diff().over("label").fill_null(0) > gap).cast(pl.Int32).cum_sum().over("label").alias("ep")
    )
    ep = (
        a.group_by(["label", "ep"])
        .agg(pl.col(t_col).min().alias("t_a"), pl.col("t_start").min().alias("t_a_start"),
             pl.col(t_col).max().alias("t_e"), pl.len().alias("n_flows"))
        .with_columns((pl.col("n_flows") < min_flows).alias("minor"))
        .sort("t_a")
    )
    return ep


def flood_intervals(df: pl.DataFrame, min_per_min: int = 1000, merge_gap_min: int = 0,
                    t_col: str = "t") -> pl.DataFrame:
    """Flood episodes from the REAL (unsampled) day (D-009): stream-time minutes with >= `min_per_min`
    attack records (any label), merged across <= `merge_gap_min` quiet minutes. Returns label (dominant
    label by records), labels (all labels present, ';'-joined), lo, hi ([lo, hi) in s). Offline only."""
    m = (
        df.filter(pl.col("y") == 1)
        .with_columns((pl.col(t_col) // 60).cast(pl.Int64).alias("m"), pl.col("label").cast(pl.Utf8))
        .group_by(["m", "label"]).len()
    )
    tot = m.group_by("m").agg(pl.col("len").sum().alias("n")).filter(pl.col("n") >= min_per_min).sort("m")
    tot = tot.with_columns((pl.col("m").diff().fill_null(1) > merge_gap_min + 1).cast(pl.Int32).cum_sum().alias("run"))
    runs = tot.group_by("run").agg(pl.col("m").min().alias("m0"), pl.col("m").max().alias("m1")).sort("m0")
    sec = (df.filter(pl.col("y") == 1).select((pl.col(t_col) // 1).cast(pl.Int64).alias("s"))
           .group_by("s").len().filter(pl.col("len") >= min_per_min / 60.0).sort("s"))
    rows = []
    for r in runs.iter_rows(named=True):
        x = m.filter((pl.col("m") >= r["m0"]) & (pl.col("m") <= r["m1"])).group_by("label").agg(pl.col("len").sum())
        x = x.sort("len", descending=True)
        lo, hi = float(r["m0"] * 60), float((r["m1"] + 1) * 60)
        # onset: first second in [lo - 60, hi) whose attack rate reaches the same threshold per second
        sx = sec.filter((pl.col("s") >= lo - 60) & (pl.col("s") < hi))
        onset = float(sx["s"][0]) if sx.height else lo
        rows.append({"label": x["label"][0], "labels": ";".join(x["label"].to_list()),
                     "lo": lo, "hi": hi, "onset": onset})
    return pl.DataFrame(rows, schema={"label": pl.Utf8, "labels": pl.Utf8, "lo": pl.Float64, "hi": pl.Float64,
                                      "onset": pl.Float64})


def episodes_in(df: pl.DataFrame, intervals: pl.DataFrame, t_col: str = "t", min_flows: int = 50) -> pl.DataFrame:
    """Episodes of a (possibly scenario-thinned) stream restricted to given flood intervals:
    t_a = first attack record at or after the episode's onset second (the flood start measured on the real
    day; METHOD_REVIEW B1), t_e = last attack record before hi. Episodes with fewer than `min_flows`
    attack records in this stream are marked minor (excluded from episode metrics)."""
    rows = []
    a = df.filter(pl.col("y") == 1).select(t_col, "t_start")
    for r in intervals.iter_rows(named=True):
        on = r.get("onset", r["lo"]) if isinstance(r, dict) else r["lo"]
        x = a.filter((pl.col(t_col) >= on) & (pl.col(t_col) < r["hi"]))
        if x.height:
            rows.append({"label": r["label"], "ep": len(rows), "t_a": float(x[t_col].min()),
                         "t_a_start": float(x["t_start"].min()), "t_e": float(x[t_col].max()),
                         "n_flows": x.height, "minor": x.height < min_flows})
    return pl.DataFrame(rows, schema={"label": pl.Utf8, "ep": pl.Int64, "t_a": pl.Float64, "t_a_start": pl.Float64,
                                      "t_e": pl.Float64, "n_flows": pl.Int64, "minor": pl.Boolean})
