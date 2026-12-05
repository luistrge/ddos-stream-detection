"""Design selection with an explicit criterion (Phase 3) -> results/tables/rq1_selection.csv.

Criterion (fixed before looking at the test day): for each candidate filter family (detector name, w),
pick the single threshold θ that minimizes the mean fraction sent to the classifier f over the four
ratio scenarios, subject to, in EVERY scenario of the 01-12 validation period:
  (a) R_episode equal to classify-all's, and
  (b) R_flow >= (1 - tol) * R_flow(classify-all), tol = 0.03 (at most 3% relative per-flow recall loss),
  (c) FPR_flow <= FPR_flow(classify-all) + 0.001 (added after the methodology review; does not change D-014).
Ties -> smaller median delay. The selected design is the family with the lowest mean f (then lowest C).
"""

from __future__ import annotations

import glob
import sys
from pathlib import Path

import polars as pl

TOL = 0.03
FPR_TOL = 0.001
RUNS = {
    5.0: ["p3_sweep_val_robust", "p3_sweep_val", "p3_sweep_val_hold_w5"],
    2.0: ["p3_ablation_w2"],
    10.0: ["p3_ablation_w10", "p3_sweep_val_v3", "p3_sweep_val_hold_w10"],
}


def latest(name: str) -> Path:
    c = sorted(glob.glob(f"results/runs/{name}-*/sweep.csv"))
    if not c:
        raise FileNotFoundError(name)
    return Path(c[-1])


def load_candidates() -> pl.DataFrame:
    parts = []
    for w, names in RUNS.items():
        for n in names:
            p = latest(n)
            parts.append(pl.read_csv(p).with_columns(pl.lit(w).alias("w"), pl.lit(p.parent.name).alias("run_id")))
    return pl.concat(parts, how="diagonal_relaxed")


def seed_mean(t: pl.DataFrame) -> pl.DataFrame:
    """Average metrics over seeds (multi-seed sweeps); single-seed sweeps pass through."""
    if "seed" not in t.columns:
        return t
    keys = ["run_id", "w", "scenario", "detector", "theta", "mode"]
    num = [c for c in ["f_sent", "C", "R_flow", "R_episode", "D_median", "f_windows_attack_free", "FPR_flow",
                       "false_alarms_per_h", "alarms_attack_free_windows_per_h", "P_detect_by_chance_mean"]
           if c in t.columns]
    return t.group_by(keys).agg([pl.col(c).mean() for c in num] + [pl.len().alias("n_seeds")])


def select(t: pl.DataFrame, tol: float = TOL) -> pl.DataFrame:
    t = seed_mean(t)
    base = (t.filter(pl.col("detector") == "classify_all")
            .group_by(["run_id", "scenario"]).agg(pl.col("R_flow").first().alias("R_all"),
                                                  pl.col("R_episode").first().alias("E_all"),
                                                  pl.col("FPR_flow").first().alias("F_all")))
    x = t.filter(pl.col("mode").is_in(["two_stage", "inverted"])).join(base, on=["run_id", "scenario"])
    x = x.with_columns(((pl.col("R_episode") >= pl.col("E_all") - 1e-9)
                        & (pl.col("R_flow") >= (1 - tol) * pl.col("R_all"))
                        # (c) FPR no worse than classify-all + 0.1 percentage point (added 2026-12-05: the paper's
                        # objective includes FPR; without it, designs that label whole windows unclassified "win")
                        & (pl.col("FPR_flow") <= pl.col("F_all") + FPR_TOL)).alias("ok"))
    g = (x.group_by(["run_id", "w", "detector", "theta"])
         .agg(pl.col("ok").all().alias("ok_all"), pl.col("f_sent").mean().alias("f_mean"),
              pl.col("C").mean().alias("C_mean"), pl.col("D_median").median().alias("D_med"),
              pl.col("f_windows_attack_free").mean().alias("f_attack_free_mean"),
              pl.len().alias("n_scen")))
    g = g.filter(pl.col("ok_all") & (pl.col("n_scen") == 4)).sort(["f_mean", "D_med"])
    best = g.group_by(["run_id", "w", "detector"]).agg(pl.all().first()).sort(["f_mean", "C_mean"])
    return best


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "--seeds":
        p = latest("p3_sweep_val_seeds")
        t = pl.read_csv(p).with_columns(pl.lit(10.0).alias("w"), pl.lit(p.parent.name).alias("run_id"))
        best = select(t)
        out = Path("results/tables/rq1_selection_seeds.csv")
        best.drop("ok_all").write_csv(out)
        with pl.Config(tbl_rows=50, tbl_width_chars=200):
            print(best.drop("ok_all"))
        return
    t = load_candidates()
    best = select(t)
    out = Path("results/tables/rq1_selection.csv")
    best.drop("ok_all").write_csv(out)
    with pl.Config(tbl_rows=50, tbl_width_chars=200):
        print(best.drop("ok_all"))


if __name__ == "__main__":
    main()
