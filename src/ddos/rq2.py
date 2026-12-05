"""RQ2 analysis of the Spark benchmark tables -> results/tables/rq2_*.csv + paper/final/tables/tab_rq2*.tex.

Inputs (written by streaming/bench.py): results/tables/bench_p5_rq2_{costmodel,benign,flood}.csv.
- cost model: per-run CPU per 10^6 processed records vs the forced fraction classified f -> linear fit
  C(f) = a + b f (a: platform + filter cost, b: marginal classification cost in Spark), with a 95% CI.
- saturation runs: max processing rate mu_sat per (scenario, detector, workers): median, min, max over repeats.
- real-time runs: sustained (>= 2 of 3 repeats), delay after window end, C, M, f, agreement with the simulator.
Run: uv run python -m ddos.rq2
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl

T = Path("results/tables")
P = Path("paper/final/tables")


def _load(name: str) -> pl.DataFrame | None:
    p = T / f"bench_{name}.csv"
    return pl.read_csv(p, infer_schema_length=None) if p.exists() else None


def cost_model(df: pl.DataFrame) -> dict:
    x = df["f_flow"].to_numpy().astype(float)
    y = df["C_cpu_s_per_1e6"].to_numpy().astype(float)
    X = np.column_stack([np.ones_like(x), x])
    beta, res, *_ = np.linalg.lstsq(X, y, rcond=None)
    n = len(y)
    resid = y - X @ beta
    s2 = float(resid @ resid) / max(n - 2, 1)
    cov = s2 * np.linalg.inv(X.T @ X)
    se = np.sqrt(np.diag(cov))
    t = 2.228 if n - 2 == 10 else 2.0  # t_{0.975, 10} for 12 runs; ~2 otherwise
    out = {"n_runs": n, "a_intercept": float(beta[0]), "a_ci95": float(t * se[0]),
           "b_slope_per_unit_f": float(beta[1]), "b_ci95": float(t * se[1]),
           "share_of_C_at_f1": float(beta[1] / (beta[0] + beta[1])),
           "lambda_achieved_median": float(np.median(df["lambda_achieved"].to_numpy())),
           "workers": sorted(set(df["workers"].to_list()))}
    out["by_f"] = (df.group_by("force_send_fraction").agg(pl.col("C_cpu_s_per_1e6").median().alias("C_median"),
                                                          pl.col("C_cpu_s_per_1e6").min().alias("C_min"),
                                                          pl.col("C_cpu_s_per_1e6").max().alias("C_max"),
                                                          pl.col("f_flow").mean().alias("f"))
                   .sort("force_send_fraction").to_dicts())
    return out


def saturation(df: pl.DataFrame, scen: str) -> pl.DataFrame:
    s = df.filter(pl.col("run_kind") == "saturation")
    if s.height == 0:
        return pl.DataFrame()
    g = (s.group_by(["detector", "workers"]).agg(
        pl.col("mu_processed").median().alias("mu_med"), pl.col("mu_processed").min().alias("mu_min"),
        pl.col("mu_processed").max().alias("mu_max"), pl.len().alias("n"),
        pl.col("C_cpu_s_per_1e6").median().alias("C_med"), pl.col("M_peak_mb").median().alias("M_med"),
        pl.col("f_flow").mean().alias("f"),
        *([pl.col("sim_agreement").min().alias("agree_min")] if "sim_agreement" in s.columns else []))
        .sort(["detector", "workers"]).with_columns(pl.lit(scen).alias("scenario")))
    base = g.filter(pl.col("workers") == 1).select("detector", pl.col("mu_med").alias("mu1"))
    return g.join(base, on="detector", how="left").with_columns((pl.col("mu_med") / pl.col("mu1")).alias("speedup"))


def realtime(df: pl.DataFrame, scen: str) -> pl.DataFrame:
    r = df.filter(pl.col("run_kind") != "saturation")
    if r.height == 0:
        return pl.DataFrame()
    return (r.group_by(["detector", "workers", "lambda_target"]).agg(
        pl.col("lambda_achieved").median().alias("lam_ach"), pl.col("sustained").cast(pl.Int32).sum().alias("n_sust"),
        pl.len().alias("n"), pl.col("delay_p50").median().alias("delay_p50"),
        pl.col("delay_p95").median().alias("delay_p95"), pl.col("C_cpu_s_per_1e6").median().alias("C_med"),
        pl.col("M_peak_mb").median().alias("M_med"), pl.col("f_flow").mean().alias("f"),
        pl.col("producer_behind_s").max().alias("behind_max"),
        *([pl.col("sim_agreement").min().alias("agree_min")] if "sim_agreement" in r.columns else []))
        .sort(["detector", "workers", "lambda_target"]).with_columns(pl.lit(scen).alias("scenario")))


def _tex_sat(g: pl.DataFrame) -> str:
    lines = [r"\footnotesize", r"\begin{tabular}{llrrrrrr}", r"\toprule",
             r"scenario & method & $N$ & $\mu_{sat}$ (rec/s) & speed-up & $C$ & $M$ (GB) & $f$ \\", r"\midrule"]
    for scen in g["scenario"].unique(maintain_order=True).to_list():
        x = g.filter(pl.col("scenario") == scen)
        for i, r in enumerate(x.iter_rows(named=True)):
            name = {"two_stage": "two-stage (ours)", "classify_only": "classify-all"}.get(r["detector"], r["detector"])
            lines.append(f"{scen if i == 0 else ''} & {name} & {r['workers']} & "
                         f"{r['mu_med']:,.0f} ({r['mu_min']:,.0f}--{r['mu_max']:,.0f}) & {r['speedup']:.2f} & "
                         f"{r['C_med']:.0f} & {r['M_med'] / 1024:.1f} & {r['f']:.2f} \\\\")
        lines.append(r"\midrule")
    lines[-1] = r"\bottomrule"
    lines.append(r"\end{tabular}")
    return "\n".join(lines) + "\n"


def main() -> None:
    out: dict = {}
    cm = _load("p5_rq2_costmodel")
    if cm is not None:
        out["cost_model"] = cost_model(cm)
    sats, rts = [], []
    for name, scen in (("p5_rq2_benign", "benign-dominant"), ("p5_rq2_flood", "flood")):
        d = _load(name)
        if d is None:
            continue
        s, r = saturation(d, scen), realtime(d, scen)
        if s.height:
            sats.append(s)
        if r.height:
            rts.append(r)
    if sats:
        g = pl.concat(sats, how="diagonal_relaxed")
        g.write_csv(T / "rq2_saturation.csv")
        P.mkdir(parents=True, exist_ok=True)
        (P / "tab_rq2.tex").write_text(_tex_sat(g))
        out["saturation"] = g.to_dicts()
    if rts:
        r = pl.concat(rts, how="diagonal_relaxed")
        r.write_csv(T / "rq2_realtime.csv")
        out["realtime"] = r.to_dicts()
    (T / "rq2_summary.json").write_text(json.dumps(out, indent=1, default=str))
    print(json.dumps({k: (v if k == "cost_model" else len(v)) for k, v in out.items()}, indent=1, default=str)[:2500])


if __name__ == "__main__":
    main()
