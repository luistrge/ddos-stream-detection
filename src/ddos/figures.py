"""Final paper figures and LaTeX table snippets (`make figures`).

Every plotted/tabulated number is read from results/ (latest run directory per name) and dumped to
results/tables/figures_data.json. No title inside figures (captions live in LaTeX).
"""

from __future__ import annotations

import glob
import json
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import polars as pl  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
RUNS = ROOT / "results" / "runs"
TABLES = ROOT / "results" / "tables"
OUT_FIG = [ROOT / "paper" / "final" / "figures", ROOT / "results" / "figures"]
OUT_TAB = ROOT / "paper" / "final" / "tables"

W1, W2 = 3.45, 7.1
THETA_FINAL = 1.5

# colorblind-safe (Okabe-Ito based), one fixed color per method across all figures
COL = {
    "final": "#D55E00",
    "classify_all": "#000000",
    "filter_only": "#7F7F7F",
    "inverted": "#CC79A7",
    "static": "#0072B2",
    "contaminated": "#E69F00",
    "protected_flag": "#009E73",
    "protected_flag_robust": "#56B4E9",
    "protected_alarm": "#8A8A00",
    "protected_alarm_hold": "#D55E00",
    "maxfreeze_alarm_hold": "#6A3D9A",
    "sanitized_alarm_hold": "#005F5F",
}
LAB = {
    "final": "two-stage (D-014)",
    "classify_all": "classify-all",
    "filter_only": "filter-only",
    "inverted": "inverted (Pandey-style)",
    "static": "static threshold",
    "contaminated": "contaminated",
    "protected_flag": "protected (flag)",
    "protected_flag_robust": "protected (flag, robust)",
    "protected_alarm": "alarm",
    "protected_alarm_hold": "alarm + hold (ours)",
    "maxfreeze_alarm_hold": "max-freeze",
    "sanitized_alarm_hold": "sanitized",
}
SCEN = ["real", "1:10", "1:1", "10:1"]
SCEN_LAB = {"real": "real mix", "1:10": "1:10", "1:1": "1:1", "10:1": "10:1"}
DATA: dict = {}


# ---------------------------------------------------------------- helpers
def setup() -> None:
    plt.rcParams.update(
        {
            "font.size": 7.5, "axes.labelsize": 7.5, "xtick.labelsize": 7, "ytick.labelsize": 7,
            "legend.fontsize": 6.2, "font.family": "serif", "mathtext.fontset": "dejavuserif",
            "axes.linewidth": 0.6, "lines.linewidth": 1.0, "lines.markersize": 3.0,
            "axes.grid": True, "grid.color": "#DDDDDD", "grid.linewidth": 0.4,
            "legend.frameon": False, "legend.handlelength": 1.6, "legend.borderaxespad": 0.2,
            "legend.labelspacing": 0.25, "pdf.fonttype": 42, "savefig.bbox": "tight",
            "savefig.pad_inches": 0.02,
        }
    )


def r3(x):  # recall-like, f
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else round(float(x), 3)


def fmt(kind: str, x) -> str:
    """Single rounding policy: R/f 3 dec, FPR in % 2 dec, C 2 dec, D integer s, rates 1 dec."""
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "--"
    x = float(x)
    return {
        "R": f"{x:.3f}", "f": f"{x:.3f}", "FPR": f"{100 * x:.2f}", "C": f"{x:.2f}",
        "D": f"{x:.0f}", "rate": f"{x:.1f}", "min": f"{x:.0f}", "kb": f"{x:,.0f}".replace(",", "\\,"),
        "int": f"{x:,.0f}".replace(",", "\\,"),
    }[kind]


def latest(name: str) -> Path:
    c = sorted(glob.glob(str(RUNS / f"{name}-*")))
    if not c:
        raise FileNotFoundError(name)
    return Path(c[-1])


def sweep(name: str) -> pl.DataFrame:
    return pl.read_csv(latest(name) / "sweep.csv")


def savefig(fig, name: str) -> None:
    for d in OUT_FIG:
        d.mkdir(parents=True, exist_ok=True)
        fig.savefig(d / f"{name}.pdf")
    plt.close(fig)


def write_tab(name: str, lines: list[str]) -> None:
    OUT_TAB.mkdir(parents=True, exist_ok=True)
    (OUT_TAB / f"{name}.tex").write_text("\n".join(lines) + "\n")


def tabular(spec: str, header: list[str], rows: list[list[str]], rules_before=()) -> list[str]:
    out = [r"\footnotesize", rf"\begin{{tabular}}{{{spec}}}", r"\toprule", " & ".join(header) + r" \\", r"\midrule"]
    for i, r in enumerate(rows):
        if i in rules_before:
            out.append(r"\midrule")
        out.append(" & ".join(r) + r" \\")
    out += [r"\bottomrule", r"\end{tabular}"]
    return out


def sel(df, **kw):
    for k, v in kw.items():
        df = df.filter((pl.col(k) - v).abs() < 1e-9) if isinstance(v, float) else df.filter(pl.col(k) == v)
    return df


def rows_of(df, cols):
    return {c: df[c].to_list() for c in cols}


# ---------------------------------------------------------------- 1. data timeline
def fig_data_timeline() -> None:
    fig, axes = plt.subplots(2, 1, figsize=(W2, 3.0), sharey=True)
    DATA["data_timeline"] = {}
    for ax, day in zip(axes, ["01-12", "03-11"], strict=False):
        pm = pl.read_csv(TABLES / f"per_minute_{day}.csv")
        fl = pl.read_csv(TABLES / f"floods_{day}.csv")
        ag = (
            pm.with_columns((pl.col("label") == "BENIGN").alias("b"))
            .group_by("m", "b").agg(pl.col("len").sum()).sort("m")
        )
        att = ag.filter(~pl.col("b"))
        ben = ag.filter(pl.col("b"))
        for lo, hi in zip(fl["lo"], fl["hi"], strict=False):
            ax.axvspan(lo / 3600, hi / 3600, color="#E69F00", alpha=0.18, lw=0)
        ax.plot(att["m"] / 60, att["len"], color=COL["final"], lw=0.7, label="attack")
        ax.plot(ben["m"] / 60, ben["len"], color="#0072B2", lw=0.7, label="benign")
        ax.set_yscale("log")
        ax.set_ylabel("records / min")
        ax.set_xlim(pm["m"].min() / 60, pm["m"].max() / 60)
        ax.xaxis.set_major_locator(matplotlib.ticker.MultipleLocator(1))
        ax.xaxis.set_major_formatter(lambda x, _: f"{int(x) % 24:02d}:00")
        ax.text(0.005, 0.93, f"day {day}", transform=ax.transAxes, va="top", fontsize=7, weight="bold")
        DATA["data_timeline"][day] = {
            "n_minutes": pm["m"].n_unique(), "n_floods": fl.height,
            "attack_records": int(att["len"].sum()), "benign_records": int(ben["len"].sum()),
        }
    axes[0].legend(loc="upper right", ncol=3)
    axes[1].set_xlabel("stream time of day (hh:mm)")
    fig.tight_layout(h_pad=0.4)
    savefig(fig, "fig_data_timeline")


# ---------------------------------------------------------------- 2. RQ1 curves
def fig_rq1_curves() -> None:
    sw = sweep("p6_sweep_test")
    fig, axes = plt.subplots(2, 4, figsize=(W2, 3.4), sharex=True, sharey="row")
    D = DATA.setdefault("rq1_curves", {})
    for j, sc in enumerate(SCEN):
        s = sel(sw, scenario=sc)
        for i, (met, ax) in enumerate(zip(["R_flow", "FPR_flow"], axes[:, j], strict=False)):
            for det, key, mk in [("static", "static", "s"), ("inverted", "inverted", "^"),
                                 ("final_D014", "final", "o")]:
                d = s.filter(pl.col("detector") == det).sort("f_sent")
                ax.plot(d["f_sent"], d[met] if met == "R_flow" else d[met] * 100, color=COL[key], marker=mk,
                        ms=2.2, lw=0.8, label=LAB[key], zorder=3 if key == "final" else 2)
                D[f"{sc}/{det}/{met}"] = rows_of(d, ["theta", "f_sent", met])
                if det == "final_D014":
                    p = sel(d, theta=THETA_FINAL)
                    ax.plot(p["f_sent"], p[met] if met == "R_flow" else p[met] * 100, marker="*", ms=7,
                            color=COL["final"], mec="k", mew=0.4, ls="", zorder=5,
                            label=r"$\theta=1.5$" if (j == 0 and i == 0) else None)
            for det, key, mk in [("classify_all", "classify_all", "D"), ("filter_only", "filter_only", "v")]:
                d = s.filter(pl.col("detector") == det)
                if det == "filter_only":
                    d = sel(d, theta=THETA_FINAL)
                v = d[met] if met == "R_flow" else d[met] * 100
                ax.plot(d["f_sent"], v, ls="", marker=mk, ms=4, color=COL[key], zorder=4, label=LAB[key])
                D[f"{sc}/{det}/{met}"] = rows_of(d, ["theta", "f_sent", met])
            ax.set_xlim(-0.04, 1.04)
            if met == "FPR_flow":
                ax.set_yscale("log")
            else:
                ax.set_title(SCEN_LAB[sc], fontsize=7.5)
            if j == 0:
                ax.set_ylabel("per-flow recall $R$" if i == 0 else "per-flow FPR (%)")
    axes[0, 1].legend(loc="lower right", ncol=1)
    fig.supxlabel("fraction of records sent to the classifier $f$", fontsize=7.5)
    fig.tight_layout(w_pad=0.5, h_pad=0.5)
    savefig(fig, "fig_rq1_curves")


def fig_rq1_cost() -> None:
    fig, ax = plt.subplots(figsize=(W1, 2.3))
    D = DATA.setdefault("rq1_cost", {})
    for run, ls, mk, tag in [("p6_sweep_test", "-", "o", "lgbm_full"), ("p6_sweep_test_top8", "--", "s", "lgbm_top8")]:
        sw = sweep(run)
        for sc, a in [("10:1", 1.0), ("1:1", 0.5)]:
            d = sel(sw, scenario=sc).filter(pl.col("detector") == "final_D014").sort("C")
            ax.plot(d["C"], d["R_flow"], ls=ls, marker=mk, ms=2.2, color=COL["final"], alpha=a + 0.0,
                    label=f"{tag}, {sc}")
            D[f"{tag}/{sc}"] = rows_of(d, ["theta", "C", "R_flow", "f_sent"])
            c = sel(d, theta=THETA_FINAL)
            ax.plot(c["C"], c["R_flow"], marker="*", ms=7, color=COL["final"], mec="k", mew=0.4, ls="", zorder=5)
        ca = sel(sw, scenario="10:1").filter(pl.col("detector") == "classify_all")
        ax.plot(ca["C"], ca["R_flow"], marker="D", ms=4, ls="", color=COL["classify_all"], zorder=4,
                label="classify-all" if tag == "lgbm_full" else None)
        D[f"{tag}/classify_all/10:1"] = rows_of(ca, ["C", "R_flow"])
    ax.set_xlabel(r"cost $C$ (CPU-s per $10^6$ records)")
    ax.set_ylabel("per-flow recall $R$")
    ax.legend(loc="lower right")
    fig.tight_layout()
    savefig(fig, "fig_rq1_cost")


# ---------------------------------------------------------------- 3. window / entropy
def fig_rq1_window() -> None:
    fig, axes = plt.subplots(1, 2, figsize=(W1, 2.3))
    D = DATA.setdefault("rq1_window", {})
    ax = axes[0]
    cols = {2: "#56B4E9", 5: "#E69F00", 10: "#D55E00"}
    for w, run in [(2, "p3_ablation_w2"), (5, "p3_sweep_val_robust"), (10, "p3_ablation_w10")]:
        d = sel(sweep(run), scenario="10:1").filter(pl.col("detector") == "zmax_prot_robust").sort("f_sent")
        c = sel(d, theta=THETA_FINAL)
        dm = float(c["D_median"][0])
        ax.plot(d["f_sent"], d["R_flow"], marker="o", ms=2, color=cols[w], label=f"$w$={w} s ($\\tilde D$={dm:.0f} s)")
        ax.plot(c["f_sent"], c["R_flow"], marker="*", ms=6, ls="", color=cols[w], mec="k", mew=0.4)
        D[f"w{w}"] = rows_of(d, ["theta", "f_sent", "R_flow", "D_median"])
    ax.set_xlabel("fraction sent $f$")
    ax.set_ylabel("validation $R$ (10:1)")
    ax.legend(loc="lower right")
    ax = axes[1]
    se = sel(sweep("p3_ablation_entropy"), scenario="10:1")
    for det, col, lab in [("zmax_prot_robust", "#D55E00", "volumetric"),
                          ("zmax_prot_robust_entropy", "#0072B2", "+ addr. entropy")]:
        d = se.filter(pl.col("detector") == det).sort("f_sent")
        ax.plot(d["f_sent"], d["R_flow"], marker="o", ms=2, color=col, label=lab)
        D[f"entropy/{det}"] = rows_of(d, ["theta", "f_sent", "R_flow"])
    ax.set_xlabel("fraction sent $f$")
    ax.set_ylabel("validation $R$ (10:1)")
    ax.legend(loc="lower right")
    fig.tight_layout(w_pad=0.6)
    savefig(fig, "fig_rq1_window")


# ---------------------------------------------------------------- 4-6. RQ3
RQ3_POL = ["contaminated", "protected_flag", "protected_alarm", "protected_alarm_hold",
           "maxfreeze_alarm_hold", "sanitized_alarm_hold"]
KEEP_LAB = {1.0: r"full ($\approx$8.2k rec/s)", 0.0015: r"$\approx$12 rec/s ($\approx$7$\times$ benign)", 0.0003: r"$\approx$2.5 rec/s ($\approx$1.4$\times$ benign)"}
POL_STYLE = {"contaminated": ("o", "-"), "protected_flag": ("s", "-"), "protected_alarm": ("^", "-"),
             "protected_alarm_hold": ("o", "-"), "maxfreeze_alarm_hold": ("v", "--"), "sanitized_alarm_hold": ("D", "--")}


def fig_rq3_duration() -> None:
    du = pl.read_csv(latest("p6_rq3_test") / "duration.csv")
    fig, axes = plt.subplots(1, 3, figsize=(W2, 2.2), sharey=True)
    D = DATA.setdefault("rq3_duration", {})
    for ax, keep in zip(axes, [1.0, 0.0015, 0.0003], strict=False):
        for pol in RQ3_POL:
            d = sel(du, keep=keep).filter(pl.col("policy") == pol).sort("duration_min")
            m, ls = POL_STYLE[pol]
            ax.plot(d["duration_min"], d["R_attack"], marker=m, ls=ls, ms=2.6, color=COL[pol],
                    lw=1.3 if pol == "protected_alarm_hold" else 0.9,
                    zorder=4 if pol == "protected_alarm_hold" else 2, label=LAB[pol])
            D[f"keep{keep}/{pol}"] = rows_of(d, ["duration_min", "R_attack"])
        ax.set_xscale("log")
        ax.set_xticks([5, 15, 30, 60, 120, 240])
        ax.set_xticklabels(["5", "15", "30", "60", "120", "240"])
        ax.minorticks_off()
        ax.set_xlabel("attack duration (min)")
        ax.text(0.5, 1.02, KEEP_LAB[keep], transform=ax.transAxes, ha="center", va="bottom", fontsize=7)
    axes[0].set_ylabel("per-flow recall $R_{attack}$")
    h, lb = axes[0].get_legend_handles_labels()
    fig.legend(h, lb, loc="lower center", ncol=6, bbox_to_anchor=(0.5, -0.02))
    fig.tight_layout(w_pad=0.5, rect=(0, 0.08, 1, 1))
    savefig(fig, "fig_rq3_duration")


def fig_rq3_time() -> None:
    rt = pl.read_csv(latest("p6_rq3_test") / "recall_vs_time.csv")
    fig, ax = plt.subplots(figsize=(W1, 2.2))
    D = DATA.setdefault("rq3_time", {})
    for pol in ["contaminated", "protected_flag", "protected_alarm_hold"]:
        d = sel(rt, keep=1.0).filter((pl.col("duration_min") == 240) & (pl.col("policy") == pol)).sort("since")
        ax.plot(d["since"] / 60, d["R_flow"], color=COL[pol], lw=1.3 if pol == "protected_alarm_hold" else 0.9,
                ls=":" if pol == "protected_flag" else "-", label=LAB[pol])
        D[pol] = {"since_min": (d["since"] / 60).to_list(), "R_flow": d["R_flow"].to_list()}
    ax.set_xlabel("minutes since attack start")
    ax.set_ylabel("per-flow recall $R$")
    ax.set_ylim(-0.03, 1.05)
    ax.legend(loc="center right")
    fig.tight_layout()
    savefig(fig, "fig_rq3_time")


def fig_rq3_cost() -> None:
    sh = pl.read_csv(latest("p6_rq3_test") / "shift.csv", null_values=["", "nan"]).filter(pl.col("shift_factor") == 3)
    pols = [p for p in RQ3_POL if p in sh["policy"].to_list()]
    fig, ax = plt.subplots(figsize=(W1, 2.4))
    D = DATA.setdefault("rq3_cost", {})
    x = range(len(pols))
    bw = 0.38
    fb = [sel(sh, policy=p)["f_before"][0] for p in pols]
    fa = [sel(sh, policy=p)["f_after_1h"][0] for p in pols]
    rec = [sel(sh, policy=p)["minutes_to_recover"][0] for p in pols]
    ax.bar([i - bw / 2 for i in x], fb, bw, color=[COL[p] for p in pols], alpha=0.45, label="benign-only, before shift")
    ax.bar([i + bw / 2 for i in x], fa, bw, color=[COL[p] for p in pols], label=r"1 h after $\times$3 shift")
    for i, r in enumerate(rec):
        ax.text(i + bw / 2, fa[i] + 0.02, "never" if r is None else f"{r:.0f} min", ha="center", fontsize=5.8, rotation=90, va="bottom")
    ax.set_xticks(list(x))
    ax.set_xticklabels([LAB[p] for p in pols], fontsize=5.8, rotation=35, ha="right")
    ax.set_ylim(0, 1.5)
    ax.set_ylabel("fraction of windows sent $f$")
    ax.grid(axis="x", visible=False)
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(fc="#888", alpha=0.45, label="before shift"), Patch(fc="#888", label=r"1 h after $\times$3 (min to recover)")],
              loc="upper left", ncol=1)
    D["policies"] = pols
    D["f_before"] = fb
    D["f_after_1h"] = fa
    D["minutes_to_recover"] = rec
    fig.tight_layout()
    savefig(fig, "fig_rq3_cost")


# ---------------------------------------------------------------- 7. RQ2 (bench results may not exist)
def fig_rq2() -> bool:
    p, pm = TABLES / "bench_p5_bench.csv", TABLES / "bench_p5_bench_mu.csv"
    if not p.exists() or not pm.exists():
        print("fig_rq2: bench_p5_bench*.csv missing -> skipped")
        return False
    b = pl.read_csv(p, infer_schema_length=10000)
    mu = pl.read_csv(pm)
    fig, axes = plt.subplots(1, 3, figsize=(W2, 2.2))
    wk = sorted(b["workers"].unique().to_list())
    cm = plt.get_cmap("viridis")
    cw = {w: cm(i / max(1, len(wk) - 1) * 0.9) for i, w in enumerate(wk)}
    D = DATA.setdefault("rq2", {})
    mu = mu.sort("workers")
    ax = axes[0]
    ax.errorbar(mu["workers"], mu["mu_rep_median"],
                yerr=[mu["mu_rep_median"] - mu["mu_rep_min"], mu["mu_rep_max"] - mu["mu_rep_median"]],
                marker="o", ms=3, capsize=2, color=COL["final"])
    ax.set_xlabel("Spark workers")
    ax.set_ylabel(r"max. sustained $\mu$ (rec/s)")
    ax.set_xticks(wk)
    D["mu"] = rows_of(mu, ["workers", "mu_rep_median", "mu_rep_min", "mu_rep_max"])
    for ax, col, yl in [(axes[1], "latency_p50", "latency p50 (s)"), (axes[2], "C_cpu_s_per_1e6", r"$C$ (CPU-s per $10^6$ rec)")]:
        for w in wk:
            d = b.filter(pl.col("workers") == w).group_by("lambda_target").agg(
                pl.col("lambda_achieved").median(), pl.col(col).median(), pl.col(col).min().alias("lo"),
                pl.col(col).max().alias("hi")).sort("lambda_achieved")
            ax.errorbar(d["lambda_achieved"], d[col], yerr=[d[col] - d["lo"], d["hi"] - d[col]], marker="o", ms=2.5,
                        capsize=1.5, color=cw[w], label=f"{w} worker{'s' if w > 1 else ''}")
            D[f"{col}/w{w}"] = rows_of(d, ["lambda_achieved", col, "lo", "hi"])
        ax.set_xlabel(r"offered rate $\lambda$ (rec/s)")
        ax.set_ylabel(yl)
    axes[1].set_yscale("log")
    axes[1].legend(loc="upper left")
    fig.tight_layout(w_pad=0.6)
    savefig(fig, "fig_rq2")
    return True


# ---------------------------------------------------------------- tables
def tab_classifiers() -> None:
    val = json.loads((latest("p2_classifiers-20261204T235223Z".rsplit("-", 1)[0]) / "metrics.json").read_text())
    tst = json.loads((latest("p6_classifier_final") / "metrics.json").read_text())
    names = ["lgbm_full", "lgbm_small", "lgbm_top8", "lgbm_no_tcpfp", "tree_d8", "logreg"]
    D = DATA.setdefault("tab_classifiers", {})
    rows = []
    for n in names:
        m = val["models"][n]
        t = tst["models"].get(n)
        row = [n.replace("_", r"\_"), fmt("C", m["cost"]["cpu_s_per_1e6"]), fmt("R", m["val"]["R"]),
               fmt("FPR", m["val"]["FPR"]),
               fmt("R", t["test"]["R"]) if t else "--", fmt("FPR", t["test"]["FPR"]) if t else "--"]
        D[n] = {"cpu_s_per_1e6": m["cost"]["cpu_s_per_1e6"], "val_R": m["val"]["R"], "val_FPR": m["val"]["FPR"],
                "test_R": t["test"]["R"] if t else None, "test_FPR": t["test"]["FPR"] if t else None,
                "test_cpu_s_per_1e6_final_run": t["cost"]["cpu_s_per_1e6"] if t else None}
        rows.append(row)
    write_tab("tab_classifiers", tabular("lrrrrr", ["model", r"CPU s/$10^6$", "val $R$", "val FPR (\\%)", "test $R$", "test FPR (\\%)"], rows))
    # unseen families (validation, per-label recall)
    rows2 = []
    D2 = DATA.setdefault("tab_unseen", {})
    for n in names:
        pl_ = val["models"][n]["val"]["per_label"]
        syn, ul = pl_["Syn"]["frac_pred_attack"], pl_["UDP-lag"]["frac_pred_attack"]
        D2[n] = {"Syn": syn, "UDP-lag": ul, "n_Syn": pl_["Syn"]["n"], "n_UDP-lag": pl_["UDP-lag"]["n"]}
        rows2.append([n.replace("_", r"\_"), fmt("R", syn), fmt("R", ul)])
    write_tab("tab_unseen", tabular("lrr", ["model", "val $R$ Syn", "val $R$ UDP-lag"], rows2))


def tab_rq1_test() -> None:
    sw = sweep("p6_sweep_test")
    D = DATA.setdefault("tab_rq1_test", {})
    cfgs = [("classify_all", None, "classify-all"), ("final_D014", 1.5, r"two-stage, $\theta{=}1.5$"),
            ("inverted", 1.5, r"inverted, $\theta{=}1.5$"), ("inverted", 3.0, r"inverted, $\theta{=}3$"),
            ("filter_only", 1.5, r"filter-only, $\theta{=}1.5$")]
    rows, rules = [], []
    for sc in SCEN:
        rules.append(len(rows)) if sc != "real" else None
        for det, th, lab in cfgs:
            d = sel(sw, scenario=sc).filter(pl.col("detector") == det)
            if th is not None:
                d = sel(d, theta=th)
            r = d.row(0, named=True)
            D[f"{sc}/{det}/{th}"] = {k: r[k] for k in ["f_sent", "C", "R_flow", "FPR_flow", "R_episode", "D_median", "false_alarms_per_h"]}
            rows.append([SCEN_LAB[sc] if det == "classify_all" else "", lab, fmt("f", r["f_sent"]), fmt("C", r["C"]),
                         fmt("R", r["R_flow"]), fmt("FPR", r["FPR_flow"]), fmt("R", r["R_episode"]),
                         fmt("D", r["D_median"]), fmt("rate", r["false_alarms_per_h"])])
    write_tab("tab_rq1_test", tabular("llrrrrrrr", ["scenario", "method", "$f$", "$C$", "$R$", "FPR (\\%)", "$R_{ep}$", "$\\tilde D$ (s)", "FA/h"], rows, rules))


def tab_rq3_test() -> None:
    du = pl.read_csv(latest("p6_rq3_test") / "duration.csv")
    sh = pl.read_csv(latest("p6_rq3_test") / "shift.csv", null_values=["", "nan"]).filter(pl.col("shift_factor") == 3)
    D = DATA.setdefault("tab_rq3_test", {})
    keeps = [1.0, 0.0015, 0.0003]
    durs = [5, 30, 240]
    rows = []
    for pol in RQ3_POL:
        row = [LAB[pol]]
        for k in keeps:
            for dm in durs:
                v = sel(du, keep=k).filter((pl.col("policy") == pol) & (pl.col("duration_min") == dm))["R_attack"][0]
                D[f"{pol}/keep{k}/{dm}"] = v
                row.append(fmt("R", v))
        s = sel(sh, policy=pol)
        fb, rec = s["f_before"][0], s["minutes_to_recover"][0]
        D[f"{pol}/f_before"] = fb
        D[f"{pol}/recover_min_x3"] = rec
        row += [fmt("f", fb), "never" if rec is None else fmt("min", rec)]
        rows.append(row)
    hdr = ["policy"] + [f"{d}" for _ in keeps for d in durs] + ["$f$ benign", "recov. (min)"]
    lines = tabular("l" + "r" * 9 + "rr", hdr, rows)
    top = r"& \multicolumn{3}{c}{full ($\approx$8.2k rec/s)} & \multicolumn{3}{c}{$\approx$12 rec/s} & \multicolumn{3}{c}{$\approx$2.5 rec/s} & & \\"
    cm = r"\cmidrule(lr){2-4}\cmidrule(lr){5-7}\cmidrule(lr){8-10}"
    i = lines.index(r"\toprule")
    lines[i + 1:i + 1] = [top, cm]
    write_tab("tab_rq3_test", lines)


def tab_data() -> None:
    df = pl.read_csv(TABLES / "data_files.csv", infer_schema_length=10000).filter(pl.col("day") == "01-12")
    D = DATA.setdefault("tab_data", {})
    rows = []
    for r in df.iter_rows(named=True):
        rows.append([r["file"].replace("_", r"\_"), fmt("kb", r["size_kb"]), fmt("int", r["rows"]),
                     fmt("int", r["benign"]), fmt("int", r["attack"])])
        D[r["file"]] = {k: r[k] for k in ["size_kb", "rows", "benign", "attack"]}
    tot = {k: int(df[k].sum()) for k in ["size_kb", "rows", "benign", "attack"]}
    D["total"] = tot
    rows.append(["total", fmt("kb", tot["size_kb"]), fmt("int", tot["rows"]), fmt("int", tot["benign"]), fmt("int", tot["attack"])])
    write_tab("tab_data", tabular("lrrrr", ["file (01-12)", "size (KB)", "rows", "benign", "attack"], rows, [len(rows) - 1]))


def main() -> None:
    setup()
    for f in [fig_data_timeline, fig_rq1_curves, fig_rq1_cost, fig_rq1_window, fig_rq3_duration, fig_rq3_time,
              fig_rq3_cost, fig_rq2, tab_classifiers, tab_rq1_test, tab_rq3_test, tab_data]:
        f()
        print("ok", f.__name__)
    (TABLES / "figures_data.json").write_text(json.dumps(DATA, indent=1, default=float))


if __name__ == "__main__":
    main()
