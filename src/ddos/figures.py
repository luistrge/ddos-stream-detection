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
# ---------------------------------------------------------------- 3. window / entropy
# ---------------------------------------------------------------- 4-6. RQ3
RQ3_POL = ["contaminated", "protected_flag", "protected_alarm", "protected_alarm_hold",
           "maxfreeze_alarm_hold", "sanitized_alarm_hold"]
KEEP_LAB = {1.0: r"full ($\approx$8.2k rec/s)", 0.0015: r"$\approx$12 rec/s ($\approx$7$\times$ benign)", 0.0003: r"$\approx$2.5 rec/s ($\approx$1.4$\times$ benign)"}
POL_STYLE = {"contaminated": ("o", "-"), "protected_flag": ("s", "-"), "protected_alarm": ("^", "-"),
             "protected_alarm_hold": ("o", "-"), "maxfreeze_alarm_hold": ("v", "--"), "sanitized_alarm_hold": ("D", "--")}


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


# ================================================================ D-017 seeded evaluation
COL["static_4"] = COL["static"]
COL["quartile"] = "#882255"
LAB["static_4"] = r"static $\theta$ 4"
KEEP_LAB = {
    1.0: r"full ($\approx$8.2k rec/s)",
    0.0015: r"$\approx$12 rec/s",
    0.0003: r"$\approx$2.5 rec/s",
}
RQ3_POL = ["contaminated", "protected_flag", "protected_alarm_hold", "maxfreeze_alarm_hold",
           "sanitized_alarm_hold", "static_4"]
POL_STYLE = {"contaminated": ("o", "-"), "protected_flag": ("s", "-"), "protected_alarm": ("^", "-"),
             "protected_alarm_hold": ("o", "-"), "maxfreeze_alarm_hold": ("v", "--"),
             "sanitized_alarm_hold": ("D", "--"), "static_4": ("x", ":")}
MET = ["f_sent", "C", "R_flow", "FPR_flow", "R_episode", "D_median", "alarms_attack_free_windows_per_h",
       "P_detect_by_chance_mean", "false_alarms_per_h", "D_start_median", "R_flow_ep_min"]
SEEDED = {"val": "p3_sweep_val_seeds", "test": "p6_sweep_test_seeds"}


def agg_sweep(name: str) -> pl.DataFrame:
    """Mean over seeds per (scenario, detector, theta); sd for f_sent, R_flow, FPR_flow."""
    df = pl.read_csv(latest(name) / "sweep.csv", infer_schema_length=20000)
    df = df.with_columns([pl.col(c).cast(pl.Float64).fill_nan(None) for c in MET])
    g = df.group_by("scenario", "detector", "theta", maintain_order=True)
    return g.agg(
        [pl.col(c).mean().alias(c) for c in MET]
        + [pl.col(c).std().fill_null(0.0).alias(c + "_sd") for c in ["f_sent", "R_flow", "FPR_flow"]]
        + [pl.col("seed").n_unique().alias("n_seeds")]
    )


def one(df, scenario, det, theta=None):
    d = df.filter((pl.col("scenario") == scenario) & (pl.col("detector") == det))
    if theta is not None:
        d = sel(d, theta=theta)
    return d.row(0, named=True) if d.height else None


def fmt_f(r) -> str:
    sd = r["f_sent_sd"]
    return fmt("f", r["f_sent"]) + (r"{\scriptsize$\pm$" + f"{sd:.3f}" + "}" if r["n_seeds"] > 1 else "")


# ---------------------------------------------------------------- RQ1 curves (val + test)
def fig_rq1_curves() -> None:
    fig, axes = plt.subplots(2, 4, figsize=(W2, 3.6), sharex=True, sharey=True)
    D = DATA.setdefault("rq1_curves", {})
    for i, day in enumerate(["val", "test"]):
        a = agg_sweep(SEEDED[day])
        for j, sc in enumerate(SCEN):
            ax = axes[i, j]
            for det, key, mk in [("two_stage_static", "static", "s"),
                                 ("inverted_zmax_contaminated", "inverted", "^"),
                                 ("two_stage_D014", "final", "o")]:
                d = a.filter((pl.col("scenario") == sc) & (pl.col("detector") == det)).sort("f_sent")
                ax.plot(d["f_sent"], d["R_flow"], color=COL[key], marker=mk, ms=2.0, lw=0.8,
                        label=LAB[key], zorder=3 if key == "final" else 2)
                if d["n_seeds"][0] > 1:
                    ax.fill_between(d["f_sent"], d["R_flow"] - d["R_flow_sd"], d["R_flow"] + d["R_flow_sd"],
                                    color=COL[key], alpha=0.2, lw=0)
                D[f"{day}/{sc}/{det}"] = rows_of(d, ["theta", "f_sent", "f_sent_sd", "R_flow", "R_flow_sd"])
                if det == "two_stage_D014":
                    p = sel(d, theta=THETA_FINAL)
                    ax.plot(p["f_sent"], p["R_flow"], marker="*", ms=7, color=COL["final"], mec="k", mew=0.4,
                            ls="", zorder=5, label=r"$\theta=1.5$ (frozen)" if (i == 0 and j == 1) else None)
            for det, th, key, mk, lab in [
                ("classify_all", None, "classify_all", "D", LAB["classify_all"]),
                ("filter_only_D014", 1.5, "filter_only", "v", LAB["filter_only"]),
                ("inverted_quartile_rate", 0.5, "quartile", "P", "quartile (rate)"),
                ("inverted_quartile_entropy", 0.5, "quartile", "X", "quartile (entropy)"),
            ]:
                r = one(a, sc, det, th)
                ax.plot([r["f_sent"]], [r["R_flow"]], ls="", marker=mk, ms=4, color=COL[key], zorder=4,
                        label=lab if (i == 0 and j == 1) else None)
                D[f"{day}/{sc}/{det}/{th}"] = {k: r[k] for k in ["f_sent", "R_flow"]}
            ax.set_xlim(-0.04, 1.04)
            ax.set_ylim(-0.04, 1.04)
            if i == 0:
                ax.set_title(SCEN_LAB[sc], fontsize=7.5)
            if j == 0:
                ax.set_ylabel(f"per-flow recall $R$\n({'validation' if day == 'val' else 'test'})")
    h, lb = axes[0, 1].get_legend_handles_labels()
    fig.legend(h, lb, loc="lower center", ncol=4, fontsize=6, bbox_to_anchor=(0.5, -0.01))
    fig.supxlabel("fraction of records sent to the classifier $f$", fontsize=7.5, y=0.065)
    fig.tight_layout(w_pad=0.5, h_pad=0.5, rect=(0, 0.1, 1, 1))
    savefig(fig, "fig_rq1_curves")


def fig_rq1_fpr() -> None:
    a = agg_sweep(SEEDED["test"])
    fig, axes = plt.subplots(1, 4, figsize=(W2, 2.5), sharex=True, sharey=True)
    D = DATA.setdefault("rq1_fpr", {})
    for j, sc in enumerate(SCEN):
        ax = axes[j]
        for det, key, mk in [("two_stage_static", "static", "s"), ("inverted_zmax_contaminated", "inverted", "^"),
                             ("two_stage_D014", "final", "o")]:
            d = a.filter((pl.col("scenario") == sc) & (pl.col("detector") == det) & (pl.col("FPR_flow") > 0)).sort("f_sent")
            ax.plot(d["f_sent"], d["FPR_flow"] * 100, color=COL[key], marker=mk, ms=2.0, lw=0.8, label=LAB[key])
            D[f"{sc}/{det}"] = rows_of(d, ["theta", "f_sent", "FPR_flow"])
        for det, th, key, mk in [("classify_all", None, "classify_all", "D"), ("filter_only_D014", 1.5, "filter_only", "v"),
                                 ("inverted_quartile_rate", 0.5, "quartile", "P")]:
            r = one(a, sc, det, th)
            ax.plot([r["f_sent"]], [r["FPR_flow"] * 100], ls="", marker=mk, ms=4, color=COL[key], zorder=4,
                    label=LAB[key] if det != "inverted_quartile_rate" else "quartile (rate)")
            D[f"{sc}/{det}/{th}"] = {"f_sent": r["f_sent"], "FPR_flow": r["FPR_flow"]}
        p = one(a, sc, "two_stage_D014", THETA_FINAL)
        ax.plot([p["f_sent"]], [p["FPR_flow"] * 100], marker="*", ms=7, color=COL["final"], mec="k", mew=0.4, ls="", zorder=5)
        ax.set_yscale("log")
        ax.set_xlim(-0.04, 1.04)
        ax.set_title(SCEN_LAB[sc], fontsize=7.5)
    axes[0].set_ylabel("per-flow FPR, test (%)")
    h, lb = axes[1].get_legend_handles_labels()
    fig.legend(h, lb, loc="lower center", ncol=6, fontsize=6, bbox_to_anchor=(0.5, -0.02))
    fig.supxlabel("fraction of records sent to the classifier $f$", fontsize=7.5, y=0.1)
    fig.tight_layout(w_pad=0.5, rect=(0, 0.14, 1, 1))
    savefig(fig, "fig_rq1_fpr")


# ---------------------------------------------------------------- RQ1 tables
def _rq1_table(day: str) -> None:
    a = agg_sweep(SEEDED[day])
    D = DATA.setdefault(f"tab_rq1_{day}", {})
    cfgs = [("classify_all", None, "classify-all"), ("two_stage_D014", 1.5, r"two-stage (ours), $\theta{=}1.5$"),
            ("two_stage_static", 4.0, r"static, $\theta{=}4$"),
            ("inverted_zmax_contaminated", 8.0, r"inverted, $\theta{=}8$"),
            ("inverted_quartile_rate", 0.5, "quartile (rate, causal)"),
            ("filter_only_D014", 1.5, r"filter-only, $\theta{=}1.5$")]
    rows, rules = [], []
    for sc in SCEN:
        if sc != "real":
            rules.append(len(rows))
        for det, th, lab in cfgs:
            r = one(a, sc, det, th)
            D[f"{sc}/{det}/{th}"] = {k: r[k] for k in MET + ["f_sent_sd", "n_seeds"]}
            rows.append([SCEN_LAB[sc] if det == "classify_all" else "", lab, fmt_f(r), fmt("C", r["C"]),
                         fmt("R", r["R_flow"]), fmt("FPR", r["FPR_flow"]), fmt("R", r["R_episode"]),
                         fmt("D", r["D_median"]), fmt("rate", r["alarms_attack_free_windows_per_h"]),
                         fmt("R", r["P_detect_by_chance_mean"])])
    write_tab(f"tab_rq1_{day}", tabular(
        "llrrrrrrrr", ["scenario", "method", "$f$", "$C$", "$R$", "FPR (\\%)", "$R_{ep}$", "$\\tilde D$ (s)",
                       "FA/h", "$P_{ch}$"], rows, rules))


def tab_rq1_val() -> None:
    _rq1_table("val")


def tab_rq1_test() -> None:
    _rq1_table("test")


# ---------------------------------------------------------------- post hoc
QS = [0.0, 0.1, 0.2]
PH_STYLE = {0.0: "-", 0.1: "--", 0.2: ":"}


def _ph(day: str) -> pl.DataFrame:
    base = agg_sweep(SEEDED[day])
    ph = agg_sweep(f"p7_posthoc_alarmfrac_{day}")
    parts = [base.with_columns(pl.lit(0.0).alias("q"))]
    for q in QS[1:]:
        suf = f"_q{q}"
        parts.append(ph.filter(pl.col("detector").str.ends_with(suf)).with_columns(
            pl.col("detector").str.replace(suf, "").alias("detector"), pl.lit(q).alias("q")))
    return pl.concat(parts, how="diagonal_relaxed")


def _phrow(a, sc, det, th, q):
    d = a.filter((pl.col("scenario") == sc) & (pl.col("detector") == det) & (pl.col("q") == q))
    d = sel(d, theta=th)
    return d.row(0, named=True)


def tab_posthoc() -> None:
    t, v = _ph("test"), _ph("val")
    D = DATA.setdefault("tab_posthoc", {})
    meths = [("classify_all", 4.0, "classify-all"), ("two_stage_D014", 1.5, r"two-stage $\theta{=}1.5$"),
             ("two_stage_D014", 2.0, r"two-stage $\theta{=}2$"), ("two_stage_static", 4.0, r"static $\theta{=}4$")]
    rows, rules = [], []
    for q in QS:
        if q:
            rules.append(len(rows))
        for det, th, lab in meths:
            row = [("frozen" if q == 0 else f"{q:g}") if det == "classify_all" else "", lab]
            for sc in ["10:1", "1:1"]:
                r = _phrow(t, sc, det, th, q)
                D[f"test/{sc}/{det}/{th}/q{q}"] = {k: r[k] for k in ["f_sent", "R_episode", "alarms_attack_free_windows_per_h", "P_detect_by_chance_mean"]}
                row += [fmt("f", r["f_sent"]), fmt("R", r["R_episode"]), fmt("rate", r["alarms_attack_free_windows_per_h"]),
                        fmt("R", r["P_detect_by_chance_mean"])]
            rv = _phrow(v, "10:1", det, th, q)
            D[f"val/10:1/{det}/{th}/q{q}"] = {"R_episode": rv["R_episode"]}
            row.append(fmt("R", rv["R_episode"]))
            rows.append(row)
    hdr = ["$q$", "method"] + ["$f$", "$R_{ep}$", "FA/h", "$P_{ch}$"] * 2 + ["val $R_{ep}$"]
    lines = tabular("ll" + "r" * 9, hdr, rows, rules)
    top = r"& & \multicolumn{4}{c}{test 10:1} & \multicolumn{4}{c}{test 1:1} & \multicolumn{1}{c}{val 10:1} \\"
    i = lines.index(r"\toprule")
    lines[i + 1:i + 1] = [top, r"\cmidrule(lr){3-6}\cmidrule(lr){7-10}\cmidrule(lr){11-11}"]
    write_tab("tab_posthoc", lines)


def fig_posthoc() -> None:
    t = _ph("test")
    fig, ax = plt.subplots(figsize=(W1, 2.6))
    D = DATA.setdefault("posthoc", {})
    for q in QS:
        d = t.filter((pl.col("scenario") == "10:1") & (pl.col("detector") == "two_stage_D014") & (pl.col("q") == q)
                     & (pl.col("theta") <= 4.0) & (pl.col("theta") >= 1.0) & (pl.col("alarms_attack_free_windows_per_h") > 0)).sort("f_sent")
        lab = "frozen rule" if q == 0 else f"post hoc, $q$={q:g}"
        ax.plot(d["f_sent"], d["alarms_attack_free_windows_per_h"], ls=PH_STYLE[q], marker="o", ms=2, color=COL["final"],
                label=lab)
        D[f"q{q}"] = rows_of(d, ["theta", "f_sent", "alarms_attack_free_windows_per_h", "R_episode", "P_detect_by_chance_mean"])
        for th, mk in [(1.5, "*"), (2.0, "D")]:
            r = _phrow(t, "10:1", "two_stage_D014", th, q)
            ax.plot([r["f_sent"]], [r["alarms_attack_free_windows_per_h"]], marker=mk, ms=6 if mk == "*" else 3.5, ls="",
                    color=COL["final"], mec="k", mew=0.4, zorder=5)
            star = mk == "*"
            ax.annotate(f"$R_{{ep}}$/$P$={r['R_episode']:.2f}/{r['P_detect_by_chance_mean']:.2f}",
                        (r["f_sent"], r["alarms_attack_free_windows_per_h"]), textcoords="offset points",
                        xytext=(-3, 5) if star else (-3, -9), fontsize=4.8, ha="right")
    ax.plot([], [], ls="", marker="*", ms=6, color="w", mec="k", label=r"$\theta$=1.5")
    ax.plot([], [], ls="", marker="D", ms=3.5, color="w", mec="k", label=r"$\theta$=2")
    ax.set_yscale("log")
    ax.set_xlabel("fraction sent $f$ (test 10:1)")
    ax.set_ylabel("false alarms / h (attack-free windows)")
    ax.set_ylim(0.1, 600)
    ax.legend(loc="upper left", fontsize=5.6)
    fig.tight_layout()
    savefig(fig, "fig_posthoc")


# ---------------------------------------------------------------- RQ3 (5 seeds)
def _rq3(fname: str) -> pl.DataFrame:
    parts = []
    for s in range(5):
        d = pl.read_csv(latest(f"p6_rq3_test_s{s}") / fname, null_values=["", "nan"], infer_schema_length=20000)
        parts.append(d.with_columns(pl.lit(s).alias("rseed")))
    return pl.concat(parts, how="diagonal_relaxed")


def fig_rq3_duration() -> None:
    du = _rq3("duration.csv")
    fig, axes = plt.subplots(3, 3, figsize=(W2, 5.2), sharex=True, sharey=True)
    D = DATA.setdefault("rq3_duration", {})
    for i, prof in enumerate(["step", "ramp", "pulse"]):
        for j, keep in enumerate([1.0, 0.0015, 0.0003]):
            ax = axes[i, j]
            for pol in RQ3_POL:
                d = (sel(du, keep=keep).filter((pl.col("profile") == prof) & (pl.col("policy") == pol))
                     .group_by("duration_min").agg(pl.col("R_attack").mean().alias("m"),
                                                   pl.col("R_attack").std().fill_null(0).alias("sd"),
                                                   pl.col("R_attack").len().alias("n")).sort("duration_min"))
                m, ls = POL_STYLE[pol]
                ax.plot(d["duration_min"], d["m"], marker=m, ls=ls, ms=2.4, color=COL[pol],
                        lw=1.3 if pol == "protected_alarm_hold" else 0.8,
                        zorder=4 if pol == "protected_alarm_hold" else 2, label=LAB[pol])
                ax.fill_between(d["duration_min"], d["m"] - d["sd"], d["m"] + d["sd"], color=COL[pol], alpha=0.15, lw=0)
                D[f"{prof}/keep{keep}/{pol}"] = rows_of(d, ["duration_min", "m", "sd", "n"])
            ax.set_xscale("log")
            ax.set_xticks([5, 15, 30, 60, 120, 240])
            ax.set_xticklabels(["5", "15", "30", "60", "120", "240"])
            ax.minorticks_off()
            ax.set_ylim(-0.04, 1.04)
            if i == 0:
                ax.set_title(KEEP_LAB[keep], fontsize=7.5)
            if i == 2:
                ax.set_xlabel("attack duration (min)")
            if j == 0:
                ax.set_ylabel(f"{prof}: $R_{{attack}}$")
    h, lb = axes[0, 0].get_legend_handles_labels()
    fig.legend(h, lb, loc="lower center", ncol=6, bbox_to_anchor=(0.5, -0.01))
    fig.tight_layout(w_pad=0.5, h_pad=0.5, rect=(0, 0.04, 1, 1))
    savefig(fig, "fig_rq3_duration")


def _med_never(vals: list) -> str:
    v = sorted(float("inf") if x is None or (isinstance(x, float) and math.isnan(x)) else x for x in vals)
    m = v[len(v) // 2] if len(v) % 2 else 0.5 * (v[len(v) // 2 - 1] + v[len(v) // 2])
    return "never" if m == float("inf") else fmt("min", m)


def tab_rq3_test() -> None:
    du, sh = _rq3("duration.csv"), _rq3("shift.csv")
    D = DATA.setdefault("tab_rq3_test", {})
    cols = [("step", 1.0), ("step", 0.0015), ("step", 0.0003), ("ramp", 0.0003), ("pulse", 0.0003)]
    rows = []
    for pol in RQ3_POL:
        row = [LAB[pol]]
        for prof, k in cols:
            v = (sel(du, keep=k).filter((pl.col("profile") == prof) & (pl.col("policy") == pol)
                                        & (pl.col("duration_min") == 240))["R_attack"])
            D[f"{pol}/{prof}/{k}/240"] = {"mean": v.mean(), "n": v.len()}
            row.append(fmt("R", v.mean()))
        s2, s3 = sel(sh, shift_factor=2).filter(pl.col("policy") == pol), sel(sh, shift_factor=3).filter(pl.col("policy") == pol)
        fb = s3["f_before"].mean()
        D[f"{pol}/f_before"] = fb
        D[f"{pol}/recover_x2"] = s2["minutes_to_recover"].to_list()
        D[f"{pol}/recover_x3"] = s3["minutes_to_recover"].to_list()
        row += [fmt("f", fb), _med_never(s2["minutes_to_recover"].to_list()), _med_never(s3["minutes_to_recover"].to_list())]
        rows.append(row)
    hdr = ["policy", "step full", "step 12", "step 2.5", "ramp 2.5", "pulse 2.5", "$f$ benign", "rec. $\\times$2", "rec. $\\times$3"]
    write_tab("tab_rq3_test", tabular("l" + "r" * 8, hdr, rows))


def fig_rq3_time() -> None:
    rt = _rq3("recall_vs_time.csv").filter((pl.col("profile") == "step") & (pl.col("keep") == 1.0) & (pl.col("duration_min") == 240))
    fig, ax = plt.subplots(figsize=(W1, 2.2))
    D = DATA.setdefault("rq3_time", {})
    for pol in ["contaminated", "protected_flag", "protected_alarm_hold", "static_4"]:
        d = (rt.filter(pl.col("policy") == pol).with_columns((pl.col("since") / 60).alias("t"))
             .group_by("t").agg(pl.col("R_flow").mean().alias("m"), pl.col("R_flow").std().fill_null(0).alias("sd")).sort("t"))
        ax.plot(d["t"], d["m"], color=COL[pol], lw=1.3 if pol == "protected_alarm_hold" else 0.9,
                ls=":" if pol in ("protected_flag", "static_4") else "-", label=LAB[pol])
        ax.fill_between(d["t"], d["m"] - d["sd"], d["m"] + d["sd"], color=COL[pol], alpha=0.2, lw=0)
        D[pol] = rows_of(d, ["t", "m", "sd"])
    ax.set_xlabel("minutes since attack start")
    ax.set_ylabel("per-flow recall $R$")
    ax.set_ylim(-0.03, 1.05)
    ax.legend(loc="center right")
    fig.tight_layout()
    savefig(fig, "fig_rq3_time")


def fig_rq3_cost() -> None:
    from matplotlib.patches import Patch

    sh = _rq3("shift.csv").filter(pl.col("shift_factor") == 3)
    pols = RQ3_POL
    fig, ax = plt.subplots(figsize=(W1, 2.4))
    D = DATA.setdefault("rq3_cost", {})
    bw = 0.38
    st = {p: sh.filter(pl.col("policy") == p) for p in pols}
    fb = [st[p]["f_before"].mean() for p in pols]
    fbs = [st[p]["f_before"].std() or 0.0 for p in pols]
    fa = [st[p]["f_after_1h"].mean() for p in pols]
    fas = [st[p]["f_after_1h"].std() or 0.0 for p in pols]
    rec = [_med_never(st[p]["minutes_to_recover"].to_list()) for p in pols]
    x = list(range(len(pols)))
    ax.bar([i - bw / 2 for i in x], fb, bw, yerr=fbs, color=[COL[p] for p in pols], alpha=0.45, error_kw={"lw": 0.5})
    ax.bar([i + bw / 2 for i in x], fa, bw, yerr=fas, color=[COL[p] for p in pols], error_kw={"lw": 0.5})
    for i, r in enumerate(rec):
        ax.text(i + bw / 2, fa[i] + fas[i] + 0.02, r if r == "never" else f"{r} min", ha="center", fontsize=5.8,
                rotation=90, va="bottom")
    ax.set_xticks(x)
    ax.set_xticklabels([LAB[p] for p in pols], fontsize=5.8, rotation=35, ha="right")
    ax.set_ylim(0, 1.75)
    ax.set_ylabel("fraction of windows sent $f$")
    ax.grid(axis="x", visible=False)
    ax.legend(handles=[Patch(fc="#888", alpha=0.45, label="before shift"),
                       Patch(fc="#888", label=r"1 h after $\times$3 (median min to recover)")], loc="upper left")
    D.update({"policies": pols, "f_before": fb, "f_after_1h": fa, "recover_median_min": rec})
    fig.tight_layout()
    savefig(fig, "fig_rq3_cost")


def _band(ax, d, color, label, ls="-", mk="o"):
    ax.plot(d["f_sent"], d["R_flow"], color=color, marker=mk, ms=2.0, ls=ls, lw=0.9, label=label)
    ax.fill_between(d["f_sent"], d["R_flow"] - d["R_flow_sd"], d["R_flow"] + d["R_flow_sd"], color=color, alpha=0.18, lw=0)


def fig_rq1_cost() -> None:
    fig, ax = plt.subplots(figsize=(W1, 2.3))
    D = DATA.setdefault("rq1_cost", {})
    for run, ls, mk, tag in [("p6_sweep_test_seeds", "-", "o", "lgbm_full"), ("p6_sweep_test_top8_seeds", "--", "s", "lgbm_top8")]:
        a = agg_sweep(run)
        for sc, al in [("10:1", 1.0), ("1:1", 0.5)]:
            d = a.filter((pl.col("scenario") == sc) & (pl.col("detector") == "two_stage_D014")).sort("C")
            ax.plot(d["C"], d["R_flow"], ls=ls, marker=mk, ms=2.2, color=COL["final"], alpha=al, label=f"{tag}, {sc}")
            D[f"{tag}/{sc}"] = rows_of(d, ["theta", "C", "R_flow", "R_flow_sd", "f_sent"])
            c = sel(d, theta=THETA_FINAL)
            ax.plot(c["C"], c["R_flow"], marker="*", ms=7, color=COL["final"], mec="k", mew=0.4, ls="", zorder=5)
        for sc in ["10:1", "1:1"]:
            r = one(a, sc, "classify_all", 4.0)
            ax.plot([r["C"]], [r["R_flow"]], marker="D", ms=4, ls="", color=COL["classify_all"], zorder=4,
                    label="classify-all" if (tag == "lgbm_full" and sc == "10:1") else None)
            D[f"{tag}/classify_all/{sc}"] = {"C": r["C"], "R_flow": r["R_flow"]}
    ax.set_xlabel(r"cost $C$ (CPU-s per $10^6$ records), test")
    ax.set_ylabel("per-flow recall $R$")
    ax.legend(loc="lower right")
    fig.tight_layout()
    savefig(fig, "fig_rq1_cost")


def fig_rq1_window() -> None:
    fig, axes = plt.subplots(1, 2, figsize=(W1, 2.3))
    D = DATA.setdefault("rq1_window", {})
    ax = axes[0]
    cols = {2: "#56B4E9", 5: "#E69F00", 10: "#D55E00"}
    for w, run, th in [(2, "p3_ablation_w2_seeds", 1.25), (5, "p3_ablation_w5_seeds", 1.5), (10, "p3_sweep_val_seeds", 1.5)]:
        a = agg_sweep(run)
        d = a.filter((pl.col("scenario") == "10:1") & (pl.col("detector") == "two_stage_D014")).sort("f_sent")
        c = sel(d, theta=th)
        dm = float(c["D_median"][0])
        _band(ax, d, cols[w], f"$w$={w} s ($\\tilde D$={dm:.0f} s)")
        ax.plot(c["f_sent"], c["R_flow"], marker="*", ms=6, ls="", color=cols[w], mec="k", mew=0.4)
        D[f"w{w}"] = rows_of(d, ["theta", "f_sent", "R_flow", "R_flow_sd", "D_median"])
        D[f"w{w}_theta{th}"] = {k: c[k][0] for k in ["f_sent", "R_flow", "D_median"]}
    ax.set_xlabel("fraction sent $f$")
    ax.set_ylabel("validation $R$ (10:1)")
    ax.legend(loc="lower right")
    ax = axes[1]
    a = agg_sweep("p3_ablation_entropy_seeds")
    for det, col, lab in [("two_stage_D014", "#D55E00", "volumetric"), ("two_stage_D014_entropy", "#0072B2", "+ addr. entropy")]:
        d = a.filter((pl.col("scenario") == "10:1") & (pl.col("detector") == det)).sort("f_sent")
        _band(ax, d, col, lab)
        D[f"entropy/{det}"] = rows_of(d, ["theta", "f_sent", "R_flow", "R_flow_sd"])
    ax.set_xlabel("fraction sent $f$")
    ax.set_ylabel("validation $R$ (10:1)")
    ax.legend(loc="lower right")
    fig.tight_layout(w_pad=0.6)
    savefig(fig, "fig_rq1_window")


FUNCS = [fig_data_timeline, fig_rq1_curves, fig_rq1_fpr, fig_rq1_cost, fig_rq1_window, fig_posthoc, fig_rq3_duration,
         fig_rq3_time, fig_rq3_cost, fig_rq2, tab_classifiers, tab_rq1_val, tab_rq1_test, tab_posthoc, tab_rq3_test,
         tab_data]


def main() -> None:
    setup()
    for f in FUNCS:
        f()
        print("ok", f.__name__)
    (TABLES / "figures_data.json").write_text(json.dumps(DATA, indent=1, default=float))


if __name__ == "__main__":
    main()
