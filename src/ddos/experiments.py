"""Experiment kinds (called by ddos.run). Each returns a metrics dict saved to metrics.json."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl

from .classifier import Classifier, ClfSpec, training_sample
from .schema import TCP_FINGERPRINT, model_feature_columns

EXPERIMENTS_LOG = Path("docs/EXPERIMENTS.md")


def data_fingerprint(day: str) -> dict:
    r = scan_day(day).select(pl.len().alias("n"), pl.col("rid").max().alias("rid_max"),
                             (pl.col("t") * 1000).cast(pl.Int64).sum().alias("t_ms_sum")).collect().row(0, named=True)
    return {"n": int(r["n"]), "rid_max": int(r["rid_max"]), "t_ms_sum": int(r["t_ms_sum"])}  # exact integer sum


def log_test_access(run_id: str, what: str) -> None:
    """Append an automatic [TEST-DAY ACCESS] line to the experiment log (audit F8)."""
    with open(EXPERIMENTS_LOG, "a") as f:
        f.write(f"\n- **[TEST-DAY ACCESS]** run `{run_id}`: {what}\n")


def check_test_access(cfg: dict, run, day: str, what: str) -> None:
    if day == cfg.get("test_day", "03-11"):
        if not cfg.get("frozen", False):
            raise RuntimeError("test-day access requires `frozen: true` in the config")
        log_test_access(run.id, what)


def _hash_features(lf: pl.LazyFrame, feats: list[str]) -> pl.LazyFrame:
    return lf.select(pl.struct([pl.col(c).fill_null(-1.0) for c in feats]).hash(seed=3).alias("h"))

PROCESSED = Path("data/processed")
PREDS = Path("data/interim/preds")
MODELS = Path("models")


def scan_day(day: str) -> pl.LazyFrame:
    return pl.scan_parquet(str(PROCESSED / day / "*.parquet"))


def feature_universe(day: str = "01-12") -> list[str]:
    return model_feature_columns(scan_day(day).collect_schema().names())


def constant_columns(lf: pl.LazyFrame, cols: list[str]) -> list[str]:
    st = lf.select([(pl.col(c).max() == pl.col(c).min()).alias(c) for c in cols]).collect(engine="streaming")
    return [c for c in cols if bool(st[c][0]) or st[c][0] is None]


def _binary_metrics(y: np.ndarray, pred: np.ndarray) -> dict:
    A, B = int((y == 1).sum()), int((y == 0).sum())
    tp, fp = int((pred & (y == 1)).sum()), int((pred & (y == 0)).sum())
    R = tp / A if A else float("nan")
    fpr = fp / B if B else float("nan")
    return {"n_attack": A, "n_benign": B, "TP": tp, "FP": fp, "R": R, "FPR": fpr,
            "balanced_acc": (R + 1 - fpr) / 2 if A and B else float("nan")}


def predict_day(clf: Classifier, day: str, out: Path | None, where: pl.Expr | None = None,
                out_meta: dict | None = None) -> pl.DataFrame:
    """Predict p for every record of a day (optionally filtered), part file by part file (bounded memory)."""
    parts = []
    for f in sorted((PROCESSED / day).glob("part-*.parquet")):
        lf = pl.scan_parquet(f)
        if where is not None:
            lf = lf.filter(where)
        d = lf.select(["rid", "y", "label", *clf.features]).collect()
        if d.height:
            parts.append(d.select("rid", "y", "label").with_columns(pl.Series("p", clf.proba(d).astype(np.float32))))
    res = pl.concat(parts)
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        res.select("rid", "p").write_parquet(out)
        meta = {"model": clf.spec.name, "features": clf.features, "threshold": clf.spec.threshold,
                "day": day, "data": data_fingerprint(day), **(out_meta or {})}
        out.with_suffix(".json").write_text(json.dumps(meta, indent=1))
    return res


def _eval_preds(res: pl.DataFrame, thr: float) -> dict:
    y = res["y"].to_numpy()
    pred = res["p"].to_numpy() >= thr
    m = _binary_metrics(y, pred)
    per = (res.with_columns((pl.col("p") >= thr).alias("pred")).group_by("label")
           .agg(pl.len().alias("n"), pl.col("pred").mean().alias("frac_pred_attack")).sort("label"))
    m["per_label"] = {r["label"]: {"n": r["n"], "frac_pred_attack": r["frac_pred_attack"]}
                      for r in per.iter_rows(named=True)}
    return m


def classifier(cfg: dict, run) -> dict:
    """Train classifier candidates on the 01-12 temporal training split; evaluate on the validation split.

    cfg: train_day, t_split, per_label, seed, models: [{name, kind, params, features: all|top<k>}],
         final (bool): refit on the whole training day and predict the test day [TEST-DAY ACCESS],
         write_preds (bool).
    """
    seed = cfg.get("seed", 0)
    day = cfg.get("train_day", "01-12")
    lf = scan_day(day)
    t_split = float(cfg["t_split"])
    final = bool(cfg.get("final", False))
    fit_lf = lf if final else lf.filter(pl.col("t") < t_split)
    feats_all = feature_universe(day)
    const = constant_columns(fit_lf, feats_all)
    feats = [c for c in feats_all if c not in const]
    run.log.info(f"{len(feats)} features ({len(const)} constant dropped: {const})")
    sample = training_sample(fit_lf, cfg.get("per_label", 200_000), seed)
    run.log.info(f"training sample: {sample.height} rows, benign={int((sample['y'] == 0).sum())}")
    out = {"features": feats, "constant_dropped": const, "train_rows": sample.height, "models": {},
           "t_split": t_split, "final": final}
    seen = None
    if not final:  # feature vectors present in the training period (audit F4)
        seen = _hash_features(fit_lf, feats).unique().collect(engine="streaming")["h"]
        run.log.info(f"distinct training feature vectors: {len(seen)}")
    ranking = None
    for m in cfg["models"]:
        fsel = m.get("features", "all")
        if fsel.startswith("top"):
            if ranking is None:
                ref = Classifier(ClfSpec("rank", "lgbm", {"n_estimators": 100, "num_leaves": 31}), feats).fit(sample, seed)
                gain = ref.model.booster_.feature_importance("gain")
                ranking = [feats[i] for i in np.argsort(-gain)]
                out["gain_ranking"] = ranking
            use = ranking[: int(fsel[3:])]
        elif fsel == "no_tcpfp":
            use = [c for c in feats if c not in TCP_FINGERPRINT]
        else:
            use = feats
        spec = ClfSpec(m["name"], m["kind"], m.get("params", {}), use, m.get("threshold", 0.5))
        clf = Classifier(spec, use).fit(sample, seed)
        tag = f"{run.id}/{m['name']}"
        clf.save(MODELS / tag)
        cost = clf.inference_cost(sample.sample(min(200_000, sample.height), seed=seed))
        res_m = {"features": use, "cost": cost, "model_path": str(MODELS / tag)}
        if spec.kind == "lgbm":
            g = clf.model.booster_.feature_importance("gain")
            res_m["top_gain"] = {use[i]: float(g[i] / g.sum()) for i in np.argsort(-g)[:5]}
        meta = {"run_id": run.id, "t_split": t_split, "final": final}
        if final:
            test_day = cfg.get("test_day", "03-11")
            check_test_access(cfg, run, test_day, f"final classifier {m['name']} evaluated on {test_day}")
            res = predict_day(clf, test_day, PREDS / tag / f"{test_day}.parquet" if cfg.get("write_preds") else None,
                              out_meta=meta)
            res_m["test"] = _eval_preds(res, spec.threshold)
            # final models are fitted on all of the training day: never write in-sample train-day preds (F1)
        else:
            res = predict_day(clf, day, None, where=pl.col("t") >= t_split)
            res_m["val"] = _eval_preds(res, spec.threshold)
            vlf = scan_day(day).filter(pl.col("t") >= t_split)
            hv = pl.concat([vlf.select("rid").collect(), _hash_features(vlf, feats).collect()], how="horizontal")
            rj = res.join(hv, on="rid", how="inner")
            assert rj.height == res.height
            rj = rj.with_columns((~pl.col("h").is_in(seen)).alias("novel"))
            rn = rj.filter(pl.col("novel"))
            res_m["val_novel"] = _binary_metrics(rn["y"].to_numpy(), rn["p"].to_numpy() >= spec.threshold)
            res_m["val_novel"]["share_novel_attack"] = float(rj.filter(pl.col("y") == 1)["novel"].mean())
            res_m["val_novel"]["share_novel_benign"] = float(rj.filter(pl.col("y") == 0)["novel"].mean())
            if cfg.get("write_preds"):
                predict_day(clf, day, PREDS / tag / f"{day}.parquet", out_meta=meta)
        r = res_m.get("val", res_m.get("test"))
        run.log.info(f"{m['name']}: cost={cost['cpu_s_per_1e6']:.3f} R={r['R']:.4f} FPR={r['FPR']:.6f}")
        out["models"][m["name"]] = res_m
    return out


# =============================================================================================
# Simulator experiments
# =============================================================================================
def load_stream(day: str, preds: str | None, entropy: bool = False, t_range=None) -> pl.DataFrame:
    """Stream columns needed by the simulator (+ classifier score p joined by rid)."""
    from .features import ENTROPY_COLS, SOURCE_COLS

    cols = ["rid", "t", "t_start", "y", "label", *SOURCE_COLS, *(ENTROPY_COLS if entropy else ())]
    lf = scan_day(day).select(cols).with_columns(pl.col("label").cast(pl.Categorical))
    if t_range is not None:
        lo, hi = t_range
        lf = lf.filter((pl.col("t") >= lo) & (pl.col("t") < hi))
    df = lf.collect()
    if preds:
        meta = json.loads((PREDS / preds / f"{day}.json").read_text())
        assert meta["data"] == data_fingerprint(day), "predictions were made on a different ingestion (rid shift)"
        p = pl.read_parquet(PREDS / preds / f"{day}.parquet")
        df = df.join(p, on="rid", how="left")
        assert df["p"].null_count() == 0, "missing predictions"
    return df


def filter_cost(df: pl.DataFrame, w: float, n: int = 2_000_000, reps: int = 3) -> dict:
    """CPU seconds per 10^6 records of the filter path (flow stats + window sums) in the simulator."""
    import time

    from sim.simulator import aggregate_windows

    sub = df.head(n).drop([c for c in df.columns if c.startswith("s_")])
    ts = []
    for _ in range(reps):
        t0 = time.process_time()
        aggregate_windows(sub, w, p_col=None)
        ts.append((time.process_time() - t0) / sub.height * 1e6)
    return {"cpu_s_per_1e6": float(np.median(ts)), "min": float(min(ts)), "max": float(max(ts)), "n": sub.height}


def _scenario_streams(df: pl.DataFrame, names: list[str], seeds):
    """Yields (name, seed, scenario, stream). The real ratio has no randomness: it is yielded once (seed -1)."""
    from .replay import apply_scenario, ratio_scenario

    seeds = [seeds] if isinstance(seeds, int) else list(seeds)
    nb, na = int((df["y"] == 0).sum()), int((df["y"] == 1).sum())
    for name in names:
        for sd in ([-1] if name == "real" else seeds):
            sc = ratio_scenario(name, nb, na, seed=max(sd, 0))
            yield name, sd, sc, (df if name == "real" else apply_scenario(df, sc))


def sim_sweep(cfg: dict, run) -> dict:
    """RQ1 curves: detectors x thresholds x scenarios on one day (tuning: 01-12 validation period).

    cfg keys: day, preds (tag under data/interim/preds), threshold, seed, scenarios, w,
      eval_t0, eval_t1 (stream-time evaluation range), c_clf (CPU s/1e6 of the classifier),
      detectors: list of {name, ...DetectorConfig fields, thetas: [...]}, entropy (bool),
      episode_gap, episode_min_flows.
    """
    from sim.simulator import add_flow_stats, aggregate_windows, run_detector

    from .features import ENTROPY_STATS, WINDOW_STATS
    from .filter import DetectorConfig
    from .metrics import evaluate
    from .replay import episodes_in, flood_intervals

    day, seed, w = cfg["day"], cfg.get("seed", 0), float(cfg.get("w", 5.0))
    pm = json.loads((PREDS / cfg["preds"] / f"{day}.json").read_text())
    if day == cfg.get("train_day", "01-12"):
        assert not pm.get("final"), "final-model predictions on the training day are in-sample (audit F1)"
        assert float(cfg["eval_t0"]) >= float(pm["t_split"]), "evaluation must start at/after t_split (audit F1)"
    check_test_access(cfg, run, day, f"sim_sweep on {day} with preds {cfg['preds']}")
    entropy = bool(cfg.get("entropy", False))
    all_stats = WINDOW_STATS + (ENTROPY_STATS if entropy else ())
    df = add_flow_stats(load_stream(day, cfg["preds"], entropy))
    run.log.info(f"stream {day}: {df.height} rows")
    fc = ({"cpu_s_per_1e6": float(cfg["c_filter"]), "source": "config (clean measurement)"} if "c_filter" in cfg
          else filter_cost(df, w))
    c_clf = float(cfg["c_clf"])
    run.log.info(f"filter cost {fc}; classifier cost {c_clf}")
    t0, t1 = float(cfg["eval_t0"]), float(cfg.get("eval_t1") or df["t"].max())
    rows, ep_rows = [], []
    floods = flood_intervals(df, cfg.get("flood_min_per_min", 1000), cfg.get("flood_merge_gap_min", 0))
    run.save_table(floods, "flood_intervals")
    for sname, sd, sc, s in _scenario_streams(df, cfg.get("scenarios", ["real"]), cfg.get("seeds", seed)):
        ep = episodes_in(s, floods, min_flows=cfg.get("episode_min_flows", 50))
        W = aggregate_windows(s, w, p_col="p", thr=cfg.get("threshold", 0.5), entropy=entropy)
        run.log.info(f"scenario {sname} seed {sd}: {s.height} rows, {W.height} windows, keep={sc.attack_keep:.5f} "
                     f"copies={sc.benign_copies}, episodes={ep.filter(~pl.col('minor')).height}")
        for d in cfg["detectors"]:
            d = dict(d)
            name, thetas = d.pop("name"), d.pop("thetas", [None])
            for th in thetas:
                kw = dict(d, w=w)
                if th is not None:
                    kw["theta"] = th
                dc = DetectorConfig(**kw)
                Wd, info = run_detector(W, dc, all_stats, entropy=entropy)
                m = evaluate(Wd, ep, w, t0, t1, c_filter=fc["cpu_s_per_1e6"], c_clf=c_clf)
                eps = m.pop("episodes")
                rows.append({"scenario": sname, "seed": sd, "detector": name, "theta": dc.theta, "mode": dc.mode,
                             "score": dc.score, "policy": dc.policy, **m})
                for e in eps:
                    ep_rows.append({"scenario": sname, "seed": sd, "detector": name, "theta": dc.theta, **e})
            run.log.info(f"  {name}: done {len(thetas)} thetas")
    tab = pl.DataFrame(rows)
    run.save_table(tab, "sweep")
    run.save_table(pl.DataFrame(ep_rows), "episodes")
    return {"filter_cost": fc, "c_clf": c_clf, "n_rows": len(rows), "eval_t0": t0, "eval_t1": t1}


# =============================================================================================
# RQ3: reference of normal vs attack duration (window-aggregate composition)
# =============================================================================================
ADDITIVE = None  # filled lazily: columns of aggregate_windows that are sums/counts


def _additive_cols(W: pl.DataFrame) -> list[str]:
    return [c for c in W.columns if c != "k"]


def _agg(df: pl.DataFrame, w: float, thr: float) -> pl.DataFrame:
    from sim.simulator import aggregate_windows

    return aggregate_windows(df, w, p_col="p", thr=thr)


def _shift_add(base: pl.DataFrame, add: pl.DataFrame, k_shift: int) -> pl.DataFrame:
    """base + add shifted by k_shift windows (aggregates are additive). Keeps base's k range."""
    cols = _additive_cols(base)
    a = add.with_columns(pl.col("k") + k_shift)
    j = base.join(a, on="k", how="left", suffix="_a").fill_null(0)
    return j.select("k", *[(pl.col(c) + pl.col(f"{c}_a")).alias(c) for c in cols])


def _tile(Wa: pl.DataFrame, n_windows: int) -> pl.DataFrame:
    """Repeat an attack aggregate (k relative from 0) until it covers n_windows windows, then cut."""
    L = Wa.height
    parts = [Wa.with_columns(pl.col("k") + i * L) for i in range(-(-n_windows // L))]
    return pl.concat(parts).filter(pl.col("k") < n_windows)


def _profile(Wt: pl.DataFrame, prof: str, nwin: int, w: float, pulse_min: float = 5.0) -> pl.DataFrame:
    """Expected-value thinning of an attack aggregate by a time profile phi(k) in [0, 1] (declared): counts are
    rounded to phi*n and sums rescaled by the same exact ratio, so window means are preserved.
    step: phi = 1; ramp: phi grows linearly from 0 to 1 over the attack; pulse: on/off every `pulse_min`."""
    if prof == "step":
        return Wt
    k = Wt["k"].to_numpy()
    if prof == "ramp":
        phi = (k + 1) / nwin
    elif prof == "pulse":
        phi = ((k * w // (pulse_min * 60)) % 2 == 0).astype(float)
    else:
        raise ValueError(prof)
    n = Wt["n"].to_numpy().astype(float)
    n_new = np.round(phi * n)
    ratio = np.where(n > 0, n_new / np.maximum(n, 1), 0.0)
    cols = []
    for c in Wt.columns:
        if c == "k":
            continue
        v = Wt[c].to_numpy().astype(float) * ratio
        cols.append(pl.Series(c, np.round(v) if Wt.schema[c].is_integer() else v).cast(Wt.schema[c]))
    return pl.DataFrame([Wt["k"], *cols])


def rq3(cfg: dict, run) -> dict:
    """Reference policies vs attack duration and vs a legitimate level shift (synthetic, declared).

    Background: benign flows of `day` with t >= t_split (validation: 01-12 after the split, out-of-sample p;
    test: all of 03-11), tiled `bg_copies` times. Attack: the `attack_label` flood (TFTP on validation, unseen
    by the split model; Syn on the test day), thinned by `keep`, repeated to the requested duration.
    Probe: the `probe_label` flood, inserted `probe_after_min` after the attack.
    """
    from sim.simulator import run_detector

    from .features import WINDOW_STATS
    from .filter import DetectorConfig
    from .metrics import evaluate, recall_vs_time

    w, thr, seed = float(cfg.get("w", 5.0)), cfg.get("threshold", 0.5), cfg.get("seed", 0)
    rng = np.random.default_rng(seed)
    day, t_split = cfg.get("day", "01-12"), float(cfg["t_split"])
    check_test_access(cfg, run, day, f"rq3 on {day} with preds {cfg['preds']}")
    df = load_stream(day, cfg["preds"]).filter(pl.col("t") >= t_split)
    epoch = float(cfg.get("detector", {}).get("epoch", 60.0))
    # ---- background (benign only), tiled; period rounded to whole epochs
    bg = df.filter(pl.col("y") == 0)
    t0b = float(np.floor(bg["t"].min() / epoch) * epoch)
    span = float(np.ceil((bg["t"].max() - t0b) / epoch) * epoch)
    bgs = [bg.with_columns(pl.col("t") + i * span, pl.col("t_start") + i * span) for i in range(cfg.get("bg_copies", 2))]
    bg_all = pl.concat(bgs)
    Wbg = _agg(bg_all, w, thr)
    k0 = int(Wbg["k"].min())
    run.log.info(f"background: {bg_all.height} benign flows, {Wbg.height} windows, span {span * len(bgs) / 3600:.2f} h")

    def flood(label: str, lo: float, hi: float, keep: float):
        x = df.filter((pl.col("label").cast(pl.Utf8) == label) & (pl.col("t") >= lo) & (pl.col("t") < hi) & (pl.col("y") == 1))
        if keep < 1.0:
            x = x.filter(pl.Series(rng.random(x.height) < keep))
        kl = int(np.floor(lo / w))
        Wa = _agg(x, w, thr).with_columns(pl.col("k") - kl)
        t_first = float(x["t"].min() - kl * w)
        return Wa, t_first, x.height

    fl = pl.read_csv(f"results/tables/floods_{day}.csv")
    att = fl.filter(pl.col("label") == cfg.get("attack_label", "TFTP")).row(0, named=True)
    prb = fl.filter(pl.col("label") == cfg.get("probe_label", "DrDoS_UDP")).sort("hi").row(-1, named=True)
    det_base = dict(cfg["detector"], w=w)
    rows, curves = [], []
    for keep in cfg["keeps"]:
        Wa, ta_rel, na = flood(att["label"], att["lo"], att["hi"], keep)
        Wp, tp_rel, npb = flood(prb["label"], prb["lo"], prb["hi"], keep)
        run.log.info(f"keep={keep}: attack flood {na} flows/{Wa.height} windows; probe {npb} flows")
        for prof, dur in [(p_, d_) for p_ in cfg.get("profiles", ["step"]) for d_ in cfg["durations_min"]]:
            nwin = int(dur * 60 / w)
            ks = k0 + int(cfg.get("attack_start_min", 45) * 60 / w)
            Wt = _profile(_tile(Wa, nwin), prof, nwin, w, cfg.get("pulse_min", 5.0))
            k_first = int(Wt.filter(pl.col("A") > 0)["k"].min())
            W = _shift_add(Wbg, Wt, ks)
            kp = ks + nwin + int(cfg.get("probe_after_min", 60) * 60 / w)
            W = _shift_add(W, Wp, kp)
            # step: first record time; ramp/pulse: start of the first window with attack records (approximation)
            t_a = ks * w + ta_rel if prof == "step" else (ks + k_first) * w
            t_e = (ks + nwin) * w
            tp_a, tp_e = kp * w + tp_rel, (kp + Wp.height) * w
            ep = pl.DataFrame({"label": ["ATTACK", "PROBE"], "ep": [0, 1], "t_a": [t_a, tp_a], "t_a_start": [t_a, tp_a],
                               "t_e": [t_e, tp_e], "n_flows": [1, 1], "minor": [False, False]})
            for pol in cfg["policies"]:
                kw = dict(det_base)
                kw.update(pol)
                name = kw.pop("name")
                dc = DetectorConfig(**kw)
                Wd, info = run_detector(W, dc, WINDOW_STATS)
                ev0 = k0 * w + cfg.get("attack_start_min", 45) * 60 - 600  # evaluate from 10 min before the attack
                m = evaluate(Wd, ep, w, ev0, float(Wd["k"].max() + 1) * w)
                eps = {e["label"]: e for e in m.pop("episodes")}
                post = Wd.filter((pl.col("k") >= ks + nwin + int((w + 10) // w) + 1) & (pl.col("k") < kp))
                post_fa = post.filter(pl.col("alarm") & (pl.col("A") == 0)).height
                rows.append({"keep": keep, "profile": prof, "duration_min": dur, "policy": name,
                             "R_attack": eps["ATTACK"]["R_flow_ep"], "D_attack": eps["ATTACK"]["D"],
                             "detected_attack": eps["ATTACK"]["detected"],
                             "f_during_attack": float(Wd.filter((pl.col("k") >= ks) & (pl.col("k") < ks + nwin))["sent"].mean()),
                             "f_after_attack": float(post["sent"].mean()), "false_alarms_after": post_fa,
                             "post_hours": post.height * w / 3600,
                             "R_probe": eps["PROBE"]["R_flow_ep"], "D_probe": eps["PROBE"]["D"],
                             "detected_probe": eps["PROBE"]["detected"],
                             "FPR_flow": m["FPR_flow"], "false_alarms_per_h": m["false_alarms_per_h"],
                             "ref_mean_rate_end": info["ref"]["mean"][0]})
                rv = recall_vs_time(Wd, t_a, t_e, w, bin_s=cfg.get("bin_s", 300))
                curves.append(rv.with_columns(pl.lit(keep).alias("keep"), pl.lit(prof).alias("profile"),
                                              pl.lit(dur).alias("duration_min"),
                                              pl.lit(name).alias("policy")))
        run.log.info(f"keep={keep} done")
    # ---- legitimate level shift (no attack): benign rate x `shift_factor` from `shift_at_min`
    shift_rows = []
    for fac in cfg.get("shift_factors", []):
        extra = []
        t_shift = t0b + cfg.get("shift_at_min", 90) * 60
        later = bg_all.filter(pl.col("t") >= t_shift)
        for _c in range(int(fac) - 1):
            j = rng.uniform(-cfg.get("jitter", 60.0), cfg.get("jitter", 60.0), later.height)
            extra.append(later.with_columns(pl.col("t") + pl.Series(j), pl.col("t_start") + pl.Series(j))
                         .filter(pl.col("t") >= t_shift))
        Ws = _agg(pl.concat([bg_all, *extra]).sort("t"), w, thr)
        ks = int(np.floor(t_shift / w))
        for pol in cfg["policies"]:
            kw = dict(det_base)
            kw.update(pol)
            name = kw.pop("name")
            Wd, _ = run_detector(Ws, DetectorConfig(**kw), WINDOW_STATS)
            aft = Wd.filter(pl.col("k") >= ks).with_columns(((pl.col("k") - ks) * w / 60).alias("min_after"))
            f_before = float(Wd.filter((pl.col("k") < ks) & pl.col("warm"))["sent"].mean())
            rw = int(120 / w)  # 2-min rolling mean (was 10 min: floor of 10 min; METHOD_REVIEW)
            roll = aft["sent"].rolling_mean(window_size=rw, min_samples=rw).to_numpy()
            rec = np.where(roll[rw - 1:] <= f_before + 0.05)[0]  # back to the pre-shift level (+5 pp)
            shift_rows.append({"shift_factor": fac, "policy": name, "f_before": f_before,
                               "f_after_1h": float(aft.filter(pl.col("min_after") < 60)["sent"].mean()),
                               "f_after_2h": float(aft.filter((pl.col("min_after") >= 60) & (pl.col("min_after") < 120))["sent"].mean()),
                               "minutes_to_recover": float((rec[0] + rw) * w / 60) if rec.size else None,
                               "false_alarms_per_h_after": aft.filter(pl.col("alarm")).height / (aft.height * w / 3600),
                               "FP_flows_after": int(aft.filter(pl.col("sent"))["FP"].sum()),
                               "benign_flows_after": int(aft["B"].sum())})
    run.save_table(pl.DataFrame(rows), "duration")
    run.save_table(pl.concat(curves), "recall_vs_time")
    if shift_rows:
        run.save_table(pl.DataFrame(shift_rows), "shift")
    return {"n_rows": len(rows), "attack": att, "probe": prb}


def classifier_novelty(cfg: dict, run) -> dict:
    """Test-day predictions split by whether the record's feature vector also occurs in the training day
    (exact match on the model's features; audit 2 finding 1). Reads saved predictions; fits nothing."""
    preds, train_day, test_day = cfg["preds"], cfg.get("train_day", "01-12"), cfg.get("test_day", "03-11")
    check_test_access(cfg, run, test_day, f"novelty breakdown of {preds} on {test_day}")
    meta = json.loads((PREDS / preds / f"{test_day}.json").read_text())
    assert meta["data"] == data_fingerprint(test_day)
    feats, thr = meta["features"], meta["threshold"]
    seen = _hash_features(scan_day(train_day), feats).unique().collect(engine="streaming")["h"]
    lf = scan_day(test_day)
    hv = pl.concat([lf.select("rid", "y", "label").collect(), _hash_features(lf, feats).collect()], how="horizontal")
    p = pl.read_parquet(PREDS / preds / f"{test_day}.parquet")
    d = hv.join(p, on="rid").with_columns((~pl.col("h").is_in(seen)).alias("novel"), (pl.col("p") >= thr).alias("pred"))
    tab = (d.group_by(["label", "novel"]).agg(pl.len().alias("n"), pl.col("pred").mean().alias("frac_pred_attack"))
           .sort(["label", "novel"]))
    run.save_table(tab, "novelty_by_label")
    out = {"distinct_train_vectors": len(seen)}
    for cls, name in ((1, "attack"), (0, "benign")):
        x = d.filter(pl.col("y") == cls)
        out[f"{name}_share_novel"] = float(x["novel"].mean())
        for nv in (True, False):
            z = x.filter(pl.col("novel") == nv)
            out[f"{name}_{'novel' if nv else 'seen'}_frac_pred_attack"] = float(z["pred"].mean()) if z.height else None
            out[f"{name}_{'novel' if nv else 'seen'}_n"] = z.height
    out["by_label"] = {f"{r['label']}|{'novel' if r['novel'] else 'seen'}": {"n": r["n"], "frac_pred_attack": r["frac_pred_attack"]}
                       for r in tab.iter_rows(named=True)}
    return out
