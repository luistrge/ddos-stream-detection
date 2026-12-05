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


def _scenario_streams(df: pl.DataFrame, names: list[str], seed: int):
    from .replay import apply_scenario, ratio_scenario

    nb, na = int((df["y"] == 0).sum()), int((df["y"] == 1).sum())
    for name in names:
        sc = ratio_scenario(name, nb, na, seed=seed)
        yield name, sc, (df if name == "real" else apply_scenario(df, sc))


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
    fc = filter_cost(df, w)
    c_clf = float(cfg["c_clf"])
    run.log.info(f"filter cost {fc}; classifier cost {c_clf}")
    t0, t1 = float(cfg["eval_t0"]), float(cfg.get("eval_t1") or df["t"].max())
    rows, ep_rows = [], []
    floods = flood_intervals(df, cfg.get("flood_min_per_min", 1000), cfg.get("flood_merge_gap_min", 0))
    run.save_table(floods, "flood_intervals")
    for sname, sc, s in _scenario_streams(df, cfg.get("scenarios", ["real"]), seed):
        ep = episodes_in(s, floods)
        W = aggregate_windows(s, w, p_col="p", thr=cfg.get("threshold", 0.5), entropy=entropy)
        run.log.info(f"scenario {sname}: {s.height} rows, {W.height} windows, keep={sc.attack_keep:.5f} "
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
                rows.append({"scenario": sname, "detector": name, "theta": dc.theta, "mode": dc.mode,
                             "score": dc.score, "policy": dc.policy, **m})
                for e in eps:
                    ep_rows.append({"scenario": sname, "detector": name, "theta": dc.theta, **e})
            run.log.info(f"  {name}: done {len(thetas)} thetas")
    tab = pl.DataFrame(rows)
    run.save_table(tab, "sweep")
    run.save_table(pl.DataFrame(ep_rows), "episodes")
    return {"filter_cost": fc, "c_clf": c_clf, "n_rows": len(rows), "eval_t0": t0, "eval_t1": t1}
