"""RQ2 benchmark harness: mu (max sustainable rate), D (latency), M (memory), C (CPU/1e6 records) of the
Kafka + Spark detector as the producer rate and the number of workers grow.

    uv run python -m streaming.bench experiments/configs/p5_bench_smoke.yaml      (or: make bench CONFIG=...)

Config keys: name; stream{day,t_from,t_to,scenario,replicas,jitter,seed}; detector{DetectorConfig fields};
model; lateness; workers [N]; rates [lambda]; duration_s; repeats; cooldown_s; drain_s; kafka_partitions;
max_offsets_per_trigger; trigger_s; producer_procs; cgroup_sample_s. Cores per worker are fixed by
docker-compose (2). Labels are never sent: the replay file has only rid, t and feature columns; rid -> y is kept
in a separate offline file.

Warm start (ref_init): carries the reference (mean/var/n_updates) from the offline simulator over the density-matched
prefix, NOT the hold/calm/cusum state. Prefix/replay split is by each record's original t (no replay leakage).
R_flow/FPR_flow are in-sample for the split model: stored as sanity_*_insample, never cite.

Declared synthetic load scaling (legacy `replicas`; the campaigns use match_density, see density_match): `replicas` k copies of the scenario stream (copy c>=1 time-jittered by
U(-jitter, jitter) s, new rids) and, when lambda*duration exceeds the stream, tiling with increasing t offsets
(t stays monotone). Event time is not compressed. Latency = wall time a window closed minus the wall time its
last record was produced (windows close on the event-time watermark, so it includes the wait for the records
that advance the watermark).
"""

from __future__ import annotations

import hashlib
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import numpy as np
import polars as pl
import yaml

from ddos.classifier import Classifier
from ddos.replay import apply_scenario, ratio_scenario
from ddos.run import Run
from streaming.producer import feature_columns, write_schema

ROOT = Path(__file__).resolve().parent.parent
SPARK = ["spark-driver", "spark-worker", "spark-master"]  # groups summed into cpu_s / M_peak_mb
GROUPS = SPARK + ["kafka"]
SUSTAIN_FRAC = 0.05      # lag slope <= 5% of lambda
SUSTAIN_DELAY_S = 10.0   # median delay 2nd half <= 1st half + 10 s


ENGINE_KEYS = ("name", "force_send_fraction")  # detector-spec keys that are not DetectorConfig fields


def det_fields_of(det: dict) -> dict:
    """DetectorConfig kwargs of a detector spec (engine-only keys such as force_send_fraction removed)."""
    return {k: v for k, v in det.items() if k not in ENGINE_KEYS}


def dur_for(cfg: dict, lam: float) -> float:
    """Producer duration at rate lam: `duration_by_rate` {rate: s} overrides `duration_s` (documented per config)."""
    return float((cfg.get("duration_by_rate") or {}).get(int(lam), cfg["duration_s"]))


# ----------------------------------------------------------------------------------------------- stream
def build_base_stream(scfg: dict, model: str | None, name: str, warm_s: float = 0.0, root: Path = ROOT):
    """Slice [t_from - warm_s, t_to) + scenario + replicas, split at t_from.

    Returns (replay df [t >= t_from] with rid,t,features; meta; prefix df [t < t_from] with y, or None).
    Cached in data/interim/bench. The prefix is used offline only (reference warm start)."""
    cols = feature_columns(model)
    key = hashlib.sha1(json.dumps([scfg, cols, warm_s], sort_keys=True).encode()).hexdigest()[:12]
    cdir = root / "data/interim/bench"
    cdir.mkdir(parents=True, exist_ok=True)
    f, side, lab, pre = (cdir / f"{name}.parquet", cdir / f"{name}.json", cdir / f"{name}.labels.parquet",
                         cdir / f"{name}.prefix.parquet")
    if f.exists() and side.exists() and json.loads(side.read_text()).get("key") == key:
        return pl.read_parquet(f), json.loads(side.read_text()), (pl.read_parquet(pre) if pre.exists() else None)
    lf = pl.scan_parquet(sorted((root / "data/processed" / scfg["day"]).glob("part-*.parquet")))
    lf = lf.filter((pl.col("t") >= scfg["t_from"] - warm_s) & (pl.col("t") < scfg["t_to"]))
    keep = ["t", "y", *cols] + (["t_start"] if "t_start" in lf.collect_schema().names() else [])
    df = lf.select(list(dict.fromkeys(keep))).sort("t").collect(engine="streaming")
    return _scenario_and_replicas(df, scfg, cols, (f, side, lab, pre), key)


def _scenario_and_replicas(df, scfg, cols, files, key):
    f, side, lab, pre = files
    n_att = int((df["y"] == 1).sum())
    sc = ratio_scenario(scfg.get("scenario", "real"), df.height - n_att, n_att, seed=scfg.get("seed", 0),
                        jitter=scfg.get("jitter", 60.0))
    base = apply_scenario(df, sc).drop("copy")
    out = make_replicas(base, int(scfg.get("replicas", 1)), float(scfg.get("jitter", 60.0)), scfg.get("seed", 0))
    out = out.with_columns(pl.arange(0, out.height, dtype=pl.Int64).alias("rid"))
    out.select(["rid", "t", "y"]).write_parquet(lab)  # offline only
    t_from = float(scfg["t_from"])
    prefix = out.filter(pl.col("t") < t_from).select(["rid", "t", "y", *cols])
    rep = out.filter((pl.col("t") >= t_from) & (pl.col("t") < float(scfg["t_to"])))
    send = rep.select(["rid", "t", *cols])
    assert "y" not in send.columns and "label" not in send.columns
    send.write_parquet(f)
    if prefix.height:
        prefix.write_parquet(pre)
    elif pre.exists():
        pre.unlink()
    meta = {"key": key, "rows": send.height, "prefix_rows": prefix.height, "t_min": float(send["t"].min()),
            "t_max": float(send["t"].max()), "attack_rows": int((rep["y"] == 1).sum()), "scenario": sc.name,
            "replicas": scfg.get("replicas", 1), "labels_file": str(lab),
            "density_rec_per_s": send.height / max(float(scfg["t_to"]) - t_from, 1e-9)}
    side.write_text(json.dumps(meta))
    return send, meta, (prefix if prefix.height else None)


def density_match(base: pl.DataFrame, k: float, jitter: float, rng: np.random.Generator,
                  t_split: float | None = None) -> pl.DataFrame:
    """DECLARED synthetic load scaling to a target event-time density (factor k = lambda / rho0).

    k <= 1: independent Bernoulli thinning with p = k over all records (keeps the class mix).
    k > 1: floor(k) copies (copy 0 = original; copies >= 1 get t += U(-jitter, jitter)) plus a Bernoulli(k - floor(k))
    extra copy (jittered).
    With `t_split` (= t_from) the prefix/replay side is decided by each record's ORIGINAL t, and a jittered copy that
    would cross t_split is DROPPED (never moved to the other side): no replay record leaks into the warm-start prefix.
    Returns the stream sorted by t with fresh unique int64 `rid` (0..n-1)."""
    n = base.height
    fl = int(np.floor(k))
    counts = fl + (rng.random(n) < (k - fl)).astype(np.int64)
    idx = np.repeat(np.arange(n), counts)
    start = np.cumsum(counts) - counts
    copy_no = np.arange(len(idx)) - np.repeat(start, counts)
    shift = np.zeros(len(idx))
    if k > 1:
        j = copy_no >= 1
        shift[j] = rng.uniform(-jitter, jitter, int(j.sum()))
    t0 = base["t"].to_numpy()[idx]
    t1 = t0 + shift
    keep = np.ones(len(idx), bool) if t_split is None else ((t0 < t_split) == (t1 < t_split))
    out = (base[idx] if len(idx) else base.head(0)).with_columns(pl.Series("t", t1, dtype=pl.Float64))
    out = out.filter(pl.Series(keep)).sort("t", maintain_order=True)
    return out.with_columns(pl.arange(0, out.height, dtype=pl.Int64).alias("rid"))


_BASE_CACHE: dict = {}


def _load_base(scfg: dict, cols: list[str], warm_s: float, dur: float, root: Path) -> pl.DataFrame:
    """Scenario stream (no replication) over [t_from - warm_s - jitter, t_from + dur + jitter), with y."""
    jit = float(scfg.get("jitter", 0.0))
    key = json.dumps([scfg, cols, warm_s, dur], sort_keys=True)
    if key in _BASE_CACHE:
        return _BASE_CACHE[key]
    lf = pl.scan_parquet(sorted((root / "data/processed" / scfg["day"]).glob("part-*.parquet")))
    lo, hi = scfg["t_from"] - warm_s - jit, scfg["t_from"] + dur + jit
    lf = lf.filter((pl.col("t") >= lo) & (pl.col("t") < hi))
    keep = ["t", "y", *cols] + (["t_start"] if "t_start" in lf.collect_schema().names() else [])
    df = lf.select(list(dict.fromkeys(keep))).sort("t").collect(engine="streaming")
    n_att = int((df["y"] == 1).sum())
    sc = ratio_scenario(scfg.get("scenario", "real"), df.height - n_att, n_att, seed=scfg.get("seed", 0),
                        jitter=scfg.get("jitter", 60.0))
    base = apply_scenario(df, sc).drop("copy")
    if scfg.get("drop_attack"):  # trickle-free pure-benign stream (offline construction, declared)
        base = base.filter(pl.col("y") == 0)
    _BASE_CACHE.clear()
    _BASE_CACHE[key] = base
    return base


def build_matched_stream(scfg: dict, model: str | None, name: str, lam: float, dur: float, warm_s: float,
                         root: Path = ROOT):
    """Density-matched stream for target rate `lam` (prefix [t_from-warm_s, t_from) AND replay [t_from, t_from+dur)).

    k = lam / rho0 with rho0 = base event-time density of the replay slice. Seeded from (seed, lam); cached per
    (config, lam). Returns (replay df rid,t,features; meta; prefix df with y, or None)."""
    cols = feature_columns(model)
    key = hashlib.sha1(json.dumps([scfg, cols, warm_s, dur, lam, "matched-v2"], sort_keys=True).encode()).hexdigest()[:12]
    cdir = root / "data/interim/bench"
    cdir.mkdir(parents=True, exist_ok=True)
    stem = f"{name}_l{int(lam)}"
    f, side, lab, pre = (cdir / f"{stem}.parquet", cdir / f"{stem}.json", cdir / f"{stem}.labels.parquet",
                         cdir / f"{stem}.prefix.parquet")
    if f.exists() and side.exists() and json.loads(side.read_text()).get("key") == key:
        return pl.read_parquet(f), json.loads(side.read_text()), (pl.read_parquet(pre) if pre.exists() else None)
    t_from, jit = float(scfg["t_from"]), float(scfg.get("jitter", 0.0))
    base = _load_base(scfg, cols, warm_s, dur, root)
    rho0 = base.filter((pl.col("t") >= t_from) & (pl.col("t") < t_from + dur)).height / dur
    k = lam / rho0
    rng = np.random.default_rng([int(scfg.get("seed", 0)), int(lam)])
    out = density_match(base, k, jit, rng, t_split=t_from)
    out = out.filter((pl.col("t") >= t_from - warm_s) & (pl.col("t") < t_from + dur))
    out = out.with_columns(pl.arange(0, out.height, dtype=pl.Int64).alias("rid"))
    out.select(["rid", "t", "y"]).write_parquet(lab)  # offline only
    prefix = out.filter(pl.col("t") < t_from).select(["rid", "t", "y", *cols])
    send = out.filter(pl.col("t") >= t_from).select(["rid", "t", *cols])
    assert "y" not in send.columns and "label" not in send.columns
    send.write_parquet(f)
    if prefix.height:
        prefix.write_parquet(pre)
    elif pre.exists():
        pre.unlink()
    meta = {"key": key, "rows": send.height, "prefix_rows": prefix.height, "t_min": float(send["t"].min()),
            "t_max": float(send["t"].max()), "scenario": scfg.get("scenario", "real"), "labels_file": str(lab),
            "rho0": rho0, "k": k, "lambda": lam, "density_rec_per_s": send.height / dur,
            "prefix_density_rec_per_s": prefix.height / warm_s if warm_s else None, "matched": True}
    side.write_text(json.dumps(meta))
    return send, meta, (prefix if prefix.height else None)


def compute_ref_init(prefix: pl.DataFrame, det_cfg: dict, clf, t_from: float, warm_s: float) -> dict:
    """Run the offline simulator's detector over the prefix windows (same scenario stream, config and classifier)
    and return the reference state at the last epoch boundary <= t_from (t_from must be epoch aligned)."""
    from ddos.features import WINDOW_STATS
    from ddos.filter import DetectorConfig
    from sim.simulator import aggregate_windows, run_detector

    cfg = DetectorConfig(**{k: v for k, v in det_fields_of(det_cfg).items() if k != "ref_init"})
    assert abs(t_from / cfg.epoch - round(t_from / cfg.epoch)) < 1e-9, "t_from must be a multiple of the epoch"
    d = prefix.with_columns(pl.Series("p", proba_chunked(clf, prefix)))
    W = aggregate_windows(d, cfg.w, "p", clf.spec.threshold)
    k0 = int(round((t_from - warm_s) / cfg.w))  # prefix start (epoch aligned)
    k1 = int(round(t_from / cfg.w)) - 1
    full = pl.DataFrame({"k": np.arange(k0, k1 + 1, dtype=np.int64)})
    W = full.join(W, on="k", how="left").fill_null(0).sort("k")
    _, info = run_detector(W, cfg, WINDOW_STATS)
    return info["ref"]


def flow_quality(df: pl.DataFrame, windows: pl.DataFrame, w: float, thr: float) -> dict:
    """Offline sanity: R_flow / FPR_flow of the run's decisions (df has y and p; windows = job windows.csv)."""
    from ddos.metrics import flow_outcomes
    from sim.simulator import aggregate_windows

    W = aggregate_windows(df, w, "p", thr).join(
        windows.select(["k", "sent", "label_all", "alarm"]).with_columns(pl.col(["sent", "label_all", "alarm"])
                                                                         .cast(pl.Boolean)), on="k", how="inner")
    W = flow_outcomes(W)
    A, B = int(W["A"].sum()), int(W["B"].sum())
    return {"R_flow": float(W["la_A"].sum() / A) if A else None, "FPR_flow": float(W["la_B"].sum() / B) if B else None,
            "flows_attack": A, "flows_benign": B}


def cpu_at(samples: list[dict], t: float, prefixes=tuple(SPARK)) -> float:
    """Summed cgroup CPU seconds (cumulative usage) of the containers whose group is in `prefixes`, at host time t."""
    tot = 0.0
    for c in sorted({s["c"] for s in samples if s["c"].split("#")[0] in prefixes}):
        ss = sorted((s for s in samples if s["c"] == c), key=lambda s: s["wall"])
        tot += float(np.interp(t, [s["wall"] for s in ss], [s["usage_usec"] for s in ss])) / 1e6
    return tot


def sat_window(batches: list[dict], off: float, total: float, samples: list[dict], skip_s: float = 30.0,
               done_frac: float = 0.9) -> dict:
    """Steady-state saturation metrics. Window = [first batch end + skip_s, first batch end where processed >=
    done_frac * total (backlog <= 10%)]. mu_sat = records/s over it; C_sat = Spark CPU-s per 1e6 records in it."""
    B = [b for b in batches if b.get("rows_in", 0) > 0]
    out = {"mu_sat": None, "C_sat_cpu_s_per_1e6": None, "sat_window_s": None, "sat_window_records": None,
           "sat_batches": len(B), "sat_total": total}
    if len(B) < 2:
        return out
    w = np.array([b["wall"] for b in B], float)
    c = np.cumsum([b["rows_in"] for b in B]).astype(float)
    i1 = int(np.searchsorted(w, w[0] + skip_s, side="left"))
    hit = np.nonzero(c >= done_frac * total)[0]
    i2 = int(hit[0]) if len(hit) else len(B) - 1
    if i1 >= len(B) or i2 <= i1:
        return out
    dt, dn = w[i2] - w[i1], c[i2] - c[i1]
    t1, t2 = w[i1] - off, w[i2] - off  # container clock -> host clock (cgroup sample times)
    cpu = cpu_at(samples, t2) - cpu_at(samples, t1)
    k_cpu = cpu_at(samples, t2, ("kafka",)) - cpu_at(samples, t1, ("kafka",))
    out.update(mu_sat=float(dn / dt), C_sat_cpu_s_per_1e6=float(cpu / dn * 1e6), sat_window_s=float(dt),
               sat_window_records=float(dn), sat_cpu_kafka_per_1e6=float(k_cpu / dn * 1e6),
               sat_first_batch_to_end_s=float(w[-1] - w[0]), sat_done_frac=float(c[-1] / total))
    return out


def sim_agreement(df: pl.DataFrame, p: np.ndarray, jobW: pl.DataFrame, det_fields: dict, thr: float,
                  y: np.ndarray | None = None) -> dict:
    """Decision check on the replayed records: run the offline simulator (same windows, model probabilities `p`, same
    detector config incl. ref_init) and compare with the job's closed windows.
    -> sim_agreement = fraction of closed windows with identical (flag, sent, alarm); sim_df_max / sim_df_mean =
    |f_flow(job) - f_flow(sim)| restricted to the compared windows is reported as sim_abs_df (scalar) and the
    per-window max |delta score| as sim_score_maxabs."""
    from ddos.features import WINDOW_STATS
    from ddos.filter import DetectorConfig
    from sim.simulator import aggregate_windows, run_detector

    cfg = DetectorConfig(**det_fields)
    d = df.with_columns(pl.Series("p", p), pl.Series("y", np.zeros(df.height, np.int64) if y is None else y))
    Wn = aggregate_windows(d, cfg.w, "p", thr)
    Ws, _ = run_detector(Wn, cfg, WINDOW_STATS)
    cols = ["k", "n", "flag", "sent", "alarm", "score"]
    J = jobW.select(cols).with_columns(pl.col(["flag", "sent", "alarm"]).cast(pl.Boolean))
    S = Ws.select(cols).with_columns(pl.col(["flag", "sent", "alarm"]).cast(pl.Boolean))
    m = J.join(S, on="k", how="inner", suffix="_sim")
    if m.height == 0:
        return {"sim_agreement": None, "sim_windows_compared": 0}
    same = (m["flag"] == m["flag_sim"]) & (m["sent"] == m["sent_sim"]) & (m["alarm"] == m["alarm_sim"])
    f_job, _ = flow_weighted_f(m.select(["n", "sent"]))
    f_sim, _ = flow_weighted_f(m.select([pl.col("n_sim").alias("n"), pl.col("sent_sim").alias("sent")]))
    return {"sim_agreement": float(same.mean()), "sim_windows_compared": m.height, "sim_windows_job": J.height,
            "sim_windows_sim": S.height, "sim_f_flow": f_sim, "sim_abs_df": abs(f_job - f_sim),
            "sim_alarms_job": int(m["alarm"].sum()), "sim_alarms_sim": int(m["alarm_sim"].sum()),
            "sim_score_maxabs": float((m["score"] - m["score_sim"]).abs().max())}


def stage_summary(batches: list[dict]) -> dict:
    """Per-stage seconds summed over the batches that carried records (profiling breakdown) + shares of batch time."""
    B = [b for b in batches if b.get("rows_in", 0) > 0]
    keys = sorted({k for b in B for k in b.get("stages", {})})
    tot = sum(b.get("wall_s", b.get("duration_s", 0.0)) for b in B)
    out = {"stage_batches": len(B), "stage_batch_wall_sum_s": tot,
           "stage_batch_wall_median_s": statistics.median([b.get("wall_s", 0.0) for b in B]) if B else None,
           "records_classified": int(sum(b.get("rows_classified", 0) for b in batches))}
    for k in keys:
        out[f"stage_{k}_s"] = float(sum(b.get("stages", {}).get(k, 0.0) for b in B))
    return out


def make_replicas(base: pl.DataFrame, k: int, jitter: float, seed: int = 0) -> pl.DataFrame:
    if k <= 1:
        return base
    rng = np.random.default_rng(seed + 1000)
    parts = [base]
    for _ in range(1, k):
        shift = rng.uniform(-jitter, jitter, base.height)
        parts.append(base.with_columns((pl.col("t") + pl.Series(shift)).alias("t")))
    return pl.concat(parts, how="vertical_relaxed").sort("t", maintain_order=True)


def tile_stream(base: pl.DataFrame, n: int) -> pl.DataFrame:
    """First n records of base looped with increasing t offsets (t monotone) and fresh rids."""
    N = base.height
    if n <= N:
        return base.head(n)
    span = float(base["t"].max() - base["t"].min()) + 1.0
    reps = -(-n // N)
    parts = [base.with_columns((pl.col("t") + j * span).alias("t"), (pl.col("rid") + j * N).alias("rid"))
             for j in range(reps)]
    return pl.concat(parts).head(n)


# ----------------------------------------------------------------------------------------------- metrics
def read_jsonl(p: Path) -> list[dict]:
    if not p.exists():
        return []
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def produced_curve(plog: list[dict]) -> tuple[np.ndarray, np.ndarray]:
    w = np.array([r["wall"] for r in plog], float)
    s = np.maximum.accumulate(np.array([r["sent"] for r in plog], float))
    return w, s


def processed_curve(batches: list[dict], offset: float = 0.0) -> tuple[np.ndarray, np.ndarray]:
    w = np.array([b["wall"] - offset for b in batches], float)
    c = np.cumsum([b["rows_in"] for b in batches]).astype(float)
    return w, c


def lag_series(pw, ps, bw, bc, t0: float, t1: float, dt: float = 1.0) -> dict[str, np.ndarray]:
    g = np.arange(t0, t1 + 1e-9, dt)
    prod = np.interp(g, pw, ps)
    if len(bw):
        idx = np.searchsorted(bw, g, side="right") - 1
        proc = np.where(idx >= 0, bc[np.clip(idx, 0, None)], 0.0)
    else:
        proc = np.zeros_like(g)
    return {"wall": g, "produced": prod, "processed": proc, "lag": prod - proc}


def lag_slope(ls: dict, t_start: float, t_end: float) -> float:
    """Linear fit of lag over [t_start, t_end] (records/s)."""
    m = (ls["wall"] >= t_start) & (ls["wall"] <= t_end)
    if m.sum() < 2:
        return float("nan")
    return float(np.polyfit(ls["wall"][m], ls["lag"][m], 1)[0])


def window_latencies(k, wall_closed, n, t, w, pw, ps) -> np.ndarray:
    """wall_closed - wall time at which the window's last record was produced (record order = t order)."""
    k, wall_closed, n = np.asarray(k), np.asarray(wall_closed, float), np.asarray(n)
    last = np.searchsorted(t, (k + 1) * w, side="left")  # records with t < window end
    ok = (n > 0) & (last > 0)
    sent_wall = np.interp(last[ok], ps, pw)
    return wall_closed[ok] - sent_wall


def pct(x, q):
    return float(np.percentile(x, q)) if len(x) else float("nan")


def window_delays(k, wall_closed_host, T0: float, t_from: float, w: float) -> np.ndarray:
    """delay_after_window_end = wall_closed - (T0 + (k+1)*w - t_from) [s]; event time is replayed at wall pace."""
    k = np.asarray(k, float)
    return np.asarray(wall_closed_host, float) - (T0 + (k + 1) * w - t_from)


def delay_halves(k, delay, t_from: float, w: float, dur: float) -> tuple[float, float]:
    """Median delay of the windows ending in the 1st / 2nd half of the producer window (nan when empty)."""
    k, delay = np.asarray(k, float), np.asarray(delay, float)
    rel_end = (k + 1) * w - t_from
    h = dur / 2
    d1, d2 = delay[rel_end <= h], delay[rel_end > h]
    return (float(np.median(d1)) if len(d1) else float("nan"), float(np.median(d2)) if len(d2) else float("nan"))


def is_sustained(slope: float, lam: float, d_first: float, d_second: float) -> dict:
    """Sustained = lag slope (2nd half) <= 5% of lambda AND median delay_after_window_end of the 2nd half <= that of
    the 1st half + 10 s. Missing windows in either half (nan) -> not sustained."""
    ok_slope = bool(slope <= SUSTAIN_FRAC * lam)
    ok_delay = bool(d_second <= d_first + SUSTAIN_DELAY_S)  # False for nan
    return {"sustained_slope": ok_slope, "sustained_delay": ok_delay, "sustained": ok_slope and ok_delay}


def flow_weighted_f(W: pl.DataFrame) -> tuple[float, float]:
    """(f flow-weighted = sum n of sent windows / sum n, fraction of windows sent) over the closed windows."""
    n = float(W["n"].sum())
    sent = W["sent"].cast(pl.Boolean)
    return (float(W.filter(sent)["n"].sum()) / n if n else float("nan")), float(sent.mean()) if W.height else float("nan")


def summarize_mu(rows: list[dict]) -> list[dict]:
    """Per (detector, workers): mu = highest rate sustained in >= 2 of 3 repeats (ceil(2R/3) of R); mu_saturation =
    median mu_processed at the highest rate; C (median over runs) at mu and per rate."""
    out = []
    for det, N in sorted({(r.get("detector", "det"), r["workers"]) for r in rows}):
        rs = [r for r in rows if r["workers"] == N and r.get("detector", "det") == det]
        rates = sorted({r["lambda_target"] for r in rs})
        reps = sorted({r["repeat"] for r in rs})
        need = max(1, -(-2 * len(reps) // 3))
        ok = [lam for lam in rates
              if sum(bool(r["sustained"]) for r in rs if r["lambda_target"] == lam) >= need]
        mu = max(ok) if ok else 0.0
        med = lambda key, lam, rs=rs: statistics.median(  # noqa: E731
            [r[key] for r in rs if r["lambda_target"] == lam and r.get(key) is not None])
        out.append({"detector": det, "workers": N, "mu": mu, "n_repeats": len(reps), "need_sustained": need,
                    "mu_saturation": med("mu_processed", rates[-1]),
                    "C_at_mu": med("C_cpu_s_per_1e6", mu) if mu else None,
                    "C_by_rate": {str(lam): med("C_cpu_s_per_1e6", lam) for lam in rates},
                    "sustained_count_by_rate": {str(lam): sum(bool(r["sustained"]) for r in rs
                                                              if r["lambda_target"] == lam) for lam in rates}})
    return out


def parse_cgroup(txt: str) -> dict | None:
    d = {}
    for ln in txt.splitlines():
        p = ln.split()
        if len(p) == 2 and p[0] in ("usage_usec", "cur", "peak") and p[1].isdigit():
            d[p[0]] = int(p[1])
    return d if "usage_usec" in d and "cur" in d else None


def cpu_mem_summary(samples: list[dict], t0: float) -> dict:
    """samples: {wall, c (container name), usage_usec, cur, peak}. -> per container + groups."""
    per = {}
    for c in sorted({s["c"] for s in samples}):
        ss = sorted((s for s in samples if s["c"] == c), key=lambda s: s["wall"])
        before = [s for s in ss if s["wall"] <= t0]
        a = before[-1] if before else ss[0]
        cpu = (ss[-1]["usage_usec"] - a["usage_usec"]) / 1e6
        per[c] = {"cpu_s": cpu, "mem_max_mb": max(s["cur"] for s in ss) / 2**20,
                  "mem_peak_mb": (max(s.get("peak") or 0 for s in ss) / 2**20) or None}
    return per


# ----------------------------------------------------------------------------------------------- docker
def sh(cmd, check=True, timeout=120, **kw):
    r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout, **kw)
    if check and r.returncode:
        raise RuntimeError(f"{cmd} -> {r.returncode}: {r.stderr[-400:]}")
    return r.stdout


def dc(*a, **kw):
    return sh(["docker", "compose", *a], cwd=ROOT, **kw)


def cluster_up(n: int, recreate: bool):
    args = ["up", "-d", "--scale", f"spark-worker={n}"] + (["--force-recreate"] if recreate else [])
    dc(*args, timeout=600)
    t = time.time()
    while time.time() - t < 120:
        try:
            j = json.loads(sh("curl -s localhost:8080/json/", check=False))
            if sum(w["state"] == "ALIVE" for w in j.get("workers", [])) == n:
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("workers did not register")
    dc("exec", "-T", "-u", "root", "spark-driver", "chmod", "777", "/store", check=False)  # named volume is root-owned
    time.sleep(5)  # kafka ready


def cluster_down():
    dc("down", "-v", timeout=300, check=False)


def containers() -> dict[str, list[str]]:
    return {g: dc("ps", "-q", g).split() for g in GROUPS}


def cname(cid: str) -> str:
    return sh(["docker", "inspect", "-f", "{{.Name}}", cid]).strip().lstrip("/")


class Sampler(threading.Thread):
    """Samples cgroup-v2 stats of containers via docker exec every `every` s (falls back to docker stats)."""

    CMD = ("grep usage_usec /sys/fs/cgroup/cpu.stat; echo cur $(cat /sys/fs/cgroup/memory.current); "
           "echo peak $(cat /sys/fs/cgroup/memory.peak 2>/dev/null)")

    def __init__(self, cids: dict[str, str], every: float = 1.0):
        super().__init__(daemon=True)
        self.cids, self.every, self.samples, self.stop_ev, self.errors = cids, every, [], threading.Event(), 0

    def one(self, name, cid):
        t = time.time()
        try:
            txt = sh(["docker", "exec", cid, "sh", "-c", self.CMD], timeout=20)
        except Exception:
            self.errors += 1
            return
        d = parse_cgroup(txt)
        if d:
            self.samples.append({"wall": (t + time.time()) / 2, "c": name, "usage_usec": d["usage_usec"],
                                 "cur": d["cur"], "peak": d.get("peak")})
        else:
            self.errors += 1

    def run(self):
        def loop(name, cid):
            nxt = time.time()
            while not self.stop_ev.is_set():
                self.one(name, cid)
                nxt += self.every
                self.stop_ev.wait(max(0.0, nxt - time.time()))

        ths = [threading.Thread(target=loop, args=x, daemon=True) for x in self.cids.items()]
        [t.start() for t in ths]
        [t.join() for t in ths]

    def stop(self):
        self.stop_ev.set()
        self.join(timeout=30)


def docker_info() -> dict:
    try:
        i = json.loads(sh(["docker", "info", "--format", "{{json .}}"]))
        return {"docker_ncpu": i.get("NCPU"), "docker_mem_bytes": i.get("MemTotal"),
                "docker_version": i.get("ServerVersion"), "docker_os": i.get("OperatingSystem"),
                "docker_kernel": i.get("KernelVersion")}
    except Exception as e:  # pragma: no cover
        return {"docker_error": str(e)}


def therm() -> str:
    """Thermal / CPU speed-limit state before a run (macOS pmset)."""
    try:
        return " | ".join(x.strip() for x in sh("pmset -g therm", check=False, timeout=10).splitlines() if x.strip()
                          and not x.startswith("Note"))
    except Exception:
        return ""


def battery() -> str:
    try:
        return sh("pmset -g batt", check=False).strip()
    except Exception:
        return ""


def clock_offset() -> float:
    """container clock - host clock (s), midpoint-compensated."""
    a = time.time()
    c = float(sh(["docker", "exec", _driver(), "date", "+%s.%N"]))
    b = time.time()
    return c - (a + b) / 2


def _driver() -> str:
    """Current spark-driver container id (resolved every time: containers may have been recreated)."""
    cid = dc("ps", "-q", "spark-driver").strip()
    if not cid:
        raise RuntimeError("spark-driver container not running")
    return cid


# ----------------------------------------------------------------------------------------------- one run
def run_one(cfg: dict, base: pl.DataFrame, meta: dict, N: int, lam: float, rep: int, cids: dict | None = None,
            det: dict | None = None, ref_init: dict | None = None, ybase: np.ndarray | None = None,
            clf=None, sat: dict | None = None) -> dict:
    """One run; on any failure the job, sampler, topic and replay file are cleaned up before re-raising.
    `sat` (dict rho/dur_s/...) selects saturation mode: prefill the topic, then start the job (no producer limit)."""
    ctx: dict = {"sat": sat}
    try:
        return _run_one(cfg, base, meta, N, lam, rep, det, ref_init, ybase, clf, ctx)
    except BaseException as e:
        d = ctx.get("dir")
        if d:
            (d / "failure.txt").write_text(f"{type(e).__name__}: {e}\n")
        if ctx.get("smp"):
            ctx["smp"].stop()
        try:
            sh(["docker", "exec", _driver(), "pkill", "-f", "streaming/job.py"], check=False)
            if ctx.get("topic"):
                dc("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                   "--delete", "--topic", ctx["topic"], check=False)
            shutdown_apps()
        except Exception:
            pass
        if d:
            (d / "replay.parquet").unlink(missing_ok=True)
        raise


def cluster_healthy(n: int) -> bool:
    try:
        j = json.loads(sh("curl -s localhost:8080/json/", check=False, timeout=10))
        return (sum(w["state"] == "ALIVE" for w in j.get("workers", [])) == n and not j.get("activeapps")
                and bool(_driver()) and bool(dc("ps", "-q", "kafka").strip()))
    except Exception:
        return False


def _run_one(cfg, base, meta, N, lam, rep, det, ref_init, ybase, clf, ctx) -> dict:
    if not cluster_healthy(N):
        cluster_up(N, recreate=True)
    cids = containers()  # resolved per run (never cached across cluster recreations)
    name = cfg["name"]
    det = det or {"name": "det", **cfg["detector"]}
    det_fields = det_fields_of(det)
    if ref_init:
        det_fields["ref_init"] = ref_init
    rcfg = {**cfg, "workers_now": N, "rate_now": lam, "repeat_now": rep, "detector_now": det_fields}
    sat = ctx.get("sat")
    run = Run(rcfg, f"bench_{name}_{det['name']}_w{N}_{'sat' if sat else 'l' + str(int(lam))}_r{rep}")
    d = run.dir
    ctx["dir"] = d
    hw = json.loads((d / "hardware.json").read_text())
    hw.update(docker_info())
    hw["battery"] = battery()
    hw["therm"] = therm()
    (d / "hardware.json").write_text(json.dumps(hw, indent=1))
    topic = f"bench_{int(time.time())}_{N}_{int(lam)}_{rep}"
    ctx["topic"] = topic
    parts = int(cfg.get("kafka_partitions", 4))
    dur = float(sat["dur_s"]) if sat else dur_for(cfg, lam)
    cols = feature_columns(cfg["model"])
    t_from = float(cfg["stream"]["t_from"])
    df = base  # density-matched replay slice [t_from, t_from + dur): event time replayed at wall pace (speedup 1)
    pq = d / "replay.parquet"
    df.write_parquet(pq)
    schema_p = d / "schema.json"
    write_schema(df, cols, schema_p)
    run_id = run.id
    jcfg = {"run_id": run_id, "topic": topic, "bootstrap": "kafka:9092", "schema": f"/app/results/runs/{run_id}/schema.json",
            "model": f"/app/{cfg['model']}", "partitions": parts, "trigger_s": cfg.get("trigger_s", 1),
            "max_offsets_per_trigger": (sat.get("max_offsets", 300000) if sat else cfg.get("max_offsets_per_trigger")),
            "lateness": cfg.get("lateness", 2.0),
            "out_dir": "/app/results/runs", "detector": det_fields, "warmup": 2 * N,
            "checkpoint_dir": f"/tmp/ckpt/{run_id}", "store_dir": f"/store/{run_id}",
            "force_send_fraction": det.get("force_send_fraction")}
    (d / "job.yaml").write_text(yaml.safe_dump(jcfg))
    kt = "/opt/kafka/bin/kafka-topics.sh"
    dc("exec", "-T", "kafka", kt, "--bootstrap-server", "kafka:9092", "--create", "--topic", topic,
       "--partitions", str(parts), "--replication-factor", "1")
    off = clock_offset()
    drv = _driver()
    submit = (f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores {2 * N} "
              f"--conf spark.executor.cores=2 --executor-memory 1500m --driver-memory 1g "
              f"/app/streaming/job.py --config /app/results/runs/{run_id}/job.yaml > /app/results/runs/{run_id}/job.log 2>&1")
    procs = int(cfg.get("producer_procs") or max(1, min(4, int(-(-lam // 20000)) + 1)))
    env = {**os.environ, "PYTHONPATH": f"{ROOT / 'src'}:{ROOT}"}
    pace = ["--prefill"] if sat else ["--speedup", "1", "--t-from", str(t_from)]

    def produce_all():
        pr = subprocess.run([sys.executable, "-m", "streaming.producer", "--parquet", str(pq), "--model", cfg["model"],
                             "--topic", topic, "--partitions", str(parts), "--schema-out", str(d / "schema_p.json"),
                             "--log", str(d / "producer.jsonl"), "--procs", str(procs), *pace],
                            capture_output=True, text=True, cwd=ROOT, env=env)
        (d / "producer.out").write_text(pr.stdout + pr.stderr)
        if pr.returncode:
            if ctx.get("smp"):
                ctx["smp"].stop()
            err = [x for x in pr.stderr.splitlines() if x.strip()]
            first = next((x for x in err if "Error" in x and "Traceback" not in x), err[-1] if err else "")
            raise RuntimeError(f"producer failed (see {d}/producer.out): {first[:300]}")
        return json.loads(pr.stdout.strip().splitlines()[-1])

    pres = produce_all() if sat else None  # saturation: the topic is filled while the job is NOT running
    sh(["docker", "exec", "-d", drv, "bash", "-c", submit])
    t = time.time()
    while not (d / "ready").exists():
        if time.time() - t > 180:
            raise RuntimeError("job not ready (see job.log)")
        time.sleep(1)
    names = {}
    for g, ids in cids.items():
        for i, cid in enumerate(ids):
            names[f"{g}#{i}"] = cid
    smp = Sampler(names, float(cfg.get("cgroup_sample_s", 1.0)))
    smp.start()
    ctx["smp"] = smp
    if not sat:
        pres = produce_all()
    t_prod_end = time.time()
    # drain: wait for the job to finish by itself (EOS) up to drain_s, then kill
    t = time.time()
    wait_s = float(sat.get("timeout_s", 1500)) if sat else float(cfg.get("drain_s", 60))
    while not (d / "summary.json").exists() and time.time() - t < wait_s:
        time.sleep(1)
    drained = (d / "summary.json").exists()
    t_job_end = time.time()
    if not drained:
        sh(["docker", "exec", drv, "pkill", "-f", "streaming/job.py"], check=False)
        time.sleep(3)
    smp.stop()
    sh(["docker", "exec", drv, "rm", "-rf", f"/tmp/ckpt/{run_id}", f"/store/{run_id}"], check=False)
    dc("exec", "-T", "kafka", kt, "--bootstrap-server", "kafka:9092", "--delete", "--topic", topic, check=False)
    shutdown_apps()
    # ---------------------------------------------------------------- metrics
    plog = read_jsonl(d / "producer.jsonl")
    batches = read_jsonl(d / "batches.jsonl")
    pw, ps = produced_curve(plog)
    bw, bc = processed_curve(batches, off)
    T0, T1 = pres["t0"], pres["t_end"]
    t_last = max(t_job_end, T1) + 1
    satm: dict = {}
    if sat:  # no lag/latency notion: the whole backlog exists before the job starts
        ls = {"wall": np.array([T0, T1]), "lag": np.zeros(2)}
        slope = float("nan")
        satm = sat_window(batches, off, float(pres["total_sent"]), smp.samples)
        T0 = T1 = (batches[0]["wall"] - off) if batches else T0
    else:
        ls = lag_series(pw, ps, bw, bc, T0, t_last)
        pl.DataFrame({k: v for k, v in ls.items()}).write_csv(d / "lag.csv")
        slope = lag_slope(ls, T0 + (T1 - T0) / 2, T1)
    half = T0 + (T1 - T0) / 2
    proc_at = lambda x: float(np.interp(x, bw, bc, left=0.0)) if len(bw) else 0.0  # noqa: E731
    processed_total = float(bc[-1]) if len(bc) else 0.0
    processed_win = proc_at(T1)
    mu_proc = processed_win / max(T1 - T0, 1e-9)
    mu_steady = (processed_win - proc_at(half)) / max(T1 - half, 1e-9)
    lat, w_win, lateness = {}, float(det_fields.get("w", 5.0)), float(cfg.get("lateness", 2.0))
    wp = d / "windows.csv"
    d1 = d2 = float("nan")
    W = None
    if wp.exists() and wp.stat().st_size:
        W = pl.read_csv(wp)
        final_b = max((b["batch_id"] for b in batches if b.get("eos_seen", 0) >= parts), default=None)
        Wl = W.filter(pl.col("batch_id") < final_b) if (final_b is not None and "batch_id" in W.columns) else W
        Wl = Wl.filter(pl.col("n") > 0)  # closed by the watermark (EOS flush excluded)
        kk = Wl["k"].to_numpy()
        L = window_delays(kk, Wl["wall_time_closed"].to_numpy() - off, T0, t_from, w_win)
        d1, d2 = delay_halves(kk, L, t_from, w_win, dur)
        lat = {} if sat else {"delay_p50": pct(L, 50), "delay_p95": pct(L, 95), "delay_max": float(L.max()) if len(L) else None,
               "delay_windows": int(len(L)), "processing_lag_p50": pct(L, 50) - lateness,
               "processing_lag_p95": pct(L, 95) - lateness, "delay_median_1st_half": d1, "delay_median_2nd_half": d2}
    sus = ({"sustained_slope": None, "sustained_delay": None, "sustained": None} if sat
           else is_sustained(slope, lam, d1, d2))
    cm = cpu_mem_summary(smp.samples, T0)
    grp = lambda g, key: sum(v[key] or 0.0 for c, v in cm.items() if c.startswith(g + "#"))  # noqa: E731
    cpu_drv, cpu_wrk, cpu_mst = grp("spark-driver", "cpu_s"), grp("spark-worker", "cpu_s"), grp("spark-master", "cpu_s")
    cpu_s = cpu_drv + cpu_wrk + cpu_mst
    # memory.peak cannot be reset in Docker Desktop (cgroup mounted read-only) and spans the container's life, so
    # M_peak_mb = sum over spark containers of the max memory.current sample during the run (1 s grid, lower bound).
    mem_key = "mem_max_mb"
    M = sum(grp(g, mem_key) for g in SPARK)
    M_life = sum(grp(g, "mem_peak_mb") for g in SPARK)
    summ = json.loads((d / "summary.json").read_text()) if drained else {}
    f_flow, wsent, alarms, fq, sa = None, None, None, {}, {}
    if W is not None:
        f_flow, wsent = flow_weighted_f(W)
        alarms = int(W["alarm"].cast(pl.Boolean).sum())
        if ybase is not None and clf is not None:  # in-sample for the split model: sanity only, never cite
            pp = proba_chunked(clf, df)
            if det.get("force_send_fraction") is None:  # the forced-routing hook deliberately deviates from the simulator
                sa = sim_agreement(df, pp, W, det_fields, clf.spec.threshold, ybase)
            dd = df.with_columns(pl.Series("p", pp), pl.Series("y", ybase))
            q = flow_quality(dd, W, det_fields.get("w", 5.0), clf.spec.threshold)
            fq = {"sanity_R_flow_insample": q["R_flow"], "sanity_FPR_flow_insample": q["FPR_flow"],
                  "sanity_flows_attack": q["flows_attack"], "sanity_flows_benign": q["flows_benign"]}
    m = {"name": name, "detector": det["name"], "ref_init_updates": (ref_init or {}).get("n_updates"),
         "f_flow": f_flow, "windows_sent_frac": wsent, **sa, **stage_summary(batches),
         "force_send_fraction": det.get("force_send_fraction"), "duration_s": dur, "rho0": meta["rho0"], "k": meta["k"],
         "density_achieved": meta["density_rec_per_s"], "producer_behind_s": pres["behind_max_s"],
         "therm": hw["therm"], "alarms": alarms,
         **fq, "workers": N, "lambda_target": lam, "repeat": rep, "run_id": run_id,
         "lambda_achieved": pres["mean_rate"], "producer_peak_rate_1s": pres["peak_rate_1s"], "producer_procs": procs,
         "records_sent": pres["total_sent"], "mu_processed": satm.get("mu_sat") if sat else mu_proc,
         "mu_processed_2nd_half": None if sat else mu_steady,
         "processed_total": processed_total, "lag_slope": slope, **sus,
         "lag_max": float(ls["lag"].max()), "lag_end_producer": float(np.interp(T1, ls["wall"], ls["lag"])),
         "run_kind": "saturation" if sat else "realtime", **satm,
         "drained": drained, "drain_wait_s": t_job_end - t_prod_end, **lat,
         "cpu_s": cpu_s, "cpu_s_driver": cpu_drv, "cpu_s_workers": cpu_wrk, "cpu_s_master": cpu_mst,
         "cpu_s_kafka": grp("kafka", "cpu_s"), "C_cpu_s_per_1e6": cpu_s / max(processed_total, 1) * 1e6,
         "M_peak_mb": M, "M_basis": "max memory.current sample", "M_peak_mb_cgroup_lifetime": M_life, "M_peak_mb_per_container": {c: v[mem_key] for c, v in cm.items()},
         "windows_closed_total": summ.get("windows"),
         "late_dropped": summ.get("late_dropped"), "cgroup_errors": smp.errors, "clock_offset_s": off,
         "stream_rows": meta["rows"], "battery": hw["battery"].splitlines()[0] if hw["battery"] else ""}
    pl.DataFrame(smp.samples).write_csv(d / "cgroup.csv") if smp.samples else None
    run.save_metrics(m)
    pq.unlink(missing_ok=True)
    return m


def shutdown_apps():
    """Make sure no spark application is left on the master (job killed or finished)."""
    t = time.time()
    while time.time() - t < 30:
        try:
            if not json.loads(sh("curl -s localhost:8080/json/", check=False)).get("activeapps"):
                return
        except Exception:
            return
        time.sleep(2)


# ----------------------------------------------------------------------------------------------- campaign
MU_SAT_GUESS = {1: 65000.0, 2: 90000.0, 4: 110000.0}  # rec/s, only for the wall-time estimate


def rates_for(cfg: dict, N: int) -> list[float]:
    return [float(x) for x in ((cfg.get("rates_by_workers") or {}).get(N, cfg.get("rates", [])))]


def estimate_wall_s(cfg: dict) -> float:
    """Rough campaign wall time: per realtime run ~60 s job start/teardown + producer prep + duration + drain +
    cooldown; per saturation run ~60 s + prefill (rows/80k) + processing (rows/mu guess) + cooldown."""
    dets = len(cfg.get("detectors") or [1])
    drain, cool = float(cfg.get("drain_s", 60)), float(cfg.get("cooldown_s", 30))
    sat, tot = cfg.get("saturation"), 0.0
    for N in cfg["workers"]:
        tot += 90
        for lam in rates_for(cfg, N):
            tot += int(cfg["repeats"]) * dets * (60 + dur_for(cfg, lam) + 0.6 * drain + cool + lam * dur_for(cfg, lam) / 3e5)
        if sat:
            rows = float(sat["rho"]) * float(sat["dur_s"]) * 0.85
            tot += int(sat["repeats"]) * dets * (60 + rows / 80000 + rows / MU_SAT_GUESS.get(N, 25000.0) + 30 + cool)
    return tot


def print_plan(cfg: dict, dets: list[dict]) -> None:
    """Print the campaign plan (runs, per-rate durations, detectors) before starting."""
    reps, sat = int(cfg["repeats"]), cfg.get("saturation")
    n = sum(reps * len(dets) * len(rates_for(cfg, N)) + (int(sat["repeats"]) * len(dets) if sat else 0)
            for N in cfg["workers"])
    rt = {N: [(int(r), int(dur_for(cfg, r))) for r in rates_for(cfg, N)] for N in cfg["workers"]}
    sat_s = f"rho {sat['rho']} x {sat['dur_s']} s event time x{sat['repeats']}" if sat else None
    print(f"PLAN {cfg['name']}: workers={cfg['workers']} realtime (rate, s) per N={rt} saturation={sat_s} "
          f"detectors={[d['name'] for d in dets]} repeats={reps} -> {n} runs, est {estimate_wall_s(cfg) / 3600:.1f} h",
          flush=True)


def proba_chunked(clf, df: pl.DataFrame, n: int = 1_000_000) -> np.ndarray:
    ps = [np.asarray(clf.proba(df.slice(i, n))) for i in range(0, df.height, n)]
    return np.concatenate(ps) if ps else np.zeros(0)


def get_ref_init(cdir: Path, name: str, meta: dict, prefix, det: dict, clf, t_from: float, model: str,
                warm_s: float):
    det_fields = det_fields_of(det)
    key = hashlib.sha1(json.dumps([meta["key"], det_fields, model, warm_s], sort_keys=True).encode()).hexdigest()[:12]
    f = cdir / f"{name}.refinit_{det['name']}.json"
    if f.exists() and json.loads(f.read_text()).get("key") == key:
        return json.loads(f.read_text())["ref_init"]
    ri = compute_ref_init(prefix, det_fields, clf, t_from, warm_s)
    f.write_text(json.dumps({"key": key, "ref_init": ri}))
    return ri


def main(argv=None):
    path = Path((argv or sys.argv[1:])[0])
    cfg = yaml.safe_load(path.read_text())
    name = cfg["name"]
    bat = battery()
    print(bat.splitlines()[0] if bat else "")
    if "Battery Power" in bat:
        print("WARNING: on battery power; plug in for valid performance numbers", flush=True)
    os.chdir(ROOT)
    try:  # a sleeping laptop freezes the Docker VM and kills runs: keep the system awake while we run
        subprocess.Popen(["caffeinate", "-dims", "-w", str(os.getpid())])
    except Exception:
        pass
    assert cfg["stream"].get("match_density", True), "only the density-matched stream is supported (legacy aborted)"
    clf = Classifier.load(ROOT / cfg["model"])  # fail early
    dets = cfg.get("detectors") or [{"name": "det", **cfg["detector"]}]
    warm = bool(cfg.get("warm_start", True))
    warm_s = float(cfg.get("warm_s", 300)) if warm else 0.0
    t_from = float(cfg["stream"]["t_from"])
    for d in dets:  # epoch contract: t_from and the warm prefix are multiples of the epoch
        ep = d.get("epoch", 60.0)
        assert t_from % ep == 0 and warm_s % ep == 0, f"t_from/warm_s must be multiples of epoch {ep}"
    print(f"estimated wall time: {estimate_wall_s(cfg) / 3600:.1f} h (rough)", flush=True)
    print_plan(cfg, dets)
    rates = sorted({float(x) for x in cfg.get("rates", [])} | {float(x) for v in (cfg.get("rates_by_workers") or {}).values()
                                                               for x in v})
    sat = cfg.get("saturation")
    refs, metas = {}, {}
    builds = [(lam, f"{name}", dur_for(cfg, lam), None) for lam in rates]
    if sat:  # saturation stream: density rho of event time, dur_s of event time, prefilled before the job starts
        builds.append((float(sat["rho"]), f"{name}_sat", float(sat["dur_s"]), "sat"))
    for lam, sname, sdur, tag in builds:  # DECLARED synthetic load scaling: density matched to lambda (cached)
        key = tag or lam
        send, meta, prefix = build_matched_stream(cfg["stream"], cfg["model"], sname, lam, sdur, warm_s)
        assert not ({"y", "label"} & set(send.columns))
        metas[key] = meta
        print(f"{'SAT ' if tag else ''}lambda={lam:.0f}: rho0={meta['rho0']:.0f} rec/s, k={meta['k']:.3f}, achieved density "
              f"replay={meta['density_rec_per_s']:.0f} prefix={meta['prefix_density_rec_per_s'] or 0:.0f} rec/s "
              f"({meta['rows']} rows, prefix {meta['prefix_rows']})", flush=True)
        del send
        for d in dets:
            ri = (get_ref_init(ROOT / "data/interim/bench", f"{sname}_l{int(lam)}", meta, prefix, d, clf, t_from,
                               cfg["model"], warm_s) if warm and prefix is not None else None)
            if warm:
                assert ri is not None and ri["n_updates"] >= d.get("warmup_epochs", 5), \
                    f"ref n_updates {ri and ri['n_updates']} < warmup_epochs"
            refs[(d["name"], key)] = ri
            print(f"  ref_init[{d['name']}]: {None if not ri else ri['n_updates']} updates", flush=True)
        del prefix
    rows, table = [], ROOT / "results/tables" / f"bench_{name}.csv"
    table.parent.mkdir(parents=True, exist_ok=True)
    nrep = max(int(cfg["repeats"]), int(sat["repeats"]) if sat else 0)
    try:
        for N in cfg["workers"]:
            cluster_up(N, recreate=True)
            for rep in range(1, nrep + 1):
                N_rates = [float(x) for x in ((cfg.get("rates_by_workers") or {}).get(N, cfg.get("rates", [])))]
                order = [(d, lam, None) for d in dets for lam in N_rates if rep <= int(cfg["repeats"])]
                if sat and rep <= int(sat["repeats"]):
                    order += [(d, float(sat["rho"]), sat) for d in dets]
                np.random.default_rng([int(cfg["stream"].get("seed", 0)), N, rep]).shuffle(order)  # seeded
                print(f"N={N} rep={rep} order: {[(d['name'], 'sat' if sm else int(lam)) for d, lam, sm in order]}",
                      flush=True)
                for det, lam, sm in order:
                    key = "sat" if sm else lam
                    meta = metas[key]
                    sname = f"{name}_sat" if sm else name
                    base = pl.read_parquet(Path(meta["labels_file"]).with_name(f"{sname}_l{int(lam)}.parquet"))
                    ybase = base.select("rid").join(pl.read_parquet(meta["labels_file"]), on="rid",
                                                    how="left")["y"].to_numpy()
                    try:
                        m = run_one(cfg, base, meta, N, lam, rep, None, det, refs[(det["name"], key)], ybase, clf, sm)
                    except Exception as e:
                        print(f"RUN FAILED {det['name']} N={N} lam={lam} sat={bool(sm)} rep={rep}: {e}", flush=True)
                        if not cluster_healthy(N):
                            cluster_up(N, recreate=True)
                        continue
                    rows.append(m)
                    flat = [{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
                            for r in rows]
                    pl.DataFrame(flat, infer_schema_length=None).write_csv(table)
                    if sm:
                        print(f"SAT {det['name']} N={N} rep={rep}: rows={m['records_sent']} mu_sat={m['mu_sat']} "
                              f"C_sat={m['C_sat_cpu_s_per_1e6']} window={m['sat_window_s']}s f_flow={m['f_flow']} "
                              f"M={m['M_peak_mb']:.0f} sim_agreement={m.get('sim_agreement')} "
                              f"drained={m['drained']} therm={m['therm']!r}", flush=True)
                    else:
                        print(f"{det['name']} N={N} lam={lam:.0f} rep={rep}: rho0={m['rho0']:.0f} k={m['k']:.2f} "
                              f"achieved={m['lambda_achieved']:.0f} behind={m['producer_behind_s']:.2f}s "
                              f"mu_proc={m['mu_processed']:.0f} slope={m['lag_slope']:.0f} win={m['delay_windows']} "
                              f"delay p50/p95={m.get('delay_p50')}/{m.get('delay_p95')} f_flow={m['f_flow']} "
                              f"C={m['C_cpu_s_per_1e6']:.1f} M={m['M_peak_mb']:.0f} sustained={m['sustained']} "
                              f"(slope {m['sustained_slope']}, delay {m['sustained_delay']}) "
                              f"sim_agreement={m.get('sim_agreement')}", flush=True)
                    time.sleep(float(cfg.get("cooldown_s", 30)))
    finally:
        cluster_down()
    sat_rows = [r for r in rows if r.get("run_kind") == "saturation"]
    rows = [r for r in rows if r.get("run_kind") != "saturation"]
    if sat_rows:
        pl.DataFrame([{"detector": det, "workers": N, "n": len(g), "mu_sat_median": statistics.median(
            [r["mu_sat"] for r in g if r.get("mu_sat")] or [float("nan")]), "C_sat_median": statistics.median(
            [r["C_sat_cpu_s_per_1e6"] for r in g if r.get("C_sat_cpu_s_per_1e6")] or [float("nan")])}
            for det, N in sorted({(r["detector"], r["workers"]) for r in sat_rows})
            for g in [[r for r in sat_rows if r["detector"] == det and r["workers"] == N]]]) \
            .write_csv(ROOT / "results/tables" / f"bench_{name}_sat.csv")
    if rows:
        mu = summarize_mu(rows)
        pl.DataFrame([{k: (json.dumps(v) if isinstance(v, dict) else v) for k, v in r.items()} for r in mu]) \
            .write_csv(ROOT / "results/tables" / f"bench_{name}_mu.csv")
        print(json.dumps(mu, indent=1))


if __name__ == "__main__":
    main()
