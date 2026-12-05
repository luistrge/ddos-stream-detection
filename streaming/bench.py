"""RQ2 benchmark harness: mu (max sustainable rate), D (latency), M (memory), C (CPU/1e6 records) of the
Kafka + Spark detector as the producer rate and the number of workers grow.

    uv run python -m streaming.bench experiments/configs/p5_bench_smoke.yaml      (or: make bench CONFIG=...)

Config keys: name; stream{day,t_from,t_to,scenario,replicas,jitter,seed}; detector{DetectorConfig fields};
model; lateness; workers [N]; rates [lambda]; duration_s; repeats; cooldown_s; drain_s; kafka_partitions;
max_offsets_per_trigger; trigger_s; producer_procs; cgroup_sample_s. Cores per worker are fixed by
docker-compose (2). Labels are never sent: the replay file has only rid, t and feature columns; rid -> y is kept
in a separate offline file.

Declared synthetic load scaling: `replicas` k copies of the scenario stream (copy c>=1 time-jittered by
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
SUSTAIN_FRAC = 0.02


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


def compute_ref_init(prefix: pl.DataFrame, det_cfg: dict, clf, t_from: float, warm_s: float) -> dict:
    """Run the offline simulator's detector over the prefix windows (same scenario stream, config and classifier)
    and return the reference state at the last epoch boundary <= t_from (t_from must be epoch aligned)."""
    from ddos.features import WINDOW_STATS
    from ddos.filter import DetectorConfig
    from sim.simulator import aggregate_windows, run_detector

    cfg = DetectorConfig(**{k: v for k, v in det_cfg.items() if k != "ref_init"})
    assert abs(t_from / cfg.epoch - round(t_from / cfg.epoch)) < 1e-9, "t_from must be a multiple of the epoch"
    d = prefix.with_columns(pl.Series("p", clf.proba(prefix)))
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


def summarize_mu(rows: list[dict]) -> list[dict]:
    """Per worker count: mu = highest rate sustained in the median of repeats; plus per-repeat mu spread."""
    out = []
    for det, N in sorted({(r.get("detector", "det"), r["workers"]) for r in rows}):
        rs = [r for r in rows if r["workers"] == N and r.get("detector", "det") == det]
        rates = sorted({r["lambda_target"] for r in rs})
        med_ok = [lam for lam in rates
                  if statistics.median([r["lag_slope"] for r in rs if r["lambda_target"] == lam])
                  < SUSTAIN_FRAC * lam]
        per_rep = []
        for rep in sorted({r["repeat"] for r in rs}):
            ok = [r["lambda_target"] for r in rs if r["repeat"] == rep and r["sustained"]]
            per_rep.append(max(ok) if ok else 0.0)
        out.append({"detector": det, "workers": N, "mu_median_of_repeats": max(med_ok) if med_ok else 0.0,
                    "mu_rep_median": statistics.median(per_rep), "mu_rep_min": min(per_rep),
                    "mu_rep_max": max(per_rep), "n_repeats": len(per_rep),
                    "mu_processed_max_median": max(statistics.median(
                        [r["mu_processed"] for r in rs if r["lambda_target"] == lam]) for lam in rates)})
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
            clf=None) -> dict:
    """One run; on any failure the job, sampler, topic and replay file are cleaned up before re-raising."""
    ctx: dict = {}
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
    det_fields = {k: v for k, v in det.items() if k != "name"}
    if ref_init:
        det_fields["ref_init"] = ref_init
    rcfg = {**cfg, "workers_now": N, "rate_now": lam, "repeat_now": rep, "detector_now": det_fields}
    run = Run(rcfg, f"bench_{name}_{det['name']}_w{N}_l{int(lam)}_r{rep}")
    d = run.dir
    ctx["dir"] = d
    hw = json.loads((d / "hardware.json").read_text())
    hw.update(docker_info())
    hw["battery"] = battery()
    (d / "hardware.json").write_text(json.dumps(hw, indent=1))
    topic = f"bench_{int(time.time())}_{N}_{int(lam)}_{rep}"
    ctx["topic"] = topic
    parts = int(cfg.get("kafka_partitions", 4))
    dur = float(cfg["duration_s"])
    n = int(lam * dur)
    cols = feature_columns(cfg["model"])
    df = tile_stream(base, n)
    tarr = df["t"].to_numpy()
    pq = d / "replay.parquet"
    df.write_parquet(pq)
    schema_p = d / "schema.json"
    write_schema(df, cols, schema_p)
    run_id = run.id
    jcfg = {"run_id": run_id, "topic": topic, "bootstrap": "kafka:9092", "schema": f"/app/results/runs/{run_id}/schema.json",
            "model": f"/app/{cfg['model']}", "partitions": parts, "trigger_s": cfg.get("trigger_s", 1),
            "max_offsets_per_trigger": cfg.get("max_offsets_per_trigger"), "lateness": cfg.get("lateness", 2.0),
            "out_dir": "/app/results/runs", "detector": det_fields, "warmup": 2 * N,
            "checkpoint_dir": f"/tmp/ckpt/{run_id}"}
    (d / "job.yaml").write_text(yaml.safe_dump(jcfg))
    kt = "/opt/kafka/bin/kafka-topics.sh"
    dc("exec", "-T", "kafka", kt, "--bootstrap-server", "kafka:9092", "--create", "--topic", topic,
       "--partitions", str(parts), "--replication-factor", "1")
    off = clock_offset()
    drv = _driver()
    submit = (f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores {2 * N} "
              f"--conf spark.executor.cores=2 --executor-memory 1500m --driver-memory 1g "
              f"/app/streaming/job.py --config /app/results/runs/{run_id}/job.yaml > /app/results/runs/{run_id}/job.log 2>&1")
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
    procs = int(cfg.get("producer_procs") or max(1, min(4, int(-(-lam // 20000)) + 1)))
    env = {**os.environ, "PYTHONPATH": f"{ROOT / 'src'}:{ROOT}"}
    pr = subprocess.run([sys.executable, "-m", "streaming.producer", "--parquet", str(pq), "--model", cfg["model"],
                         "--topic", topic, "--partitions", str(parts), "--schema-out", str(d / "schema_p.json"),
                         "--log", str(d / "producer.jsonl"), "--procs", str(procs), "--rate", str(lam)],
                        capture_output=True, text=True, cwd=ROOT, env=env)
    (d / "producer.out").write_text(pr.stdout + pr.stderr)
    if pr.returncode:
        smp.stop()
        err = [x for x in pr.stderr.splitlines() if x.strip()]
        first = next((x for x in err if "Error" in x and "Traceback" not in x), err[-1] if err else "")
        raise RuntimeError(f"producer failed (see {d}/producer.out): {first[:300]}")
    pres = json.loads(pr.stdout.strip().splitlines()[-1])
    t_prod_end = time.time()
    # drain: wait for the job to finish by itself (EOS) up to drain_s, then kill
    t = time.time()
    while not (d / "summary.json").exists() and time.time() - t < float(cfg.get("drain_s", 60)):
        time.sleep(1)
    drained = (d / "summary.json").exists()
    t_job_end = time.time()
    if not drained:
        sh(["docker", "exec", drv, "pkill", "-f", "streaming/job.py"], check=False)
        time.sleep(3)
    smp.stop()
    sh(["docker", "exec", drv, "rm", "-rf", f"/tmp/ckpt/{run_id}"], check=False)
    dc("exec", "-T", "kafka", kt, "--bootstrap-server", "kafka:9092", "--delete", "--topic", topic, check=False)
    shutdown_apps()
    # ---------------------------------------------------------------- metrics
    plog = read_jsonl(d / "producer.jsonl")
    batches = read_jsonl(d / "batches.jsonl")
    pw, ps = produced_curve(plog)
    bw, bc = processed_curve(batches, off)
    T0, T1 = pres["t0"], pres["t_end"]
    t_last = max(t_job_end, T1) + 1
    ls = lag_series(pw, ps, bw, bc, T0, t_last)
    pl.DataFrame({k: v for k, v in ls.items()}).write_csv(d / "lag.csv")
    half = T0 + (T1 - T0) / 2
    slope = lag_slope(ls, half, T1)
    proc_at = lambda x: float(np.interp(x, bw, bc, left=0.0)) if len(bw) else 0.0  # noqa: E731
    processed_total = float(bc[-1]) if len(bc) else 0.0
    processed_win = proc_at(T1)
    mu_proc = processed_win / max(T1 - T0, 1e-9)
    mu_steady = (processed_win - proc_at(half)) / max(T1 - half, 1e-9)
    lat = {}
    wp = d / "windows.csv"
    if wp.exists() and wp.stat().st_size:
        W = pl.read_csv(wp)
        final_b = max((b["batch_id"] for b in batches if b.get("eos_seen", 0) >= parts), default=None)
        if final_b is not None and "batch_id" in W.columns:
            Wl = W.filter(pl.col("batch_id") < final_b)
        else:
            Wl = W
        L = window_latencies(Wl["k"].to_numpy(), Wl["wall_time_closed"].to_numpy() - off, Wl["n"].to_numpy(),
                             tarr, det_fields.get("w", 5.0), pw, ps)
        lat = {"latency_p50": pct(L, 50), "latency_p95": pct(L, 95), "latency_max": float(L.max()) if len(L) else None,
               "latency_windows": int(len(L))}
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
    rin, rcl = sum(b["rows_in"] for b in batches), sum(b["rows_classified"] for b in batches)
    wsent, alarms, fq = None, None, {}
    if wp.exists() and wp.stat().st_size:
        W = pl.read_csv(wp)
        wsent, alarms = float(W["sent"].cast(pl.Boolean).mean()), int(W["alarm"].cast(pl.Boolean).sum())
        if ybase is not None and clf is not None:
            dd = df.with_columns(pl.Series("p", clf.proba(df)), pl.Series("y", np.resize(ybase, df.height)))
            fq = flow_quality(dd, W, det_fields.get("w", 5.0), clf.spec.threshold)
    m = {"name": name, "detector": det["name"], "ref_init": ref_init, "windows_sent_frac": wsent, "alarms": alarms,
         **fq, "workers": N, "lambda_target": lam, "repeat": rep, "run_id": run_id,
         "lambda_achieved": pres["mean_rate"], "producer_peak_rate_1s": pres["peak_rate_1s"], "producer_procs": procs,
         "records_sent": pres["total_sent"], "mu_processed": mu_proc, "mu_processed_2nd_half": mu_steady,
         "processed_total": processed_total, "lag_slope": slope, "sustained": bool(slope < SUSTAIN_FRAC * lam),
         "lag_max": float(ls["lag"].max()), "lag_end_producer": float(np.interp(T1, ls["wall"], ls["lag"])),
         "drained": drained, "drain_wait_s": t_job_end - t_prod_end, **lat,
         "cpu_s": cpu_s, "cpu_s_driver": cpu_drv, "cpu_s_workers": cpu_wrk, "cpu_s_master": cpu_mst,
         "cpu_s_kafka": grp("kafka", "cpu_s"), "C_cpu_s_per_1e6": cpu_s / max(processed_total, 1) * 1e6,
         "M_peak_mb": M, "M_basis": "max memory.current sample", "M_peak_mb_cgroup_lifetime": M_life, "M_peak_mb_per_container": {c: v[mem_key] for c, v in cm.items()},
         "f_sent": rcl / rin if rin else float("nan"), "windows_closed": summ.get("windows"),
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
def estimate_wall_s(cfg: dict, n_runs_per_n: int | None = None) -> float:
    """Rough campaign wall time: per run ~45 s job start/teardown + producer prep + duration + drain + cooldown."""
    dets = len(cfg.get("detectors") or [1])
    dur, drain, cool = float(cfg["duration_s"]), float(cfg.get("drain_s", 60)), float(cfg.get("cooldown_s", 30))
    per = [45 + dur + 0.6 * drain + cool + lam * dur / 3e5 for lam in cfg["rates"]]
    return len(cfg["workers"]) * (90 + int(cfg["repeats"]) * dets * sum(per))


def get_ref_init(cdir: Path, name: str, meta: dict, prefix, det: dict, clf, t_from: float, model: str,
                warm_s: float):
    det_fields = {k: v for k, v in det.items() if k != "name"}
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
    clf = Classifier.load(ROOT / cfg["model"])  # fail early
    dets = cfg.get("detectors") or [{"name": "det", **cfg["detector"]}]
    warm = bool(cfg.get("warm_start", True))
    warm_s = float(cfg.get("warm_s", 600)) if warm else 0.0
    t_from = float(cfg["stream"]["t_from"])
    for d in dets:  # epoch contract: t_from and the warm prefix are multiples of the epoch
        ep = d.get("epoch", 60.0)
        assert t_from % ep == 0 and warm_s % ep == 0, f"t_from/warm_s must be multiples of epoch {ep}"
    print(f"estimated wall time: {estimate_wall_s(cfg) / 3600:.1f} h (rough)", flush=True)
    base, meta, prefix = build_base_stream(cfg["stream"], cfg["model"], name, warm_s)
    assert not ({"y", "label"} & set(base.columns))
    ybase = base.select("rid").join(pl.read_parquet(meta["labels_file"]), on="rid", how="left")["y"].to_numpy()
    print(f"replay stream: {meta['rows']} rows (prefix {meta['prefix_rows']}), t=[{meta['t_min']:.0f},"
          f"{meta['t_max']:.0f}] density={meta['density_rec_per_s']:.0f} rec/s scenario={meta['scenario']}", flush=True)
    refs = {}
    for d in dets:
        refs[d["name"]] = (get_ref_init(ROOT / "data/interim/bench", name, meta, prefix, d, clf, t_from,
                                        cfg["model"], warm_s) if warm and prefix is not None else None)
        print(f"ref_init[{d['name']}]: {None if not refs[d['name']] else refs[d['name']]['n_updates']} updates",
              flush=True)
    del prefix
    rows, table = [], ROOT / "results/tables" / f"bench_{name}.csv"
    table.parent.mkdir(parents=True, exist_ok=True)
    try:
        for N in cfg["workers"]:
            cluster_up(N, recreate=True)
            for rep in range(1, int(cfg["repeats"]) + 1):
                for det in dets:
                    for lam in cfg["rates"]:
                        try:
                            m = run_one(cfg, base, meta, N, float(lam), rep, None, det, refs[det["name"]], ybase, clf)
                        except Exception as e:
                            print(f"RUN FAILED {det['name']} N={N} lam={lam} rep={rep}: {e}", flush=True)
                            if not cluster_healthy(N):
                                cluster_up(N, recreate=True)
                            continue
                        rows.append(m)
                        flat = [{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
                                for r in rows]
                        pl.DataFrame(flat, infer_schema_length=None).write_csv(table)
                        print(f"{det['name']} N={N} lam={lam} rep={rep}: mu={m['mu_processed']:.0f} "
                              f"slope={m['lag_slope']:.1f} sustained={m['sustained']} p50={m.get('latency_p50')} "
                              f"C={m['C_cpu_s_per_1e6']:.1f} f_sent={m['f_sent']:.3f}", flush=True)
                        time.sleep(float(cfg.get("cooldown_s", 30)))
    finally:
        cluster_down()
    if rows:
        mu = summarize_mu(rows)
        pl.DataFrame(mu).write_csv(ROOT / "results/tables" / f"bench_{name}_mu.csv")
        print(json.dumps(mu, indent=1))


if __name__ == "__main__":
    main()
