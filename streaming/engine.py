"""Spark-side driver of the shared `Detector`, with exactly the offline simulator's semantics.

`StreamEngine.process(batch_df)` takes a Spark DataFrame with columns `rid`, `t` and the feature columns
(no labels; an optional boolean `is_eos` column marks end-of-stream sentinels). Work per record is O(1):

* ONE Spark job per micro-batch (`mapInPandas` + driver-side `collect`, no shuffle): per-flow statistics
  (`flow_stats`) are reduced to per-window partial sums (additive, accumulated in the driver per window k);
  late rows (window already closed) are dropped and counted; the batch max t is returned.
* two_stage / inverted: the rows of the batch are also appended to a per-window Parquet store
  (`<store>/k=<k>/*.parquet`, written by the tasks themselves), read ONLY when the window closes AND the detector
  sends it to the classifier, and deleted on close.
* classify_all ("classify_only" baseline): the same job also classifies every record as it arrives (one fused
  pass, per-window counts of predicted attacks + sums over predicted-benign); nothing is stored.
* filter_only: statistics pass only (no store, no classifier).

Windows close by the watermark rule (max_t_seen >= (k+1)*w + lateness; everything on `final=True`) and the
Detector is driven epoch by epoch over the closed windows (decide for the epoch, classify, close). It does not
depend on Kafka.

`force_send_fraction` (test hook for the RQ1 cost-model validation): in two_stage, windows are sent to the
classifier iff hash(k) < f (deterministic), regardless of the filter.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import time

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from ddos.classifier import Classifier
from ddos.features import SOURCE_COLS, STAT_NAMES, WINDOW_STATS, flow_stats, window_vector
from ddos.filter import Detector, DetectorConfig

S_COLS = [f"s_{n}" for n in STAT_NAMES]
P_COLS = [f"p_{n}" for n in STAT_NAMES]  # sums over predicted-benign flows
KIND_WIN, KIND_LATE, KIND_EOS = 0, 1, 2
ING_SCHEMA = StructType(
    [StructField("kind", LongType()), StructField("k", LongType()), StructField("n", LongType()),
     StructField("tmax", DoubleType()), StructField("npred", LongType()), StructField("n_pb", LongType()),
     StructField("t_stats", DoubleType()), StructField("t_write", DoubleType()), StructField("t_cls", DoubleType())]
    + [StructField(c, DoubleType()) for c in S_COLS] + [StructField(c, DoubleType()) for c in P_COLS])
CLS_SCHEMA = StructType([StructField("k", LongType()), StructField("npred", LongType()),
                         StructField("n_pb", LongType())] + [StructField(c, DoubleType()) for c in S_COLS])
PRED_SCHEMA = StructType([StructField("k", LongType()), StructField("rid", LongType()),
                          StructField("pred", LongType())] + [StructField(c, DoubleType()) for c in S_COLS])


def _stats_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    S = flow_stats({c: pdf[c].to_numpy() for c in SOURCE_COLS})
    out = pd.DataFrame(S, columns=S_COLS)
    out.insert(0, "k", pdf["k"].to_numpy())
    return out


def force_send(k: int, f: float) -> bool:
    """Deterministic pseudo-random subset of windows of fraction f (hash of k)."""
    return ((int(k) * 2654435761) % 4294967296) / 4294967296.0 < f


def _make_ingest_fn(w: float, next_k: int | None, bid: int, store: str | None, bc, thr: float, fused: bool):
    """mapInPandas function of the single per-batch job. Closure-only (no engine/self captured)."""
    lo = -(2**62) if next_k is None else int(next_k)

    def fn(it):
        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyspark import TaskContext
        pid = TaskContext.get().partitionId() if TaskContext.get() else 0
        cnt = 0
        for pdf in it:
            t_a = time.time()
            rows = []
            if "is_eos" in pdf.columns:
                eos = pdf["is_eos"].to_numpy().astype(bool)
                if eos.any():
                    rows.append({"kind": KIND_EOS, "k": 0, "n": int(eos.sum()), "tmax": -np.inf})
                pdf = pdf[~eos].drop(columns=["is_eos"])
            if len(pdf):
                t = pdf["t"].to_numpy()
                k = np.floor(t / w).astype(np.int64)
                late = k < lo
                if late.any():
                    rows.append({"kind": KIND_LATE, "k": 0, "n": int(late.sum()), "tmax": float(t[late].max())})
                    pdf, k = pdf[~late], k[~late]
                if len(pdf):
                    pdf = pdf.assign(k=k)
                    s = _stats_pdf(pdf)
                    t_s = time.time()
                    if fused:
                        pred = np.asarray(bc.value.proba(pdf)) >= thr
                        a = s.copy()
                        a[S_COLS] = a[S_COLS].to_numpy() * (~pred)[:, None]
                        a.columns = ["k"] + P_COLS
                        a["npred"] = pred.astype(np.int64)
                        a["n_pb"] = (~pred).astype(np.int64)
                        gp = a.groupby("k", sort=False)[["npred", "n_pb"] + P_COLS].sum()
                    t_c = time.time()
                    g = s.groupby("k", sort=False)
                    sums = g[S_COLS].sum()
                    n = g.size()
                    tmax = pdf.groupby("k", sort=False)["t"].max()
                    if store is not None:
                        for kk, sub in pdf.groupby("k", sort=False):
                            d = os.path.join(store, f"k={int(kk)}")
                            os.makedirs(d, exist_ok=True)
                            pq.write_table(pa.Table.from_pandas(sub.reset_index(drop=True), preserve_index=False),
                                           os.path.join(d, f"b{bid}_p{pid}_{cnt}.parquet"), compression="lz4")
                    t_w = time.time()
                    for j, kk in enumerate(sums.index):
                        r = {"kind": KIND_WIN, "k": int(kk), "n": int(n[kk]), "tmax": float(tmax[kk])}
                        r.update(zip(S_COLS, sums.loc[kk].to_numpy(), strict=True))
                        if fused:
                            r["npred"], r["n_pb"] = int(gp.loc[kk, "npred"]), int(gp.loc[kk, "n_pb"])
                            r.update(zip(P_COLS, gp.loc[kk, P_COLS].to_numpy(), strict=True))
                        if j == 0:
                            r.update(t_stats=t_s - t_a, t_write=t_w - t_c, t_cls=t_c - t_s)
                        rows.append(r)
                    cnt += 1
            if rows:
                out = pd.DataFrame(rows)
                for c in ING_SCHEMA.names:
                    if c not in out.columns:
                        out[c] = 0.0
                yield out.fillna(0.0)[ING_SCHEMA.names]

    return fn


class StreamEngine:
    def __init__(self, spark: SparkSession, clf: Classifier, cfg: DetectorConfig, lateness: float = 2.0,
                 writer=None, save_preds_dir: str | None = None, store_dir: str | None = None,
                 force_send_fraction: float | None = None):
        self.spark, self.clf, self.cfg, self.lateness = spark, clf, cfg, lateness
        self.det = Detector(cfg, all_stats=WINDOW_STATS)
        self.w = cfg.w
        self.bc = spark.sparkContext.broadcast(clf)
        self.thr = clf.spec.threshold
        self.fused = cfg.mode == "classify_all"
        self.stores = cfg.mode in ("two_stage", "inverted")
        self.force_f = force_send_fraction
        if force_send_fraction is not None:
            assert self.stores, "force_send_fraction only applies to two_stage"
            self.det.needs_classifier = lambda k=None: force_send(self.det._last_decided if k is None else k,
                                                                  force_send_fraction)
        self.store = None
        if self.stores:
            self.store = store_dir or tempfile.mkdtemp(prefix="ddos_store_")
            os.makedirs(self.store, exist_ok=True)
        self.sums: dict[int, tuple] = {}  # k -> [n, sums, npred, n_pb, pbsums]
        self.next_k: int | None = None  # first window not yet closed
        self.kmax: int | None = None  # highest window with an accepted row
        self.max_t = -np.inf
        self.late_dropped = 0
        self.eos_seen = 0
        self.batch_id = 0
        self.writer = writer  # callable(list[dict])
        self.save_preds_dir = save_preds_dir
        self.rows: list[dict] = []
        self.log: list[dict] = []
        self._pred_part = 0
        self._tm: dict = {}

    # --------------------------------------------------------------------------------------
    def _ingest(self, batch: DataFrame, bid: int) -> int:
        fn = _make_ingest_fn(self.w, self.next_k, bid, self.store, self.bc, self.thr, self.fused)
        res = batch.mapInPandas(fn, ING_SCHEMA).collect()
        n_in = 0
        tm = {"task_stats_s": 0.0, "task_write_s": 0.0, "task_cls_s": 0.0}
        kmin = None
        for r in res:
            kind = int(r["kind"])
            tm["task_stats_s"] += r["t_stats"]
            tm["task_write_s"] += r["t_write"]
            tm["task_cls_s"] += r["t_cls"]
            if kind == KIND_EOS:
                self.eos_seen += int(r["n"])
                continue
            n_in += int(r["n"])
            self.max_t = max(self.max_t, float(r["tmax"]))
            if kind == KIND_LATE:
                self.late_dropped += int(r["n"])
                continue
            k = int(r["k"])
            kmin = k if kmin is None else min(kmin, k)
            self.kmax = k if self.kmax is None else max(self.kmax, k)
            cur = self.sums.get(k)
            part = (int(r["n"]), np.array([r[c] for c in S_COLS]), int(r["npred"]), int(r["n_pb"]),
                    np.array([r[c] for c in P_COLS]))
            self.sums[k] = part if cur is None else tuple(a + b for a, b in zip(cur, part, strict=True))
        if self.next_k is None and kmin is not None:
            self.next_k = kmin
        self._tm.update(tm)
        return n_in

    def _classify_store(self, ks: list[int]) -> dict[int, tuple]:
        """One job over the stored flows of windows `ks` -> {k: (npred, n_pb, sums over pred==False)}."""
        bc, thr, save = self.bc, self.thr, self.save_preds_dir is not None
        paths = []
        for k in ks:
            d = os.path.join(self.store, f"k={k}")
            if os.path.isdir(d):
                paths += [os.path.join(d, f) for f in sorted(os.listdir(d)) if f.endswith(".parquet")]
        if not paths:
            return {}

        def per_flow(it):
            import pyarrow.parquet as pq
            ps = list(it)
            if not ps:
                return None
            files = [p for pdf in ps for p in pdf["path"]]
            if not files:
                return None
            pdf = pd.concat([pq.ParquetFile(f).read().to_pandas() for f in files], ignore_index=True)
            pred = np.asarray(bc.value.proba(pdf)) >= thr
            s = _stats_pdf(pdf)
            s["rid"] = pdf["rid"].to_numpy()
            s["pred"] = pred.astype(np.int64)
            return s

        def agg_fn(it):
            s = per_flow(it)
            if s is None:
                return
            pred = s["pred"].to_numpy().astype(bool)
            a = s[["k"] + S_COLS].copy()
            a[S_COLS] = a[S_COLS].to_numpy() * (~pred)[:, None]
            a["npred"] = pred.astype(np.int64)
            a["n_pb"] = (~pred).astype(np.int64)
            r = a.groupby("k", sort=False)[["npred", "n_pb"] + S_COLS].sum().reset_index()
            yield r[["k", "npred", "n_pb"] + S_COLS]

        def flow_fn(it):
            s = per_flow(it)
            if s is not None:
                yield s[["k", "rid", "pred"] + S_COLS]

        P = max(1, min(len(paths), int(self.spark.sparkContext.defaultParallelism)))
        pdf_paths = self.spark.createDataFrame(pd.DataFrame({"path": paths})).repartition(P)
        if save:
            pf = pdf_paths.mapInPandas(flow_fn, PRED_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)
            pf.select("k", "rid", "pred").write.mode("append").parquet(
                f"{self.save_preds_dir}/part_{self._pred_part:06d}")
            self._pred_part += 1
            res = pf.select("k", F.col("pred").alias("npred"), (1 - F.col("pred")).alias("n_pb"),
                            *[F.when(F.col("pred") == 0, F.col(c)).otherwise(0.0).alias(c) for c in S_COLS]) \
                .groupBy("k").sum().collect()
            pf.unpersist()
            rows = [(int(r["k"]), int(r["sum(npred)"]), int(r["sum(n_pb)"]),
                     np.array([r[f"sum({c})"] for c in S_COLS], dtype=np.float64)) for r in res]
        else:
            res = pdf_paths.mapInPandas(agg_fn, CLS_SCHEMA).collect()
            acc: dict[int, list] = {}
            for r in res:
                a = acc.setdefault(int(r["k"]), [0, 0, np.zeros(len(S_COLS))])
                a[0] += int(r["npred"])
                a[1] += int(r["n_pb"])
                a[2] = a[2] + np.array([r[c] for c in S_COLS])
            rows = [(k, v[0], v[1], v[2]) for k, v in acc.items()]
        return {k: (a, b, c) for k, a, b, c in rows}

    # --------------------------------------------------------------------------------------
    def process(self, batch: DataFrame, final: bool = False, batch_id: int | None = None,
                eos_target: int | None = None) -> list[dict]:
        t_start = time.time()
        bid = self.batch_id if batch_id is None else batch_id
        self.batch_id = bid + 1
        w = self.w
        self._tm = {}
        n_in = self._ingest(batch, bid)
        t_ing = time.time()
        if eos_target is not None and self.eos_seen >= eos_target:
            final = True
        rows, n_cls, n_closed = [], 0, 0
        if self.kmax is not None and self.next_k is not None:
            if final:
                last = self.kmax
            elif np.isfinite(self.max_t):
                # closed iff max_t >= (k+1)*w + lateness; tiny epsilon-free integer-safe computation
                last = int(np.floor((self.max_t - self.lateness) / w - 1e-12)) - 1
                while (last + 1) * w + self.lateness <= self.max_t:
                    last += 1
                while last >= self.next_k and (last + 1) * w + self.lateness > self.max_t:
                    last -= 1
            else:
                last = None
            if last is not None and last >= self.next_k:
                rows, n_cls = self._close(self.next_k, last, bid)
                n_closed = last - self.next_k + 1
                self.next_k = last + 1
        for r in rows:
            r["batch_id"] = bid
        self.rows += rows
        if self.writer and rows:
            self.writer(rows)
        now = time.time()
        stages = {"ingest": t_ing - t_start, "close": now - t_ing, **self._tm}
        self.log.append({"batch_id": bid, "rows_in": n_in, "rows_classified": n_cls,
                         "windows_closed": n_closed, "duration_s": now - t_start,
                         "late_dropped": self.late_dropped, "eos_seen": self.eos_seen, "stages": stages})
        return rows

    def _close(self, k0: int, k1: int, bid: int):
        w, cfg, det = self.w, self.cfg, self.det
        zero = (0, np.zeros(len(S_COLS)), 0, 0, np.zeros(len(S_COLS)))
        ks = list(range(k0, k1 + 1))
        sums = {k: self.sums.pop(k, zero) for k in ks}
        x_all = {k: window_vector(sums[k][0], sums[k][1], w, cfg.min_n) for k in ks}
        out, n_cls = [], 0
        t_det = t_cls = 0.0
        i = 0
        while i < len(ks):
            e = ks[i] // det.wpe
            j = i
            while j < len(ks) and ks[j] // det.wpe == e:
                j += 1
            grp = ks[i:j]
            t_a = time.time()
            for k in grp:
                det.decide(k, x_all[k])
            send = [k for k in grp if det.needs_classifier(k)]
            t_b = time.time()
            if send and self.fused:
                cls = {k: (sums[k][2], sums[k][3], sums[k][4]) for k in send}
            elif send and self.stores:
                cls = self._classify_store(send)
            else:
                cls = {}
            t_c = time.time()
            n_cls += sum(sums[k][0] for k in send)
            for k in grp:
                n = sums[k][0]
                sent = k in send
                npred, npb, spb = cls.get(k, (0, 0, np.zeros(len(S_COLS)))) if sent else (0, n, None)
                xs = window_vector(npb, spb, w, cfg.min_n) if sent else None
                d = det.close(k, npred if sent else None, xs, x_all[k])
                d.update(n=n, npred=npred, n_pb=npb, wall_time_closed=time.time())
                out.append(d)
            t_det += (t_b - t_a) + (time.time() - t_c)
            t_cls += t_c - t_b
            i = j
        if self.stores:
            t_d = time.time()
            for k in ks:
                shutil.rmtree(os.path.join(self.store, f"k={k}"), ignore_errors=True)
            self._tm["cleanup"] = self._tm.get("cleanup", 0.0) + time.time() - t_d
        self._tm["detector"] = self._tm.get("detector", 0.0) + t_det
        self._tm["classify_job"] = self._tm.get("classify_job", 0.0) + t_cls
        return out, n_cls
