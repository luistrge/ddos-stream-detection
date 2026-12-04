"""Spark-side driver of the shared `Detector`, with exactly the offline simulator's semantics.

`StreamEngine.process(batch_df)` takes a Spark DataFrame with columns `rid`, `t` and the feature columns
(no labels), keeps the flows of not-yet-closed windows in a `pending` DataFrame, closes windows by the
watermark rule (max_t_seen >= (k+1)*w + lateness; everything on `final=True`), and drives the Detector
epoch by epoch over the closed windows. It does not depend on Kafka.
"""

from __future__ import annotations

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
SUM_SCHEMA = StructType([StructField("k", LongType()), StructField("n", LongType())]
                        + [StructField(c, DoubleType()) for c in S_COLS])
CLS_SCHEMA = StructType([StructField("k", LongType()), StructField("npred", LongType()),
                         StructField("n_pb", LongType())] + [StructField(c, DoubleType()) for c in S_COLS])
PRED_SCHEMA = StructType([StructField("k", LongType()), StructField("rid", LongType()),
                          StructField("pred", LongType())] + [StructField(c, DoubleType()) for c in S_COLS])


def _stats_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    S = flow_stats({c: pdf[c].to_numpy() for c in SOURCE_COLS})
    out = pd.DataFrame(S, columns=S_COLS)
    out.insert(0, "k", pdf["k"].to_numpy())
    return out


def _sum_fn(it):
    for pdf in it:
        if len(pdf) == 0:
            continue
        s = _stats_pdf(pdf)
        g = s.groupby("k", sort=False)
        r = g[S_COLS].sum()
        r.insert(0, "n", g.size())
        yield r.reset_index()[["k", "n"] + S_COLS]


class StreamEngine:
    def __init__(self, spark: SparkSession, clf: Classifier, cfg: DetectorConfig, lateness: float = 2.0,
                 writer=None, save_preds_dir: str | None = None):
        self.spark, self.clf, self.cfg, self.lateness = spark, clf, cfg, lateness
        self.det = Detector(cfg, all_stats=WINDOW_STATS)
        self.w = cfg.w
        self.bc = spark.sparkContext.broadcast(clf)
        self.thr = clf.spec.threshold
        self.pending: DataFrame | None = None
        self.next_k: int | None = None  # first window not yet closed
        self.max_t = -np.inf
        self.late_dropped = 0
        self.batch_id = 0
        self.writer = writer  # callable(list[dict])
        self.save_preds_dir = save_preds_dir
        self.rows: list[dict] = []
        self.log: list[dict] = []
        self._pred_part = 0

    # --------------------------------------------------------------------------------------
    def _classify(self, closed: DataFrame, ks: list[int]) -> dict[int, tuple]:
        """One job over the flows of windows `ks` -> {k: (npred, n_pb, sums over pred==False)}."""
        bc, thr, save = self.bc, self.thr, self.save_preds_dir is not None

        def per_flow(pdf):
            pred = bc.value.proba(pdf) >= thr
            s = _stats_pdf(pdf)
            s["rid"] = pdf["rid"].to_numpy()
            s["pred"] = pred.astype(np.int64)
            return s

        def agg(s):
            pred = s["pred"].to_numpy().astype(bool)
            a = s[["k"] + S_COLS].copy()
            a[S_COLS] = a[S_COLS].to_numpy() * (~pred)[:, None]
            a["npred"] = pred.astype(np.int64)
            a["n_pb"] = (~pred).astype(np.int64)
            r = a.groupby("k", sort=False)[["npred", "n_pb"] + S_COLS].sum().reset_index()
            return r[["k", "npred", "n_pb"] + S_COLS]

        def agg_fn(it):
            for pdf in it:
                if len(pdf):
                    yield agg(per_flow(pdf))

        def flow_fn(it):
            for pdf in it:
                if len(pdf):
                    yield per_flow(pdf)[["k", "rid", "pred"] + S_COLS]

        sub = closed.filter(F.col("k").isin(ks))
        if save:
            pf = sub.mapInPandas(flow_fn, PRED_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)
            pf.select("k", "rid", "pred").write.mode("append").parquet(
                f"{self.save_preds_dir}/part_{self._pred_part:06d}")
            self._pred_part += 1
            res = pf.withColumn("npred", F.col("pred")).withColumn("n_pb", 1 - F.col("pred")) \
                .select("k", "npred", "n_pb", *[F.when(F.col("pred") == 0, F.col(c)).otherwise(0.0).alias(c)
                                                for c in S_COLS]).groupBy("k").sum().collect()
            pf.unpersist()
        else:
            res = sub.mapInPandas(agg_fn, CLS_SCHEMA).groupBy("k").sum().collect()
        out = {}
        for r in res:
            out[int(r["k"])] = (int(r["sum(npred)"]), int(r["sum(n_pb)"]),
                                np.array([r[f"sum({c})"] for c in S_COLS], dtype=np.float64))
        return out

    # --------------------------------------------------------------------------------------
    def process(self, batch: DataFrame, final: bool = False, batch_id: int | None = None) -> list[dict]:
        t_start = time.time()
        bid = self.batch_id if batch_id is None else batch_id
        self.batch_id = bid + 1
        w = self.w
        b = batch.withColumn("k", F.floor(F.col("t") / w).cast("long"))
        st = b.agg(F.count("*").alias("n"), F.min("k").alias("kmin"), F.max("t").alias("tmax")).first()
        n_in = int(st["n"])
        if n_in:
            self.max_t = max(self.max_t, float(st["tmax"]))
            if self.next_k is None:
                self.next_k = int(st["kmin"])
            late = b.filter(F.col("k") < self.next_k)
            nl = late.count()
            if nl:
                self.late_dropped += nl
                b = b.filter(F.col("k") >= self.next_k)
            self.pending = b if self.pending is None else self.pending.unionByName(b)
        rows, n_cls, n_closed = [], 0, 0
        if self.pending is not None and self.next_k is not None:
            if final:
                kmax = self.pending.agg(F.max("k")).first()[0]
                last = None if kmax is None else int(kmax)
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
            if n_in or n_closed:
                self.pending = self.pending.filter(F.col("k") >= self.next_k) \
                    .localCheckpoint(eager=True) if self.pending is not None else None
        for r in rows:
            r["batch_id"] = bid
        self.rows += rows
        if self.writer and rows:
            self.writer(rows)
        self.log.append({"batch_id": bid, "rows_in": n_in, "rows_classified": n_cls,
                         "windows_closed": n_closed, "duration_s": time.time() - t_start,
                         "late_dropped": self.late_dropped})
        return rows

    def _close(self, k0: int, k1: int, bid: int):
        w, cfg, det = self.w, self.cfg, self.det
        closed = self.pending.filter(F.col("k") <= k1).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            sums = {}
            for r in closed.mapInPandas(_sum_fn, SUM_SCHEMA).groupBy("k").sum().collect():
                sums[int(r["k"])] = (int(r["sum(n)"]), np.array([r[f"sum({c})"] for c in S_COLS]))
            ks = list(range(k0, k1 + 1))
            zero = (0, np.zeros(len(S_COLS)))
            x_all = {k: window_vector(sums.get(k, zero)[0], sums.get(k, zero)[1], w, cfg.min_n) for k in ks}
            out, n_cls = [], 0
            i = 0
            while i < len(ks):
                e = ks[i] // det.wpe
                j = i
                while j < len(ks) and ks[j] // det.wpe == e:
                    j += 1
                grp = ks[i:j]
                for k in grp:
                    det.decide(k, x_all[k])
                send = [k for k in grp if det.needs_classifier(k)]
                cls = self._classify(closed, send) if send else {}
                n_cls += sum(sums.get(k, zero)[0] for k in send)
                for k in grp:
                    n = sums.get(k, zero)[0]
                    sent = k in send
                    npred, npb, spb = cls.get(k, (0, 0, np.zeros(len(S_COLS)))) if sent else (0, n, None)
                    xs = window_vector(npb, spb, w, cfg.min_n) if sent else None
                    d = det.close(k, npred if sent else None, xs, x_all[k])
                    d.update(n=n, npred=npred, n_pb=npb, wall_time_closed=time.time())
                    out.append(d)
                i = j
            return out, n_cls
        finally:
            closed.unpersist()

