"""Spark StreamEngine must reproduce the offline simulator's per-window decisions exactly."""

import numpy as np
import polars as pl
import pytest

from ddos.classifier import Classifier, ClfSpec
from ddos.features import SOURCE_COLS, WINDOW_STATS
from ddos.filter import DetectorConfig
from sim.simulator import aggregate_windows, run_detector
from tests.synth import synth_stream

pytestmark = pytest.mark.spark
W = 5.0
KEEP = ["rid", "t", *SOURCE_COLS]


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    import os
    import sys

    from pyspark.sql import SparkSession
    os.environ["PYSPARK_PYTHON"] = sys.executable
    s = (SparkSession.builder.master("local[2]").appName("equiv").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4").config("spark.default.parallelism", "4")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.sql.execution.arrow.maxRecordsPerBatch", "20000").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def data():
    df = synth_stream(seed=7, span=3000.0, benign_rate=2.0, attacks=(("A1", 1500, 300, 40.0), ("A2", 2400, 400, 30.0)))
    train = synth_stream(seed=11, span=1200.0, attacks=(("T", 300, 300, 20.0),))
    clf = Classifier(ClfSpec("t", "lgbm", {"n_estimators": 10, "num_leaves": 7}, list(SOURCE_COLS)), list(SOURCE_COLS))
    clf.fit(train)
    return df, clf


def _sim(df, clf, cfg):
    d = df.with_columns(pl.Series("p", clf.proba(df)))
    Wn = aggregate_windows(d, cfg.w, p_col="p", thr=clf.spec.threshold)
    Wd, _ = run_detector(Wn, cfg, WINDOW_STATS)
    return Wd


def _chunks(df, n_chunks, seed, shuffle_span=0.0):
    rng = np.random.default_rng(seed)
    if shuffle_span:  # shuffle inside time ranges narrower than the lateness (arrival order != t order)
        b = (df["t"].to_numpy() // shuffle_span).astype(int)
        key = b * 10.0 + rng.random(df.height)
        df = df[np.argsort(key, kind="stable")]
    cuts = np.sort(rng.choice(np.arange(200, df.height - 200), n_chunks - 1, replace=False))
    return [df[a:b] for a, b in zip([0, *cuts], [*cuts, df.height], strict=False)]


def _run_engine(spark, df, clf, cfg, chunks, lateness=2.0, **kw):
    from streaming.engine import StreamEngine
    eng = StreamEngine(spark, clf, cfg, lateness=lateness, **kw)
    for i, ch in enumerate(chunks):
        sdf = spark.createDataFrame(ch.select(KEEP).to_pandas())
        eng.process(sdf, batch_id=i)
    eng.process(sdf.limit(0), final=True)
    return pl.DataFrame(eng.rows).sort("k"), eng


@pytest.mark.parametrize("policy", ["sanitized", "protected", "final"])
@pytest.mark.parametrize("shuffled", [False, True])
def test_equivalence(spark, data, policy, shuffled):
    df, clf = data
    if policy == "final":  # D-014 design (alarm-triggered hold, clipping), scaled to the short test stream
        cfg = DetectorConfig(w=W, epoch=60.0, mode="two_stage", policy="protected", protect_on="alarm_hold",
                             admit_max=2.0, hold_exit=12, clip_c=3.0, warmup_epochs=2, theta=1.5)
    else:
        cfg = DetectorConfig(w=W, epoch=60.0, mode="two_stage", policy=policy, warmup_epochs=2, theta=4.0)
    ref = _sim(df, clf, cfg)
    chunks = _chunks(df, 6, seed=1, shuffle_span=1.0 if shuffled else 0.0)
    got, eng = _run_engine(spark, df, clf, cfg, chunks)
    assert eng.late_dropped == 0
    assert got["k"].to_list() == ref["k"].to_list()
    assert got["n"].to_list() == ref["n"].to_list()
    for c in ("flag", "sent", "alarm"):
        assert got[c].to_list() == ref[c].to_list(), c
    assert ref["flag"].sum() > 0 and ref["alarm"].sum() > 0 and not ref["flag"].all()
    m = ref["sent"].to_numpy()
    assert got["npred"].to_numpy()[m].tolist() == ref["npred"].to_numpy()[m].tolist()
    assert np.allclose(got["score"].to_numpy(), ref["score"].to_numpy(), rtol=1e-9, atol=1e-9)


def test_late_dropped_counted(spark, data):
    df, clf = data
    cfg = DetectorConfig(w=W, epoch=60.0, policy="protected", warmup_epochs=2)
    first, rest = df.filter(pl.col("t") < 600), df.filter(pl.col("t") >= 600)
    late = first.head(10)  # flows of long-closed windows arriving again
    _, eng = _run_engine(spark, df, clf, cfg, [first, late, rest.head(500)])
    assert eng.late_dropped == 10
