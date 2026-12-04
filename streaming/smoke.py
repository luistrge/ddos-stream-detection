"""Smoke-test helpers: `prep` writes a synthetic stream, a model and a job config; `check` compares the job's
windows.csv with the offline simulator."""

import json
import os
import sys
from pathlib import Path

import polars as pl
import yaml

from ddos.classifier import Classifier, ClfSpec
from ddos.features import SOURCE_COLS, WINDOW_STATS
from ddos.filter import DetectorConfig
from sim.simulator import aggregate_windows, run_detector
from tests.synth import synth_stream

D = Path("data/interim/smoke")
DET = dict(w=5.0, epoch=60.0, mode="two_stage", policy="sanitized", warmup_epochs=2, theta=4.0)


def prep():
    D.mkdir(parents=True, exist_ok=True)
    df = synth_stream(seed=7, span=1800.0, attacks=(("A1", 900, 300, 40.0), ("A2", 1400, 250, 30.0)))
    df.drop("p").write_parquet(D / "stream.parquet")
    tr = synth_stream(seed=11, span=1200.0, attacks=(("T", 300, 300, 20.0),))
    clf = Classifier(ClfSpec("smoke", "lgbm", {"n_estimators": 10, "num_leaves": 7}, list(SOURCE_COLS)),
                     list(SOURCE_COLS)).fit(tr)
    clf.save(Path("models/smoke/clf"))
    cfg = {"run_id": "smoke", "topic": os.environ.get("TOPIC", "flows"), "bootstrap": "kafka:9092", "schema": f"/app/{D}/schema.json",
           "model": "/app/models/smoke/clf", "partitions": 4, "max_offsets_per_trigger": 20000, "trigger_s": 1,
           "lateness": 2.0, "out_dir": "/app/results/runs", "detector": DET}
    yaml.safe_dump(cfg, open(D / "job.yaml", "w"))


def check():
    df = pl.read_parquet(D / "stream.parquet")
    clf = Classifier.load(Path("models/smoke/clf"))
    cfg = DetectorConfig(**DET)
    d = df.with_columns(pl.Series("p", clf.proba(df)))
    ref, _ = run_detector(aggregate_windows(d, cfg.w, "p", clf.spec.threshold), cfg, WINDOW_STATS)
    got = pl.read_csv("results/runs/smoke/windows.csv").sort("k")
    summ = json.load(open("results/runs/smoke/summary.json"))
    ok = got["k"].to_list() == ref["k"].to_list()
    for c in ("flag", "sent", "alarm"):
        ok &= got[c].cast(pl.Boolean).to_list() == ref[c].to_list()
    m = ref["sent"].to_numpy()
    ok &= got["npred"].to_numpy()[m].tolist() == ref["npred"].to_numpy()[m].tolist()
    print(f"windows ref={ref.height} got={got.height} late_dropped={summ['late_dropped']} "
          f"alarms={int(ref['alarm'].sum())} -> {'SMOKE OK' if ok else 'SMOKE MISMATCH'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    {"prep": prep, "check": check}[sys.argv[1]]()
