"""Spark Structured Streaming job: Kafka -> StreamEngine (shared Detector). Run with spark-submit.

    spark-submit --master spark://spark-master:7077 /app/streaming/job.py --config <yaml>

YAML keys: run_id, topic, bootstrap, schema (path to the producer's schema JSON), model (Classifier path
without suffix), partitions (EOS count that ends the stream), max_offsets_per_trigger, trigger_s, lateness,
save_preds, store_dir (shared by driver and executors), force_send_fraction (test hook), out_dir (default results/runs), checkpoint_dir, detector: {DetectorConfig fields}.
Labels are never read: the payload only carries rid, t and feature columns.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "src"), str(HERE.parent)]

from ddos.classifier import Classifier  # noqa: E402
from ddos.filter import DetectorConfig  # noqa: E402
from streaming.engine import StreamEngine  # noqa: E402

WCOLS = ["k", "n", "npred", "n_pb", "flag", "sent", "alarm", "label_all", "score", "warm", "batch_id",
         "wall_time_closed"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    a = ap.parse_args()
    c = yaml.safe_load(open(a.config))
    run_id = c["run_id"]
    out = Path(c.get("out_dir", "results/runs")) / run_id
    out.mkdir(parents=True, exist_ok=True)
    cfg = DetectorConfig(**c.get("detector", {}))
    clf = Classifier.load(Path(c["model"]))
    schema = json.load(open(c["schema"]))["columns"]
    spark = (SparkSession.builder.appName(f"ddos-{run_id}")
             .config("spark.sql.shuffle.partitions", str(c.get("shuffle_partitions", 8)))
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "20000").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if c.get("warmup"):  # start executors / python workers before measurement; touches no records
        from pyspark.sql.types import LongType, StructField, StructType
        spark.range(0, 64).repartition(int(c["warmup"])).mapInPandas(
            lambda it: it, StructType([StructField("id", LongType())])).count()
    wf = open(out / "windows.csv", "a", newline="")
    wr = csv.DictWriter(wf, WCOLS, extrasaction="ignore")
    if wf.tell() == 0:
        wr.writeheader()

    def writer(rows):
        wr.writerows(rows)
        wf.flush()

    eng = StreamEngine(spark, clf, cfg, lateness=float(c.get("lateness", 2.0)), writer=writer,
                       save_preds_dir=str(out / "preds") if c.get("save_preds") else None,
                       store_dir=c.get("store_dir", str(out / "store")),
                       force_send_fraction=c.get("force_send_fraction"))
    logf = open(out / "batches.jsonl", "a")
    state = {"eos": 0, "done": False}
    n_parts = int(c.get("partitions", 4))
    types = {"long": "long", "double": "double", "float": "float", "int": "int"}

    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", c.get("bootstrap", "kafka:9092"))
           .option("subscribe", c["topic"]).option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false"))
    if c.get("max_offsets_per_trigger"):
        raw = raw.option("maxOffsetsPerTrigger", int(c["max_offsets_per_trigger"]))
    v = raw.load().select(F.col("value").cast("string").alias("v"))
    parts = F.split("v", ",")
    parsed = v.select(F.col("v").startswith("EOS").alias("is_eos"),
                      *[parts.getItem(i).cast(types[col["dtype"]]).alias(col["name"])
                        for i, col in enumerate(schema)])

    def foreach(df, bid):
        t0 = time.time()
        eng.process(df, batch_id=bid, eos_target=n_parts)  # EOS rows are counted inside the single batch job
        rec = eng.log[-1]
        rec["wall_s"] = time.time() - t0
        rec["wall"] = time.time()  # end of batch (host-comparable epoch seconds; used by streaming/bench.py)
        logf.write(json.dumps(rec) + "\n")
        logf.flush()
        if eng.eos_seen >= n_parts:
            state["done"] = True

    q = (parsed.writeStream.foreachBatch(foreach)
         .trigger(processingTime=f"{c.get('trigger_s', 1)} seconds")
         .option("checkpointLocation", c.get("checkpoint_dir", f"/tmp/ckpt/{run_id}_{int(time.time())}")).start())
    (out / "ready").write_text(str(time.time()))
    while not state["done"] and q.isActive:
        q.awaitTermination(1)
    q.stop()
    json.dump({"late_dropped": eng.late_dropped, "windows": len(eng.rows), "run_id": run_id},
              open(out / "summary.json", "w"))
    wf.close()
    spark.stop()


if __name__ == "__main__":
    main()
