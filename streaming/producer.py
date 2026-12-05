"""Kafka producer for a Parquet flow stream (runs on the host).

Message value: CSV `rid,t,f1,...,fn` (column order in the schema JSON written next to the run);
end-of-stream sentinel `EOS,<max_t>` on every partition. Labels (y, label) are never sent.

    uv run python -m streaming.producer --parquet data/interim/smoke/stream.parquet --model models/x \
        --topic flows --partitions 4 --prefill
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import time
from pathlib import Path

import polars as pl

from ddos.classifier import Classifier
from ddos.features import SOURCE_COLS

DT = {pl.Float32: "float", pl.Float64: "double", pl.Int8: "int", pl.Int16: "int", pl.Int32: "int",
      pl.Int64: "long", pl.UInt8: "int", pl.UInt16: "int", pl.UInt32: "long", pl.UInt64: "long"}


def feature_columns(model: str | None, extra=()) -> list[str]:
    cols = list(SOURCE_COLS)
    if model:
        cols += list(Classifier.load(Path(model)).features)
    cols += list(extra)
    return list(dict.fromkeys(cols))


def build_messages(df: pl.DataFrame, cols: list[str]) -> tuple[list[bytes], list[float]]:
    """Encode rows; floats use shortest round-trip repr so float32 values survive exactly."""
    assert "y" not in cols and "label" not in cols
    order = ["rid", "t", *cols]
    exprs = []
    for c in order:
        e = pl.col(c)
        if df.schema[c] in (pl.Float32, pl.Float64):
            e = e.fill_null(float("nan"))
        exprs.append(e.cast(pl.String))
    lines = df.select(pl.concat_str(exprs, separator=",").alias("m"))["m"].to_list()
    return [s.encode() for s in lines], df["t"].to_list()


def write_schema(df: pl.DataFrame, cols: list[str], path: Path):
    spec = [{"name": "rid", "dtype": "long"}, {"name": "t", "dtype": "double"}]
    spec += [{"name": c, "dtype": DT[type(df.schema[c])] if type(df.schema[c]) in DT else DT[df.schema[c]]}
             for c in cols]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"columns": spec}))


def _worker_prefill(args):
    """Prefill: each process builds the messages of ITS partitions chunk by chunk (bounded memory, parallel encoding)."""
    (j, procs, bootstrap, topic, n_part, path, n_rows, cols, counter, max_t, chunk) = args
    import numpy as np
    from kafka import KafkaProducer
    pr = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=20, batch_size=1 << 20, acks=1,
                       buffer_memory=256 << 20, max_request_size=4 << 20)
    errs = []
    my_parts = [p for p in range(n_part) if p % procs == j]
    sent = 0
    lf = pl.scan_parquet(path)
    for s in range(0, n_rows, chunk):
        sub = lf.slice(s, chunk).collect()
        part = (s + np.arange(sub.height)) % n_part
        m = np.isin(part, my_parts)
        if not m.any():
            continue
        msgs, _ = build_messages(sub.filter(pl.Series(m)), cols)
        for msg, p in zip(msgs, part[m], strict=True):
            pr.send(topic, value=msg, partition=int(p)).add_errback(errs.append)
            sent += 1
            if sent % 4096 == 0:
                counter[j] = sent
    for p in my_parts:
        pr.send(topic, value=f"EOS,{max_t}".encode(), partition=p)
    pr.flush()
    counter[j] = sent
    pr.close()
    if errs:
        raise RuntimeError(f"{len(errs)} send errors, first: {errs[0]!r}")
    return sent


def _worker(args):
    (j, procs, bootstrap, topic, n_part, msgs, ts, mode, param, t0_stream, T0, counter, max_t, behind) = args
    from kafka import KafkaProducer
    pr = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=20, batch_size=1 << 20, acks=1,
                       buffer_memory=256 << 20, max_request_size=4 << 20)
    errs = []
    my_parts = [p for p in range(n_part) if p % procs == j]
    n = len(msgs)
    sent = 0
    for i in range(n):
        p = i % n_part
        if p not in my_parts:
            continue
        if mode == "speedup":
            tgt = T0 + (ts[i] - t0_stream) / param
        elif mode == "rate":
            tgt = T0 + i / param
        else:
            tgt = None
        if tgt is not None:
            d = tgt - time.time()
            if d > 0.002:
                time.sleep(d)
            elif -d > behind[j]:
                behind[j] = -d  # seconds behind schedule (max)
        pr.send(topic, value=msgs[i], partition=p).add_errback(errs.append)
        sent += 1
        if sent % 64 == 0:
            counter[j] = sent
    for p in my_parts:
        pr.send(topic, value=f"EOS,{max_t}".encode(), partition=p)
    pr.flush()
    counter[j] = sent
    pr.close()
    if errs:
        raise RuntimeError(f"{len(errs)} send errors, first: {errs[0]!r}")
    return sent


def _run(args):
    _worker_prefill(args) if len(args) == 11 else _worker(args)


def produce(df: pl.DataFrame, cols: list[str], topic: str, bootstrap: str = "localhost:9094", partitions: int = 4,
            mode: str = "prefill", param: float = 1.0, procs: int = 1, log_path: Path | None = None,
            t_origin: float | None = None) -> dict:
    """speedup mode: record i is sent at T0 + (t_i - t_origin) / param (t_origin defaults to the first t)."""
    T0 = time.time() + (0.0 if mode == "prefill" else 1.0)
    counter = mp.Array("q", procs, lock=False)
    behind = mp.Array("d", procs, lock=False)
    if mode == "prefill":
        assert "y" not in cols and "label" not in cols
        n = df.height
        import tempfile
        tmp = tempfile.mkdtemp(prefix="prefill_")
        path = str(Path(tmp) / "stream.parquet")
        df.select(["rid", "t", *cols]).write_parquet(path)
        args = [(j, procs, bootstrap, topic, partitions, path, n, cols, counter,
                 float(df["t"].max()) if n else 0.0, 200_000) for j in range(procs)]
    else:
        msgs, ts = build_messages(df, cols)
        n = len(msgs)
        args = [(j, procs, bootstrap, topic, partitions, msgs, ts, mode, param, (ts[0] if ts else 0.0) if t_origin is None else t_origin, T0, counter,
                 max(ts) if ts else 0.0, behind) for j in range(procs)]
    ctx = mp.get_context("spawn" if mode == "prefill" else "fork")  # polars thread pools deadlock after fork
    ps = [ctx.Process(target=_run, args=(x,)) for x in args]
    for q in ps:
        q.start()
    log = open(log_path, "w") if log_path else None
    if log:
        log.write(json.dumps({"wall": T0, "sent": 0, "rate": 0.0, "t0": True}) + "\n")
    prev, prev_t, peak = 0, time.time(), 0.0
    while any(q.is_alive() for q in ps):
        time.sleep(1.0)
        now, tot = time.time(), sum(counter)
        rate = (tot - prev) / max(now - prev_t, 1e-9)
        peak = max(peak, rate)
        if log:
            log.write(json.dumps({"wall": now, "sent": int(tot), "rate": rate}) + "\n")
            log.flush()
        prev, prev_t = tot, now
    for q in ps:
        q.join()
        assert q.exitcode == 0, "producer worker failed"
    if mode == "prefill":
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)
    total = sum(counter)
    end = time.time()
    if log:
        log.write(json.dumps({"wall": end, "sent": total, "rate": 0.0, "done": True}) + "\n")
        log.close()
    dur = end - T0
    return {"t0": T0, "t_end": end, "total_sent": total, "n_records": n, "duration_s": dur, "mean_rate": total / max(dur, 1e-9),
            "peak_rate_1s": peak, "procs": procs, "behind_max_s": max(behind) if procs else 0.0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", required=True)
    ap.add_argument("--model", help="Classifier path (without suffix) to take its feature list")
    ap.add_argument("--topic", default="flows")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--partitions", type=int, default=4)
    ap.add_argument("--schema-out", default="streaming/schema.json")
    ap.add_argument("--log", default=None)
    ap.add_argument("--procs", type=int, default=1)
    ap.add_argument("--t-from", type=float, default=None, help="stream time sent at T0 (speedup mode)")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--speedup", type=float)
    g.add_argument("--rate", type=float)
    g.add_argument("--prefill", action="store_true")
    ap.add_argument("--limit", type=int, default=None)
    a = ap.parse_args()
    df = pl.read_parquet(a.parquet)
    if a.limit:
        df = df.head(a.limit)
    cols = feature_columns(a.model)
    write_schema(df, cols, Path(a.schema_out))
    mode, param = ("speedup", a.speedup) if a.speedup else ("rate", a.rate) if a.rate else ("prefill", 1.0)
    r = produce(df, cols, a.topic, a.bootstrap, a.partitions, mode, param, a.procs,
                Path(a.log) if a.log else None, a.t_from)
    print(json.dumps(r))


if __name__ == "__main__":
    main()
