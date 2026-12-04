"""Experiment runner: `python -m ddos.run experiments/configs/<name>.yaml`.

Every run gets `results/runs/<run_id>/` with config.yaml, commit.txt, hardware.json, metrics.json and
run.log. run_id = <config name>-<UTC timestamp>. Experiment kinds live in `ddos.experiments`.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import platform
import subprocess
import sys
import time
from pathlib import Path

import psutil
import yaml

RESULTS = Path("results")


def hardware() -> dict:
    def sh(cmd):
        try:
            return subprocess.check_output(cmd, shell=True, text=True, stderr=subprocess.DEVNULL).strip()
        except Exception:
            return None

    return {
        "machine": sh("sysctl -n hw.model") or platform.machine(),
        "cpu": sh("sysctl -n machdep.cpu.brand_string") or platform.processor(),
        "ncpu": psutil.cpu_count(logical=True),
        "perf_cores": sh("sysctl -n hw.perflevel0.physicalcpu"),
        "eff_cores": sh("sysctl -n hw.perflevel1.physicalcpu"),
        "mem_gb": round(psutil.virtual_memory().total / 2**30, 1),
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "power": sh("pmset -g batt | head -1"),
    }


def commit() -> str:
    try:
        h = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        st = subprocess.check_output(["git", "status", "--porcelain"], text=True).strip()
        return h + ("-dirty\n" + st if st else "")
    except Exception:
        return "unknown"


class Run:
    def __init__(self, cfg: dict, name: str):
        ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.id = f"{name}-{ts}"
        self.dir = RESULTS / "runs" / self.id
        self.dir.mkdir(parents=True, exist_ok=True)
        self.cfg = cfg
        (self.dir / "config.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
        (self.dir / "commit.txt").write_text(commit() + "\n")
        (self.dir / "hardware.json").write_text(json.dumps(hardware(), indent=1))
        self.log = logging.getLogger(self.id)
        self.log.setLevel(logging.INFO)
        fh = logging.FileHandler(self.dir / "run.log")
        fh.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
        self.log.addHandler(fh)
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
        self.log.addHandler(sh)
        self.t0 = time.time()

    def save_metrics(self, metrics: dict) -> None:
        metrics = {"run_id": self.id, "wall_s": round(time.time() - self.t0, 1), **metrics}
        (self.dir / "metrics.json").write_text(json.dumps(metrics, indent=1, default=_json_default))

    def save_table(self, df, name: str) -> Path:
        p = self.dir / f"{name}.csv"
        df.write_csv(p)
        return p


def _json_default(o):
    import numpy as np

    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    return str(o)


def main(argv=None) -> None:
    argv = argv or sys.argv[1:]
    path = Path(argv[0])
    cfg = yaml.safe_load(path.read_text())
    from . import experiments

    run = Run(cfg, path.stem)
    run.log.info(f"run {run.id} kind={cfg['kind']}")
    fn = getattr(experiments, cfg["kind"])
    metrics = fn(cfg, run)
    run.save_metrics(metrics)
    run.log.info(f"done {run.id}")
    print(run.id)


if __name__ == "__main__":
    main()
