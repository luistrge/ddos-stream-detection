"""Synthetic CIC-DDoS2019-like fixtures (no real data in CI)."""

from __future__ import annotations

import numpy as np
import pytest

HEADER = ["Unnamed: 0", "Flow ID", " Source IP", " Source Port", " Destination IP", " Destination Port",
          " Protocol", " Timestamp", " Flow Duration", " Total Fwd Packets", " Total Backward Packets",
          "Total Length of Fwd Packets", " Fwd Packet Length Mean", "Flow Bytes/s", " SYN Flag Count",
          " Average Packet Size", " Constant Col", "SimillarHTTP", " Inbound", " Label"]


def write_cic_csv(path, n_benign=40, n_attack=200, t0=36000.0, span=600.0, attack=("DrDoS_DNS", 120, 300),
                  seed=0, dup_benign=0):
    """Write a small CSV in CIC format. attack=(label, start_s, end_s) relative to t0."""
    rng = np.random.default_rng(seed)
    rows = []
    lab, a0, a1 = attack
    tb = np.sort(rng.uniform(0, span, n_benign))
    ta = np.sort(rng.uniform(a0, a1, n_attack))
    for i, (t, y) in enumerate(sorted([(t, 0) for t in tb] + [(t, 1) for t in ta])):
        sec = t0 + t
        hh, mm, ss = int(sec // 3600), int(sec % 3600 // 60), sec % 60
        ts = f"2018-12-01 {hh:02d}:{mm:02d}:{ss:09.6f}"
        dur = int(rng.integers(1, 2000)) if y else int(rng.integers(1000, 5_000_000))
        fwd = 2 if y else int(rng.integers(1, 30))
        flen = 880.0 if y else float(rng.integers(40, 3000))
        fbs = "Infinity" if (i % 37 == 0) else ("NaN" if i % 41 == 0 else f"{flen / max(dur, 1) * 1e6:.3f}")
        src = f"172.16.0.{5 if y else rng.integers(10, 30)}"
        rows.append([i, f"{src}-192.168.50.1-{1000+i}-53-17", src, 1000 + i, "192.168.50.1", 53 if y else 443,
                     17 if y else 6, ts, dur, fwd, 0 if y else int(rng.integers(0, 20)), flen, flen / fwd, fbs,
                     0 if y else int(rng.integers(0, 2)), flen / fwd, 0, "0", 1, lab if y else "BENIGN"])
    for k in range(dup_benign):  # exact duplicates of benign rows
        rows.append(next(r for r in rows[k:] if r[-1] == "BENIGN"))
    with open(path, "w") as f:
        f.write(",".join(HEADER) + "\n")
        for r in rows:
            f.write(",".join(str(v) for v in r) + "\n")
    return path


@pytest.fixture
def cic_csvs(tmp_path):
    d = tmp_path / "interim" / "csv" / "01-12"
    d.mkdir(parents=True)
    a = write_cic_csv(d / "DrDoS_DNS.csv", attack=("DrDoS_DNS", 100, 250), seed=1, dup_benign=3)
    b = write_cic_csv(d / "Syn.csv", attack=("Syn", 300, 500), seed=2, t0=36000.0 + 200)
    return tmp_path, [a, b]
