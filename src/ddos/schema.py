"""Column naming and the forbidden-feature guard (Limitation 1).

CIC-DDoS2019 CSV headers have leading spaces and mixed case; `canon` maps them to snake_case.
Per-flow model features must never include identifiers (addresses, ports, Flow ID, timestamp) or
trivial derivatives of them; `assert_no_forbidden` is called by every model-fitting/predicting path.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

# Identifier / metadata columns (canonical names) that must never reach a per-flow model.
FORBIDDEN = frozenset(
    {
        "unnamed_0",
        "flow_id",
        "source_ip",
        "source_port",
        "destination_ip",
        "destination_port",
        "src_ip_h",  # hashed addresses/ports kept only for the window-entropy ablation
        "dst_ip_h",
        "src_port",
        "dst_port",
        "protocol",  # part of the 5-tuple identifier; excluded conservatively (DECISIONS D-006)
        "timestamp",
        "ts_us",
        "t",
        "t_start",
        "t_end",
        "rid",
        "row_id",
        "simillarhttp",
        "inbound",  # direction w.r.t. the testbed victim: derived from addresses
        "label",
        "y",
        "attack",
        "day",
        "source_file",
        "copy",
        "row_hash",
        "date",
        "k",
        "p",
        "pred",
    }
)

# Non-feature columns kept in the processed stream (for replay, evaluation and ablations).
META = ("rid", "t", "t_start", "y", "label", "src_ip_h", "dst_ip_h", "src_port", "dst_port", "protocol")


def canon(name: str) -> str:
    """Canonical snake_case column name: ' Fwd Packet Length Max' -> 'fwd_packet_length_max'."""
    s = name.strip().lower()
    s = s.replace("/", "_per_")
    s = re.sub(r"[^0-9a-z]+", "_", s)
    return s.strip("_")


def is_forbidden(col: str) -> bool:
    c = canon(col)
    if c in FORBIDDEN:
        return True
    # trivial derivatives: anything mentioning ip/port/timestamp/flow id
    return bool(re.search(r"(^|_)(ip|port|timestamp|flow_id)(_|$)", c))


def assert_no_forbidden(cols: Iterable[str]) -> None:
    bad = sorted(c for c in cols if is_forbidden(c))
    if bad:
        raise ValueError(f"Forbidden columns would reach the model: {bad}")


def model_feature_columns(columns: Iterable[str], drop: Iterable[str] = ()) -> list[str]:
    """All candidate per-flow feature columns: everything not forbidden, not meta, not in `drop`."""
    drop = set(drop)
    out = [c for c in columns if not is_forbidden(c) and c not in META and c not in drop]
    assert_no_forbidden(out)
    return out
