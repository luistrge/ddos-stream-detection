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

# Allow-list: the 77 CICFlowMeter-V3 statistical flow features (leakage audit F7). Only these can be
# model inputs; any other column (present or future) is rejected.
FLOW_FEATURES = (
    "flow_duration",
    "total_fwd_packets",
    "total_backward_packets",
    "total_length_of_fwd_packets",
    "total_length_of_bwd_packets",
    "fwd_packet_length_max",
    "fwd_packet_length_min",
    "fwd_packet_length_mean",
    "fwd_packet_length_std",
    "bwd_packet_length_max",
    "bwd_packet_length_min",
    "bwd_packet_length_mean",
    "bwd_packet_length_std",
    "flow_bytes_per_s",
    "flow_packets_per_s",
    "flow_iat_mean",
    "flow_iat_std",
    "flow_iat_max",
    "flow_iat_min",
    "fwd_iat_total",
    "fwd_iat_mean",
    "fwd_iat_std",
    "fwd_iat_max",
    "fwd_iat_min",
    "bwd_iat_total",
    "bwd_iat_mean",
    "bwd_iat_std",
    "bwd_iat_max",
    "bwd_iat_min",
    "fwd_psh_flags",
    "bwd_psh_flags",
    "fwd_urg_flags",
    "bwd_urg_flags",
    "fwd_header_length",
    "bwd_header_length",
    "fwd_packets_per_s",
    "bwd_packets_per_s",
    "min_packet_length",
    "max_packet_length",
    "packet_length_mean",
    "packet_length_std",
    "packet_length_variance",
    "fin_flag_count",
    "syn_flag_count",
    "rst_flag_count",
    "psh_flag_count",
    "ack_flag_count",
    "urg_flag_count",
    "cwe_flag_count",
    "ece_flag_count",
    "down_per_up_ratio",
    "average_packet_size",
    "avg_fwd_segment_size",
    "avg_bwd_segment_size",
    "fwd_header_length_1",
    "fwd_avg_bytes_per_bulk",
    "fwd_avg_packets_per_bulk",
    "fwd_avg_bulk_rate",
    "bwd_avg_bytes_per_bulk",
    "bwd_avg_packets_per_bulk",
    "bwd_avg_bulk_rate",
    "subflow_fwd_packets",
    "subflow_fwd_bytes",
    "subflow_bwd_packets",
    "subflow_bwd_bytes",
    "init_win_bytes_forward",
    "init_win_bytes_backward",
    "act_data_pkt_fwd",
    "min_seg_size_forward",
    "active_mean",
    "active_std",
    "active_max",
    "active_min",
    "idle_mean",
    "idle_std",
    "idle_max",
    "idle_min",
)

# TCP-stack / host fingerprints (allowed, but ablated: leakage audit F6)
TCP_FINGERPRINT = ("init_win_bytes_forward", "init_win_bytes_backward", "min_seg_size_forward",
                   "fwd_header_length", "fwd_header_length_1", "bwd_header_length")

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
    bad = sorted(c for c in cols if is_forbidden(c) or c not in FLOW_FEATURES)
    if bad:
        raise ValueError(f"Forbidden columns would reach the model: {bad}")


def model_feature_columns(columns: Iterable[str], drop: Iterable[str] = ()) -> list[str]:
    """All candidate per-flow feature columns: everything not forbidden, not meta, not in `drop`."""
    drop, allowed = set(drop), set(FLOW_FEATURES)
    out = [c for c in columns if c in allowed and not is_forbidden(c) and c not in drop]
    assert_no_forbidden(out)
    return out
