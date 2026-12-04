import pytest

from ddos.schema import assert_no_forbidden, canon, is_forbidden, model_feature_columns

RAW_HEADER = [
    "Unnamed: 0", "Flow ID", " Source IP", " Source Port", " Destination IP", " Destination Port",
    " Protocol", " Timestamp", " Flow Duration", " Total Fwd Packets", " Total Backward Packets",
    "Total Length of Fwd Packets", " Fwd Packet Length Max", "Flow Bytes/s", " SYN Flag Count",
    "SimillarHTTP", " Inbound", " Label",
]


def test_canon():
    assert canon(" Fwd Packet Length Max") == "fwd_packet_length_max"
    assert canon("Flow Bytes/s") == "flow_bytes_per_s"
    assert canon("Unnamed: 0") == "unnamed_0"


@pytest.mark.parametrize("c", ["Flow ID", " Source IP", " Destination Port", " Timestamp", " Label",
                               " Inbound", "SimillarHTTP", "src_ip_h", "dst_port", "t", "rid", "protocol"])
def test_identifiers_are_forbidden(c):
    assert is_forbidden(c)


def test_model_features_exclude_identifiers():
    feats = model_feature_columns([canon(c) for c in RAW_HEADER])
    assert feats == ["flow_duration", "total_fwd_packets", "total_backward_packets",
                     "total_length_of_fwd_packets", "fwd_packet_length_max", "flow_bytes_per_s",
                     "syn_flag_count"]


def test_guard_raises():
    with pytest.raises(ValueError):
        assert_no_forbidden(["flow_duration", "source_ip"])
    with pytest.raises(ValueError):
        assert_no_forbidden(["dst_ip_entropy_like_port"])
