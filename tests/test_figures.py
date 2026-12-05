from ddos.figures import fmt, tabular


def test_fmt_rounding():
    assert fmt("R", 0.99989) == "1.000"
    assert fmt("FPR", 0.0300581) == "3.01"
    assert fmt("D", 9.65) == "10"
    assert fmt("C", None) == "--"


def test_tabular_booktabs_no_table_wrapper():
    t = "\n".join(tabular("lr", ["a", "b"], [["x", "1"]]))
    assert "\\toprule" in t and "\\begin{table}" not in t
