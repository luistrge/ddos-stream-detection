# `sim/` — offline causal simulator

`simulator.py` replays a day of flow records in availability-time order and drives the shared
`ddos.filter.Detector` exactly as the Spark job does, but in seconds instead of hours. It is what made it
possible to explore the design (filters, references, window lengths, thresholds) and to run 20 seeds per
scenario.

| Function | Role |
|---|---|
| `add_flow_stats` | Adds the per-flow transforms of `ddos.features` to a lazy frame. |
| `aggregate_windows` | Groups records into tumbling windows of `w` seconds and computes the window sums needed by the filter (identifier- and label-free), plus offline-only label counts used for evaluation. |
| `window_matrices` | Turns the window table into the arrays the detector consumes, epoch by epoch. |
| `run_detector` | Runs the detector epoch by epoch (decide → use the classifier's precomputed predictions for flagged windows → close/update the reference) and returns per-window decisions. The label counts are passed along only for evaluation; the detector never sees them. |

**Causality.** A decision for a window uses only windows that closed before it and the reference as of
the previous epoch. `tests/test_simulator.py` checks that changing the future does not change past
decisions, and that driving the detector epoch-batched (as Spark does) gives the same result as driving
it window by window.

**Why window statistics are sums.** All filter statistics are sums or means of per-record values, so
replicating, thinning or repeating traffic at window level is exact. This is what the replay scenarios
(`ddos.replay`) and the long synthetic attacks of RQ3 rely on.

Run it through the experiment runner, e.g. `make sim CONFIG=experiments/configs/p3_sweep_val_seeds.yaml`.
