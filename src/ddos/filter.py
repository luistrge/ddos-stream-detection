"""Two-stage detector: window filter -> classifier hand-off -> alarm, with a reference of normal.

`Detector` is a pure, sequential state machine over *closed windows in stream order*. It never sees
labels. Both the offline simulator and the Spark job drive it with the same calls:

    flagged = det.decide(k, x_all)                  # stage 1 (uses reference as of last epoch)
    ... if det.needs_classifier(): run classifier on window k's flows -> n_pred_attack, x_sanitized
    alarm = det.close(k, n_pred_attack, x_sanitized)  # alarm + reference admission (+ epoch update)

Modes (the RQ1 extremes and the inverted baseline):
- two_stage    : flagged windows go to the classifier; others are labeled benign without work.
- classify_all : every window goes to the classifier (filter bypassed for routing).
- filter_only  : flagged windows -> all flows labeled attack; nothing is classified.
- inverted     : (Pandey & Mishra hand-off) flagged ("extreme") windows -> all flows labeled attack;
                 only the remaining, normal-looking windows go to the classifier.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import numpy as np

from .features import WINDOW_STATS
from .reference import Reference

MODES = ("two_stage", "classify_all", "filter_only", "inverted")
SCORES = ("zmax", "rate_z", "cusum", "static", "quartile")


@dataclass
class DetectorConfig:
    w: float = 5.0  # window length (s, stream time)
    epoch: float = 60.0  # reference update period U (s); must be a multiple of w
    mode: str = "two_stage"
    score: str = "zmax"
    theta: float = 4.0  # flag threshold on the score (RQ1 knob)
    cusum_k: float = 1.0  # CUSUM drift
    static_rate: float = 50.0  # flows/s for the non-adaptive static-threshold baseline
    stats: tuple = WINDOW_STATS  # which window statistics enter the score (subset/order of window vector)
    alpha: float = 0.1  # EWMA weight per epoch
    var_floor: float = 0.01
    warmup_epochs: int = 5  # fail-open (everything flagged) until the reference has this many updates
    min_n: int = 1  # minimum flows for window means to be defined
    policy: str = "protected"
    protect_on: str = "flag"  # "flag" | "alarm" | "alarm_hold": what counts as "judged attack" for protection
    hold_exit: int = 12  # alarm_hold: consecutive calm windows (score <= admit_max or theta, unflagged) to resume
    max_freeze_epochs: int = 30
    alarm_min: int = 3  # min flows labeled attack by the classifier for an alarm
    alarm_frac: float = 0.0  # and min share of the window's records labeled attack (0 = absolute rule only)
    admit_max: float | None = None  # guard band: windows scoring above this are not admitted (None = theta)
    clip_c: float | None = None  # Huber clipping of admitted values (reference.Reference.clip_c)
    ref_init: dict | None = None  # optional steady-state reference {mean, var, n_updates} (RQ2 bench warm start)
    # causal quartile rule (Pandey & Mishra-style baseline): a window is extreme if its first statistic in
    # `stats` lies outside [q_lo, q_hi] quantiles of the previous `quart_hist` windows
    q_lo: float = 0.25
    q_hi: float = 0.75
    quart_hist: int = 360

    def __post_init__(self):
        assert self.mode in MODES, self.mode
        assert self.score in SCORES, self.score
        assert self.protect_on in ("flag", "alarm", "alarm_hold")
        r = self.epoch / self.w
        assert abs(r - round(r)) < 1e-9 and r >= 1, "epoch must be a multiple of w"
        self.stats = tuple(self.stats)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["stats"] = list(self.stats)
        return d


class Detector:
    """Sequential detector. Contract (shared by simulator and Spark):

    - `decide(k, x)` for consecutive k; all windows of an epoch may be decided before any is closed
      (the reference only changes at epoch ends), but the first window of a new epoch may only be
      decided after every window of the previous epoch has been closed.
    - `needs_classifier(k)` tells whether window k's flows must be classified.
    - `close(k, n_pred_attack, x_sanitized, x_all)` in the same order as `decide`.
    """

    def __init__(self, cfg: DetectorConfig, all_stats: tuple = WINDOW_STATS):
        self.cfg = cfg
        self.idx = np.array([all_stats.index(s) for s in cfg.stats])
        self.one_sided = np.array([s == "rate" for s in cfg.stats])
        self.ref = Reference(dim=len(all_stats), alpha=cfg.alpha, var_floor=cfg.var_floor,
                             policy=cfg.policy, max_freeze_epochs=cfg.max_freeze_epochs, clip_c=cfg.clip_c)
        self.wpe = int(round(cfg.epoch / cfg.w))  # windows per epoch
        if cfg.ref_init:
            self.ref.mean = np.array(cfg.ref_init["mean"], dtype=float)
            self.ref.var = np.array(cfg.ref_init["var"], dtype=float)
            self.ref.n_updates = int(cfg.ref_init["n_updates"])
        self.cusum = 0.0
        self._hist: list[float] = []
        self._last_decided: int | None = None
        self._last_closed: int | None = None
        self._pending: dict[int, tuple[bool, float, bool]] = {}
        self._hold = False  # alarm_hold: reference closed since the last confirmed alarm
        self._calm = 0

    # ------------------------------------------------------------------------------------------
    @property
    def warm(self) -> bool:
        return self.ref.n_updates >= self.cfg.warmup_epochs

    def score(self, x: np.ndarray) -> float:
        c = self.cfg
        if c.score == "static":
            return float(np.expm1(x[0]))  # rate in flows/s
        if c.score == "quartile":
            v = float(x[self.idx[0]])
            h = self._hist
            if np.isnan(v):
                return 0.0
            ext = 0.0
            if len(h) >= 30:
                lo, hi = np.quantile(h, [c.q_lo, c.q_hi])
                ext = 1.0 if (v < lo or v > hi) else 0.0
            h.append(v)
            if len(h) > c.quart_hist:
                del h[0]
            return ext
        zall = self.ref.zscores(x)
        if c.score == "rate_z":
            return float(zall[0]) if not np.isnan(zall[0]) else 0.0
        z = zall[self.idx]
        z = np.where(self.one_sided, z, np.abs(z))
        z = z[~np.isnan(z)]
        zmax = float(z.max()) if z.size else 0.0
        if c.score == "cusum":
            self.cusum = max(0.0, self.cusum + zmax - c.cusum_k)
            return self.cusum
        return zmax

    def decide(self, k: int, x_all: np.ndarray) -> bool:
        """Stage 1 for closed window k. Returns True if the window is flagged (suspicious/extreme)."""
        if self._last_decided is not None and k != self._last_decided + 1:
            raise ValueError(f"windows must be consecutive: got {k} after {self._last_decided}")
        if k % self.wpe == 0 and self._last_decided is not None and self._last_closed != k - 1:
            raise ValueError(f"epoch boundary at window {k}: previous epoch not fully closed")
        self._last_decided = k
        warm = self.warm
        s = self.score(x_all)
        nonadaptive = self.cfg.score in ("static", "quartile")  # need no reference warm-up
        flag = True if (not warm and not nonadaptive) else bool(s > self.cfg.theta)
        self._pending[k] = (flag, s, warm)  # fail-open during warm-up
        return flag

    def needs_classifier(self, k: int | None = None) -> bool:
        k = self._last_decided if k is None else k
        flag = self._pending[k][0]
        m = self.cfg.mode
        if m == "classify_all":
            return True
        if m == "two_stage":
            return flag
        if m == "inverted":
            return not flag
        return False

    def close(self, k: int, n_pred_attack: int | None, x_sanitized: np.ndarray | None,
              x_all: np.ndarray) -> dict:
        """Alarm decision and reference admission for window k. Returns the window decision."""
        if self._last_closed is not None and k != self._last_closed + 1:
            raise ValueError(f"close out of order: {k} after {self._last_closed}")
        c = self.cfg
        sent = self.needs_classifier(k)
        f, s, warm = self._pending.pop(k)
        self._last_closed = k
        if c.mode == "filter_only" or (c.mode == "inverted" and f):
            alarm, label_all = f, f
        else:
            n_win = float(np.expm1(x_all[0]) * c.w)  # records in the window (x_all[0] = log1p(n / w))
            npa = n_pred_attack or 0
            alarm = bool(sent and npa >= c.alarm_min and npa >= c.alarm_frac * n_win - 1e-9)
            label_all = False
        judged = f if c.protect_on == "flag" else alarm
        if c.protect_on == "alarm_hold":
            if alarm:
                self._hold, self._calm = True, 0
            elif self._hold:
                calm = (not f) and s <= (c.admit_max if c.admit_max is not None else c.theta)
                self._calm = self._calm + 1 if calm else 0
                if self._calm >= c.hold_exit:
                    self._hold = False
            judged = alarm or self._hold
        if c.protect_on != "alarm_hold" and c.admit_max is not None and c.score != "static" and s > c.admit_max:
            judged = True  # guard band: suspicious-but-unflagged windows stay out of the reference
        self.ref.offer(x_all, judged_attack=judged and warm, x_sanitized=x_sanitized if sent else None)
        if (k + 1) % self.wpe == 0:
            self.ref.end_epoch()
        return {"k": k, "score": s, "flag": f, "sent": sent, "alarm": alarm, "label_all": label_all,
                "warm": warm, "hold": self._hold}
