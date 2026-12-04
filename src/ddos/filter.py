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
SCORES = ("zmax", "rate_z", "cusum", "static")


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
    protect_on: str = "flag"  # "flag" | "alarm": what counts as "judged attack" for protection
    max_freeze_epochs: int = 30
    alarm_min: int = 3  # min flows labeled attack by the classifier for an alarm

    def __post_init__(self):
        assert self.mode in MODES, self.mode
        assert self.score in SCORES, self.score
        assert self.protect_on in ("flag", "alarm")
        r = self.epoch / self.w
        assert abs(r - round(r)) < 1e-9 and r >= 1, "epoch must be a multiple of w"
        self.stats = tuple(self.stats)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["stats"] = list(self.stats)
        return d


class Detector:
    def __init__(self, cfg: DetectorConfig, all_stats: tuple = WINDOW_STATS):
        self.cfg = cfg
        self.idx = np.array([all_stats.index(s) for s in cfg.stats])
        self.one_sided = np.array([s == "rate" for s in cfg.stats])
        self.ref = Reference(dim=len(all_stats), alpha=cfg.alpha, var_floor=cfg.var_floor,
                             policy=cfg.policy, max_freeze_epochs=cfg.max_freeze_epochs)
        self.wpe = int(round(cfg.epoch / cfg.w))  # windows per epoch
        self.cusum = 0.0
        self._k: int | None = None
        self._flag = False
        self._score = 0.0

    # ------------------------------------------------------------------------------------------
    @property
    def warm(self) -> bool:
        return self.ref.n_updates >= self.cfg.warmup_epochs

    def score(self, x: np.ndarray) -> float:
        c = self.cfg
        if c.score == "static":
            return float(np.expm1(x[0]))  # rate in flows/s
        z = self.ref.zscores(x)[self.idx]
        z = np.where(self.one_sided, z, np.abs(z))
        z = z[~np.isnan(z)]
        zmax = float(z.max()) if z.size else 0.0
        if c.score == "rate_z":
            zr = self.ref.zscores(x)[0]
            return float(zr) if not np.isnan(zr) else 0.0
        if c.score == "cusum":
            self.cusum = max(0.0, self.cusum + zmax - c.cusum_k)
            return self.cusum
        return zmax

    def decide(self, k: int, x_all: np.ndarray) -> bool:
        """Stage 1 for closed window k. Returns True if the window is flagged (suspicious/extreme)."""
        if self._k is not None and k != self._k + 1:
            raise ValueError(f"windows must be consecutive: got {k} after {self._k}")
        self._k = k
        self._warm = self.warm
        s = self.score(x_all)
        self._score = s
        if not self._warm and self.cfg.score != "static":
            self._flag = True  # fail-open during warm-up
        else:
            self._flag = s > self.cfg.theta
        return self._flag

    def needs_classifier(self) -> bool:
        m = self.cfg.mode
        if m == "classify_all":
            return True
        if m == "two_stage":
            return self._flag
        if m == "inverted":
            return not self._flag
        return False

    def close(self, k: int, n_pred_attack: int | None, x_sanitized: np.ndarray | None,
              x_all: np.ndarray) -> dict:
        """Alarm decision and reference admission for window k. Returns the window decision."""
        assert k == self._k
        c, f = self.cfg, self._flag
        sent = self.needs_classifier()
        if c.mode == "filter_only" or (c.mode == "inverted" and f):
            alarm, label_all = f, f
        else:
            alarm, label_all = bool(sent and (n_pred_attack or 0) >= c.alarm_min), False
        judged = f if c.protect_on == "flag" else alarm
        if c.mode == "classify_all" and c.protect_on == "flag":
            judged = f  # routing ignores the flag, protection still uses it
        self.ref.offer(x_all, judged_attack=judged and self._warm, x_sanitized=x_sanitized if sent else None)
        if (k + 1) % self.wpe == 0:
            self.ref.end_epoch()
        return {"k": k, "score": self._score, "flag": f, "sent": sent, "alarm": alarm,
                "label_all": label_all, "warm": self._warm}
