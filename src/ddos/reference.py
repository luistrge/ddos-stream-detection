"""Reference of normal traffic (RQ3).

The reference is an exponentially weighted mean/variance of the window statistic vectors, updated
once per epoch (U seconds of stream time) from the windows *admitted* in that epoch. The admission
policy is what RQ3 studies:

- contaminated : every window is admitted (the attack becomes part of normal);
- protected    : windows judged attack (flagged by the filter, or alarmed) are excluded;
- maxfreeze    : protected, but after `max_freeze_epochs` consecutive epochs without any admitted
                 window the epoch is admitted anyway (anti-freezing, bounded contamination);
- sanitized    : for windows that went to the classifier, only the flows it labels benign are
                 admitted (flow-level vetting, in the spirit of Cretu et al.); other windows in full.

Only stream-time information and the detector's own decisions are used: never labels.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass, field

import numpy as np

POLICIES = ("contaminated", "protected", "maxfreeze", "sanitized")


@dataclass
class Reference:
    dim: int
    alpha: float = 0.1
    var_floor: np.ndarray | float = 0.01
    policy: str = "contaminated"
    max_freeze_epochs: int = 30
    clip_c: float | None = None  # Huber-style: admitted values clipped to mean ± clip_c·sd before updating
    mean: np.ndarray = field(init=False)
    var: np.ndarray = field(init=False)
    n_updates: int = 0
    frozen_epochs: int = 0
    _buf: list = field(default_factory=list)
    _all: list = field(default_factory=list)  # every window of the epoch (for maxfreeze)

    def __post_init__(self):
        if self.policy not in POLICIES:
            raise ValueError(self.policy)
        self.mean = np.full(self.dim, np.nan)
        self.var = np.full(self.dim, np.nan)

    # ---- per window -------------------------------------------------------------------------
    def zscores(self, x: np.ndarray) -> np.ndarray:
        sd = np.sqrt(np.maximum(self.var, self.var_floor))
        return (x - self.mean) / sd

    def offer(self, x_all: np.ndarray, judged_attack: bool, x_sanitized: np.ndarray | None) -> None:
        """Offer one closed window to the epoch buffer according to the admission policy."""
        self._all.append(x_all)
        if self.policy == "contaminated":
            self._buf.append(x_all)
        elif self.policy in ("protected", "maxfreeze"):
            if not judged_attack:
                self._buf.append(x_all)
        elif self.policy == "sanitized":
            if x_sanitized is not None:  # classifier-vetted flows of a window that went to the classifier
                self._buf.append(x_sanitized)
            elif not judged_attack:
                self._buf.append(x_all)

    # ---- per epoch --------------------------------------------------------------------------
    def end_epoch(self) -> bool:
        """Apply the epoch update. Returns True if the reference was updated."""
        rows = self._buf
        if self.policy == "maxfreeze":
            if rows:
                self.frozen_epochs = 0
            else:
                self.frozen_epochs += 1
                if self.frozen_epochs >= self.max_freeze_epochs:
                    rows, self.frozen_epochs = self._all, 0
        self._buf, self._all = [], []
        if not rows:
            return False
        X = np.vstack(rows)
        if self.clip_c is not None and self.n_updates > 0:
            sd = np.sqrt(np.maximum(self.var, self.var_floor))
            ok = ~np.isnan(self.mean)
            X[:, ok] = np.clip(X[:, ok], self.mean[ok] - self.clip_c * sd[ok], self.mean[ok] + self.clip_c * sd[ok])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            mb = np.nanmean(X, axis=0)
            vb = np.nanvar(X, axis=0)
        a = self.alpha
        for j in range(self.dim):
            if np.isnan(mb[j]):
                continue
            if np.isnan(self.mean[j]):
                self.mean[j], self.var[j] = mb[j], vb[j]
            else:
                d = mb[j] - self.mean[j]
                self.mean[j] += a * d
                self.var[j] = (1 - a) * (self.var[j] + a * d * d) + a * vb[j]
        self.n_updates += 1
        return True

    def state(self) -> dict:
        return {"mean": self.mean.tolist(), "var": self.var.tolist(), "n_updates": self.n_updates,
                "frozen_epochs": self.frozen_epochs}
