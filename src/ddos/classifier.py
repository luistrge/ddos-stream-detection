"""Per-flow binary classifiers (stage 2) and their inference cost.

All models see only `model_feature_columns` (identifiers are rejected by `assert_no_forbidden`).
Training uses all benign flows of the training period plus a per-label stratified sample of attack
flows (the attack class has ~50M near-duplicate rows); classes are re-weighted to equal total weight.
"""

from __future__ import annotations

import json
import pickle
import time
from dataclasses import dataclass, field
from pathlib import Path

import lightgbm as lgb
import numpy as np
import polars as pl
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler
from sklearn.tree import DecisionTreeClassifier

from .schema import assert_no_forbidden


def _signed_log1p(x):
    return np.sign(x) * np.log1p(np.abs(x))


@dataclass
class ClfSpec:
    name: str
    kind: str  # lgbm | tree | logreg
    params: dict = field(default_factory=dict)
    features: list[str] | None = None  # None -> all allowed features
    threshold: float = 0.5


def training_sample(lf: pl.LazyFrame, per_label: int, seed: int) -> pl.DataFrame:
    """All benign rows + up to `per_label` random attack rows per attack label."""
    benign = lf.filter(pl.col("y") == 0).collect()
    att = (
        lf.filter(pl.col("y") == 1)
        .with_columns(pl.int_range(pl.len()).shuffle(seed=seed).over("label").alias("_r"))
        .filter(pl.col("_r") < per_label)
        .drop("_r")
        .collect(engine="streaming")
    )
    return pl.concat([benign, att], how="vertical_relaxed")


def _weights(y: np.ndarray) -> np.ndarray:
    w = np.ones(len(y), dtype=np.float64)
    for c in (0, 1):
        m = y == c
        if m.any():
            w[m] = 0.5 * len(y) / m.sum()
    return w


class Classifier:
    def __init__(self, spec: ClfSpec, features: list[str]):
        assert_no_forbidden(features)
        self.spec, self.features, self.model = spec, list(features), None

    def fit(self, df: pl.DataFrame, seed: int = 0) -> Classifier:
        X = df.select(self.features).to_numpy().astype(np.float32)
        y = df["y"].to_numpy().astype(int)
        w = _weights(y)
        k, p = self.spec.kind, dict(self.spec.params)
        if k == "lgbm":
            self.model = lgb.LGBMClassifier(random_state=seed, verbose=-1, n_jobs=-1, **p)
            self.model.fit(X, y, sample_weight=w)
        elif k == "tree":
            self.model = DecisionTreeClassifier(random_state=seed, **p)
            self.model.fit(np.nan_to_num(X, nan=-1.0), y, sample_weight=w)
        elif k == "logreg":
            self.model = make_pipeline(SimpleImputer(strategy="median"), FunctionTransformer(_signed_log1p),
                                       StandardScaler(), LogisticRegression(max_iter=2000, **p))
            self.model.fit(X, y, logisticregression__sample_weight=w)
        else:
            raise ValueError(k)
        return self

    def _X(self, cols) -> np.ndarray:
        if isinstance(cols, pl.DataFrame):
            X = cols.select(self.features).to_numpy()
        else:  # dict / pandas
            X = np.column_stack([np.asarray(cols[f]) for f in self.features])
        X = X.astype(np.float32)
        X[~np.isfinite(X)] = np.nan
        if self.spec.kind == "tree":
            X = np.nan_to_num(X, nan=-1.0)
        return X

    def proba(self, cols, n_jobs: int | None = None) -> np.ndarray:
        X = self._X(cols)
        if self.spec.kind == "lgbm":
            kw = {"num_threads": n_jobs} if n_jobs else {}
            return self.model.booster_.predict(X, **kw)
        return self.model.predict_proba(X)[:, 1]

    def predict(self, cols) -> np.ndarray:
        return self.proba(cols) >= self.spec.threshold

    # ---- cost ---------------------------------------------------------------------------------
    def inference_cost(self, df: pl.DataFrame, n: int = 200_000, reps: int = 5) -> dict:
        """Single-thread CPU seconds per 10^6 records (median of reps), incl. feature extraction."""
        sub = df.head(n)
        times = []
        for _ in range(reps):
            t0 = time.process_time()
            self.proba(sub, n_jobs=1)
            times.append((time.process_time() - t0) / sub.height * 1e6)
        return {"cpu_s_per_1e6": float(np.median(times)), "min": float(min(times)), "max": float(max(times)),
                "reps": reps, "n": sub.height}

    # ---- persistence ---------------------------------------------------------------------------
    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        meta = {"spec": self.spec.__dict__, "features": self.features}
        (path.with_suffix(".json")).write_text(json.dumps(meta, indent=1))
        with open(path.with_suffix(".pkl"), "wb") as f:
            pickle.dump(self.model, f)

    @classmethod
    def load(cls, path: Path) -> Classifier:
        meta = json.loads(path.with_suffix(".json").read_text())
        obj = cls(ClfSpec(**meta["spec"]), meta["features"])
        with open(path.with_suffix(".pkl"), "rb") as f:
            obj.model = pickle.load(f)
        return obj
