import logging
from pathlib import Path
from typing import Any, Dict, Tuple

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

log = logging.getLogger(__name__)

FEATURE_COLS = ["cpu_usage_pct", "memory_pressure", "latency_ms",
                "error_rate", "request_rate", "pod_restarts"]


def load_data(data_path: Path) -> Tuple[np.ndarray, np.ndarray]:
    df = pd.read_csv(data_path)
    df[FEATURE_COLS] = df[FEATURE_COLS].fillna(df[FEATURE_COLS].median())
    X = df[FEATURE_COLS].values
    y = df["is_anomaly"].values if "is_anomaly" in df.columns else np.zeros(len(df))
    return X, y   # label: 1 = anomaly, 0 = normal


def split_data(X, y):
    """One deterministic 60/20/20 split shared by trainer and validator."""
    strat = lambda labels: labels if labels.sum() > 0 else None
    X_tmp, X_test, y_tmp, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=strat(y))
    X_train, X_val, y_train, y_val = train_test_split(
        X_tmp, y_tmp, test_size=0.25, random_state=42, stratify=strat(y_tmp))
    return (X_train, y_train), (X_val, y_val), (X_test, y_test)


def predict_labels(model, X):
    return np.where(model.predict(X) == -1, 1, 0)


def train_model(data_path: Path) -> Tuple[Pipeline, Dict[str, Any]]:
    (X_train, y_train), _, _ = split_data(*load_data(data_path))
    pipeline = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", IsolationForest(n_estimators=100, contamination=0.1, random_state=42, n_jobs=-1)),
    ])
    pipeline.fit(X_train)
    y_pred = predict_labels(pipeline, X_train)
    metrics = {
        "n_estimators": 100,
        "max_features": 1.0,
        "train_accuracy": float(accuracy_score(y_train, y_pred)),
        "train_f1": float(f1_score(y_train, y_pred, zero_division=0)),
    }
    log.info("Trainer done, train_f1=%.3f", metrics["train_f1"])
    return pipeline, metrics