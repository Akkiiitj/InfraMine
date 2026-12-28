import logging
from pathlib import Path
from typing import Any, Dict

from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score

from mlops.retraining.trainer import load_data, predict_labels, split_data

log = logging.getLogger(__name__)


def _score(model, X, y, prefix):
    pred = predict_labels(model, X)
    return {
        f"{prefix}_accuracy": float(accuracy_score(y, pred)),
        f"{prefix}_f1": float(f1_score(y, pred, zero_division=0)),
        f"{prefix}_precision": float(precision_score(y, pred, zero_division=0)),
        f"{prefix}_recall": float(recall_score(y, pred, zero_division=0)),
    }


def validate_model(model, data_path: Path) -> Dict[str, Any]:
    """Validation split: use this to choose and promote models."""
    _, (X, y), _ = split_data(*load_data(data_path))
    metrics = _score(model, X, y, "val")
    log.info("Validator done, val_f1=%.3f", metrics["val_f1"])
    return metrics


def test_model(model, data_path: Path) -> Dict[str, Any]:
    """Held-out split: run once, for the number you quote."""
    _, _, (X, y) = split_data(*load_data(data_path))
    return _score(model, X, y, "test")


test_model.__test__ = False   # not a pytest test