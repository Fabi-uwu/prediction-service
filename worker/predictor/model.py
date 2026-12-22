import hashlib
from pathlib import Path

import joblib

from predictor.features import Delivery, to_matrix

LATE_THRESHOLD = 0.5


class Predictor:
    def __init__(self, model_path: str):
        path = Path(model_path)
        if not path.is_file():
            raise FileNotFoundError(f"model not found at {path}; run model/train.py first")
        self.version = hashlib.sha256(path.read_bytes()).hexdigest()[:12]
        # joblib unpickles: only load artifacts produced by our own model/train.py, never user uploads.
        self.model = joblib.load(path)

    def predict(self, deliveries: list[Delivery]) -> list[dict]:
        """Scores a whole batch in one vectorized call."""
        if not deliveries:
            return []
        probs = self.model.predict_proba(to_matrix(deliveries))[:, 1]
        return [
            {"late_probability": round(float(p), 4), "late": bool(p >= LATE_THRESHOLD), "model_version": self.version}
            for p in probs
        ]
