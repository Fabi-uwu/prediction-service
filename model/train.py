"""Trains the late-delivery model on a synthetic dataset and saves it.

The data is synthetic (there is no public parcel-level dataset with these
features), generated from a known logistic ground truth plus noise, so the
achievable accuracy is known and the evaluation is honest about it:
`oracle_auc` is the AUC of the true generating probabilities, the ceiling any
model can reach on this data.

Usage: python model/train.py [--rows 60000] [--out model/artifacts]
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, roc_auc_score
from sklearn.model_selection import train_test_split

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "worker"))
from predictor.features import FEATURE_ORDER, WEATHER_CODES  # noqa: E402


def generate(rows: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    distance = rng.gamma(2.0, 25.0, rows).clip(0.1, 500)
    weight = rng.lognormal(0.5, 0.9, rows).clip(0.01, 70)
    hour = rng.integers(0, 24, rows)
    dow = rng.integers(0, 7, rows)
    load = rng.beta(2, 3, rows)
    weather = rng.choice(list(WEATHER_CODES.values()), rows, p=[0.7, 0.22, 0.08])

    # Non-linear ground truth: rush hour, weekends, overloaded carriers and storms
    # interact, which a linear model cannot fully capture.
    rush = ((hour >= 16) & (hour <= 19)).astype(float)
    logit = (
        -3.2
        + 0.012 * distance
        + 0.02 * weight
        + 1.1 * rush
        + 0.5 * (dow >= 5)
        + 3.0 * np.maximum(load - 0.6, 0) * 4
        + 0.7 * (weather == 1)
        + 1.8 * (weather == 2)
        + 0.9 * rush * (weather > 0)
    )
    prob = 1 / (1 + np.exp(-logit))
    y = rng.random(rows) < prob
    x = np.column_stack([distance, weight, hour, dow, load, weather]).astype(np.float64)
    return x, y.astype(int), prob


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=60000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", type=Path, default=Path(__file__).parent / "artifacts")
    args = ap.parse_args()
    if args.rows < 1000:
        ap.error("--rows must be >= 1000")

    x, y, prob = generate(args.rows, args.seed)
    x_tr, x_te, y_tr, y_te, _, p_te = train_test_split(x, y, prob, test_size=0.25, random_state=args.seed, stratify=y)

    baseline = LogisticRegression(max_iter=1000).fit(x_tr, y_tr)
    model = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05, max_leaf_nodes=31,
                                           categorical_features=[5], random_state=args.seed)
    model.fit(x_tr, y_tr)

    p_model = model.predict_proba(x_te)[:, 1]
    metrics = {
        "rows": args.rows,
        "late_rate": round(float(y.mean()), 4),
        "features": FEATURE_ORDER,
        "test_auc": round(roc_auc_score(y_te, p_model), 4),
        "test_brier": round(brier_score_loss(y_te, p_model), 4),
        "baseline_logistic_auc": round(roc_auc_score(y_te, baseline.predict_proba(x_te)[:, 1]), 4),
        "oracle_auc": round(roc_auc_score(y_te, p_te), 4),
    }

    args.out.mkdir(parents=True, exist_ok=True)
    model_path = args.out / "model.joblib"
    joblib.dump(model, model_path)
    metrics["model_version"] = hashlib.sha256(model_path.read_bytes()).hexdigest()[:12]
    (args.out / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(json.dumps(metrics, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
