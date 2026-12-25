import os
from pathlib import Path

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

FEATURE_NAMES = [
    "amount",
    "items_count",
    "account_age_days",
    "is_international",
    "hour_of_day",
]

MODEL_PATH = Path(os.getenv("MODEL_PATH", "artifacts/risk_model.joblib"))


def train_and_save_model(model_path: Path = MODEL_PATH) -> Pipeline:
    rng = np.random.default_rng(42)
    n_samples = 2000

    amount = rng.uniform(100, 50000, size=n_samples)
    items_count = rng.integers(1, 16, size=n_samples)
    account_age_days = rng.integers(1, 1001, size=n_samples)
    is_international = rng.integers(0, 2, size=n_samples)
    hour_of_day = rng.integers(0, 24, size=n_samples)

    is_late_night = ((hour_of_day <= 5) | (hour_of_day >= 23)).astype(float)
    logits = (
        -2.2
        + 2.8 * (amount / 50000.0)
        + 0.9 * (items_count / 15.0)
        - 2.1 * (account_age_days / 1000.0)
        + 1.6 * is_international
        + 1.1 * is_late_night
        + rng.normal(0, 0.5, size=n_samples)
    )
    probs = 1.0 / (1.0 + np.exp(-logits))
    y = (probs >= 0.5).astype(int)

    X = np.column_stack(
        [amount, items_count, account_age_days, is_international, hour_of_day]
    )
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    pipeline = Pipeline(
        [
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=500)),
        ]
    )
    pipeline.fit(X_train, y_train)
    accuracy = pipeline.score(X_test, y_test)

    model_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, model_path)
    print(f"Saved model to {model_path} (holdout accuracy: {accuracy:.3f})", flush=True)
    return pipeline


def load_or_train_model(model_path: Path = MODEL_PATH) -> Pipeline:
    if model_path.exists():
        return joblib.load(model_path)
    return train_and_save_model(model_path)


if __name__ == "__main__":
    train_and_save_model()