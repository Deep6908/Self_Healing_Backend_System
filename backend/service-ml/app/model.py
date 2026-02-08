"""Anomaly detection model using Isolation Forest."""
import os
import numpy as np
from sklearn.ensemble import IsolationForest

MODEL_PATH = os.environ.get("ML_MODEL_PATH", "/app/model.joblib")
_feature_names = ["request_count", "failure_count", "failure_rate", "avg_latency_ms", "circuit_open"]
_model = None


def _get_model():
    global _model
    if _model is None:
        _model = _train_and_save()
    return _model


def _generate_synthetic_data() -> tuple[np.ndarray, np.ndarray]:
    """Generate synthetic normal and anomaly samples for training."""
    np.random.seed(42)
    samples = []

    # Normal: low failure rate, low latency, circuit closed
    for _ in range(500):
        rc = np.random.randint(10, 500)
        fc = np.random.randint(0, int(rc * 0.1))
        fr = fc / rc
        lat = np.random.uniform(50, 400)
        co = 0
        samples.append([rc, fc, fr, lat, co])

    # Anomaly: high failure rate
    for _ in range(200):
        rc = np.random.randint(20, 300)
        fc = np.random.randint(int(rc * 0.3), rc)
        fr = fc / rc
        lat = np.random.uniform(100, 800)
        co = 0
        samples.append([rc, fc, fr, lat, co])

    # Anomaly: high latency
    for _ in range(200):
        rc = np.random.randint(20, 300)
        fc = np.random.randint(0, int(rc * 0.15))
        fr = fc / rc
        lat = np.random.uniform(1000, 3000)
        co = 0
        samples.append([rc, fc, fr, lat, co])

    # Anomaly: circuit open
    for _ in range(150):
        rc = np.random.randint(10, 200)
        fc = np.random.randint(5, rc)
        fr = fc / rc
        lat = np.random.uniform(200, 1500)
        co = 1
        samples.append([rc, fc, fr, lat, co])

    X = np.array(samples, dtype=np.float64)
    return X, _feature_names


def _train_and_save(force: bool = False) -> IsolationForest:
    """Train Isolation Forest on synthetic data and optionally save."""
    try:
        import joblib
        if os.path.exists(MODEL_PATH) and not force:
            model = joblib.load(MODEL_PATH)
            return model
    except ImportError:
        pass

    X, _ = _generate_synthetic_data()
    model = IsolationForest(
        n_estimators=100,
        contamination=0.2,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X)

    try:
        import joblib
        os.makedirs(os.path.dirname(MODEL_PATH) or ".", exist_ok=True)
        joblib.dump(model, MODEL_PATH)
    except Exception:
        pass

    return model


def predict(
    request_count: int,
    failure_count: int,
    failure_rate: float,
    avg_latency_ms: float,
    circuit_open: bool,
) -> dict:
    """
    Predict if current metrics indicate an anomaly.
    Returns dict with anomaly (bool), score (float), and raw prediction (-1=anomaly, 1=normal).
    """
    model = _get_model()

    X = np.array([[
        float(request_count),
        float(failure_count),
        float(failure_rate),
        float(avg_latency_ms),
        1.0 if circuit_open else 0.0,
    ]]).reshape(1, -1)

    raw = model.predict(X)[0]
    score = model.score_samples(X)[0]

    is_anomaly = raw == -1

    return {
        "anomaly": bool(is_anomaly),
        "score": float(score),
        "prediction": int(raw),
    }


def get_feature_names():
    return _feature_names.copy()


def retrain() -> None:
    """Force retrain and overwrite the model."""
    global _model
    _model = _train_and_save(force=True)
