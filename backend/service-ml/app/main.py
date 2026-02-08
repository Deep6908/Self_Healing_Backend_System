"""ML Service - Anomaly detection for self-healing backend."""
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from pydantic import BaseModel, Field
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
import os

from app.model import predict as ml_predict, get_feature_names, retrain

app = FastAPI(title="ML Anomaly Service", version="0.1.0")

def _parse_origins():
    raw = os.environ.get("CORS_ALLOW_ORIGINS", "http://localhost:3000")
    return [o.strip() for o in raw.split(",") if o.strip()]

RATE_LIMIT_DEFAULT = os.environ.get("RATE_LIMIT_DEFAULT", "120/minute")
RATE_LIMIT_ADMIN = os.environ.get("RATE_LIMIT_ADMIN", "30/minute")
ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY")
limiter = Limiter(key_func=get_remote_address, default_limits=[RATE_LIMIT_DEFAULT])
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --------------------------------
# Request/Response models
# --------------------------------
class MetricsInput(BaseModel):
    request_count: int = Field(ge=0, description="Total request count")
    failure_count: int = Field(ge=0, description="Total failure count")
    failure_rate: float = Field(ge=0, le=1, description="Failure rate 0-1")
    avg_latency_ms: float = Field(ge=0, description="Average latency in ms")
    circuit_open: bool = Field(description="Whether circuit breaker is open")


# --------------------------------
# Endpoints
# --------------------------------
@app.get("/health")
def health():
    return {"service": "service-ml", "status": "healthy", "model": "isolation_forest"}


def require_admin_key(request: Request):
    if not ADMIN_API_KEY:
        return
    header_key = request.headers.get("X-Admin-Key")
    auth = request.headers.get("Authorization", "")
    bearer_key = auth.replace("Bearer ", "") if auth.startswith("Bearer ") else None
    if header_key != ADMIN_API_KEY and bearer_key != ADMIN_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.post("/predict")
def predict_anomaly(metrics: MetricsInput, request: Request):
    """Predict if the given metrics indicate an anomaly."""
    try:
        result = ml_predict(
            request_count=metrics.request_count,
            failure_count=metrics.failure_count,
            failure_rate=metrics.failure_rate,
            avg_latency_ms=metrics.avg_latency_ms,
            circuit_open=metrics.circuit_open,
        )
        return {
            "anomaly": result["anomaly"],
            "score": round(result["score"], 4),
            "prediction": result["prediction"],
            "self_healing_recommended": result["anomaly"],
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/features")
def features():
    """Return the feature names used by the model."""
    return {"features": get_feature_names()}


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/retrain")
def retrain_model(request: Request):
    require_admin_key(request)
    retrain()
    return {"status": "ok", "message": "Model retrained with synthetic data"}
