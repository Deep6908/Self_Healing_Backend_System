from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import os
import time
import random
import logging

from app.logger import log_event

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s"
)

app = FastAPI()

def _parse_origins():
    raw = os.environ.get("CORS_ALLOW_ORIGINS", "http://localhost:3000")
    return [o.strip() for o in raw.split(",") if o.strip()]

RATE_LIMIT_DEFAULT = os.environ.get("RATE_LIMIT_DEFAULT", "120/minute")
RATE_LIMIT_ADMIN = os.environ.get("RATE_LIMIT_ADMIN", "30/minute")
ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY")
limiter = Limiter(key_func=get_remote_address, default_limits=[RATE_LIMIT_DEFAULT])
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

REQUESTS_TOTAL = Counter(
    "service_c_requests_total",
    "Total requests handled by service C",
    ["status"],
)
LATENCY_HIST = Histogram(
    "service_c_latency_ms",
    "Latency in milliseconds for service C",
    buckets=(50, 100, 250, 500, 750, 1000, 2000, 5000),
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_origins(),
    allow_methods=["*"],
    allow_headers=["*"],
)

# -----------------------------
# Chaos state (in-memory)
# -----------------------------
DB_DOWN = False
INJECT_LATENCY = False
LATENCY_MS = 0


def require_admin_key(request: Request):
    if not ADMIN_API_KEY:
        return
    header_key = request.headers.get("X-Admin-Key")
    auth = request.headers.get("Authorization", "")
    bearer_key = auth.replace("Bearer ", "") if auth.startswith("Bearer ") else None
    if header_key != ADMIN_API_KEY and bearer_key != ADMIN_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


# -----------------------------
# Chaos control endpoints
# -----------------------------
@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/db-down")
def db_down(request: Request):
    require_admin_key(request)
    global DB_DOWN
    DB_DOWN = True
    return {"status": "db_down"}

@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/db-up")
def db_up(request: Request):
    require_admin_key(request)
    global DB_DOWN
    DB_DOWN = False
    return {"status": "db_up"}

@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/latency/{ms}")
def inject_latency(ms: int, request: Request):
    require_admin_key(request)
    global INJECT_LATENCY, LATENCY_MS
    INJECT_LATENCY = True
    LATENCY_MS = ms
    return {"latency_ms": ms}

@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/latency-clear")
def clear_latency(request: Request):
    require_admin_key(request)
    global INJECT_LATENCY, LATENCY_MS
    INJECT_LATENCY = False
    LATENCY_MS = 0
    return {"status": "latency_cleared"}


# -----------------------------
# Main query endpoint
# -----------------------------
@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/query")
def query(request: Request):
    request_id = request.headers.get("X-Request-ID")
    start = time.time()

    log_event(
        service="service-c",
        level="info",
        event="db_query_start",
        details={},
        request_id=request_id
    )

    # Simulate DB down
    if DB_DOWN:
        latency = int((time.time() - start) * 1000)

        log_event(
            service="service-c",
            level="error",
            event="db_down",
            details={"latency_ms": latency},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("db_down").inc()
        LATENCY_HIST.observe(latency)
        raise HTTPException(status_code=503, detail="Database unavailable")

    # Inject artificial latency
    if INJECT_LATENCY:
        time.sleep(LATENCY_MS / 1000)

    # Random failure (chaos-lite)
    if random.random() < 0.2:
        latency = int((time.time() - start) * 1000)

        log_event(
            service="service-c",
            level="error",
            event="db_timeout",
            details={"latency_ms": latency},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("timeout").inc()
        LATENCY_HIST.observe(latency)
        raise HTTPException(status_code=504, detail="DB timeout")

    latency = int((time.time() - start) * 1000)

    log_event(
        service="service-c",
        level="info",
        event="db_query_success",
        details={"latency_ms": latency},
        request_id=request_id
    )
    REQUESTS_TOTAL.labels("success").inc()
    LATENCY_HIST.observe(latency)

    return {
        "result": "ok",
        "latency_ms": latency
    }


@app.get("/metrics/prometheus")
def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/health")
def health(request: Request):
    return {"status": "healthy", "service": "service-c"}
