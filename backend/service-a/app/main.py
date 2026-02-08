from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import requests
import logging
import uuid
import os
import time

from app.logger import log_event

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s"
)

app = FastAPI()

def _parse_origins():
    raw = os.environ.get("CORS_ALLOW_ORIGINS", "http://localhost:3000")
    return [o.strip() for o in raw.split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

RATE_LIMIT_DEFAULT = os.environ.get("RATE_LIMIT_DEFAULT", "120/minute")
limiter = Limiter(key_func=get_remote_address, default_limits=[RATE_LIMIT_DEFAULT])
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

REQUESTS_TOTAL = Counter(
    "service_a_requests_total",
    "Total requests handled by service A",
    ["status"],
)
LATENCY_MS = Histogram(
    "service_a_latency_ms",
    "Latency in milliseconds for service A",
    buckets=(50, 100, 250, 500, 750, 1000, 2000, 5000),
)
SERVICE_B_URL = os.environ.get("SERVICE_B_URL", "http://service-b:8000/process")


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/api")
def api(request: Request):
    request_id = str(uuid.uuid4())  # request_id generated when user hits GET /api
    start = time.time()
    log_event(
        service="service-a",
        level="info",
        event="api_request",
        details={},
        request_id=request_id
    )

    try:
        response = requests.get(    # Calling Service B
            SERVICE_B_URL, 
            timeout=2,
            headers={"X-Request-ID": request_id}  # Sending the ID to service B
            ) 
        data = response.json() # Returning full downstream data if it works.

        response_payload = {
            "service": "A",
            "status": "ok",
            "downstream": data,
        }
        REQUESTS_TOTAL.labels("success").inc()
        LATENCY_MS.observe(int((time.time() - start) * 1000))
        return response_payload

    except requests.Timeout:
        log_event(
            service="service-a",
            level="error",
            event="service_b_timeout",
            details={},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("timeout").inc()
        LATENCY_MS.observe(int((time.time() - start) * 1000))
        return {"service": "A", "status": "degraded", "request_id": request_id}
    except requests.ConnectionError as e:
        log_event(
            service="service-a",
            level="error",
            event="service_b_connection_error",
            details={"error": str(e)},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("connection_error").inc()
        LATENCY_MS.observe(int((time.time() - start) * 1000))
        return {"service": "A", "status": "degraded", "request_id": request_id}
    except ValueError as e:
        log_event(
            service="service-a",
            level="error",
            event="service_b_invalid_response",
            details={"error": str(e)},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("invalid_response").inc()
        LATENCY_MS.observe(int((time.time() - start) * 1000))
        return {"service": "A", "status": "degraded", "request_id": request_id}
    except Exception as e:
        log_event(
            service="service-a",
            level="error",
            event="service_b_failure",
            details={"error": str(e)},
            request_id=request_id
        )
        REQUESTS_TOTAL.labels("failure").inc()
        LATENCY_MS.observe(int((time.time() - start) * 1000))
        return {"service": "A", "status": "degraded", "request_id": request_id}

@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/health")
def health(request: Request):
    return {
        "service": "service-a",
        "status": "healthy"
    }


@app.get("/metrics/prometheus")
def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)