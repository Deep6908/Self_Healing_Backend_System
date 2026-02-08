from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import os
import requests
import time
import logging
import threading
import uuid

from app.auth import get_user_id_from_request
from app.logger import log_event
from app.storage import (
    init_db,
    insert_log,
    fetch_logs,
    insert_self_heal_event,
    fetch_self_heal_events,
    list_workspaces,
    create_workspace,
    get_workspace,
    list_scenarios,
    create_scenario,
    get_scenario,
    delete_scenario,
    DEFAULT_WORKSPACE_ID,
)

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
# Metrics (thread-safe)
# --------------------------------
REQUEST_COUNT = 0
TOTAL_LATENCY = 0
TOTAL_FAILURES = 0
CONSECUTIVE_FAILURES = 0
CIRCUIT_OPEN = False
HALF_OPEN = False
LAST_FAILURE_TIME = 0
LOG_BUFFER = []
LAST_HEALING_TIME = 0
LAST_HEALING_ACTION = None
LAST_HEALING_RESULT = None
LAST_HEALING_DETAILS = None
SELF_HEAL_EVENTS = []
_STATE_LOCK = threading.Lock()

FAILURE_THRESHOLD = 5
CIRCUIT_RESET_TIME = 10
MAX_LOGS = 200
SERVICE_C_URL = os.environ.get("SERVICE_C_URL", "http://service-c:8000/query")
SERVICE_C_BASE = os.environ.get("SERVICE_C_BASE", "http://service-c:8000")
ML_SERVICE_URL = os.environ.get("ML_SERVICE_URL", "http://service-ml:8000")
ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY")
MAX_RETRIES = 3
RETRY_DELAY = 0.2
RETRY_BACKOFF_FACTOR = 2
HEALING_COOLDOWN = int(os.environ.get("HEALING_COOLDOWN", "8"))
HEALING_PERSIST_WINDOW = int(os.environ.get("HEALING_PERSIST_WINDOW", "20"))
FAILURE_RATE_THRESHOLD = float(os.environ.get("FAILURE_RATE_THRESHOLD", "0.30"))
LATENCY_THRESHOLD_MS = int(os.environ.get("LATENCY_THRESHOLD_MS", "500"))
MAX_SELF_HEAL_EVENTS = 10

REQUESTS_TOTAL = Counter(
    "service_b_requests_total",
    "Total requests handled by service B",
    ["status"],
)
FAILURES_TOTAL = Counter(
    "service_b_failures_total",
    "Total failures observed by service B",
)
LATENCY_MS = Histogram(
    "service_b_latency_ms",
    "Latency in milliseconds for service B",
    buckets=(50, 100, 250, 500, 750, 1000, 2000, 5000),
)

init_db()


# --------------------------------
# Logging Helper
# --------------------------------
def record_log(service, level, event, request_id, details=None, user_id: str = "anonymous", workspace_id: str | None = None):
    request_id = request_id or str(uuid.uuid4())

    log_event(
        service=service,
        level=level,
        event=event,
        details=details or {},
        request_id=request_id
    )

    entry = {
        "timestamp": time.time(),
        "service": service,
        "level": level,
        "event": event,
        "request_id": request_id,
        "details": details or {},
        "user_id": user_id,
        "workspace_id": workspace_id or DEFAULT_WORKSPACE_ID,
    }

    with _STATE_LOCK:
        LOG_BUFFER.append(entry)
        if len(LOG_BUFFER) > MAX_LOGS:
            LOG_BUFFER.pop(0)

    insert_log(entry)


# --------------------------------
# PROCESS
# --------------------------------
def _is_retriable(exc: Exception, status_code: int | None) -> bool:
    """4xx errors are not retriable; 5xx, timeouts, connection errors are."""
    if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
        return True
    if status_code is not None and 400 <= status_code < 500:
        return False
    return True


def _snapshot_metrics():
    with _STATE_LOCK:
        rc, tf, tl, co = REQUEST_COUNT, TOTAL_FAILURES, TOTAL_LATENCY, CIRCUIT_OPEN
    failure_rate = (tf / rc) if rc else 0
    avg_latency = (tl / rc) if rc else 0
    return rc, tf, failure_rate, avg_latency, co


def _snapshot_healing():
    with _STATE_LOCK:
        return (
            LAST_HEALING_TIME,
            LAST_HEALING_ACTION,
            LAST_HEALING_RESULT,
            LAST_HEALING_DETAILS,
            CIRCUIT_OPEN,
        )


def _rule_anomaly(rc: int, failure_rate: float, avg_latency: float, circuit_open: bool) -> str | None:
    if rc == 0:
        return None
    if circuit_open:
        return "circuit_open"
    if failure_rate > FAILURE_RATE_THRESHOLD:
        return "high_failure_rate"
    if avg_latency > LATENCY_THRESHOLD_MS:
        return "high_latency"
    return None


def _push_self_heal_event(event: dict):
    with _STATE_LOCK:
        SELF_HEAL_EVENTS.append(event)
        if len(SELF_HEAL_EVENTS) > MAX_SELF_HEAL_EVENTS:
            SELF_HEAL_EVENTS.pop(0)
    insert_self_heal_event(event)


def require_admin_key(request: Request):
    if not ADMIN_API_KEY:
        return
    header_key = request.headers.get("X-Admin-Key")
    auth = request.headers.get("Authorization", "")
    bearer_key = auth.replace("Bearer ", "") if auth.startswith("Bearer ") else None
    if header_key != ADMIN_API_KEY and bearer_key != ADMIN_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


def _auto_heal_if_needed(request_id: str | None, user_id: str = "anonymous", workspace_id: str | None = None):
    """Auto-degrade and recover: try recovery first, then isolate if anomaly persists."""
    global LAST_HEALING_TIME, LAST_HEALING_ACTION, LAST_HEALING_RESULT, LAST_HEALING_DETAILS
    global CIRCUIT_OPEN, HALF_OPEN, LAST_FAILURE_TIME
    now = time.time()

    with _STATE_LOCK:
        last_time = LAST_HEALING_TIME
        last_action = LAST_HEALING_ACTION

    if now - last_time < HEALING_COOLDOWN:
        return None

    rc, tf, fr, avg, co = _snapshot_metrics()
    rule_based = _rule_anomaly(rc, fr, avg, co)

    ml_result = None
    if rc > 0:
        ml_result = _fetch_ml_prediction(rc, tf, fr, avg, co)

    ml_anomaly = bool(ml_result and ml_result.get("anomaly"))
    if not rule_based and not ml_anomaly:
        return None

    # If we already tried recovery recently and anomaly persists, isolate.
    if last_action == "recover" and (now - last_time) < HEALING_PERSIST_WINDOW:
        with _STATE_LOCK:
            CIRCUIT_OPEN = True
            HALF_OPEN = False
            LAST_FAILURE_TIME = now
            LAST_HEALING_TIME = now
            LAST_HEALING_ACTION = "isolate"
            LAST_HEALING_RESULT = "isolate"
            LAST_HEALING_DETAILS = None
        record_log("service-b", "error", "self_heal_isolate", request_id, user_id=user_id, workspace_id=workspace_id)
        _push_self_heal_event({
            "timestamp": now,
            "action": "isolate",
            "result": "enabled",
            "message": "Isolation mode enabled after persistent anomalies.",
            "user_id": user_id,
            "workspace_id": workspace_id or DEFAULT_WORKSPACE_ID,
        })
        return {"action": "isolate", "rule_based": rule_based, "ml": ml_anomaly}

    # Otherwise, attempt recovery by clearing chaos.
    ok_db, err_db = _forward_chaos("/chaos/db-up")
    ok_lat, err_lat = _forward_chaos("/chaos/latency-clear")

    with _STATE_LOCK:
        LAST_HEALING_TIME = now
        LAST_HEALING_ACTION = "recover"
        LAST_HEALING_DETAILS = {"db_up": ok_db, "latency_clear": ok_lat}

    if ok_db and ok_lat:
        with _STATE_LOCK:
            LAST_HEALING_RESULT = "recover_ok"
        record_log("service-b", "info", "self_heal_recover_ok", request_id, user_id=user_id, workspace_id=workspace_id)
        _push_self_heal_event({
            "timestamp": now,
            "action": "recover",
            "result": "success",
            "message": "Recovery successful. Database restored and latency cleared.",
            "user_id": user_id,
            "workspace_id": workspace_id or DEFAULT_WORKSPACE_ID,
        })
    else:
        with _STATE_LOCK:
            LAST_HEALING_RESULT = "recover_partial"
        record_log("service-b", "error", "self_heal_recover_partial", request_id, user_id=user_id, workspace_id=workspace_id)
        if not ok_db:
            record_log("service-b", "error", "self_heal_db_up_failed", request_id, user_id=user_id, workspace_id=workspace_id)
        if not ok_lat:
            record_log("service-b", "error", "self_heal_latency_clear_failed", request_id, user_id=user_id, workspace_id=workspace_id)
        _push_self_heal_event({
            "timestamp": now,
            "action": "recover",
            "result": "partial",
            "message": f"Recovery attempted. DB restored: {ok_db}. Latency cleared: {ok_lat}.",
            "user_id": user_id,
            "workspace_id": workspace_id or DEFAULT_WORKSPACE_ID,
        })

    return {
        "action": "recover",
        "rule_based": rule_based,
        "ml": ml_anomaly,
        "db_up": ok_db,
        "latency_clear": ok_lat,
        "errors": {"db_up": err_db, "latency_clear": err_lat},
    }


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/process")
def process(request: Request):
    global REQUEST_COUNT, TOTAL_LATENCY
    global TOTAL_FAILURES, CONSECUTIVE_FAILURES
    global CIRCUIT_OPEN, LAST_FAILURE_TIME, HALF_OPEN

    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    workspace_id = request.headers.get("X-Workspace-Id") or DEFAULT_WORKSPACE_ID
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    start = time.time()

    record_log("service-b", "info", "process_start", request_id, user_id=user_id, workspace_id=workspace_id)

    # --------------------------------
    # Circuit check
    # --------------------------------
    with _STATE_LOCK:
        circuit_open = CIRCUIT_OPEN
        half_open = HALF_OPEN
        last_failure = LAST_FAILURE_TIME

    if circuit_open:
        if time.time() - last_failure > CIRCUIT_RESET_TIME:
            with _STATE_LOCK:
                HALF_OPEN = True
                CIRCUIT_OPEN = False
            record_log("service-b", "info", "circuit_half_open", request_id, user_id=user_id, workspace_id=workspace_id)
        else:
            with _STATE_LOCK:
                REQUEST_COUNT += 1
            record_log("service-b", "error", "circuit_open", request_id, user_id=user_id, workspace_id=workspace_id)
            REQUESTS_TOTAL.labels("circuit_open").inc()
            _auto_heal_if_needed(request_id, user_id, workspace_id)
            return {
                "service": "B",
                "status": "degraded",
                "reason": "circuit breaker open"
            }

    # --------------------------------
    # Retry Loop (with exponential backoff, retriable-only retries)
    # --------------------------------
    attempt = 0
    last_status = None
    last_exc = None
    max_attempts = 1 if half_open else MAX_RETRIES  # half-open: single probe

    while attempt < max_attempts:
        try:
            response = requests.get(
                SERVICE_C_URL,
                timeout=2,
                headers={"X-Request-ID": request_id}
            )
            last_status = response.status_code

            if response.status_code != 200:
                raise requests.HTTPError(response=response)

            latency = int((time.time() - start) * 1000)

            with _STATE_LOCK:
                REQUEST_COUNT += 1
                TOTAL_LATENCY += latency
                CONSECUTIVE_FAILURES = 0
                HALF_OPEN = False

            record_log("service-b", "info", "process_success", request_id, user_id=user_id, workspace_id=workspace_id)
            REQUESTS_TOTAL.labels("success").inc()
            LATENCY_MS.observe(latency)
            _auto_heal_if_needed(request_id, user_id, workspace_id)

            return {
                "service": "B",
                "status": "processed",
                "data": response.json()
            }

        except requests.HTTPError as e:
            last_exc = e
            last_status = getattr(e.response, "status_code", None) if e.response else None
            if not _is_retriable(e, last_status):
                break
            attempt += 1
            record_log("service-b", "error", f"retry_failed_attempt_{attempt}", request_id, user_id=user_id, workspace_id=workspace_id)
            delay = RETRY_DELAY * (RETRY_BACKOFF_FACTOR ** (attempt - 1))
            time.sleep(delay)
        except (requests.Timeout, requests.ConnectionError) as e:
            last_exc = e
            last_status = None
            attempt += 1
            record_log("service-b", "error", f"retry_failed_attempt_{attempt}", request_id, user_id=user_id, workspace_id=workspace_id)
            if half_open:
                break
            delay = RETRY_DELAY * (RETRY_BACKOFF_FACTOR ** (attempt - 1))
            time.sleep(delay)
        except Exception as e:
            last_exc = e
            last_status = None
            attempt += 1
            record_log("service-b", "error", f"retry_failed_attempt_{attempt}", request_id, user_id=user_id, workspace_id=workspace_id)
            if half_open:
                break
            delay = RETRY_DELAY * (RETRY_BACKOFF_FACTOR ** (attempt - 1))
            time.sleep(delay)

    # --------------------------------
    # Failure (actual request was made to C)
    # --------------------------------
    with _STATE_LOCK:
        REQUEST_COUNT += 1
        TOTAL_FAILURES += 1
        CONSECUTIVE_FAILURES += 1
        LAST_FAILURE_TIME = time.time()
        tripped = False
        if half_open:
            CIRCUIT_OPEN = True
            HALF_OPEN = False
            tripped = True
        elif CONSECUTIVE_FAILURES >= FAILURE_THRESHOLD:
            CIRCUIT_OPEN = True
            tripped = True

    record_log("service-b", "error", "downstream_unavailable", request_id, user_id=user_id, workspace_id=workspace_id)
    if tripped:
        record_log("service-b", "error", "circuit_tripped", request_id, user_id=user_id, workspace_id=workspace_id)
    REQUESTS_TOTAL.labels("failure").inc()
    FAILURES_TOTAL.inc()
    _auto_heal_if_needed(request_id, user_id, workspace_id)

    return {
        "service": "B",
        "status": "degraded",
        "reason": "service-c unavailable"
    }


# --------------------------------
# HEALTH
# --------------------------------
# @app.get("/health")
# def health():

#     issue = detect_anomaly()

#     if issue:
#         status = "degraded"
#     else:
#         status = "healthy"

#     return {
#         "service": "service-b",
#         "status": status,
#         "circuit_open": CIRCUIT_OPEN,
#         "anomaly": issue,
#         "failure_rate": round(
#             TOTAL_FAILURES / REQUEST_COUNT, 2
#         ) if REQUEST_COUNT else 0,
#         "avg_latency": int(
#             TOTAL_LATENCY / REQUEST_COUNT
#         ) if REQUEST_COUNT else 0
#     }

@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/health")
def health(request: Request):
    with _STATE_LOCK:
        rc, tl, tf, co = REQUEST_COUNT, TOTAL_LATENCY, TOTAL_FAILURES, CIRCUIT_OPEN

    avg_latency = (tl / rc) if rc else 0
    failure_rate = (tf / rc) if rc else 0
    degraded = co or failure_rate > FAILURE_RATE_THRESHOLD or avg_latency > LATENCY_THRESHOLD_MS

    return {
        "service": "service-b",
        "status": "degraded" if degraded else "healthy",
        "circuit_open": co,
        "failure_rate": round(failure_rate, 2),
        "avg_latency": int(avg_latency)
    }



# --------------------------------
# METRICS
# --------------------------------
@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/metrics")
def metrics(request: Request):
    with _STATE_LOCK:
        rc, tl, tf, co = REQUEST_COUNT, TOTAL_LATENCY, TOTAL_FAILURES, CIRCUIT_OPEN

    avg_latency = (tl / rc) if rc else 0
    failure_rate = (tf / rc) if rc else 0

    return {
        "service": "service-b",
        "request_count": rc,
        "average_latency_ms": int(avg_latency),
        "failure_count": tf,
        "failure_rate": round(failure_rate, 2),
        "circuit_open": co
    }


@app.get("/metrics/prometheus")
def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# --------------------------------
# DEBUG (account isolation)
# --------------------------------
@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/api/me")
def api_me(request: Request):
    """Returns resolved user_id for debugging account isolation."""
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    return {"user_id": user_id}


# --------------------------------
# LOGS
# --------------------------------
@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/logs")
def get_logs(request: Request):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    workspace_id = request.headers.get("X-Workspace-Id") or request.query_params.get("workspace_id") or DEFAULT_WORKSPACE_ID
    logs = fetch_logs(MAX_LOGS, user_id=user_id, workspace_id=workspace_id)
    # Ensure every log has a displayable request_id (legacy DB rows may have NULL)
    for i, log in enumerate(logs):
        if not log.get("request_id"):
            log["request_id"] = f"legacy-{i}"
    return {
        "service": "service-b",
        "logs": logs
    }


# --------------------------------
# CHAOS → forward to service C
# --------------------------------
def _forward_chaos(path: str, method: str = "POST") -> tuple[bool, str | None]:
    """Forward chaos command to Service C. Returns (success, error_message)."""
    try:
        headers = {}
        if ADMIN_API_KEY:
            headers["X-Admin-Key"] = ADMIN_API_KEY
        r = requests.request(method, f"{SERVICE_C_BASE}{path}", timeout=3, headers=headers)
        r.raise_for_status()
        return True, None
    except requests.RequestException as e:
        return False, str(e)


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/db-down")
def chaos_db_down(request: Request):
    require_admin_key(request)
    ok, err = _forward_chaos("/chaos/db-down")
    if not ok:
        return JSONResponse(
            {"chaos": "db-down", "enabled": False, "error": err},
            status_code=503
        )
    return {"chaos": "db-down", "enabled": True}


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/db-up")
def chaos_db_up(request: Request):
    require_admin_key(request)
    ok, err = _forward_chaos("/chaos/db-up")
    if not ok:
        return JSONResponse(
            {"chaos": "db-up", "enabled": True, "error": err},
            status_code=503
        )
    return {"chaos": "db-up", "enabled": False}


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/latency-on")
def chaos_latency_on(request: Request):
    require_admin_key(request)
    ok, err = _forward_chaos("/chaos/latency/1500")
    if not ok:
        return JSONResponse(
            {"chaos": "latency", "enabled": False, "error": err},
            status_code=503
        )
    return {"chaos": "latency", "enabled": True}


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/chaos/latency-off")
def chaos_latency_off(request: Request):
    require_admin_key(request)
    ok, err = _forward_chaos("/chaos/latency-clear")
    if not ok:
        return JSONResponse(
            {"chaos": "latency", "enabled": True, "error": err},
            status_code=503
        )
    return {"chaos": "latency", "enabled": False}


# --------------------------------
# WORKSPACES
# --------------------------------
@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/workspaces")
def api_list_workspaces(request: Request):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    default = [{"id": DEFAULT_WORKSPACE_ID, "name": "Default", "created_at": 0}]
    if user_id == "anonymous":
        return {"workspaces": default}
    custom = list_workspaces(user_id)
    return {"workspaces": default + custom}


class WorkspaceCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.post("/workspaces")
def api_create_workspace(request: Request, payload: WorkspaceCreate):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    if user_id == "anonymous":
        raise HTTPException(status_code=401, detail="Sign in to create workspaces")
    ws = create_workspace(user_id, payload.name.strip())
    return ws


# --------------------------------
# SCENARIOS
# --------------------------------
class ScenarioStep(BaseModel):
    type: str = Field(..., pattern="^(dbdown|dbup|latencyon|latencyoff|load)$")
    delay_after_ms: int = Field(default=0, ge=0, le=120000)
    load_count: int = Field(default=10, ge=1, le=100)
    load_delay_ms: int = Field(default=200, ge=0, le=5000)


class ScenarioCreate(BaseModel):
    workspace_id: str = Field(default=DEFAULT_WORKSPACE_ID)
    name: str = Field(..., min_length=1, max_length=100)
    steps: list[ScenarioStep] = Field(..., min_length=1, max_length=20)


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/scenarios")
def api_list_scenarios(request: Request):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    workspace_id = request.headers.get("X-Workspace-Id") or request.query_params.get("workspace_id") or DEFAULT_WORKSPACE_ID
    scenarios = list_scenarios(user_id, workspace_id)
    return {"scenarios": scenarios}


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.post("/scenarios")
def api_create_scenario(request: Request, payload: ScenarioCreate):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    if user_id == "anonymous":
        raise HTTPException(status_code=401, detail="Sign in to create scenarios")
    steps = [{"type": s.type, "delay_after_ms": s.delay_after_ms, "load_count": s.load_count, "load_delay_ms": s.load_delay_ms} for s in payload.steps]
    sc = create_scenario(user_id, payload.workspace_id, payload.name.strip(), steps)
    return sc


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/scenarios/{scenario_id}")
def api_get_scenario(request: Request, scenario_id: str):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    sc = get_scenario(scenario_id, user_id)
    if not sc:
        raise HTTPException(status_code=404, detail="Scenario not found")
    return sc


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.delete("/scenarios/{scenario_id}")
def api_delete_scenario(request: Request, scenario_id: str):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    if user_id == "anonymous":
        raise HTTPException(status_code=401, detail="Sign in to delete scenarios")
    if not delete_scenario(scenario_id, user_id):
        raise HTTPException(status_code=404, detail="Scenario not found")
    return {"ok": True}


def _call_process(auth: str | None, workspace_id: str | None, request_id: str) -> tuple[bool, int]:
    """Call our own /process endpoint so load shows in metrics and logs."""
    base = os.environ.get("SERVICE_B_PUBLIC_URL", "http://127.0.0.1:8000")
    url = f"{base.rstrip('/')}/process"
    headers = {"X-Request-ID": request_id or str(uuid.uuid4())}
    if auth:
        headers["Authorization"] = auth
    if workspace_id:
        headers["X-Workspace-Id"] = workspace_id
    try:
        r = requests.get(url, timeout=5, headers=headers)
        return True, r.status_code
    except Exception:
        return False, 0


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/scenarios/{scenario_id}/run")
def api_run_scenario(request: Request, scenario_id: str):
    require_admin_key(request)
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    auth = request.headers.get("Authorization")
    workspace_id = request.headers.get("X-Workspace-Id") or DEFAULT_WORKSPACE_ID
    sc = get_scenario(scenario_id, user_id)
    if not sc:
        raise HTTPException(status_code=404, detail="Scenario not found")
    steps = sc.get("steps") or []
    results = []
    for step in steps:
        stype = step.get("type", "")
        delay_ms = int(step.get("delay_after_ms") or 0)
        if stype == "dbdown":
            ok, err = _forward_chaos("/chaos/db-down")
            results.append({"step": "dbdown", "ok": ok, "error": err})
        elif stype == "dbup":
            ok, err = _forward_chaos("/chaos/db-up")
            results.append({"step": "dbup", "ok": ok, "error": err})
        elif stype == "latencyon":
            ok, err = _forward_chaos("/chaos/latency/1500")
            results.append({"step": "latencyon", "ok": ok, "error": err})
        elif stype == "latencyoff":
            ok, err = _forward_chaos("/chaos/latency-clear")
            results.append({"step": "latencyoff", "ok": ok, "error": err})
        elif stype == "load":
            count = int(step.get("load_count") or 10)
            ld = int(step.get("load_delay_ms") or 200)
            ok_count = 0
            for i in range(count):
                ok, status = _call_process(auth, workspace_id, f"scenario-{scenario_id}-{i}")
                if ok and status == 200:
                    ok_count += 1
                time.sleep(ld / 1000.0)
            results.append({"step": "load", "ok": True, "requests": count, "ok_count": ok_count})
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
    return {"scenario_id": scenario_id, "results": results}


# --------------------------------
# ANOMALY DETECTION
# --------------------------------
def detect_anomaly():
    rc, _, fr, avg, co = _snapshot_metrics()
    return _rule_anomaly(rc, fr, avg, co)


def _fetch_ml_prediction(rc: int, tf: int, fr: float, lat: float, co: bool) -> dict | None:
    """Call ML service for anomaly prediction. Returns None if ML service unavailable."""
    try:
        r = requests.post(
            f"{ML_SERVICE_URL}/predict",
            json={
                "request_count": rc,
                "failure_count": tf,
                "failure_rate": round(fr, 4),
                "avg_latency_ms": lat,
                "circuit_open": co,
            },
            timeout=2,
        )
        r.raise_for_status()
        return r.json()
    except requests.RequestException:
        return None


class ThresholdsUpdate(BaseModel):
    failure_rate_threshold: float | None = Field(default=None, ge=0, le=1)
    latency_threshold_ms: int | None = Field(default=None, ge=0, le=60000)


@app.get("/self-heal/thresholds")
def get_self_heal_thresholds():
    return {
        "failure_rate_threshold": FAILURE_RATE_THRESHOLD,
        "latency_threshold_ms": LATENCY_THRESHOLD_MS,
        "cooldown_seconds": HEALING_COOLDOWN,
        "persist_window_seconds": HEALING_PERSIST_WINDOW,
    }


@limiter.limit(RATE_LIMIT_ADMIN)
@app.post("/self-heal/thresholds")
def update_self_heal_thresholds(payload: ThresholdsUpdate, request: Request):
    require_admin_key(request)
    global FAILURE_RATE_THRESHOLD, LATENCY_THRESHOLD_MS
    updated = {}
    with _STATE_LOCK:
        if payload.failure_rate_threshold is not None:
            FAILURE_RATE_THRESHOLD = payload.failure_rate_threshold
            updated["failure_rate_threshold"] = FAILURE_RATE_THRESHOLD
        if payload.latency_threshold_ms is not None:
            LATENCY_THRESHOLD_MS = payload.latency_threshold_ms
            updated["latency_threshold_ms"] = LATENCY_THRESHOLD_MS
    if updated:
        record_log("service-b", "info", "self_heal_thresholds_updated", None)
    return {
        "updated": updated,
        "failure_rate_threshold": FAILURE_RATE_THRESHOLD,
        "latency_threshold_ms": LATENCY_THRESHOLD_MS,
    }


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/self-heal/status")
def self_heal_status(request: Request):
    user_id = get_user_id_from_request(request.headers.get("Authorization"))
    workspace_id = request.headers.get("X-Workspace-Id") or request.query_params.get("workspace_id") or DEFAULT_WORKSPACE_ID
    rc, tf, failure_rate, avg_latency, co = _snapshot_metrics()
    rule_based = _rule_anomaly(rc, failure_rate, avg_latency, co)

    ml_result = None
    if rc > 0:
        ml_result = _fetch_ml_prediction(rc, tf, failure_rate, avg_latency, co)
    ml_anomaly = bool(ml_result and ml_result.get("anomaly"))

    now = time.time()
    last_time, last_action, last_result, last_details, circuit_open = _snapshot_healing()
    seconds_since = (now - last_time) if last_time else None

    if last_action == "recover" and seconds_since is not None and seconds_since < HEALING_COOLDOWN:
        state = "recovering"
        message = "Attempting recovery by clearing injected faults."
    elif last_action == "isolate" and circuit_open:
        state = "isolating"
        message = "Isolation mode active to prevent cascading failures."
    elif rule_based or ml_anomaly:
        state = "monitoring"
        message = "Anomaly detected; monitoring and preparing recovery."
    else:
        state = "idle"
        message = "No anomalies detected. Monitoring normally."

    recent_events = fetch_self_heal_events(5, user_id=user_id, workspace_id=workspace_id)

    return {
        "state": state,
        "message": message,
        "self_healing_active": bool(rule_based or ml_anomaly),
        "last_action": last_action,
        "last_action_result": last_result,
        "last_action_time": last_time if last_time else None,
        "seconds_since_last_action": int(seconds_since) if seconds_since is not None else None,
        "cooldown_seconds": HEALING_COOLDOWN,
        "persist_window_seconds": HEALING_PERSIST_WINDOW,
        "failure_rate_threshold": FAILURE_RATE_THRESHOLD,
        "latency_threshold_ms": LATENCY_THRESHOLD_MS,
        "details": last_details,
        "recent_events": recent_events,
        "rule_based": rule_based,
        "ml": {
            "anomaly": ml_anomaly,
            "score": ml_result.get("score") if ml_result else None
        },
    }


@limiter.limit(RATE_LIMIT_DEFAULT)
@app.get("/anomaly")
def anomaly(request: Request):
    rc, tf, failure_rate, avg_latency, co = _snapshot_metrics()
    rule_based = _rule_anomaly(rc, failure_rate, avg_latency, co)

    ml_result = None
    if rc > 0:
        ml_result = _fetch_ml_prediction(rc, tf, failure_rate, avg_latency, co)

    result = {
        "anomaly": rule_based,
        "self_healing_active": bool(rule_based),
    }

    if ml_result is not None:
        result["ml"] = {
            "anomaly": ml_result.get("anomaly", False),
            "score": ml_result.get("score"),
            "self_healing_recommended": ml_result.get("self_healing_recommended", False),
        }
        result["self_healing_active"] = result["self_healing_active"] or result["ml"]["self_healing_recommended"]

    return result
