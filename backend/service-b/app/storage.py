import json
import os
import sqlite3
import threading
import uuid
from typing import Any

DB_PATH = os.environ.get("SERVICE_B_DB_PATH", "/app/data/service_b.db")
_DB_LOCK = threading.Lock()

DEFAULT_WORKSPACE_ID = "default"


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL,
                service TEXT,
                level TEXT,
                event TEXT,
                request_id TEXT,
                details TEXT,
                user_id TEXT,
                workspace_id TEXT
            )
            """
        )
        try:
            cur.execute("ALTER TABLE logs ADD COLUMN user_id TEXT")
        except Exception:
            pass
        try:
            cur.execute("ALTER TABLE logs ADD COLUMN workspace_id TEXT")
        except Exception:
            pass
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS self_heal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL,
                action TEXT,
                result TEXT,
                message TEXT,
                user_id TEXT,
                workspace_id TEXT
            )
            """
        )
        try:
            cur.execute("ALTER TABLE self_heal_events ADD COLUMN user_id TEXT")
        except Exception:
            pass
        try:
            cur.execute("ALTER TABLE self_heal_events ADD COLUMN workspace_id TEXT")
        except Exception:
            pass
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS workspaces (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                name TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scenarios (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                name TEXT NOT NULL,
                steps TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        conn.commit()
        conn.close()


def insert_log(entry: dict[str, Any]) -> None:
    ws_id = entry.get("workspace_id") or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        conn.execute(
            """
            INSERT INTO logs (timestamp, service, level, event, request_id, details, user_id, workspace_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                entry.get("timestamp"),
                entry.get("service"),
                entry.get("level"),
                entry.get("event"),
                entry.get("request_id"),
                json.dumps(entry.get("details") or {}),
                entry.get("user_id", "anonymous"),
                ws_id,
            ),
        )
        conn.commit()
        conn.close()


def fetch_logs(
    limit: int = 200,
    user_id: str | None = None,
    workspace_id: str | None = None,
) -> list[dict[str, Any]]:
    ws = workspace_id or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        if user_id:
            cur.execute(
                """
                SELECT timestamp, service, level, event, request_id, details
                FROM logs
                WHERE user_id = ?
                  AND (workspace_id = ? OR (workspace_id IS NULL AND ? = ?))
                ORDER BY id DESC
                LIMIT ?
                """,
                (user_id, ws, ws, DEFAULT_WORKSPACE_ID, limit),
            )
        else:
            cur.execute(
                """
                SELECT timestamp, service, level, event, request_id, details
                FROM logs
                WHERE (user_id IS NULL OR user_id = 'anonymous')
                  AND (workspace_id = ? OR (workspace_id IS NULL AND ? = ?))
                ORDER BY id DESC
                LIMIT ?
                """,
                (ws, ws, DEFAULT_WORKSPACE_ID, limit),
            )
        rows = cur.fetchall()
        conn.close()

    logs = []
    for row in reversed(rows):
        ts, service, level, event, request_id, details = row
        logs.append(
            {
                "timestamp": ts,
                "service": service,
                "level": level,
                "event": event,
                "request_id": request_id,
                "details": json.loads(details) if details else {},
            }
        )
    return logs


def insert_self_heal_event(event: dict[str, Any]) -> None:
    ws_id = event.get("workspace_id") or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        conn.execute(
            """
            INSERT INTO self_heal_events (timestamp, action, result, message, user_id, workspace_id)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event.get("timestamp"),
                event.get("action"),
                event.get("result"),
                event.get("message"),
                event.get("user_id", "anonymous"),
                ws_id,
            ),
        )
        conn.commit()
        conn.close()


def fetch_self_heal_events(
    limit: int = 5,
    user_id: str | None = None,
    workspace_id: str | None = None,
) -> list[dict[str, Any]]:
    ws = workspace_id or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        if user_id:
            cur.execute(
                """
                SELECT timestamp, action, result, message
                FROM self_heal_events
                WHERE user_id = ?
                  AND (workspace_id = ? OR (workspace_id IS NULL AND ? = ?))
                ORDER BY id DESC
                LIMIT ?
                """,
                (user_id, ws, ws, DEFAULT_WORKSPACE_ID, limit),
            )
        else:
            cur.execute(
                """
                SELECT timestamp, action, result, message
                FROM self_heal_events
                WHERE (user_id IS NULL OR user_id = 'anonymous')
                  AND (workspace_id = ? OR (workspace_id IS NULL AND ? = ?))
                ORDER BY id DESC
                LIMIT ?
                """,
                (ws, ws, DEFAULT_WORKSPACE_ID, limit),
            )
        rows = cur.fetchall()
        conn.close()

    events = []
    for row in reversed(rows):
        ts, action, result, message = row
        events.append(
            {
                "timestamp": ts,
                "action": action,
                "result": result,
                "message": message,
            }
        )
    return events


# --------------------------------
# Workspaces
# --------------------------------
def list_workspaces(user_id: str) -> list[dict[str, Any]]:
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        cur.execute(
            "SELECT id, name, created_at FROM workspaces WHERE user_id = ? ORDER BY created_at ASC",
            (user_id,),
        )
        rows = cur.fetchall()
        conn.close()
    return [
        {"id": r[0], "name": r[1], "created_at": r[2]}
        for r in rows
    ]


def create_workspace(user_id: str, name: str) -> dict[str, Any]:
    import time
    ws_id = str(uuid.uuid4())
    created = time.time()
    with _DB_LOCK:
        conn = _connect()
        conn.execute(
            "INSERT INTO workspaces (id, user_id, name, created_at) VALUES (?, ?, ?, ?)",
            (ws_id, user_id, name, created),
        )
        conn.commit()
        conn.close()
    return {"id": ws_id, "name": name, "created_at": created}


def get_workspace(workspace_id: str, user_id: str) -> dict[str, Any] | None:
    if workspace_id == DEFAULT_WORKSPACE_ID:
        return {"id": DEFAULT_WORKSPACE_ID, "name": "Default", "created_at": 0}
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        cur.execute(
            "SELECT id, name, created_at FROM workspaces WHERE id = ? AND user_id = ?",
            (workspace_id, user_id),
        )
        row = cur.fetchone()
        conn.close()
    if not row:
        return None
    return {"id": row[0], "name": row[1], "created_at": row[2]}


# --------------------------------
# Scenarios
# --------------------------------
def list_scenarios(user_id: str, workspace_id: str | None = None) -> list[dict[str, Any]]:
    ws = workspace_id or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, workspace_id, name, steps, created_at
            FROM scenarios
            WHERE user_id = ?
              AND (workspace_id = ? OR (workspace_id IS NULL AND ? = ?))
            ORDER BY created_at DESC
            """,
            (user_id, ws, ws, DEFAULT_WORKSPACE_ID),
        )
        rows = cur.fetchall()
        conn.close()
    return [
        {
            "id": r[0],
            "workspace_id": r[1],
            "name": r[2],
            "steps": json.loads(r[3]) if r[3] else [],
            "created_at": r[4],
        }
        for r in rows
    ]


def create_scenario(
    user_id: str,
    workspace_id: str,
    name: str,
    steps: list[dict[str, Any]],
) -> dict[str, Any]:
    import time
    sc_id = str(uuid.uuid4())
    created = time.time()
    ws = workspace_id or DEFAULT_WORKSPACE_ID
    with _DB_LOCK:
        conn = _connect()
        conn.execute(
            "INSERT INTO scenarios (id, workspace_id, user_id, name, steps, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (sc_id, ws, user_id, name, json.dumps(steps), created),
        )
        conn.commit()
        conn.close()
    return {"id": sc_id, "workspace_id": ws, "name": name, "steps": steps, "created_at": created}


def get_scenario(scenario_id: str, user_id: str) -> dict[str, Any] | None:
    with _DB_LOCK:
        conn = _connect()
        cur = conn.cursor()
        cur.execute(
            "SELECT id, workspace_id, name, steps, created_at FROM scenarios WHERE id = ? AND user_id = ?",
            (scenario_id, user_id),
        )
        row = cur.fetchone()
        conn.close()
    if not row:
        return None
    return {
        "id": row[0],
        "workspace_id": row[1],
        "name": row[2],
        "steps": json.loads(row[3]) if row[3] else [],
        "created_at": row[4],
    }


def delete_scenario(scenario_id: str, user_id: str) -> bool:
    with _DB_LOCK:
        conn = _connect()
        cur = conn.execute("DELETE FROM scenarios WHERE id = ? AND user_id = ?", (scenario_id, user_id))
        conn.commit()
        conn.close()
    return cur.rowcount > 0
