"""Use shared logger when available (Docker); fallback for local dev."""
try:
    from shared.logger import log_event
except ImportError:
    import json
    import logging
    from datetime import datetime, timezone

    def log_event(service: str, level: str, event: str, details: dict, request_id: str | None = None):
        log_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service": service,
            "level": level,
            "event": event,
            "details": details,
        }
        if request_id:
            log_entry["request_id"] = request_id
        log_level = logging.INFO if level == "info" else logging.ERROR
        logging.log(level=log_level, msg=json.dumps(log_entry))
