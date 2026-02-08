"""
Extract user_id from Supabase JWT for per-user workspace isolation.
Uses Supabase /user API for reliable verification (works with any signing key).
"""
import os
from typing import Optional

import requests

SUPABASE_URL = (
    os.environ.get("SUPABASE_URL") or os.environ.get("REACT_APP_SUPABASE_URL") or ""
).rstrip("/")
SUPABASE_ANON_KEY = (
    os.environ.get("SUPABASE_ANON_KEY") or os.environ.get("REACT_APP_SUPABASE_ANON_KEY")
)
ANONYMOUS_USER_ID = "anonymous"


def get_user_id_from_request(authorization: Optional[str]) -> str:
    """
    Verify token via Supabase /user API and extract user_id.
    Returns ANONYMOUS_USER_ID if no token or verification fails.
    """
    if not authorization or not authorization.startswith("Bearer "):
        return ANONYMOUS_USER_ID

    token = authorization[7:].strip()
    if not token:
        return ANONYMOUS_USER_ID

    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return ANONYMOUS_USER_ID

    try:
        resp = requests.get(
            f"{SUPABASE_URL}/auth/v1/user",
            headers={
                "Authorization": f"Bearer {token}",
                "apikey": SUPABASE_ANON_KEY,
            },
            timeout=5,
        )
        if resp.status_code != 200:
            return ANONYMOUS_USER_ID
        data = resp.json()
        user_id = data.get("id")
        return user_id if user_id else ANONYMOUS_USER_ID
    except Exception:
        return ANONYMOUS_USER_ID
