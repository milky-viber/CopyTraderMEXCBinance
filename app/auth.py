from __future__ import annotations

import hashlib
import hmac
import os
import secrets
from typing import Optional

from fastapi import Request

SESSION_COOKIE = "ct_session"
_SECRET_KEY = os.environ.get("SESSION_SECRET") or secrets.token_hex(32)


def get_dashboard_password() -> str:
    return os.environ.get("DASHBOARD_PASSWORD", "").strip()


def auth_enabled() -> bool:
    return bool(get_dashboard_password())


def make_session_token(password: str) -> str:
    return hmac.new(
        _SECRET_KEY.encode("utf-8"),
        f"session:{password}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def verify_password(candidate: str) -> bool:
    expected = get_dashboard_password()
    if not expected:
        return True
    return hmac.compare_digest(candidate.strip(), expected)


def is_authenticated(request: Request) -> bool:
    expected = get_dashboard_password()
    if not expected:
        return True
    token: Optional[str] = request.cookies.get(SESSION_COOKIE)
    if not token:
        return False
    return hmac.compare_digest(token, make_session_token(expected))
