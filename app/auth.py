"""HTTP Basic login for everything except the webhook and health checks.

Off while ADMIN_PASSWORD is empty (development); production refuses to start
without one. In DEMO_MODE the read-only dashboard and the demo button are public.
"""

import base64
import binascii
import secrets

from fastapi.responses import JSONResponse
from starlette.requests import Request
from starlette.types import ASGIApp, Receive, Scope, Send

from app.config import Settings, get_settings

ALWAYS_PUBLIC = frozenset({"/health", "/health/pipeline", "/webhooks/razorpay"})
DEMO_PUBLIC_GET = frozenset(
    {"/dashboard", "/dashboard/summary", "/demo/status", "/outbox", "/repairs"}
)


def _is_public(method: str, path: str, settings: Settings) -> bool:
    if path in ALWAYS_PUBLIC:
        return True
    if not settings.DEMO_MODE:
        return False
    if method == "POST":
        return path == "/demo/run"
    return method == "GET" and (path in DEMO_PUBLIC_GET or path.startswith("/payments/"))


def _credentials_ok(header: str | None, settings: Settings) -> bool:
    scheme, _, encoded = (header or "").partition(" ")
    if scheme.lower() != "basic":
        return False
    try:
        user, _, password = base64.b64decode(encoded, validate=True).partition(b":")
    except (binascii.Error, ValueError):
        return False
    user_ok = secrets.compare_digest(user, settings.ADMIN_USERNAME.encode())
    password_ok = secrets.compare_digest(password, settings.ADMIN_PASSWORD.encode())
    return user_ok and password_ok


class AdminAuthMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            settings = get_settings()
            request = Request(scope)
            if settings.ADMIN_PASSWORD and not _is_public(request.method, scope["path"], settings):
                response = None
                if not _credentials_ok(request.headers.get("authorization"), settings):
                    response = JSONResponse(
                        {"error": "unauthorized"},
                        status_code=401,
                        headers={"WWW-Authenticate": 'Basic realm="PaySentinel"'},
                    )
                # Browsers attach Basic credentials cross-site, so block forged POSTs.
                elif request.method not in ("GET", "HEAD") and request.headers.get(
                    "sec-fetch-site"
                ) in ("cross-site", "same-site"):
                    response = JSONResponse({"error": "cross_site_request"}, status_code=403)
                if response is not None:
                    await response(scope, receive, send)
                    return
        await self.app(scope, receive, send)
