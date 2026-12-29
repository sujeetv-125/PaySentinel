import asyncio
import hashlib
import hmac
import json
import logging
import time

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from psycopg.types.json import Jsonb

from app import db
from app.config import get_settings
from app.jsonsafe import storable
from app.metrics import WEBHOOK_DURATION_SECONDS, WEBHOOK_REQUESTS_TOTAL
from app.privacy import without_customer_details

router = APIRouter()
log = logging.getLogger("paysentinel.webhooks")


def _extract_payment_id(body: dict) -> str | None:
    current: object = body
    for key in ("payload", "payment", "entity", "id"):
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current if isinstance(current, str) else None


@router.post("/webhooks/razorpay")
async def razorpay_webhook(request: Request):
    start = time.perf_counter()
    result = "error"
    try:
        raw = await request.body()

        signature = request.headers.get("X-Razorpay-Signature")
        secret = get_settings().RAZORPAY_WEBHOOK_SECRET
        expected = hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()
        if signature is None or not hmac.compare_digest(
            signature.encode("utf-8"), expected.encode("utf-8")
        ):
            result = "bad_signature"
            return JSONResponse(status_code=401, content={"error": "invalid_signature"})

        event_id = request.headers.get("X-Razorpay-Event-Id")
        if not event_id:
            return JSONResponse(status_code=400, content={"error": "missing_event_id"})

        try:
            body = json.loads(raw)
        except ValueError:
            return JSONResponse(status_code=400, content={"error": "invalid_json"})
        if not isinstance(body, dict):
            return JSONResponse(status_code=400, content={"error": "invalid_json"})
        # The signature was checked on the original bytes.
        body = without_customer_details(storable(body))

        event_type = body.get("event")
        if not isinstance(event_type, str) or not event_type:
            return JSONResponse(status_code=400, content={"error": "missing_event_type"})

        gateway_payment_id = _extract_payment_id(body)

        try:
            # Covers waiting for a connection and the insert itself.
            async with asyncio.timeout(db.DEADLINE_SECONDS):
                async with db.pool.connection() as conn:
                    cursor = await conn.execute(
                        """
                        INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, payload)
                        VALUES ('razorpay', %s, %s, %s, %s)
                        ON CONFLICT (gateway, gateway_event_id) DO NOTHING
                        RETURNING id
                        """,
                        (event_id, event_type, gateway_payment_id, Jsonb(body)),
                    )
                    row = await cursor.fetchone()
        except Exception:
            log.exception("could not store webhook %r", event_id)
            return JSONResponse(status_code=503, content={"error": "storage_unavailable"})

        if row is not None:
            result = "accepted"
            return {"status": "accepted"}
        result = "duplicate"
        return {"status": "duplicate"}
    finally:
        WEBHOOK_REQUESTS_TOTAL.labels(result=result).inc()
        WEBHOOK_DURATION_SECONDS.observe(time.perf_counter() - start)
