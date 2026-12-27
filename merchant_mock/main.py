from collections import defaultdict
import hashlib
import hmac
import json
import os
import random
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="PaySentinel Merchant Mock")

_config: dict[str, float] = {"fail_rate": 0.0, "ack_loss_rate": 0.0}
_events: list[dict] = []
_seen_keys: set[str] = set()
_duplicates: int = 0
_fulfilments: dict[str, int] = defaultdict(int)


class ConfigUpdate(BaseModel):
    fail_rate: float | None = None
    ack_loss_rate: float | None = None


def _get_secret() -> str:
    return os.environ.get("MERCHANT_WEBHOOK_SECRET", "dev_merchant_secret")


def should_fulfil(payload: dict, already_fulfilled: bool) -> bool:
    """Whether this notification means "ship the order"."""
    to_state, from_state = payload.get("to_state"), payload.get("from_state")
    if payload.get("reason") == "refund_failed":
        # A correction, not a new sale: ship only an order that never was.
        return to_state in ("captured", "partially_refunded") and not already_fulfilled
    # Fulfil when the money is first reported captured. A partial refund that
    # arrives before "captured" also means the payment was captured.
    return to_state == "captured" or (
        to_state == "partially_refunded" and from_state in ("created", "failed", "authorized")
    )


@app.post("/events")
async def receive_event(request: Request):
    global _duplicates

    raw = await request.body()
    ts = request.headers.get("X-PaySentinel-Timestamp")
    signature = request.headers.get("X-PaySentinel-Signature")

    if ts is None or signature is None:
        return JSONResponse(status_code=401, content={"error": "invalid_signature"})

    expected = hmac.new(
        _get_secret().encode(),
        f"{ts}.".encode() + raw,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(signature.encode(), expected.encode()):
        return JSONResponse(status_code=401, content={"error": "invalid_signature"})

    try:
        ts_int = int(ts)
    except ValueError:
        return JSONResponse(status_code=401, content={"error": "stale_timestamp"})

    if abs(int(time.time()) - ts_int) > 300:
        return JSONResponse(status_code=401, content={"error": "stale_timestamp"})

    idempotency_key = request.headers.get("X-Idempotency-Key")
    if not idempotency_key:
        return JSONResponse(
            status_code=400, content={"error": "missing_idempotency_key"}
        )

    if random.random() < _config["fail_rate"]:
        return JSONResponse(status_code=500, content={"error": "injected_failure"})

    try:
        payload = json.loads(raw)
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "invalid_json"})

    # The header is not signed. Deduplicate only on the key inside the signed body.
    if not isinstance(payload, dict) or payload.get("idempotency_key") != idempotency_key:
        return JSONResponse(status_code=400, content={"error": "idempotency_key_mismatch"})

    if idempotency_key in _seen_keys:
        _duplicates += 1
        if random.random() < _config["ack_loss_rate"]:
            return JSONResponse(status_code=500, content={"error": "ack_lost"})
        return {"status": "duplicate"}

    _seen_keys.add(idempotency_key)
    _events.append({"idempotency_key": idempotency_key, "payload": payload})
    if should_fulfil(payload, payload.get("gateway_payment_id") in _fulfilments):
        _fulfilments[payload["gateway_payment_id"]] += 1

    if random.random() < _config["ack_loss_rate"]:
        return JSONResponse(status_code=500, content={"error": "ack_lost"})
    return {"status": "processed"}


@app.post("/admin/config")
async def update_config(body: ConfigUpdate):
    if body.fail_rate is not None:
        _config["fail_rate"] = body.fail_rate
    if body.ack_loss_rate is not None:
        _config["ack_loss_rate"] = body.ack_loss_rate
    return dict(_config)


@app.post("/admin/reset")
async def reset_state():
    global _duplicates
    _events.clear()
    _seen_keys.clear()
    _duplicates = 0
    _fulfilments.clear()
    return {"status": "reset"}


@app.get("/received")
async def get_received():
    return {
        "unique": len(_events),
        "duplicates": _duplicates,
        "fulfilments": dict(_fulfilments),
        "events": list(_events),
    }


@app.get("/health")
async def health():
    return {"status": "ok"}
