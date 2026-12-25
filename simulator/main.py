import asyncio
from collections import deque
from dataclasses import dataclass
import hashlib
import hmac
import json
import os
import random
import time

from fastapi import Depends, FastAPI, Query
from fastapi.responses import JSONResponse
import httpx
from pydantic import BaseModel, Field

AMOUNTS_PAISE = [49900, 99900, 149900, 249900, 499900]
EVENT_STATUS = {
    "payment.authorized": "authorized",
    "payment.captured": "captured",
    "payment.failed": "failed",
    "refund.processed": "refunded",
}


class SimConfig(BaseModel):
    drop_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    duplicate_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    max_delay_ms: int = Field(default=0, ge=0)
    max_retries: int = Field(default=3, ge=0)
    retry_backoff_ms: int = Field(default=200, ge=0)
    rate_limit_per_sec: int = Field(default=0, ge=0)
    target_url: str = Field(
        default_factory=lambda: os.environ.get(
            "SIM_TARGET_URL", "http://localhost:8000/webhooks/razorpay"
        )
    )
    webhook_secret: str = Field(
        default_factory=lambda: os.environ.get(
            "SIM_WEBHOOK_SECRET", "dev_webhook_secret"
        )
    )


class RunRequest(BaseModel):
    payments: int = Field(ge=1, le=5000)
    refund_rate: float = Field(default=0.1, ge=0.0, le=1.0)
    failed_rate: float = Field(default=0.1, ge=0.0, le=1.0)
    # Off by default, so older seeded runs generate the same payments.
    partial_refund_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    late_auth_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    seed: int | None = None


@dataclass
class _EventSpec:
    payment_id: str
    event_type: str
    raw: bytes
    headers: dict[str, str]
    dropped: bool
    duplicate: bool
    delay: float
    dup_delay: float


class _RateLimitExceeded(Exception):
    pass


def make_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=5.0)


def _empty_stats() -> dict[str, int]:
    return {
        "events_generated": 0,
        "events_dropped": 0,
        "events_duplicated": 0,
        "deliveries_ok": 0,
        "delivery_failed_attempts": 0,
        "events_gave_up": 0,
    }


config = SimConfig()
payments: dict[str, dict] = {}
refunds: dict[str, dict] = {}
stats: dict[str, int] = _empty_stats()
in_flight: int = 0
_tasks: set[asyncio.Task] = set()
_rate_timestamps: deque[float] = deque()

app = FastAPI(title="PaySentinel Razorpay Simulator")


@app.exception_handler(_RateLimitExceeded)
async def _rate_limit_handler(_request, _exc: _RateLimitExceeded) -> JSONResponse:
    return JSONResponse(
        status_code=429,
        headers={"Retry-After": "1"},
        content={
            "error": {
                "code": "TOO_MANY_REQUESTS",
                "description": "rate limit exceeded",
            }
        },
    )


def _enforce_rate_limit() -> None:
    limit = config.rate_limit_per_sec
    if limit <= 0:
        return
    now = time.monotonic()
    cutoff = now - 1.0
    while _rate_timestamps and _rate_timestamps[0] <= cutoff:
        _rate_timestamps.popleft()
    if len(_rate_timestamps) >= limit:
        raise _RateLimitExceeded()
    _rate_timestamps.append(now)


def _track_task(coro) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return task


def _format_payment(payment: dict) -> dict:
    return {
        "id": payment["id"],
        "entity": "payment",
        "amount": payment["amount"],
        "currency": payment["currency"],
        "status": payment["status"],
        "order_id": payment["order_id"],
        "amount_refunded": payment["amount_refunded"],
        "refund_status": _refund_status(payment["amount_refunded"], payment["amount"]),
        "created_at": payment["created_at"],
    }


def _refund_status(refunded: int, amount: int) -> str | None:
    if refunded == 0:
        return None
    return "full" if refunded >= amount else "partial"


async def _post_once(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    target_url: str,
    raw: bytes,
    headers: dict[str, str],
) -> bool:
    try:
        async with sem:
            response = await client.post(target_url, content=raw, headers=headers)
        return 200 <= response.status_code < 300
    except Exception:
        return False


async def _deliver_event(
    spec: _EventSpec,
    cfg: SimConfig,
    client: httpx.AsyncClient | None,
    sem: asyncio.Semaphore,
) -> None:
    global in_flight
    try:
        if spec.dropped:
            stats["events_dropped"] += 1
            payments[spec.payment_id]["lost_events"].append(spec.event_type)
            return

        await asyncio.sleep(spec.delay)
        assert client is not None
        for attempt in range(cfg.max_retries + 1):
            if await _post_once(client, sem, cfg.target_url, spec.raw, spec.headers):
                stats["deliveries_ok"] += 1
                return
            stats["delivery_failed_attempts"] += 1
            if attempt < cfg.max_retries:
                await asyncio.sleep(cfg.retry_backoff_ms * (2**attempt) / 1000)

        stats["events_gave_up"] += 1
        payments[spec.payment_id]["lost_events"].append(spec.event_type)
    finally:
        in_flight -= 1


async def _deliver_duplicate(
    spec: _EventSpec,
    cfg: SimConfig,
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
) -> None:
    global in_flight
    try:
        await asyncio.sleep(spec.dup_delay)
        if await _post_once(client, sem, cfg.target_url, spec.raw, spec.headers):
            stats["deliveries_ok"] += 1
        else:
            stats["delivery_failed_attempts"] += 1
    finally:
        in_flight -= 1


async def _run_batch(
    specs: list[_EventSpec],
    cfg: SimConfig,
    reserved_in_flight: int,
) -> None:
    global in_flight
    sem = asyncio.Semaphore(50)
    child_tasks: list[asyncio.Task] = []
    remaining = reserved_in_flight
    try:
        has_network = any(not spec.dropped for spec in specs)
        if has_network:
            async with make_client() as client:
                for spec in specs:
                    remaining -= 1
                    child_tasks.append(
                        _track_task(_deliver_event(spec, cfg, client, sem))
                    )
                    if spec.duplicate and not spec.dropped:
                        remaining -= 1
                        child_tasks.append(
                            _track_task(_deliver_duplicate(spec, cfg, client, sem))
                        )
                await asyncio.gather(*child_tasks, return_exceptions=True)
        else:
            for spec in specs:
                remaining -= 1
                child_tasks.append(_track_task(_deliver_event(spec, cfg, None, sem)))
            await asyncio.gather(*child_tasks, return_exceptions=True)
    except asyncio.CancelledError:
        for task in child_tasks:
            task.cancel()
        if child_tasks:
            await asyncio.gather(*child_tasks, return_exceptions=True)
        raise
    finally:
        if remaining > 0:
            in_flight -= remaining


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/sim/config")
async def get_config():
    return config.model_dump()


@app.post("/sim/config")
async def update_config(body: SimConfig):
    global config
    updates = body.model_dump(exclude_unset=True)
    config = config.model_copy(update=updates)
    return config.model_dump()


@app.post("/sim/run")
async def run_simulation(body: RunRequest):
    global in_flight
    rng = random.Random(body.seed) if body.seed is not None else random.Random()
    cfg = config.model_copy()
    secret_bytes = cfg.webhook_secret.encode("utf-8")

    specs: list[_EventSpec] = []
    total_events = 0
    reserved = 0
    now = int(time.time())

    for _ in range(body.payments):
        payment_id = f"pay_{rng.getrandbits(48):012x}"
        order_id = f"order_{rng.getrandbits(40):010x}"
        amount = rng.choice(AMOUNTS_PAISE)

        refund_amounts: list[int] = []
        if rng.random() < body.failed_rate:
            events = ["payment.failed"]
            status = "failed"
        else:
            events = ["payment.authorized", "payment.captured"]
            status = "captured"
            if rng.random() < body.refund_rate:
                refund_amounts = [amount]
                status = "refunded"
            elif body.partial_refund_rate and rng.random() < body.partial_refund_rate:
                refund_amounts = [amount // 5] * rng.choice([1, 2])
            if body.late_auth_rate and rng.random() < body.late_auth_rate:
                events.insert(0, "payment.failed")
            events += ["refund.processed"] * len(refund_amounts)

        payments[payment_id] = {
            "id": payment_id,
            "order_id": order_id,
            "amount": amount,
            "currency": "INR",
            "status": status,
            "amount_refunded": sum(refund_amounts),
            "created_at": now,
            "events": list(events),
            "lost_events": [],
        }
        payment_refunds = []
        for number, refund_amount in enumerate(refund_amounts):
            refund = {
                "id": f"rfnd_{payment_id[4:]}_{number}",
                "entity": "refund",
                "amount": refund_amount,
                "currency": "INR",
                "payment_id": payment_id,
                "status": "processed",
                "created_at": now,
            }
            refunds[refund["id"]] = refund
            payment_refunds.append(refund)
        refunded_so_far = 0

        for event_type in events:
            dropped = rng.random() < cfg.drop_rate
            duplicate = rng.random() < cfg.duplicate_rate
            delay = rng.uniform(0, cfg.max_delay_ms) / 1000
            dup_delay = rng.uniform(0, cfg.max_delay_ms) / 1000
            event_id = f"evt_{rng.getrandbits(64):016x}"

            entity_status = EVENT_STATUS[event_type]
            refund = None
            if event_type == "refund.processed":
                refund = payment_refunds.pop(0)
                refunded_so_far += refund["amount"]
                # Razorpay keeps a partially refunded payment "captured".
                entity_status = "refunded" if refunded_so_far >= amount else "captured"
            payload = {
                "entity": "event",
                "account_id": "acc_sim",
                "event": event_type,
                "contains": ["refund", "payment"] if refund else ["payment"],
                "payload": {
                    "payment": {
                        "entity": {
                            "id": payment_id,
                            "entity": "payment",
                            "amount": amount,
                            "currency": "INR",
                            "status": entity_status,
                            "order_id": order_id,
                            "amount_refunded": refunded_so_far,
                            "refund_status": _refund_status(refunded_so_far, amount),
                        }
                    }
                },
                "created_at": now,
            }
            if refund:
                payload["payload"]["refund"] = {"entity": refund}
            raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            signature = hmac.new(secret_bytes, raw, hashlib.sha256).hexdigest()
            headers = {
                "Content-Type": "application/json",
                "X-Razorpay-Signature": signature,
                "X-Razorpay-Event-Id": event_id,
            }

            stats["events_generated"] += 1
            total_events += 1
            reserved += 1
            if duplicate and not dropped:
                stats["events_duplicated"] += 1
                reserved += 1

            specs.append(
                _EventSpec(
                    payment_id=payment_id,
                    event_type=event_type,
                    raw=raw,
                    headers=headers,
                    dropped=dropped,
                    duplicate=duplicate,
                    delay=delay,
                    dup_delay=dup_delay,
                )
            )

    if reserved > 0:
        in_flight += reserved
        _track_task(_run_batch(specs, cfg, reserved))

    return {"created": body.payments, "events": total_events}


@app.get("/sim/stats")
async def get_stats():
    return {
        "payments": len(payments),
        **stats,
        "in_flight": in_flight,
    }


@app.get("/sim/truth")
async def get_truth():
    return {
        payment_id: {
            "status": payment["status"],
            "order_id": payment["order_id"],
            "amount": payment["amount"],
            "amount_refunded": payment["amount_refunded"],
            "expected_state": (
                "partially_refunded"
                if payment["status"] == "captured" and payment["amount_refunded"]
                else payment["status"]
            ),
            "events": list(payment["events"]),
            "lost_events": list(payment["lost_events"]),
        }
        for payment_id, payment in payments.items()
    }


@app.post("/sim/reset")
async def reset_simulation():
    global in_flight
    tasks = list(_tasks)
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    _tasks.clear()
    payments.clear()
    refunds.clear()
    stats.clear()
    stats.update(_empty_stats())
    in_flight = 0
    _rate_timestamps.clear()
    return {"status": "reset"}


@app.get("/v1/payments", dependencies=[Depends(_enforce_rate_limit)])
async def list_payments(
    from_ts: int | None = Query(default=None, alias="from"),
    to_ts: int | None = Query(default=None, alias="to"),
    count: int = Query(default=10, ge=0, le=100),
    skip: int = Query(default=0, ge=0),
):
    filtered = [
        payment
        for payment in payments.values()
        if (from_ts is None or payment["created_at"] >= from_ts)
        and (to_ts is None or payment["created_at"] <= to_ts)
    ]
    filtered.sort(key=lambda p: (p["created_at"], p["id"]))
    page = filtered[skip : skip + count]
    items = [_format_payment(payment) for payment in page]
    return {"entity": "collection", "count": len(items), "items": items}


@app.get("/v1/refunds", dependencies=[Depends(_enforce_rate_limit)])
async def list_refunds(
    from_ts: int | None = Query(default=None, alias="from"),
    to_ts: int | None = Query(default=None, alias="to"),
    count: int = Query(default=10, ge=0, le=100),
    skip: int = Query(default=0, ge=0),
):
    filtered = sorted(
        (
            refund
            for refund in refunds.values()
            if (from_ts is None or refund["created_at"] >= from_ts)
            and (to_ts is None or refund["created_at"] <= to_ts)
        ),
        key=lambda r: (r["created_at"], r["id"]),
    )
    items = filtered[skip : skip + count]
    return {"entity": "collection", "count": len(items), "items": items}


@app.get("/v1/payments/{payment_id}", dependencies=[Depends(_enforce_rate_limit)])
async def get_payment(payment_id: str):
    payment = payments.get(payment_id)
    if payment is None:
        return JSONResponse(
            status_code=404,
            content={
                "error": {
                    "code": "BAD_REQUEST_ERROR",
                    "description": "The id provided does not exist",
                }
            },
        )
    return _format_payment(payment)
