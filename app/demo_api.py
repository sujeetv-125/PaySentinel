"""One button that sends simulated, deliberately faulty traffic. DEMO_MODE only."""

import logging
import math
import time

import httpx
from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.config import get_settings

router = APIRouter()
log = logging.getLogger("paysentinel.demo")
_last_run = -math.inf

# Fixed and capped on purpose: visitors cannot choose the size of a run.
SIM_FAULTS = {
    "drop_rate": 0.25, "duplicate_rate": 0.3, "max_delay_ms": 2000,
    "max_retries": 1, "retry_backoff_ms": 100, "rate_limit_per_sec": 0,
}
MERCHANT_FAULTS = {"fail_rate": 0.2, "ack_loss_rate": 0.2}
RUN = {"payments": 30, "refund_rate": 0.15, "partial_refund_rate": 0.2, "late_auth_rate": 0.1}


@router.post("/demo/run")
async def run_demo():
    global _last_run
    settings = get_settings()
    if not settings.DEMO_MODE:
        return JSONResponse(status_code=404, content={"error": "not_found"})

    wait = settings.DEMO_COOLDOWN_SECONDS - (time.monotonic() - _last_run)
    if wait > 0:
        return JSONResponse(
            status_code=429,
            content={"error": "cooling_down", "retry_after_seconds": math.ceil(wait)},
        )
    _last_run = time.monotonic()

    sim, merchant = settings.DEMO_SIMULATOR_URL, settings.DEMO_MERCHANT_URL
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            for url, body in (
                (f"{sim}/sim/reset", {}),  # keeps the simulator's memory bounded
                (f"{merchant}/admin/reset", {}),
                (f"{sim}/sim/config", SIM_FAULTS),
                (f"{merchant}/admin/config", MERCHANT_FAULTS),
                (f"{sim}/sim/run", RUN),
            ):
                (await client.post(url, json=body)).raise_for_status()
    except httpx.HTTPError:
        log.exception("demo run failed")
        return JSONResponse(status_code=502, content={"error": "demo_unavailable"})
    return {"status": "started", "payments": RUN["payments"]}
