import asyncio
import logging
import signal

import httpx

from app import db
from app.config import Settings, get_settings
from app.delivery import deliver_one
from app.migrate import run_migrations
from app.telemetry import setup_logging, start_metrics_server

log = logging.getLogger("paysentinel.delivery")


async def _wait_for_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except TimeoutError:
        pass


async def _run(stop: asyncio.Event, client: httpx.AsyncClient, settings: Settings) -> None:
    while not stop.is_set():
        try:
            delivered = await deliver_one(
                db.pool,
                client,
                url=settings.MERCHANT_WEBHOOK_URL,
                secret=settings.MERCHANT_WEBHOOK_SECRET,
                max_attempts=settings.DELIVERY_MAX_ATTEMPTS,
                max_age=settings.DELIVERY_MAX_AGE_SECONDS,
                backoff_base=settings.DELIVERY_BACKOFF_BASE,
                backoff_cap=settings.DELIVERY_BACKOFF_CAP,
                lease_seconds=settings.DELIVERY_LEASE_SECONDS,
            )
        except Exception:
            log.exception("delivery worker error")
            await _wait_for_stop(stop, 1.0)
            continue

        if not delivered:
            await _wait_for_stop(stop, settings.WORKER_POLL_INTERVAL)


async def main() -> None:
    settings = get_settings()
    setup_logging()
    start_metrics_server(settings.METRICS_PORT)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await db.open_pool()
    try:
        await run_migrations(db.pool)
        async with httpx.AsyncClient(timeout=settings.DELIVERY_TIMEOUT) as client:
            log.info("delivery worker started, concurrency %s", settings.DELIVERY_CONCURRENCY)
            await asyncio.gather(
                *(_run(stop, client, settings) for _ in range(settings.DELIVERY_CONCURRENCY))
            )
    finally:
        await db.close_pool()
        log.info("delivery worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
