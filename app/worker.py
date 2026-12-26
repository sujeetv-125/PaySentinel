import asyncio
import logging
import signal

from app import db
from app.config import get_settings
from app.migrate import run_migrations
from app.processor import process_one
from app.telemetry import setup_logging, start_metrics_server

log = logging.getLogger("paysentinel.worker")


async def _wait_for_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except TimeoutError:
        pass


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
        log.info("worker started")
        while not stop.is_set():
            try:
                processed = await process_one(db.pool)
            except Exception:
                log.exception("worker error")
                await _wait_for_stop(stop, 1.0)
                continue

            if not processed:
                await _wait_for_stop(stop, settings.WORKER_POLL_INTERVAL)
    finally:
        await db.close_pool()
        log.info("worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
