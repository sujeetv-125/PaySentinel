import asyncio
import signal

import httpx

from app import db
from app.config import get_settings
from app.delivery import deliver_one


async def _wait_for_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except TimeoutError:
        pass


async def main() -> None:
    settings = get_settings()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await db.open_pool()
    try:
        async with httpx.AsyncClient(timeout=settings.DELIVERY_TIMEOUT) as client:
            print("delivery worker started", flush=True)
            while not stop.is_set():
                try:
                    delivered = await deliver_one(
                        db.pool,
                        client,
                        url=settings.MERCHANT_WEBHOOK_URL,
                        secret=settings.MERCHANT_WEBHOOK_SECRET,
                        max_attempts=settings.DELIVERY_MAX_ATTEMPTS,
                        backoff_base=settings.DELIVERY_BACKOFF_BASE,
                        backoff_cap=settings.DELIVERY_BACKOFF_CAP,
                    )
                except Exception as exc:
                    print(f"delivery worker error: {exc}", flush=True)
                    await _wait_for_stop(stop, 1.0)
                    continue

                if not delivered:
                    await _wait_for_stop(stop, settings.WORKER_POLL_INTERVAL)
    finally:
        await db.close_pool()
        print("delivery worker stopped", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
