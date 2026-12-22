import asyncio
import signal

from app import db
from app.config import get_settings
from app.processor import process_one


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
    print("worker started", flush=True)
    try:
        while not stop.is_set():
            try:
                processed = await process_one(db.pool)
            except Exception as exc:
                print(f"worker error: {exc}", flush=True)
                await _wait_for_stop(stop, 1.0)
                continue

            if not processed:
                await _wait_for_stop(stop, settings.WORKER_POLL_INTERVAL)
    finally:
        await db.close_pool()
        print("worker stopped", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
