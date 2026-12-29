import asyncio

from psycopg_pool import AsyncConnectionPool

from app.config import get_settings

# Razorpay gives up on a webhook after 5 seconds, so fail well inside that.
DEADLINE_SECONDS = 2.0
# Work older than this counts as stuck.
STUCK_EVENT_SECONDS = 300
STUCK_DELIVERY_SECONDS = 900

pool: AsyncConnectionPool | None = None


async def open_pool() -> None:
    global pool
    settings = get_settings()
    pool = AsyncConnectionPool(
        conninfo=settings.DATABASE_URL,
        min_size=1,
        max_size=10,
        open=False,
    )
    await pool.open()


async def close_pool() -> None:
    global pool
    if pool is not None:
        await pool.close()
        pool = None


async def check_db() -> bool:
    if pool is None:
        return False
    try:
        async with asyncio.timeout(DEADLINE_SECONDS):
            async with pool.connection() as conn:
                await conn.execute("SELECT 1")
        return True
    except Exception:
        return False


async def pipeline_problems() -> list[str]:
    """What is stuck or was given up on, by name only, so it is safe to show."""
    async with asyncio.timeout(DEADLINE_SECONDS):
        async with pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT EXISTS (SELECT 1 FROM events WHERE dead_at IS NOT NULL),
                       EXISTS (SELECT 1 FROM outbox WHERE status = 'dead'),
                       EXISTS (SELECT 1 FROM events
                               WHERE processed_at IS NULL AND dead_at IS NULL
                                 AND received_at < now() - make_interval(secs => %s)),
                       EXISTS (SELECT 1 FROM outbox
                               WHERE status = 'pending'
                                 AND created_at < now() - make_interval(secs => %s))
                """,
                (STUCK_EVENT_SECONDS, STUCK_DELIVERY_SECONDS),
            )
            row = await cursor.fetchone()
    names = ("dead_events", "dead_deliveries", "events_not_processed", "deliveries_delayed")
    return [name for name, found in zip(names, row) if found]
