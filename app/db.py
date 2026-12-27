import asyncio

from psycopg_pool import AsyncConnectionPool

from app.config import get_settings

# Razorpay gives up on a webhook after 5 seconds, so fail well inside that.
DEADLINE_SECONDS = 2.0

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
