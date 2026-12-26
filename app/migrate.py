from pathlib import Path

from psycopg_pool import AsyncConnectionPool

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"


async def run_migrations(pool: AsyncConnectionPool) -> list[str]:
    """Apply pending migrations. Safe to call from every process as it starts.

    One transaction holds an advisory lock, so processes take turns and a
    failed upgrade leaves the schema as it was.
    """
    applied_now: list[str] = []

    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended('paysentinel:migrations', 0))"
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            cursor = await conn.execute("SELECT version FROM schema_migrations")
            applied = {row[0] for row in await cursor.fetchall()}

            for path in sorted(MIGRATIONS_DIR.glob("*.sql"), key=lambda p: p.name):
                version = path.name
                if version in applied:
                    continue
                await conn.execute(path.read_text(encoding="utf-8"))
                await conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (version,),
                )
                applied_now.append(version)

    for version in applied_now:
        print(f"Applied migration: {version}", flush=True)
    return applied_now
