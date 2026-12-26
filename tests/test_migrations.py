# Requires postgres running (docker compose up -d db)

import asyncio
import uuid
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.migrate import run_migrations


def test_tables_exist() -> None:
    with TestClient(app):
        pass

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        rows = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
            """
        ).fetchall()

    table_names = {row[0] for row in rows}
    assert {"events", "payments", "schema_migrations"} <= table_names


def test_migrations_idempotent() -> None:
    with TestClient(app):
        pass
    with TestClient(app):
        pass

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        rows = conn.execute("SELECT version FROM schema_migrations").fetchall()

    versions = [row[0] for row in rows]
    expected = sorted(
        path.name
        for path in (
            Path(__file__).resolve().parent.parent / "app" / "migrations"
        ).glob("*.sql")
    )
    assert len(versions) == len(set(versions))
    assert sorted(versions) == expected


def test_events_unique_constraint() -> None:
    with TestClient(app):
        pass

    gateway_event_id = str(uuid.uuid4())
    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            conn.execute(
                """
                INSERT INTO events (gateway, gateway_event_id, event_type, payload)
                VALUES (%s, %s, %s, %s)
                """,
                ("test", gateway_event_id, "x", "{}"),
            )
            conn.commit()

            with pytest.raises(psycopg.errors.UniqueViolation):
                conn.execute(
                    """
                    INSERT INTO events (gateway, gateway_event_id, event_type, payload)
                    VALUES (%s, %s, %s, %s)
                    """,
                    ("test", gateway_event_id, "x", "{}"),
                )
        finally:
            conn.rollback()
            conn.execute(
                "DELETE FROM events WHERE gateway = %s AND gateway_event_id = %s",
                ("test", gateway_event_id),
            )
            conn.commit()


def test_processes_starting_together_migrate_a_fresh_database_once() -> None:
    name = f"scratch_{uuid.uuid4().hex[:8]}_test"
    server = make_conninfo(get_settings().DATABASE_URL, dbname="postgres")

    async def migrate(url: str) -> list[str]:
        async with AsyncConnectionPool(url, open=False) as pool:
            return await run_migrations(pool)

    async def four_at_once(url: str) -> list[list[str]]:
        return await asyncio.gather(*(migrate(url) for _ in range(4)))

    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name} ENCODING 'UTF8' TEMPLATE template0")
        try:
            results = asyncio.run(four_at_once(make_conninfo(server, dbname=name)))
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    assert sorted(len(applied) for applied in results)[:3] == [0, 0, 0]
