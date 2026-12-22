# Requires postgres running (docker compose up -d db)

import uuid
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import get_settings
from app.main import app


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
