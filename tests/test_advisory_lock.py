# Requires postgres running (docker compose up -d db). Stop the worker container first: docker compose stop worker

import asyncio
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.processor import process_one


@pytest.fixture(scope="module", autouse=True)
def _ensure_migrations() -> None:
    with TestClient(app):
        pass


def _insert_event(
    conn: psycopg.Connection,
    payment_id: str,
    event_type: str,
) -> None:
    payload = {
        "payload": {
            "payment": {
                "entity": {
                    "id": payment_id,
                    "order_id": "order_t1",
                    "amount": 149900,
                }
            }
        }
    }
    conn.execute(
        """
        INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, payload)
        VALUES ('test', %s, %s, %s, %s)
        """,
        (str(uuid4()), event_type, payment_id, Jsonb(payload)),
    )


def _cleanup_payment(conn: psycopg.Connection, payment_id: str) -> None:
    conn.execute(
        "DELETE FROM events WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )


def test_processor_waits_for_payment_lock() -> None:
    payment_id = f"pay_{uuid4().hex[:10]}"
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        holder = psycopg.connect(get_settings().DATABASE_URL, autocommit=False)
        try:
            _insert_event(conn, payment_id, "payment.authorized")
            holder.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"test:{payment_id}",),
            )

            async def _run() -> None:
                pool = AsyncConnectionPool(
                    get_settings().DATABASE_URL,
                    min_size=1,
                    max_size=10,
                    open=False,
                )
                await pool.open()
                task: asyncio.Task[bool] | None = None
                try:
                    task = asyncio.create_task(process_one(pool))
                    await asyncio.sleep(1.0)
                    assert not task.done()
                    holder.commit()
                    result = await asyncio.wait_for(task, timeout=5)
                    assert result is True
                finally:
                    if not holder.closed:
                        holder.rollback()
                    if task is not None and not task.done():
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                    await pool.close()

            asyncio.run(_run())

            state_row = conn.execute(
                """
                SELECT state
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert state_row == ("authorized",)

            processed_row = conn.execute(
                """
                SELECT processed_at
                FROM events
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert processed_row is not None and processed_row[0] is not None
        finally:
            holder.close()
            _cleanup_payment(conn, payment_id)
