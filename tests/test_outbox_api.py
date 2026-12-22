# Requires postgres running (docker compose up -d db). Stop background workers first: docker compose stop worker delivery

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


def _new_payment_id() -> str:
    return f"pay_{uuid4().hex[:10]}"


def insert_event(
    conn: psycopg.Connection,
    payment_id: str | None,
    event_type: str,
    event_id: str | None = None,
) -> str:
    gateway_event_id = event_id if event_id is not None else str(uuid4())
    if payment_id is None:
        payload: dict = {}
    else:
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
        (gateway_event_id, event_type, payment_id, Jsonb(payload)),
    )
    return gateway_event_id


def run_with_pool(fn):
    async def _runner():
        pool = AsyncConnectionPool(
            get_settings().DATABASE_URL,
            min_size=1,
            max_size=10,
            open=False,
        )
        await pool.open()
        try:
            return await fn(pool)
        finally:
            await pool.close()

    return asyncio.run(_runner())


def _cleanup_payment(conn: psycopg.Connection, payment_id: str) -> None:
    conn.execute(
        "DELETE FROM events WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )


def make_outbox(payment_id: str) -> None:
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        insert_event(conn, payment_id, "payment.authorized")
        insert_event(conn, payment_id, "payment.captured")

    async def _drain(pool: AsyncConnectionPool) -> None:
        while await process_one(pool):
            pass

    run_with_pool(_drain)


def test_replay_single() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)
            row_id = conn.execute(
                """
                UPDATE outbox
                SET status = 'dead', attempts = 6, last_error = 'http 500'
                WHERE idempotency_key = %s
                RETURNING id
                """,
                (f"test:{payment_id}:v1",),
            ).fetchone()[0]

            with TestClient(app) as client:
                resp = client.post(f"/outbox/{row_id}/replay")
                assert resp.status_code == 200
                assert resp.json() == {"status": "replayed"}

                row = conn.execute(
                    "SELECT status, attempts, last_error FROM outbox WHERE id = %s",
                    (row_id,),
                ).fetchone()
                assert row == ("pending", 0, None)

                again = client.post(f"/outbox/{row_id}/replay")
                assert again.status_code == 409
                assert again.json() == {"error": "not_dead"}

                missing = client.post(f"/outbox/{uuid4()}/replay")
                assert missing.status_code == 404
                assert missing.json() == {"error": "not_found"}

                bad_id = client.post("/outbox/not-a-uuid/replay")
                assert bad_id.status_code == 404
                assert bad_id.json() == {"error": "not_found"}
        finally:
            _cleanup_payment(conn, payment_id)


def test_replay_dead_and_stats() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)
            dead_ids = [
                str(r[0])
                for r in conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'dead', attempts = 6, last_error = 'http 500'
                    WHERE payment_id = (
                        SELECT id FROM payments
                        WHERE gateway = 'test' AND gateway_payment_id = %s
                    )
                    RETURNING id
                    """,
                    (payment_id,),
                ).fetchall()
            ]
            assert len(dead_ids) == 2

            with TestClient(app) as client:
                listed = client.get("/outbox?status=dead")
                assert listed.status_code == 200
                listed_ids = {item["id"] for item in listed.json()}
                assert set(dead_ids) <= listed_ids

                stats = client.get("/outbox/stats")
                assert stats.status_code == 200
                assert set(stats.json().keys()) == {"pending", "delivered", "dead"}

                bad_status = client.get("/outbox?status=bogus")
                assert bad_status.status_code == 400
                assert bad_status.json() == {"error": "invalid_status"}

                replayed = client.post("/outbox/replay-dead")
                assert replayed.status_code == 200
                assert replayed.json()["replayed"] >= 2

            statuses = conn.execute(
                """
                SELECT status
                FROM outbox
                WHERE id = ANY(%s::uuid[])
                """,
                (dead_ids,),
            ).fetchall()
            assert statuses == [("pending",), ("pending",)]
        finally:
            _cleanup_payment(conn, payment_id)
