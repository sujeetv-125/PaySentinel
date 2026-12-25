# Requires postgres running (docker compose up -d db). Stop the worker container first: docker compose stop worker

import asyncio
import random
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


def drain() -> None:
    async def _drain() -> None:
        pool = AsyncConnectionPool(
            get_settings().DATABASE_URL,
            min_size=1,
            max_size=10,
            open=False,
        )
        await pool.open()
        try:
            while await process_one(pool):
                pass
        finally:
            await pool.close()

    asyncio.run(_drain())


def _cleanup_payment(conn: psycopg.Connection, payment_id: str) -> None:
    conn.execute(
        "DELETE FROM events WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )


def test_normal_lifecycle() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.authorized")
            insert_event(conn, payment_id, "payment.captured")
            drain()

            payment = conn.execute(
                """
                SELECT id, state, version, order_id, amount_paise
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert payment is not None
            assert payment[1:] == ("captured", 2, "order_t1", 149900)

            outcomes = [
                row[0]
                for row in conn.execute(
                    "SELECT outcome FROM payment_transitions WHERE payment_id = %s",
                    (payment[0],),
                ).fetchall()
            ]
            assert outcomes == ["applied", "applied"]
        finally:
            _cleanup_payment(conn, payment_id)


def test_out_of_order() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.captured")
            insert_event(conn, payment_id, "payment.authorized")
            drain()

            payment = conn.execute(
                """
                SELECT id, state, version
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert payment is not None
            assert payment[1:] == ("captured", 1)

            outcomes = sorted(
                row[0]
                for row in conn.execute(
                    "SELECT outcome FROM payment_transitions WHERE payment_id = %s",
                    (payment[0],),
                ).fetchall()
            )
            assert outcomes == ["applied", "ignored_stale"]
        finally:
            _cleanup_payment(conn, payment_id)


def test_duplicate_logical_event() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.captured", event_id=str(uuid4()))
            insert_event(conn, payment_id, "payment.captured", event_id=str(uuid4()))
            drain()

            payment = conn.execute(
                """
                SELECT id, state, version
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert payment is not None
            assert payment[1:] == ("captured", 1)

            outcomes = sorted(
                row[0]
                for row in conn.execute(
                    "SELECT outcome FROM payment_transitions WHERE payment_id = %s",
                    (payment[0],),
                ).fetchall()
            )
            assert outcomes == ["applied", "ignored_stale"]
        finally:
            _cleanup_payment(conn, payment_id)


def test_late_failure_does_not_undo_a_capture() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.captured")
            insert_event(conn, payment_id, "payment.failed")
            drain()

            row = conn.execute(
                """
                SELECT state
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert row == ("captured",)
        finally:
            _cleanup_payment(conn, payment_id)


def test_event_without_payment_id_is_marked_processed() -> None:
    gateway_event_id = str(uuid4())
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, None, "payment.captured", event_id=gateway_event_id)
            drain()

            row = conn.execute(
                """
                SELECT id, processed_at
                FROM events
                WHERE gateway = 'test' AND gateway_event_id = %s
                """,
                (gateway_event_id,),
            ).fetchone()
            assert row is not None
            event_pk, processed_at = row
            assert processed_at is not None

            transition_count = conn.execute(
                "SELECT COUNT(*) FROM payment_transitions WHERE event_id = %s",
                (event_pk,),
            ).fetchone()[0]
            assert transition_count == 0
        finally:
            conn.execute(
                "DELETE FROM events WHERE gateway = 'test' AND gateway_event_id = %s",
                (gateway_event_id,),
            )


def test_unknown_event_type() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.authorized")
            insert_event(conn, payment_id, "payment.weird")
            drain()

            state = conn.execute(
                """
                SELECT state
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert state == ("authorized",)

            outcomes_by_type = dict(
                conn.execute(
                    """
                    SELECT e.event_type, t.outcome
                    FROM payment_transitions t
                    JOIN events e ON e.id = t.event_id
                    WHERE e.gateway = 'test' AND e.gateway_payment_id = %s
                    """,
                    (payment_id,),
                ).fetchall()
            )
            assert outcomes_by_type["payment.weird"] == "ignored_unknown"
        finally:
            _cleanup_payment(conn, payment_id)


def test_concurrent_workers_no_double_processing() -> None:
    payment_ids = [_new_payment_id() for _ in range(20)]
    events_to_insert: list[tuple[str, str, str]] = []
    for payment_id in payment_ids:
        events_to_insert.append((payment_id, "payment.authorized", str(uuid4())))
        events_to_insert.append((payment_id, "payment.captured", str(uuid4())))
        events_to_insert.append((payment_id, "payment.captured", str(uuid4())))
    random.shuffle(events_to_insert)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            for payment_id, event_type, event_id in events_to_insert:
                insert_event(conn, payment_id, event_type, event_id=event_id)

            async def _run_workers() -> None:
                pool = AsyncConnectionPool(
                    get_settings().DATABASE_URL,
                    min_size=1,
                    max_size=10,
                    open=False,
                )
                await pool.open()
                try:
                    async def _worker() -> None:
                        while await process_one(pool):
                            pass

                    await asyncio.gather(*(_worker() for _ in range(5)))
                finally:
                    await pool.close()

            asyncio.run(_run_workers())

            unprocessed = conn.execute(
                """
                SELECT COUNT(*)
                FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = ANY(%s)
                  AND processed_at IS NULL
                """,
                (payment_ids,),
            ).fetchone()[0]
            assert unprocessed == 0

            processed_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = ANY(%s)
                  AND processed_at IS NOT NULL
                """,
                (payment_ids,),
            ).fetchone()[0]
            assert processed_count == 60

            transition_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM payment_transitions t
                JOIN events e ON e.id = t.event_id
                WHERE e.gateway = 'test'
                  AND e.gateway_payment_id = ANY(%s)
                """,
                (payment_ids,),
            ).fetchone()[0]
            assert transition_count == 60

            payments = conn.execute(
                """
                SELECT state, version
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = ANY(%s)
                """,
                (payment_ids,),
            ).fetchall()
            assert len(payments) == 20
            assert all(
                state == "captured" and version in (1, 2)
                for state, version in payments
            )
        finally:
            for payment_id in payment_ids:
                _cleanup_payment(conn, payment_id)


def test_payments_api() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.authorized")
            insert_event(conn, payment_id, "payment.captured")
            drain()

            with TestClient(app) as client:
                response = client.get(f"/payments/{payment_id}?gateway=test")
                assert response.status_code == 200
                data = response.json()
                assert data["gateway"] == "test"
                assert data["gateway_payment_id"] == payment_id
                assert data["order_id"] == "order_t1"
                assert data["amount_paise"] == 149900
                assert data["currency"] == "INR"
                assert data["state"] == "captured"
                assert data["version"] == 2
                assert len(data["transitions"]) == 2
                assert [t["event_type"] for t in data["transitions"]] == [
                    "payment.authorized",
                    "payment.captured",
                ]

                missing = client.get("/payments/does_not_exist?gateway=test")
                assert missing.status_code == 404
        finally:
            _cleanup_payment(conn, payment_id)
