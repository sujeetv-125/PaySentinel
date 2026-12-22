# Requires postgres running (docker compose up -d db). Stop background workers first: docker compose stop worker delivery

import asyncio
import json
from uuid import uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.delivery import compute_backoff, deliver_one, sign
from app.main import app
from app.processor import process_one

DELIVERY_URL = "http://merchant.test/events"
DELIVERY_SECRET = "s3cret"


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


def _fetch_outbox_for_payment(conn: psycopg.Connection, payment_id: str) -> list[tuple]:
    return conn.execute(
        """
        SELECT o.idempotency_key, o.status, o.attempts, o.last_error, o.payload
        FROM outbox o
        JOIN payments p ON p.id = o.payment_id
        WHERE p.gateway = 'test' AND p.gateway_payment_id = %s
        ORDER BY o.created_at, o.id
        """,
        (payment_id,),
    ).fetchall()


def test_state_change_creates_outbox_rows() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)
            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert len(rows) == 2
            assert rows[0][0] == f"test:{payment_id}:v1"
            assert rows[1][0] == f"test:{payment_id}:v2"
            assert [r[1] for r in rows] == ["pending", "pending"]
            assert [r[4]["to_state"] for r in rows] == ["authorized", "captured"]
        finally:
            _cleanup_payment(conn, payment_id)


def test_stale_event_creates_no_outbox_row() -> None:
    payment_id = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, payment_id, "payment.authorized")
            insert_event(conn, payment_id, "payment.captured", event_id=str(uuid4()))
            insert_event(conn, payment_id, "payment.captured", event_id=str(uuid4()))

            async def _drain(pool: AsyncConnectionPool) -> None:
                while await process_one(pool):
                    pass

            run_with_pool(_drain)

            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert len(rows) == 2
        finally:
            _cleanup_payment(conn, payment_id)


def test_delivery_is_signed_and_idempotency_keyed() -> None:
    payment_id = _new_payment_id()
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"status": "processed"})

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)

            async def _deliver(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:
                    while await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=6,
                        backoff_base=1.0,
                        backoff_cap=60.0,
                    ):
                        pass

            run_with_pool(_deliver)

            assert len(requests) == 2
            received_keys = []
            for req in requests:
                expected_sig = sign(
                    DELIVERY_SECRET,
                    req.headers["X-PaySentinel-Timestamp"],
                    req.content,
                )
                assert req.headers["X-PaySentinel-Signature"] == expected_sig
                payload = json.loads(req.content)
                assert req.headers["X-Idempotency-Key"] == payload["idempotency_key"]
                received_keys.append(req.headers["X-Idempotency-Key"])

            assert received_keys == [
                f"test:{payment_id}:v1",
                f"test:{payment_id}:v2",
            ]

            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert [(r[1], r[2]) for r in rows] == [("delivered", 1), ("delivered", 1)]
        finally:
            _cleanup_payment(conn, payment_id)


def test_retry_then_success() -> None:
    payment_id = _new_payment_id()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(500)
        return httpx.Response(200)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)

            async def _run(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:
                    first = await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=6,
                        backoff_base=0,
                        backoff_cap=60,
                    )
                    assert first is True

                    mid_rows = _fetch_outbox_for_payment(conn, payment_id)
                    assert mid_rows[0][1] == "pending"
                    assert mid_rows[0][2] == 1
                    assert mid_rows[0][3] == "http 500"

                    while await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=6,
                        backoff_base=0,
                        backoff_cap=60,
                    ):
                        pass

            run_with_pool(_run)

            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert rows[0][1] == "delivered"
            assert rows[0][2] == 2
            assert rows[1][1] == "delivered"
            assert rows[1][2] == 1
        finally:
            _cleanup_payment(conn, payment_id)


def test_dead_after_max_attempts() -> None:
    payment_id = _new_payment_id()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)

            async def _run(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:
                    for _ in range(3):
                        assert (
                            await deliver_one(
                                pool,
                                client,
                                url=DELIVERY_URL,
                                secret=DELIVERY_SECRET,
                                max_attempts=3,
                                backoff_base=0,
                                backoff_cap=60,
                            )
                            is True
                        )

                    mid_rows = _fetch_outbox_for_payment(conn, payment_id)
                    assert mid_rows[0][1] == "dead"
                    assert mid_rows[0][2] == 3
                    assert mid_rows[0][3] == "http 500"

                    while await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=3,
                        backoff_base=0,
                        backoff_cap=60,
                    ):
                        pass

            run_with_pool(_run)

            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert [(r[1], r[2], r[3]) for r in rows] == [
                ("dead", 3, "http 500"),
                ("dead", 3, "http 500"),
            ]
        finally:
            _cleanup_payment(conn, payment_id)


def test_backoff_delays_next_attempt() -> None:
    payment_id = _new_payment_id()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)

            async def _run(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:
                    first = await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=5,
                        backoff_base=60,
                        backoff_cap=600,
                    )
                    second = await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=5,
                        backoff_base=60,
                        backoff_cap=600,
                    )
                    assert first is True
                    assert second is False

            run_with_pool(_run)

            row = conn.execute(
                """
                SELECT status, attempts, next_attempt_at > now()
                FROM outbox
                WHERE idempotency_key = %s
                """,
                (f"test:{payment_id}:v1",),
            ).fetchone()
            assert row == ("pending", 1, True)
        finally:
            _cleanup_payment(conn, payment_id)


def test_per_payment_ordering_blocks_later_event() -> None:
    payment_id = _new_payment_id()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            make_outbox(payment_id)

            async def _run(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:
                    first = await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=5,
                        backoff_base=60,
                        backoff_cap=600,
                    )
                    second = await deliver_one(
                        pool,
                        client,
                        url=DELIVERY_URL,
                        secret=DELIVERY_SECRET,
                        max_attempts=5,
                        backoff_base=60,
                        backoff_cap=600,
                    )
                    assert first is True
                    assert second is False

            run_with_pool(_run)

            assert calls == 1
            rows = _fetch_outbox_for_payment(conn, payment_id)
            assert rows[1][2] == 0
        finally:
            _cleanup_payment(conn, payment_id)


def test_concurrent_delivery_workers_deliver_each_row_once() -> None:
    payment_ids = [_new_payment_id() for _ in range(10)]
    recorded_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_keys.append(request.headers["X-Idempotency-Key"])
        return httpx.Response(200)

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            for payment_id in payment_ids:
                make_outbox(payment_id)

            async def _run(pool: AsyncConnectionPool) -> None:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(handler)
                ) as client:

                    async def _worker() -> None:
                        while await deliver_one(
                            pool,
                            client,
                            url=DELIVERY_URL,
                            secret=DELIVERY_SECRET,
                            max_attempts=6,
                            backoff_base=1.0,
                            backoff_cap=60.0,
                        ):
                            pass

                    await asyncio.gather(*(_worker() for _ in range(4)))

            run_with_pool(_run)

            statuses = conn.execute(
                """
                SELECT o.status
                FROM outbox o
                JOIN payments p ON p.id = o.payment_id
                WHERE p.gateway = 'test' AND p.gateway_payment_id = ANY(%s)
                """,
                (payment_ids,),
            ).fetchall()
            assert len(statuses) == 20
            assert all(row == ("delivered",) for row in statuses)

            assert len(recorded_keys) == 20
            assert len(set(recorded_keys)) == 20
            for payment_id in payment_ids:
                assert recorded_keys.index(
                    f"test:{payment_id}:v1"
                ) < recorded_keys.index(f"test:{payment_id}:v2")
        finally:
            for payment_id in payment_ids:
                _cleanup_payment(conn, payment_id)


def test_compute_backoff() -> None:
    for attempts in range(1, 11):
        upper = min(60, 2 ** (attempts - 1))
        lower = 0.5 * upper
        value = compute_backoff(attempts, base=1, cap=60)
        assert lower <= value <= upper

    assert compute_backoff(1, base=0, cap=60) == 0.0
    assert compute_backoff(5, base=0, cap=60) == 0.0
