# Requires postgres running (docker compose up -d db). Stop background workers first: docker compose stop worker delivery. Do not run the reconciler container during tests.

import asyncio
import time
from uuid import uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.processor import process_one
from app.reconciler import (
    STATUS_TO_EVENT,
    GatewayRateLimited,
    fetch_gateway_payments,
    reconcile_once,
)


@pytest.fixture(scope="module", autouse=True)
def _ensure_migrations() -> None:
    with TestClient(app):
        pass


def insert_event(
    conn: psycopg.Connection,
    payment_id: str,
    event_type: str,
    event_id: str | None = None,
) -> str:
    gateway_event_id = event_id if event_id is not None else str(uuid4())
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


def run_async(fn):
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


async def drain(pool: AsyncConnectionPool) -> None:
    while await process_one(pool):
        pass


def gw_item(pid: str, status: str) -> dict:
    return {
        "id": pid,
        "entity": "payment",
        "amount": 149900,
        "currency": "INR",
        "status": status,
        "order_id": "order_t1",
        "created_at": int(time.time()) - 100,
    }


def make_gateway(
    items: list[dict], calls: list[httpx.Request] | None = None
) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request)
        if request.url.path == "/v1/refunds":
            return httpx.Response(200, json={"entity": "collection", "count": 0, "items": []})
        if request.method != "GET" or request.url.path != "/v1/payments":
            return httpx.Response(404, json={"error": "not_found"})
        count = int(request.url.params.get("count", 10))
        skip = int(request.url.params.get("skip", 0))
        page = items[skip : skip + count]
        return httpx.Response(
            200,
            json={"entity": "collection", "count": len(page), "items": page},
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def rec(pool: AsyncConnectionPool, client: httpx.AsyncClient, **kw) -> dict:
    kwargs = {
        "base_url": "http://gw.test",
        "gateway": "test",
        "min_age_seconds": 0,
        "lookback_seconds": 3600,
        "page_size": 100,
        "max_rps": 0,
    }
    kwargs.update(kw)
    return await reconcile_once(pool, client, **kwargs)


def _new_payment_id() -> str:
    return f"pay_{uuid4().hex[:10]}"


def _cleanup(conn: psycopg.Connection, payment_id: str) -> None:
    conn.execute(
        "DELETE FROM events WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )


def test_missing_payment_is_repaired() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            async def _step1(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step1)
            assert stats["repaired_missing"] == 1

            event_rows = conn.execute(
                """
                SELECT source, gateway_event_id
                FROM events
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchall()
            assert event_rows == [("reconciler", f"reconcile:{pid}:captured")]

            repair_rows = conn.execute(
                """
                SELECT kind, state_before, gateway_status
                FROM repairs
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchall()
            assert repair_rows == [("missing", "created", "captured")]

            run_async(drain)

            state = conn.execute(
                """
                SELECT state FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchone()[0]
            assert state == "captured"

            outbox_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM outbox o
                JOIN payments p ON p.id = o.payment_id
                WHERE p.gateway = 'test'
                  AND p.gateway_payment_id = %s
                  AND o.payload->>'to_state' = 'captured'
                """,
                (pid,),
            ).fetchone()[0]
            assert outbox_count == 1
        finally:
            _cleanup(conn, pid)


def test_stale_payment_is_repaired() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.authorized")
            run_async(drain)

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step)
            assert stats["repaired_stale"] == 1

            repair_rows = conn.execute(
                """
                SELECT kind, state_before, gateway_status
                FROM repairs
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchall()
            assert repair_rows == [("stale", "authorized", "captured")]

            run_async(drain)

            state = conn.execute(
                """
                SELECT state FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchone()[0]
            assert state == "captured"
        finally:
            _cleanup(conn, pid)


def test_matching_payment_untouched() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.authorized")
            run_async(drain)

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "authorized")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step)
            assert stats["matched"] == 1

            reconciler_events = conn.execute(
                """
                SELECT COUNT(*) FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = %s
                  AND source = 'reconciler'
                """,
                (pid,),
            ).fetchone()[0]
            assert reconciler_events == 0
        finally:
            _cleanup(conn, pid)


def test_repair_is_idempotent() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            async def _step(pool: AsyncConnectionPool) -> tuple[dict, dict]:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    first = await rec(pool, client)
                    second = await rec(pool, client)
                    return first, second

            first, second = run_async(_step)
            assert first["repaired_missing"] == 1
            # already_requested is only reachable in a race between the check and the insert
            assert second["skipped_unprocessed"] == 1
            assert second["repaired_missing"] == 0

            reconciler_events = conn.execute(
                """
                SELECT COUNT(*) FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = %s
                  AND source = 'reconciler'
                """,
                (pid,),
            ).fetchone()[0]
            assert reconciler_events == 1

            repairs_count = conn.execute(
                """
                SELECT COUNT(*) FROM repairs
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (pid,),
            ).fetchone()[0]
            assert repairs_count == 1
        finally:
            _cleanup(conn, pid)


def test_skips_payment_with_unprocessed_events() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.captured")

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step)
            assert stats["skipped_unprocessed"] == 1

            reconciler_events = conn.execute(
                """
                SELECT COUNT(*) FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = %s
                  AND source = 'reconciler'
                """,
                (pid,),
            ).fetchone()[0]
            assert reconciler_events == 0
        finally:
            _cleanup(conn, pid)


def test_late_authorization_is_repaired() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.failed")
            run_async(drain)

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    return await rec(pool, client)

            assert run_async(_step)["repaired_stale"] == 1
            run_async(drain)
            state = conn.execute(
                "SELECT state FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
                (pid,),
            ).fetchone()[0]
            assert state == "captured"
        finally:
            _cleanup(conn, pid)


def test_refund_on_a_payment_outside_the_window_is_repaired() -> None:
    pid = _new_payment_id()
    refund = {"id": f"rfnd_{pid}", "amount": 100, "payment_id": pid, "status": "processed"}
    item = {**gw_item(pid, "captured"), "amount_refunded": 100}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/refunds":
            return httpx.Response(200, json={"items": [refund]})
        if request.url.path == f"/v1/payments/{pid}":
            return httpx.Response(200, json=item)
        return httpx.Response(200, json={"items": []})  # too old to be listed

    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.captured")
            run_async(drain)

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                    return await rec(pool, client)

            assert run_async(_step)["repaired_stale"] == 1
            run_async(drain)
            row = conn.execute(
                "SELECT state, refunded_paise FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
                (pid,),
            ).fetchone()
            assert row == ("partially_refunded", 100)
            assert run_async(_step)["repaired_stale"] == 0
        finally:
            conn.execute("DELETE FROM refunds WHERE gateway_payment_id = %s", (pid,))
            _cleanup(conn, pid)


def test_skips_when_paysentinel_is_ahead() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            insert_event(conn, pid, "payment.authorized")
            insert_event(conn, pid, "payment.captured")
            run_async(drain)

            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "authorized")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step)
            assert stats["skipped_ahead"] == 1

            reconciler_events = conn.execute(
                """
                SELECT COUNT(*) FROM events
                WHERE gateway = 'test'
                  AND gateway_payment_id = %s
                  AND source = 'reconciler'
                """,
                (pid,),
            ).fetchone()[0]
            assert reconciler_events == 0
        finally:
            _cleanup(conn, pid)


def test_status_mapping() -> None:
    assert STATUS_TO_EVENT == {
        "authorized": "payment.authorized",
        "captured": "payment.captured",
        "failed": "payment.failed",
        "refunded": "refund.processed",
    }
    assert "created" not in STATUS_TO_EVENT


def test_pagination() -> None:
    items = [gw_item(f"pay_page_{i}", "captured") for i in range(250)]
    calls: list[httpx.Request] = []

    async def _run() -> list[dict]:
        async with make_gateway(items, calls=calls) as client:
            return await fetch_gateway_payments(
                client,
                "http://gw.test",
                from_ts=0,
                to_ts=100,
                page_size=100,
                max_rps=0,
            )

    result = asyncio.run(_run())
    assert len(result) == 250
    assert len(calls) == 3
    assert [req.url.params["skip"] for req in calls] == ["0", "100", "200"]
    assert [req.url.params["count"] for req in calls] == ["100", "100", "100"]


def test_429_is_retried() -> None:
    items = [gw_item(f"pay_retry_{i}", "captured") for i in range(3)]
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(
            200,
            json={"entity": "collection", "count": len(items), "items": items},
        )

    async def _run() -> list[dict]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await fetch_gateway_payments(
                client,
                "http://gw.test",
                from_ts=0,
                to_ts=100,
                page_size=100,
                max_rps=0,
            )

    result = asyncio.run(_run())
    assert len(result) == 3
    assert attempts == 3


def test_429_gives_up() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, headers={"Retry-After": "0"})

    async def _run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await fetch_gateway_payments(
                client,
                "http://gw.test",
                from_ts=0,
                to_ts=100,
                page_size=100,
                max_rps=0,
                max_429_retries=2,
            )

    with pytest.raises(GatewayRateLimited):
        asyncio.run(_run())
    assert attempts == 3


def test_client_side_throttle() -> None:
    items = [gw_item(f"pay_thr_{i}", "captured") for i in range(5)]
    calls: list[httpx.Request] = []

    async def _run() -> tuple[list[dict], float]:
        async with make_gateway(items, calls=calls) as client:
            start = time.monotonic()
            result = await fetch_gateway_payments(
                client,
                "http://gw.test",
                from_ts=0,
                to_ts=100,
                page_size=1,
                max_rps=10,
            )
            return result, time.monotonic() - start

    result, elapsed = asyncio.run(_run())
    assert len(result) == 5
    assert len(calls) == 6
    assert elapsed >= 0.45


def test_repairs_api() -> None:
    pid = _new_payment_id()
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            async def _step(pool: AsyncConnectionPool) -> dict:
                async with make_gateway([gw_item(pid, "captured")]) as client:
                    return await rec(pool, client)

            stats = run_async(_step)
            assert stats["repaired_missing"] == 1

            with TestClient(app) as client:
                stats_resp = client.get("/repairs/stats")
                assert stats_resp.status_code == 200
                body = stats_resp.json()
                assert set(body.keys()) == {"total", "missing", "stale"}
                assert body["total"] >= 1

                list_resp = client.get("/repairs?limit=5")
                assert list_resp.status_code == 200
                rows = list_resp.json()
                assert len(rows) >= 1
                expected_keys = {
                    "gateway_payment_id",
                    "kind",
                    "state_before",
                    "gateway_status",
                    "event_id",
                    "created_at",
                }
                for row in rows:
                    assert set(row.keys()) == expected_keys
                assert any(row["gateway_payment_id"] == pid for row in rows)

                assert client.get("/repairs?limit=0").status_code == 422
                assert client.get("/repairs?limit=501").status_code == 422
        finally:
            _cleanup(conn, pid)
