"""One test per failure that used to get through."""

import asyncio
from uuid import uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

import app.auth
import app.processor
from app.config import Settings, get_settings
from app.delivery import _claim, deliver_one
from app.main import app as api


@pytest.fixture(scope="module", autouse=True)
def _ensure_migrations() -> None:
    with TestClient(api):
        pass


@pytest.fixture
def db():
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        conn.execute("TRUNCATE events, payments, refunds CASCADE")
        yield conn
        conn.execute("TRUNCATE events, payments, refunds CASCADE")


def run(fn):
    async def _runner():
        async with AsyncConnectionPool(get_settings().DATABASE_URL, open=False) as pool:
            return await fn(pool)

    return asyncio.run(_runner())


async def drain(pool) -> None:
    while await app.processor.process_one(pool):
        pass


def add_event(db, pid, event_type, *, amount=5000, refund=None, **entity) -> None:
    payload = {"payload": {"payment": {"entity": {"id": pid, "amount": amount, **entity}}}}
    if refund:
        payload["payload"]["refund"] = {"entity": {"id": f"rfnd_{uuid4().hex[:8]}", "amount": refund}}
    db.execute(
        """INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, payload)
           VALUES ('test', %s, %s, %s, %s)""",
        (str(uuid4()), event_type, pid, Jsonb(payload)),
    )


def payment(db, pid):
    return db.execute(
        "SELECT state, refunded_paise, currency FROM payments WHERE gateway_payment_id = %s", (pid,)
    ).fetchone()


def outbox(db):
    return [r[0] for r in db.execute("SELECT payload FROM outbox ORDER BY version").fetchall()]


def test_partial_refunds_then_full_refund(db) -> None:
    partial = {"status": "captured", "refund_status": "partial", "currency": "USD"}
    add_event(db, "p1", "payment.captured", currency="USD")
    add_event(db, "p1", "refund.processed", refund=100, amount_refunded=100, **partial)
    add_event(db, "p1", "refund.processed", refund=200, amount_refunded=300, **partial)
    run(drain)
    assert payment(db, "p1") == ("partially_refunded", 300, "USD")
    assert [(e["to_state"], e["amount_refunded_paise"]) for e in outbox(db)] == [
        ("captured", 0), ("partially_refunded", 100), ("partially_refunded", 300),
    ]

    add_event(db, "p1", "refund.processed", refund=4700, amount_refunded=5000,
              status="refunded", refund_status="full", currency="USD")
    run(drain)
    assert payment(db, "p1") == ("refunded", 5000, "USD")


def test_bad_event_does_not_block_the_queue(db, monkeypatch) -> None:
    monkeypatch.setattr(app.processor, "get_settings", lambda: Settings(EVENT_MAX_ATTEMPTS=2))
    add_event(db, "poison", "payment.captured", amount=10**30)  # overflows BIGINT
    add_event(db, "fine", "payment.captured")
    run(drain)
    assert payment(db, "fine")[0] == "captured"
    assert payment(db, "poison") is None
    assert db.execute("SELECT attempts, dead_at FROM events WHERE gateway_payment_id = 'poison'").fetchone() == (1, None)

    db.execute("UPDATE events SET next_attempt_at = now() WHERE processed_at IS NULL")
    run(drain)
    attempts, dead_at = db.execute("SELECT attempts, dead_at FROM events WHERE gateway_payment_id = 'poison'").fetchone()
    assert attempts == 2 and dead_at is not None
    with TestClient(api) as client:
        assert client.get("/events/dead").json()[0]["gateway_payment_id"] == "poison"
        assert client.post("/events/replay-dead").json() == {"replayed": 1}


def test_delivery_follows_version_not_timestamp(db) -> None:
    add_event(db, "p2", "payment.authorized")
    add_event(db, "p2", "payment.captured")
    run(drain)
    # What two racing workers could produce: version 2 stamped earlier than version 1.
    db.execute("UPDATE outbox SET created_at = now() - interval '1 hour' WHERE version = 2")
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers["X-Idempotency-Key"])
        return httpx.Response(200)

    async def deliver(pool):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            while await deliver_one(pool, client, url="http://m.test", secret="s",
                                    max_attempts=5, backoff_base=0, backoff_cap=1):
                pass

    run(deliver)
    assert sent == ["test:p2:v1", "test:p2:v2"]


def test_lease_blocks_others_until_it_expires(db) -> None:
    add_event(db, "p3", "payment.captured")
    run(drain)

    async def claim_twice(pool):
        return await _claim(pool, 30), await _claim(pool, 30)

    first, second = run(claim_twice)
    assert first is not None and second is None
    db.execute("UPDATE outbox SET locked_until = now() - interval '1 second'")  # worker died
    assert run(lambda pool: _claim(pool, 30)) is not None


def test_delivery_goes_dead_by_age(db) -> None:
    add_event(db, "p4", "payment.captured")
    run(drain)

    async def fail_once(pool):
        transport = httpx.MockTransport(lambda request: httpx.Response(503))
        async with httpx.AsyncClient(transport=transport) as client:
            await deliver_one(pool, client, url="http://m.test", secret="s", max_attempts=50,
                              backoff_base=0, backoff_cap=1, max_age=86400)

    run(fail_once)
    assert db.execute("SELECT status FROM outbox").fetchone() == ("pending",)
    db.execute("UPDATE outbox SET retry_since = now() - interval '25 hours'")
    run(fail_once)
    assert db.execute("SELECT status FROM outbox").fetchone() == ("dead",)


def test_admin_routes_need_a_login(monkeypatch) -> None:
    settings = Settings(ADMIN_PASSWORD="a-long-password")
    monkeypatch.setattr(app.auth, "get_settings", lambda: settings)
    login = ("admin", "a-long-password")
    with TestClient(api) as client:
        for path in ("/dashboard", "/payments/x", "/outbox", "/metrics", "/docs", "/events/dead"):
            assert client.get(path).status_code == 401, path
        assert client.get("/outbox", auth=("admin", "wrong")).status_code == 401
        assert client.get("/outbox", auth=login).status_code == 200
        assert client.post("/outbox/replay-dead", auth=login,
                           headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
        assert client.get("/health").status_code == 200
        response = client.post("/webhooks/razorpay", content=b"{}")
        assert response.json() == {"error": "invalid_signature"}
        assert client.post("/demo/run", auth=login).status_code == 404


def test_oversized_request_is_refused() -> None:
    with TestClient(api) as client:
        assert client.post("/webhooks/razorpay", content=b"x" * 2_000_000).status_code == 413


def test_production_refuses_published_secrets() -> None:
    with pytest.raises(ValueError, match="RAZORPAY_WEBHOOK_SECRET"):
        Settings(APP_ENV="production", ADMIN_PASSWORD="a-long-password")
    Settings(
        APP_ENV="production",
        ADMIN_PASSWORD="a-long-password",
        RAZORPAY_WEBHOOK_SECRET="x" * 32,
        MERCHANT_WEBHOOK_SECRET="y" * 32,
    )


def test_settings_ignore_compose_only_entries_in_env_file(tmp_path, monkeypatch) -> None:
    (tmp_path / ".env").write_text("DOMAIN=example.com\nPOSTGRES_PASSWORD=x\n")
    monkeypatch.chdir(tmp_path)
    Settings()
