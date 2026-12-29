"""One test per failure that used to get through."""

import asyncio
import hashlib
import hmac
import itertools
import json
import time
from uuid import uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

import app.auth
import app.db
import app.demo_api
import app.processor
from app.config import Settings, get_settings
from app.delivery import _claim, deliver_one
from app.main import app as api
from app.reconciler import reconcile_once, settled_view
from merchant_mock.main import should_fulfil
from scripts import reset_demo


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


def add_event(db, pid, event_type, *, amount=5000, refund=None, refund_id=None, **entity) -> None:
    payload = {"payload": {"payment": {"entity": {"id": pid, "amount": amount, **entity}}}}
    if refund:
        refund_id = refund_id or f"rfnd_{uuid4().hex[:8]}"
        payload["payload"]["refund"] = {"entity": {"id": refund_id, "amount": refund}}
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
    db.execute(
        "UPDATE outbox SET created_at = now() - interval '1 hour', "
        "next_attempt_at = now() - interval '1 hour' WHERE version = 2"
    )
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


async def fail_delivery(pool, *, backoff: float = 0, max_age: float = 86400) -> None:
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    async with httpx.AsyncClient(transport=transport) as client:
        assert await deliver_one(pool, client, url="http://m.test", secret="s", max_attempts=50,
                                 backoff_base=backoff, backoff_cap=600, max_age=max_age)


def test_waiting_in_the_queue_does_not_count_toward_max_age(db) -> None:
    add_event(db, "p5", "payment.captured")
    run(drain)
    db.execute("UPDATE outbox SET retry_since = now() - interval '25 hours'")  # never attempted
    run(fail_delivery)
    assert db.execute(
        "SELECT status, retry_since > now() - interval '1 minute' FROM outbox"
    ).fetchone() == ("pending", True)


def test_failure_defers_later_versions_of_that_payment_only(db) -> None:
    for pid in ("first", "other"):
        add_event(db, pid, "payment.authorized")
        add_event(db, pid, "payment.captured")
    run(drain)
    run(lambda pool: fail_delivery(pool, backoff=60))
    due = {
        (pid, version): (at, waiting)
        for pid, version, at, waiting in db.execute(
            """SELECT p.gateway_payment_id, o.version, o.next_attempt_at, o.next_attempt_at > now()
               FROM outbox o JOIN payments p ON p.id = o.payment_id"""
        ).fetchall()
    }
    assert due["first", 1][1] and due["first", 2] == due["first", 1]
    assert not due["other", 1][1] and not due["other", 2][1]


def gateway_with_one_broken_payment(
    broken: str, refunds: list[dict], failure: str = "timeout"
) -> httpx.AsyncClient:
    """Lists no payments, so each one has to be fetched by id. `broken` always fails."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path in ("/v1/payments", "/v1/refunds"):
            return httpx.Response(200, json={"items": refunds if path == "/v1/refunds" else []})
        pid = path.rsplit("/", 1)[-1]
        if pid == broken:
            if failure == "not json":
                return httpx.Response(200, text="<html>maintenance</html>")
            raise httpx.ReadTimeout("slow", request=request)
        refunded = 5000 if refunds else 0
        status = "refunded" if refunds else "captured"
        return httpx.Response(
            200, json={"id": pid, "amount": 5000, "status": status, "amount_refunded": refunded}
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.parametrize("failure", ["timeout", "not json"])
@pytest.mark.parametrize("loop", ["recheck", "refunds"])
def test_one_failing_payment_does_not_stop_the_reconciler(db, loop, failure) -> None:
    add_event(db, "broken", "payment.authorized")
    add_event(db, "fine", "payment.authorized")
    run(drain)
    refunds = [
        {"id": f"rfnd_{pid}", "payment_id": pid, "amount": 5000, "status": "processed"}
        for pid in ("broken", "fine")
    ] if loop == "refunds" else []

    async def reconcile(pool):
        async with gateway_with_one_broken_payment("broken", refunds, failure) as client:
            return await reconcile_once(
                pool, client, base_url="http://gw.test", gateway="test", min_age_seconds=0,
                lookback_seconds=3600, max_rps=0,
                recheck_seconds=3600 if loop == "recheck" else 0,
            )

    assert run(reconcile)["repaired_stale"] == 1
    assert db.execute(
        "SELECT last_checked_at IS NOT NULL FROM payments WHERE gateway_payment_id = 'broken'"
    ).fetchone() == (True,)


def reconcile_against(handler, **options):
    async def reconcile(pool):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await reconcile_once(pool, client, base_url="http://gw.test", gateway="test",
                                        min_age_seconds=0, lookback_seconds=3600, max_rps=0,
                                        **options)

    return run(reconcile)


def test_refund_that_lands_during_a_pass_is_not_marked_as_already_counted(db) -> None:
    add_event(db, "late", "payment.captured")
    run(drain)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        happened = calls > 1  # the refund is processed just after the first list call
        if request.url.path.endswith("/refunds"):
            items = [{"id": "rfnd_late", "payment_id": "late", "amount": 100,
                      "status": "processed"}] if happened else []
        else:
            items = [{"id": "late", "amount": 5000, "status": "captured",
                      "amount_refunded": 100 if happened else 0}]
        return httpx.Response(200, json={"items": items})

    assert reconcile_against(handler)["repaired_stale"] == 1
    run(drain)
    assert payment(db, "late")[:2] == ("partially_refunded", 100)


def test_failing_refund_list_does_not_stop_payment_repairs(db) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/refunds":
            return httpx.Response(500)
        return httpx.Response(200, json={"items": [{"id": "p6", "amount": 5000, "status": "captured"}]})

    assert reconcile_against(handler)["repaired_missing"] == 1


def listing(payments: list, refunds: list | None = None):
    """A gateway whose payment and refund lists return exactly these records."""

    def handler(request: httpx.Request) -> httpx.Response:
        items = refunds or [] if request.url.path.endswith("/refunds") else payments
        return httpx.Response(200, json={"items": items})

    return handler


def test_a_record_postgres_cannot_store_does_not_stop_the_reconciler(db) -> None:
    items = [
        {"id": "odd", "amount": 5000, "status": "captured", "error_description": "a\x00b"},
        {"id": "next", "amount": 5000, "status": "captured"},
    ]
    assert reconcile_against(listing(items))["repaired_missing"] == 2
    run(drain)
    assert payment(db, "odd")[0] == payment(db, "next")[0] == "captured"


def test_a_record_that_cannot_be_repaired_is_counted_and_the_rest_are(db) -> None:
    items = [
        {"amount": 5000, "status": "captured"},  # no id
        {"id": "garbled", "status": "captured", "amount_refunded": "oops"},
        {"id": "next", "amount": 5000, "status": "captured"},
    ]
    stats = reconcile_against(listing(items, [{"id": "rfnd_x", "status": "processed"}]))
    assert (stats["errors"], stats["repaired_missing"]) == (3, 1)


def sales(db) -> int:
    """How many times a merchant following the mock's rule would ship this order."""
    count = 0
    for body in outbox(db):
        count += should_fulfil(body, count > 0)
    return count


def test_a_failed_refund_is_taken_back_and_the_merchant_told(db) -> None:
    add_event(db, "r1", "payment.captured")
    # What the reconciler records when amount_refunded includes a refund still in progress.
    add_event(db, "r1", "refund.processed", amount_refunded=2468, refund_status="partial")
    run(drain)
    assert payment(db, "r1")[:2] == ("partially_refunded", 2468)

    add_event(db, "r1", "refund.failed", refund=2468, refund_id="rfnd_1", amount_refunded=0)
    run(drain)
    assert payment(db, "r1")[:2] == ("captured", 0)
    last = outbox(db)[-1]
    assert (last["from_state"], last["to_state"], last["reason"], last["refund_id"]) == (
        "partially_refunded", "captured", "refund_failed", "rfnd_1")
    assert sales(db) == 1


def test_the_merchant_hears_of_a_failed_refund_once_even_if_no_total_changes(db) -> None:
    add_event(db, "r2", "payment.captured")
    add_event(db, "r2", "refund.failed", refund=100, refund_id="rfnd_2")
    add_event(db, "r2", "refund.failed", refund=100, refund_id="rfnd_2")  # sent again
    run(drain)
    assert [e.get("reason") for e in outbox(db)] == [None, "refund_failed"]
    assert sales(db) == 1


def test_failed_refunds_give_the_same_result_in_any_order(db) -> None:
    events = [
        ("payment.captured", {}),
        ("refund.processed", {"refund": 1000, "refund_id": "good", "amount_refunded": 3468}),
        ("refund.failed", {"refund": 2468, "refund_id": "bad", "amount_refunded": 1000}),
        ("refund.processed", {"amount_refunded": 2468, "refund_status": "partial"}),  # old snapshot
    ]
    for order in itertools.permutations(events):
        db.execute("TRUNCATE events, payments, refunds CASCADE")
        for event_type, fields in order:
            add_event(db, "r3", event_type, **fields)
        run(drain)
        names = [name for name, _ in order]
        assert payment(db, "r3")[:2] == ("partially_refunded", 1000), names
        assert outbox(db)[-1]["to_state"] == "partially_refunded", names
        assert sales(db) == 1, names


def test_a_failed_auto_refund_does_not_look_like_a_capture(db) -> None:
    # Razorpay also refunds authorizations that were never captured.
    add_event(db, "r4", "payment.authorized", captured=False)
    add_event(db, "r4", "refund.processed", status="refunded", amount_refunded=5000, captured=False)
    add_event(db, "r4", "refund.failed", refund=5000, amount_refunded=0, captured=False)
    run(drain)
    assert payment(db, "r4")[:2] == ("authorized", 0)
    assert sales(db) == 0


def test_the_reconciler_takes_back_a_refund_that_failed(db) -> None:
    add_event(db, "r5", "payment.captured")
    # Counted from a payment snapshot. The refund then failed and that webhook was lost.
    add_event(db, "r5", "refund.processed", amount_refunded=2468, refund_status="partial")
    run(drain)
    assert payment(db, "r5")[:2] == ("partially_refunded", 2468)

    item = {"id": "r5", "amount": 5000, "status": "captured", "amount_refunded": 2468}
    refund = {"id": "rfnd_5", "payment_id": "r5", "amount": 2468, "status": "failed"}
    gateway = listing([{**item, "amount_refunded": 0}], [refund])  # its webhook was lost
    assert reconcile_against(gateway)["repaired_stale"] == 1
    run(drain)
    assert payment(db, "r5")[:2] == ("captured", 0)
    assert outbox(db)[-1]["reason"] == "refund_failed"

    again = reconcile_against(gateway)
    assert (again["repaired_stale"], again["errors"]) == (0, 0)


def razorpay(item: dict, refunds: list[dict], *, listed: bool = True):
    """One payment on the gateway. `listed=False` once it has left the recent lists."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path in ("/v1/payments", "/v1/refunds"):
            found = [item] if path == "/v1/payments" else refunds
            return httpx.Response(200, json={"items": found if listed else []})
        if path.endswith("/refunds"):
            return httpx.Response(200, json={"items": refunds})
        return httpx.Response(200, json=item)

    return handler


def pending_flag(db, pid) -> bool:
    return db.execute(
        "SELECT refund_pending FROM payments WHERE gateway_payment_id = %s", (pid,)
    ).fetchone()[0]


@pytest.mark.parametrize("outcome", ["processed", "failed"])
def test_a_pending_refund_is_not_counted_and_is_checked_until_it_settles(db, outcome) -> None:
    add_event(db, "r6", "payment.captured")
    run(drain)
    item = {"id": "r6", "amount": 5000, "status": "captured", "amount_refunded": 2000}
    refund = {"id": "rfnd_6", "payment_id": "r6", "amount": 2000, "status": "pending"}
    reconcile_against(razorpay(item, [refund]))
    run(drain)
    assert payment(db, "r6")[:2] == ("captured", 0)
    assert [e["to_state"] for e in outbox(db)] == ["captured"]
    assert pending_flag(db, "r6")

    # It settles later, both lists have moved on, and the webhook is lost.
    refunded = 2000 if outcome == "processed" else 0
    later = razorpay({**item, "amount_refunded": refunded}, [{**refund, "status": outcome}],
                     listed=False)
    reconcile_against(later, recheck_seconds=3600)
    run(drain)
    state = "partially_refunded" if refunded else "captured"
    assert payment(db, "r6")[:2] == (state, refunded)
    assert not pending_flag(db, "r6")


def test_a_refund_webhook_counts_only_the_refunds_it_has_seen(db) -> None:
    add_event(db, "r7", "payment.captured")
    # The snapshot also includes another refund of 2000 that is still pending.
    add_event(db, "r7", "refund.processed", refund=1000, amount_refunded=3000)
    run(drain)
    assert payment(db, "r7")[:2] == ("partially_refunded", 1000)


def test_a_lost_refund_is_found_in_the_payments_own_refunds_after_a_failed_one(db) -> None:
    add_event(db, "r8", "payment.captured")
    add_event(db, "r8", "refund.processed", refund=1000, refund_id="good")
    add_event(db, "r8", "refund.failed", refund=700, refund_id="bad")
    run(drain)
    item = {"id": "r8", "amount": 5000, "status": "captured", "amount_refunded": 1500}
    refunds = [
        {"id": "good", "payment_id": "r8", "amount": 1000, "status": "processed"},
        {"id": "bad", "payment_id": "r8", "amount": 700, "status": "failed"},
        {"id": "lost", "payment_id": "r8", "amount": 500, "status": "processed"},
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        found = {"/v1/payments": [item], "/v1/refunds": []}.get(path, refunds)
        return httpx.Response(200, json={"items": found})

    reconcile_against(handler)
    run(drain)
    assert payment(db, "r8")[:2] == ("partially_refunded", 1500)


def test_a_pending_automatic_refund_does_not_look_like_a_capture() -> None:
    item = {"id": "x", "amount": 5000, "status": "refunded", "captured": False}
    refund = {"id": "r", "amount": 5000, "status": "pending"}
    assert settled_view(item, [refund])["status"] == "authorized"
    assert settled_view(item, [{**refund, "status": "processed"}])["status"] == "refunded"


def test_a_failed_page_keeps_the_repairs_from_earlier_pages(db) -> None:
    items = [{"id": f"page{i}", "amount": 5000, "status": "captured"} for i in range(3)]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/refunds":
            return httpx.Response(200, json={"items": []})
        skip = int(request.url.params["skip"])
        if skip:
            return httpx.Response(502)
        return httpx.Response(200, json={"items": items[:2]})

    stats = reconcile_against(handler, page_size=2)
    assert (stats["repaired_missing"], stats["list_failures"]) == (2, 1)


def test_an_unfinished_payment_is_not_fetched_again_on_every_pass(db) -> None:
    add_event(db, "slow", "payment.authorized")
    run(drain)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path in ("/v1/payments", "/v1/refunds"):
            return httpx.Response(200, json={"items": []})
        return httpx.Response(200, json={"id": "slow", "amount": 5000, "status": "authorized"})

    options = {"recheck_seconds": 3600, "recheck_every_seconds": 600}
    assert reconcile_against(handler, **options)["rechecked"] == 1
    assert reconcile_against(handler, **options)["rechecked"] == 0


PRIVATE = {"email": "asha@example.com", "contact": "+919000000000", "vpa": "asha@upi",
           "notes": {"name": "Asha"}, "card": {"last4": "4321"}, "upi": {"vpa": "asha@upi"}}


def stored_payloads(db) -> str:
    return str([row[0] for row in db.execute("SELECT payload FROM events").fetchall()])


def test_customer_details_from_a_webhook_are_not_stored(db) -> None:
    entity = {"id": "pay_private", "amount": 5000, "status": "captured", **PRIVATE}
    body = json.dumps({"event": "payment.captured",
                       "payload": {"payment": {"entity": entity}}}).encode()
    secret = get_settings().RAZORPAY_WEBHOOK_SECRET.encode()
    headers = {"X-Razorpay-Signature": hmac.new(secret, body, hashlib.sha256).hexdigest(),
               "X-Razorpay-Event-Id": str(uuid4())}
    with TestClient(api) as client:
        assert client.post("/webhooks/razorpay", content=body, headers=headers).status_code == 200
    stored = stored_payloads(db)
    assert "pay_private" in stored
    assert not any(value in stored for value in ("asha", "Asha", "9000000000", "4321"))


def test_customer_details_from_the_gateway_api_are_not_stored(db) -> None:
    item = {"id": "pay_api", "amount": 5000, "status": "captured", **PRIVATE}
    assert reconcile_against(listing([item]))["repaired_missing"] == 1
    stored = stored_payloads(db)
    assert "pay_api" in stored
    assert not any(value in stored for value in ("asha", "Asha", "9000000000", "4321"))


def test_update_created_while_an_earlier_one_waits_is_deferred_too(db) -> None:
    add_event(db, "p7", "payment.authorized")
    run(drain)
    run(lambda pool: fail_delivery(pool, backoff=60))
    add_event(db, "p7", "payment.captured")  # arrives after the failure
    run(drain)
    first, second = db.execute("SELECT next_attempt_at FROM outbox ORDER BY version").fetchall()
    assert second == first


def test_a_send_cannot_outlive_its_lease(db) -> None:
    add_event(db, "p8", "payment.captured")
    run(drain)

    async def slow_merchant(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200)

    async def deliver(pool):
        async with httpx.AsyncClient(transport=httpx.MockTransport(slow_merchant)) as client:
            await deliver_one(pool, client, url="http://m.test", secret="s", max_attempts=5,
                              backoff_base=60, backoff_cap=60, lease_seconds=1.0)

    started = time.monotonic()
    run(deliver)
    assert time.monotonic() - started < 3
    status, error = db.execute("SELECT status, last_error FROM outbox").fetchone()
    assert status == "pending" and error.startswith("TimeoutError")


@pytest.mark.parametrize("text", [r"a\u0000b", r"\ud800", "NaN"])
def test_webhook_with_text_postgres_cannot_store_is_still_accepted(db, text) -> None:
    value = text if text == "NaN" else f'"{text}"'
    body = ('{"event":"payment.captured","payload":{"payment":{"entity":'
            f'{{"id":"pay_odd","amount":5000,"error_description":{value}}}}}}}}}').encode()
    secret = get_settings().RAZORPAY_WEBHOOK_SECRET.encode()
    headers = {"X-Razorpay-Signature": hmac.new(secret, body, hashlib.sha256).hexdigest(),
               "X-Razorpay-Event-Id": str(uuid4())}
    with TestClient(api) as client:
        response = client.post("/webhooks/razorpay", content=body, headers=headers)
    assert response.json() == {"status": "accepted"}


@pytest.mark.parametrize("stuck", ["no free connection", "locked table"])
def test_a_stuck_database_is_reported_before_razorpay_gives_up(db, monkeypatch, stuck) -> None:
    body = b'{"event":"payment.captured"}'
    secret = get_settings().RAZORPAY_WEBHOOK_SECRET.encode()
    headers = {"X-Razorpay-Signature": hmac.new(secret, body, hashlib.sha256).hexdigest(),
               "X-Razorpay-Event-Id": str(uuid4())}

    async def post(pool):
        monkeypatch.setattr(app.db, "pool", pool)
        transport = httpx.ASGITransport(app=api)
        async with httpx.AsyncClient(transport=transport, base_url="http://app.test") as client:
            request = client.post("/webhooks/razorpay", content=body, headers=headers)
            return await asyncio.wait_for(request, 8)

    async def scenario():
        url = get_settings().DATABASE_URL
        async with AsyncConnectionPool(url, min_size=1, max_size=1, open=False) as pool:
            await pool.wait()
            if stuck == "no free connection":
                async with pool.connection():
                    return await post(pool)
            with db.transaction():
                db.execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
                return await post(pool)

    started = time.monotonic()
    response = asyncio.run(scenario())
    assert response.status_code == 503
    assert time.monotonic() - started < 5
    assert db.execute("SELECT count(*) FROM events").fetchone() == (0,)


@pytest.mark.parametrize("size", [0, 101])
def test_page_size_outside_the_gateway_limit_is_refused(size) -> None:
    with pytest.raises(ValueError, match="RECONCILE_PAGE_SIZE"):
        Settings(RECONCILE_PAGE_SIZE=size)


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
        assert client.get("/health/pipeline").status_code != 401
        response = client.post("/webhooks/razorpay", content=b"{}")
        assert response.json() == {"error": "invalid_signature"}
        assert client.post("/demo/run", auth=login).status_code == 404


def test_pipeline_health_reports_stuck_and_given_up_work(db) -> None:
    with TestClient(api) as client:
        assert client.get("/health/pipeline").json() == {"status": "ok"}
        add_event(db, "stuck", "payment.captured")
        db.execute("UPDATE events SET received_at = now() - interval '1 hour'")
        response = client.get("/health/pipeline")
        assert (response.status_code, response.json()["problems"]) == (503, ["events_not_processed"])
        db.execute("UPDATE events SET dead_at = now()")
        assert client.get("/health/pipeline").json()["problems"] == ["dead_events"]


def test_demo_reset_refuses_outside_demo_mode(db, monkeypatch) -> None:
    add_event(db, "kept", "payment.captured")
    monkeypatch.setattr(reset_demo, "get_settings", lambda: Settings(DEMO_MODE=False))
    with pytest.raises(SystemExit, match="DEMO_MODE is off"):
        reset_demo.main()
    assert db.execute("SELECT count(*) FROM events").fetchone() == (1,)
    monkeypatch.setattr(reset_demo, "get_settings", lambda: Settings(DEMO_MODE=True))
    reset_demo.main()
    assert db.execute("SELECT count(*) FROM events").fetchone() == (0,)


def test_demo_status_compares_the_gateway_with_paysentinel(db, monkeypatch) -> None:
    for pid, event_type in (("match", "payment.captured"), ("behind", "payment.authorized")):
        payload = {"payload": {"payment": {"entity": {"id": pid, "amount": 5000}}}}
        db.execute(
            "INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, payload) "
            "VALUES ('razorpay', %s, %s, %s, %s)", (str(uuid4()), event_type, pid, Jsonb(payload)),
        )
    run(drain)
    truth = {pid: {"expected_state": "captured", "amount_refunded": 0}
             for pid in ("match", "behind", "never-seen")}
    stats = {"events_generated": 6, "events_dropped": 2, "events_gave_up": 1, "events_duplicated": 1}
    sim = httpx.MockTransport(lambda request: httpx.Response(
        200, json=truth if request.url.path == "/sim/truth" else stats))
    monkeypatch.setattr(app.demo_api, "make_client", lambda: httpx.AsyncClient(transport=sim))
    public_demo = Settings(DEMO_MODE=True, ADMIN_PASSWORD="a-long-password")
    for module in (app.demo_api, app.auth):
        monkeypatch.setattr(module, "get_settings", lambda: public_demo)
    with TestClient(api) as client:  # no login: visitors see this
        assert client.get("/demo/status").json() == {
            "payments": 3, "matching": 1, "webhooks": 6, "webhooks_lost": 3,
            "webhooks_duplicated": 1,
        }
    monkeypatch.setattr(app.demo_api, "get_settings", lambda: Settings(DEMO_MODE=False))
    with TestClient(api) as client:
        assert client.get("/demo/status", auth=("admin", "a-long-password")).status_code == 404


def test_oversized_request_is_refused() -> None:
    with TestClient(api) as client:
        assert client.post("/webhooks/razorpay", content=b"x" * 2_000_000).status_code == 413


def test_production_refuses_published_secrets(monkeypatch) -> None:
    for name in ("RAZORPAY_WEBHOOK_SECRET", "MERCHANT_WEBHOOK_SECRET"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="RAZORPAY_WEBHOOK_SECRET"):
        Settings(_env_file=None, APP_ENV="production", ADMIN_PASSWORD="a-long-password")
    Settings(
        _env_file=None,
        APP_ENV="production",
        ADMIN_PASSWORD="a-long-password",
        RAZORPAY_WEBHOOK_SECRET="x" * 32,
        MERCHANT_WEBHOOK_SECRET="y" * 32,
    )


def test_settings_default_to_production(monkeypatch) -> None:
    for name in ("APP_ENV", "RAZORPAY_WEBHOOK_SECRET", "MERCHANT_WEBHOOK_SECRET", "ADMIN_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for overrides in ({}, {"APP_ENV": "prod"}):
        with pytest.raises(ValueError, match="Refusing to start"):
            Settings(_env_file=None, **overrides)
    Settings(_env_file=None, APP_ENV="development")


def test_settings_ignore_compose_only_entries_in_env_file(tmp_path, monkeypatch) -> None:
    (tmp_path / ".env").write_text("DOMAIN=example.com\nPOSTGRES_PASSWORD=x\n")
    monkeypatch.chdir(tmp_path)
    Settings()
