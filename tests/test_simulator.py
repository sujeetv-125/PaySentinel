from collections import Counter, defaultdict
import hashlib
import hmac
import json
import time

from fastapi.testclient import TestClient
import httpx
import pytest

import simulator.main

DEFAULT_TEST_CONFIG = {
    "drop_rate": 0,
    "duplicate_rate": 0,
    "max_delay_ms": 0,
    "max_retries": 3,
    "retry_backoff_ms": 1,
    "rate_limit_per_sec": 0,
    "target_url": "http://target.test/webhook",
    "webhook_secret": "simsecret",
}


def install_handler(monkeypatch: pytest.MonkeyPatch, handler) -> None:
    monkeypatch.setattr(
        simulator.main,
        "make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def wait_idle(client: TestClient, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        stats = client.get("/sim/stats").json()
        if stats["in_flight"] == 0:
            return stats
        time.sleep(0.05)
    pytest.fail(f"simulator did not become idle within {timeout}s")


@pytest.fixture
def client():
    with TestClient(simulator.main.app) as c:
        yield c


@pytest.fixture(autouse=True)
def _reset_simulator(client: TestClient):
    client.post("/sim/reset")
    client.post("/sim/config", json=DEFAULT_TEST_CONFIG)
    try:
        yield
    finally:
        client.post("/sim/reset")
        client.post("/sim/config", json=DEFAULT_TEST_CONFIG)


def test_gateway_api_and_truth(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)

    resp = client.post("/sim/run", json={"payments": 5, "seed": 1})
    assert resp.status_code == 200
    wait_idle(client)

    truth = client.get("/sim/truth").json()
    assert len(truth) == 5

    for payment_id, info in truth.items():
        pay_resp = client.get(f"/v1/payments/{payment_id}")
        assert pay_resp.status_code == 200
        body = pay_resp.json()
        assert body["status"] == info["status"]
        assert body["amount"] == info["amount"]

    assert client.get("/v1/payments/pay_unknown").status_code == 404

    page_resp = client.get("/v1/payments", params={"count": 3})
    assert page_resp.status_code == 200
    page = page_resp.json()
    assert page["count"] == 3
    assert len(page["items"]) == 3

    all_resp = client.get("/v1/payments", params={"count": 100})
    assert all_resp.status_code == 200
    all_page = all_resp.json()
    assert len(all_page["items"]) == 5


def test_webhooks_are_signed_and_complete(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)

    resp = client.post("/sim/run", json={"payments": 10, "seed": 2})
    assert resp.status_code == 200
    stats = wait_idle(client)
    truth = client.get("/sim/truth").json()

    event_ids: set[str] = set()
    for req in requests:
        expected_sig = hmac.new(
            b"simsecret", req.content, hashlib.sha256
        ).hexdigest()
        assert req.headers["X-Razorpay-Signature"] == expected_sig
        event_ids.add(req.headers["X-Razorpay-Event-Id"])

        body = json.loads(req.content)
        assert "event" in body
        assert body["payload"]["payment"]["entity"]["id"] in truth

    assert len(event_ids) == stats["events_generated"]


def test_duplicates(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    client.post("/sim/config", json={"duplicate_rate": 1.0})

    resp = client.post("/sim/run", json={"payments": 10})
    assert resp.status_code == 200
    stats = wait_idle(client)

    assert len(requests) == 2 * stats["events_generated"]
    counts = Counter(req.headers["X-Razorpay-Event-Id"] for req in requests)
    assert all(count == 2 for count in counts.values())
    assert stats["events_duplicated"] == stats["events_generated"]


def test_drops_are_recorded_as_lost(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    client.post("/sim/config", json={"drop_rate": 1.0})

    resp = client.post("/sim/run", json={"payments": 10})
    assert resp.status_code == 200
    stats = wait_idle(client)
    truth = client.get("/sim/truth").json()

    assert requests == []
    assert stats["events_dropped"] == stats["events_generated"]
    for info in truth.values():
        assert info["lost_events"] == info["events"]


def test_retry_then_success(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []
    seen_event_ids: set[str] = set()

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        event_id = request.headers["X-Razorpay-Event-Id"]
        if event_id not in seen_event_ids:
            seen_event_ids.add(event_id)
            return httpx.Response(500)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    client.post("/sim/config", json={"max_retries": 3})

    resp = client.post("/sim/run", json={"payments": 10})
    assert resp.status_code == 200
    stats = wait_idle(client)
    truth = client.get("/sim/truth").json()

    assert stats["events_gave_up"] == 0
    assert stats["delivery_failed_attempts"] == stats["events_generated"]
    assert all(info["lost_events"] == [] for info in truth.values())


def test_gives_up_after_max_retries(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(500)

    install_handler(monkeypatch, handler)
    client.post("/sim/config", json={"max_retries": 2})

    resp = client.post("/sim/run", json={"payments": 5})
    assert resp.status_code == 200
    stats = wait_idle(client)
    truth = client.get("/sim/truth").json()

    counts = Counter(req.headers["X-Razorpay-Event-Id"] for req in requests)
    assert len(counts) == stats["events_generated"]
    assert all(count == 3 for count in counts.values())
    assert stats["events_gave_up"] == stats["events_generated"]
    for info in truth.values():
        assert sorted(info["lost_events"]) == sorted(info["events"])


def test_delays_cause_reordering(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    client.post("/sim/config", json={"max_delay_ms": 300})

    resp = client.post("/sim/run", json={"payments": 30, "seed": 3})
    assert resp.status_code == 200
    wait_idle(client)
    truth = client.get("/sim/truth").json()

    received_order: dict[str, list[str]] = defaultdict(list)
    for req in requests:
        body = json.loads(req.content)
        payment_id = body["payload"]["payment"]["entity"]["id"]
        received_order[payment_id].append(body["event"])

    assert any(
        received_order[payment_id] != info["events"]
        for payment_id, info in truth.items()
    )


def test_rate_limit(client: TestClient) -> None:
    client.post("/sim/config", json={"rate_limit_per_sec": 3})

    responses = [client.get("/v1/payments/x") for _ in range(10)]
    limited = [resp for resp in responses if resp.status_code == 429]
    not_limited = [resp for resp in responses if resp.status_code != 429]

    assert len(not_limited) == 3
    assert len(limited) == 7
    assert limited[0].headers["Retry-After"] == "1"
    assert client.get("/health").status_code == 200


def test_seed_is_reproducible(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    install_handler(monkeypatch, handler)

    client.post("/sim/run", json={"payments": 8, "seed": 42})
    wait_idle(client)
    first = client.get("/sim/truth").json()

    client.post("/sim/reset")

    client.post("/sim/run", json={"payments": 8, "seed": 42})
    wait_idle(client)
    second = client.get("/sim/truth").json()

    assert set(first.keys()) == set(second.keys())
    for payment_id in first:
        assert first[payment_id]["status"] == second[payment_id]["status"]
        assert first[payment_id]["events"] == second[payment_id]["events"]


def test_reset_clears_state(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    config_before = client.get("/sim/config").json()

    client.post("/sim/run", json={"payments": 5})
    wait_idle(client)

    resp = client.post("/sim/reset")
    assert resp.status_code == 200
    assert client.get("/sim/truth").json() == {}
    stats = client.get("/sim/stats").json()
    assert all(value == 0 for value in stats.values())
    assert client.get("/sim/config").json() == config_before


def test_partial_refunds_and_late_authorization(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    run = {"payments": 20, "seed": 5, "failed_rate": 0, "refund_rate": 0,
           "partial_refund_rate": 1.0, "late_auth_rate": 1.0}
    assert client.post("/sim/run", json=run).status_code == 200
    wait_idle(client)

    truth = client.get("/sim/truth").json()
    for info in truth.values():
        assert info["status"] == "captured"
        assert info["expected_state"] == "partially_refunded"
        assert info["events"][0] == "payment.failed"
    refunds = client.get("/v1/refunds", params={"count": 100}).json()["items"]
    assert sum(r["amount"] for r in refunds) == sum(i["amount_refunded"] for i in truth.values())
    bodies = [json.loads(req.content) for req in requests]
    assert any("refund" in body["payload"] for body in bodies)


def test_a_pending_refund_counts_until_it_fails(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    install_handler(monkeypatch, handler)
    run = {"payments": 3, "seed": 2, "failed_rate": 0, "refund_rate": 0,
           "failed_refund_rate": 1.0, "refund_pending_ms": 500}
    assert client.post("/sim/run", json=run).status_code == 200

    payment_id = next(iter(client.get("/sim/truth").json()))
    before = client.get(f"/v1/payments/{payment_id}").json()
    refund = client.get(f"/v1/payments/{payment_id}/refunds").json()["items"][0]
    assert before["amount_refunded"] == refund["amount"] and refund["status"] == "pending"
    assert client.get("/sim/truth").json()[payment_id]["expected_state"] == "captured"

    wait_idle(client)
    assert client.get(f"/v1/payments/{payment_id}").json()["amount_refunded"] == 0
    refunds = client.get(f"/v1/payments/{payment_id}/refunds").json()["items"]
    assert [r["status"] for r in refunds] == ["failed"]
    events = [json.loads(request.content)["event"] for request in requests]
    assert events.count("refund.failed") == 3
