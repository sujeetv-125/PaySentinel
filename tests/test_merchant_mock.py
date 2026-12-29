import hashlib
import hmac
import json
import time

import pytest
from fastapi.testclient import TestClient

from merchant_mock.main import app

SECRET = "dev_merchant_secret"
client = TestClient(app)


def sign(secret: str, timestamp: str, body: bytes) -> str:
    return hmac.new(
        secret.encode(),
        f"{timestamp}.".encode() + body,
        hashlib.sha256,
    ).hexdigest()


def _signed_headers(
    key: str,
    body: bytes,
    *,
    timestamp: str | None = None,
    signature: str | None = None,
) -> dict[str, str]:
    ts = timestamp if timestamp is not None else str(int(time.time()))
    sig = signature if signature is not None else sign(SECRET, ts, body)
    return {
        "Content-Type": "application/json",
        "X-PaySentinel-Timestamp": ts,
        "X-PaySentinel-Signature": sig,
        "X-Idempotency-Key": key,
    }


@pytest.fixture(autouse=True)
def _reset_merchant():
    client.post("/admin/reset")
    try:
        yield
    finally:
        client.post("/admin/config", json={"fail_rate": 0, "ack_loss_rate": 0})


def test_valid_signature_processed() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_1:v1", "gateway_payment_id": "pay_1", "to_state": "authorized"}
    ).encode()
    resp = client.post(
        "/events", content=body, headers=_signed_headers("test:pay_1:v1", body)
    )
    assert resp.status_code == 200
    assert resp.json() == {"status": "processed"}

    received = client.get("/received").json()
    assert received["unique"] == 1


def test_duplicate_key_not_reapplied() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_2:v1", "gateway_payment_id": "pay_2", "to_state": "captured"}
    ).encode()
    headers = _signed_headers("test:pay_2:v1", body)

    first = client.post("/events", content=body, headers=headers)
    second = client.post("/events", content=body, headers=headers)

    assert first.status_code == 200
    assert first.json() == {"status": "processed"}
    assert second.status_code == 200
    assert second.json() == {"status": "duplicate"}

    received = client.get("/received").json()
    assert received["unique"] == 1
    assert received["duplicates"] == 1
    assert received["fulfilments"]["pay_2"] == 1


def test_bad_signature_rejected() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_3:v1", "gateway_payment_id": "pay_3", "to_state": "authorized"}
    ).encode()
    headers = _signed_headers("test:pay_3:v1", body, signature="bad_sig")

    resp = client.post("/events", content=body, headers=headers)
    assert resp.status_code == 401
    assert resp.json() == {"error": "invalid_signature"}

    received = client.get("/received").json()
    assert received["unique"] == 0


def test_stale_timestamp_rejected() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_4:v1", "gateway_payment_id": "pay_4", "to_state": "authorized"}
    ).encode()
    stale_ts = str(int(time.time()) - 1000)
    headers = _signed_headers("test:pay_4:v1", body, timestamp=stale_ts)

    resp = client.post("/events", content=body, headers=headers)
    assert resp.status_code == 401
    assert resp.json() == {"error": "stale_timestamp"}


def test_ack_loss_still_records_once() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_5:v1", "gateway_payment_id": "pay_5", "to_state": "captured"}
    ).encode()
    client.post("/admin/config", json={"ack_loss_rate": 1.0})

    first = client.post(
        "/events", content=body, headers=_signed_headers("test:pay_5:v1", body)
    )
    assert first.status_code == 500
    assert client.get("/received").json()["unique"] == 1

    client.post("/admin/config", json={"ack_loss_rate": 0})
    second = client.post(
        "/events", content=body, headers=_signed_headers("test:pay_5:v1", body)
    )
    assert second.status_code == 200
    assert second.json() == {"status": "duplicate"}

    received = client.get("/received").json()
    assert received["unique"] == 1
    assert received["fulfilments"]["pay_5"] == 1


def test_fail_rate_rejects_before_recording() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_6:v1", "gateway_payment_id": "pay_6", "to_state": "captured"}
    ).encode()
    client.post("/admin/config", json={"fail_rate": 1.0})

    resp = client.post(
        "/events", content=body, headers=_signed_headers("test:pay_6:v1", body)
    )
    assert resp.status_code == 500
    assert client.get("/received").json()["unique"] == 0


def test_unsigned_header_cannot_replay_a_delivery() -> None:
    body = json.dumps(
        {"idempotency_key": "test:pay_7:v1", "gateway_payment_id": "pay_7", "to_state": "captured"}
    ).encode()
    assert client.post("/events", content=body, headers=_signed_headers("test:pay_7:v1", body)).status_code == 200

    replay = client.post("/events", content=body, headers=_signed_headers("another-key", body))
    assert replay.status_code == 400
    assert client.get("/received").json()["fulfilments"]["pay_7"] == 1


def _send(key: str, payment_id: str, from_state: str, to_state: str, **extra: object) -> None:
    body = json.dumps({"idempotency_key": key, "gateway_payment_id": payment_id,
                       "from_state": from_state, "to_state": to_state, **extra}).encode()
    assert client.post("/events", content=body, headers=_signed_headers(key, body)).status_code == 200


def test_a_correction_after_a_failed_refund_is_not_a_second_sale() -> None:
    _send("k1", "pay_8", "authorized", "captured")
    _send("k2", "pay_8", "captured", "refunded")
    _send("k3", "pay_8", "refunded", "captured", reason="refund_failed")
    assert client.get("/received").json()["fulfilments"]["pay_8"] == 1


def test_a_correction_fulfils_an_order_that_never_was() -> None:
    _send("k4", "pay_9", "authorized", "refunded")
    _send("k5", "pay_9", "refunded", "captured", reason="refund_failed")
    assert client.get("/received").json()["fulfilments"]["pay_9"] == 1


def _fulfilled(payment_id: str) -> int:
    return client.get("/received").json()["fulfilments"].get(payment_id, 0)


def test_a_replayed_old_update_does_not_ship_a_refunded_order() -> None:
    # Version 1 ("captured") was dead-lettered, version 2 delivered, then 1 replayed.
    _send("k7", "pay_10", "captured", "refunded", version=2)
    _send("k6", "pay_10", "authorized", "captured", version=1)
    assert _fulfilled("pay_10") == 0


def test_a_partial_refund_ships_an_order_whose_capture_update_never_came() -> None:
    _send("k9", "pay_11", "captured", "partially_refunded", version=2)
    assert _fulfilled("pay_11") == 1
    _send("k8", "pay_11", "authorized", "captured", version=1)  # replayed later
    assert _fulfilled("pay_11") == 1
