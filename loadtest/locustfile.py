from collections import deque
import hashlib
import hmac
import json
import os
import random
import time
import uuid

from locust import HttpUser, constant_throughput, task

AMOUNTS_PAISE = [49900, 99900, 149900, 249900, 499900]
EVENT_STATUS = {
    "payment.authorized": "authorized",
    "payment.captured": "captured",
    "refund.processed": "refunded",
}
ACKED_IDS_PATH = "/results/load_acked_ids.txt"
_acked_ids_file = None


def _record_acked_id(event_id: str) -> None:
    global _acked_ids_file
    if _acked_ids_file is None:
        _acked_ids_file = open(ACKED_IDS_PATH, "a", encoding="utf-8", buffering=1)
    _acked_ids_file.write(f"{event_id}\n")
    _acked_ids_file.flush()


def _make_body(
    event_type: str, payment_id: str, order_id: str, amount: int, created_at: int
) -> bytes:
    payload = {
        "entity": "event",
        "account_id": "acc_sim",
        "event": event_type,
        "contains": ["payment"],
        "payload": {
            "payment": {
                "entity": {
                    "id": payment_id,
                    "entity": "payment",
                    "amount": amount,
                    "currency": "INR",
                    "status": EVENT_STATUS[event_type],
                    "order_id": order_id,
                }
            }
        },
        "created_at": created_at,
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _sign(body_bytes: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()


class WebhookUser(HttpUser):
    wait_time = constant_throughput(float(os.environ["RATE_PER_USER"]))

    def on_start(self) -> None:
        self._secret = os.environ.get("RAZORPAY_WEBHOOK_SECRET", "dev_webhook_secret")
        self._payments: deque[dict] = deque(maxlen=500)
        self._sent: deque[tuple[bytes, dict[str, str]]] = deque(maxlen=200)

    def _build_new_event(self) -> tuple[bytes, dict[str, str]]:
        now = int(time.time())
        event_id = f"evt_{uuid.uuid4().hex}"

        if not self._payments or random.random() < 0.6:
            payment = {
                "id": f"pay_{uuid.uuid4().hex}",
                "order_id": f"order_{uuid.uuid4().hex}",
                "amount": random.choice(AMOUNTS_PAISE),
                "state": "authorized",
            }
            self._payments.append(payment)
            event_type = "payment.authorized"
        else:
            payment = random.choice(self._payments)
            if payment["state"] == "authorized":
                event_type = "payment.captured"
                payment["state"] = "captured"
            else:
                event_type = "refund.processed"
                payment["state"] = "refunded"
                self._payments.remove(payment)

        body = _make_body(
            event_type, payment["id"], payment["order_id"], payment["amount"], now
        )
        headers = {
            "Content-Type": "application/json",
            "X-Razorpay-Signature": _sign(body, self._secret),
            "X-Razorpay-Event-Id": event_id,
        }
        return body, headers

    @task
    def send_webhook(self) -> None:
        if self._sent and random.random() < 0.3:
            body, headers = random.choice(self._sent)
            name = "webhook_duplicate"
        else:
            body, headers = self._build_new_event()
            self._sent.append((body, headers))
            name = "webhook_new"

        with self.client.post(
            "/webhooks/razorpay",
            data=body,
            headers=headers,
            name=name,
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                if name == "webhook_new":
                    _record_acked_id(headers["X-Razorpay-Event-Id"])
                resp.success()
            else:
                resp.failure(f"unexpected status {resp.status_code}")
