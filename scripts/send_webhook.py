import argparse
import hashlib
import hmac
import json
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx


def make_body(event_type: str, payment_id: str) -> bytes:
    payload = {
        "entity": "event",
        "event": event_type,
        "payload": {
            "payment": {
                "entity": {
                    "id": payment_id,
                    "order_id": "order_test1",
                    "amount": 149900,
                    "currency": "INR",
                }
            }
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def sign(body_bytes: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Send signed Razorpay webhook requests.")
    parser.add_argument("--url", default="http://localhost:8000/webhooks/razorpay")
    parser.add_argument("--event-id", default=str(uuid.uuid4()))
    parser.add_argument("--type", default="payment.captured")
    parser.add_argument("--payment-id", default="pay_demo1")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--secret", default="dev_webhook_secret")
    args = parser.parse_args()

    body = make_body(args.type, args.payment_id)
    headers = {
        "Content-Type": "application/json",
        "X-Razorpay-Signature": sign(body, args.secret),
        "X-Razorpay-Event-Id": args.event_id,
    }

    with httpx.Client() as client:
        def send(_: int) -> tuple[int, str]:
            response = client.post(args.url, content=body, headers=headers)
            return response.status_code, response.text

        with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
            results = Counter(executor.map(send, range(args.count)))

    for (status_code, response_body), count in sorted(results.items()):
        print(f"{status_code} {response_body}: {count}")


if __name__ == "__main__":
    main()
