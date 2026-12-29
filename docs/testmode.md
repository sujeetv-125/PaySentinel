# Razorpay Test Mode run

Checks PaySentinel against the real Razorpay API instead of the bundled simulator. No real money
moves.

The reconciler fills in whatever webhooks miss, so with it running, every payment can match Razorpay
even if no webhook ever arrived. Scenarios 1 to 5 therefore run with the reconciler **off**.

## 1. Set up

1. In the Razorpay Dashboard, switch to Test Mode and generate API keys (Account & Settings → API
   Keys). The key ID starts with `rzp_test_`.
2. Set these in `.env`, which git ignores. Never commit or share the values.

       RAZORPAY_KEY_ID=rzp_test_...
       RAZORPAY_KEY_SECRET=...
       RAZORPAY_WEBHOOK_SECRET=<long random string>
       MERCHANT_WEBHOOK_SECRET=<another one>
       ADMIN_PASSWORD=<12 or more characters>

   `python -c "import secrets; print(secrets.token_hex(24))"` makes a random string.
3. Start with an empty database (`down -v` deletes the local one), without the reconciler:

       docker compose down -v
       docker compose -f docker-compose.yml -f docker-compose.testmode.yml up --build -d

4. Give port 8000 a public HTTPS URL. Razorpay blocks `ngrok.io` and `loca.lt`; its docs suggest
   zrok. A deployed domain also works.
5. In the Dashboard add a webhook for `https://<public-url>/webhooks/razorpay` with the same
   webhook secret, and enable `payment.authorized`, `payment.captured`, `payment.failed`,
   `refund.processed` and `refund.failed`. The Test Mode OTP is `754081`.
6. Before going on, make one payment and check that its webhooks arrive:

       docker compose logs app | grep webhooks/razorpay

   You want `200 OK`. `401` means the two webhook secrets differ. No lines at all means Razorpay is
   not reaching you: check the URL and that the webhook is enabled in the Dashboard.

## 2. Test the webhook path (reconciler off)

Create payment links for ₹2,000 (Dashboard → Payment Links; Test Mode allows 30). Open each one,
pay with any method and choose Success or Failure. Run the commands from the repository root.

| # | Do this | Expect |
|---|---|---|
| 1 | Pay, Success | `captured`, one fulfilment |
| 2 | Pay, Failure | `failed`, no fulfilment |
| 3 | `python -m scripts.testmode refund pay_... 10000` | `partially_refunded` |
| 4 | Refund `200000` on another payment | `refunded` |
| 5 | Refund `2468` on a third (Razorpay fails this amount) | ends `captured`, with a `refund_failed` update |

    python -m scripts.testmode check

Every line must show `webhooks=1` or more, and the last line must say all payments match. Do not
restart the merchant container before checking: it keeps its fulfilments in memory.

If a successful payment stays `authorized`, check the capture settings in the Dashboard. Test Mode
cannot simulate late authorization.

## 3. Test the repair path (reconciler on)

    docker compose -f docker-compose.yml -f docker-compose.testmode.yml --profile reconcile up -d reconciler

6. `docker compose stop app`, pay a new link, wait 90 s, `docker compose start app`. Expect
   `captured`, repaired by the reconciler (see `/repairs`).

## 4. Verify and record

    python -m scripts.testmode check --allow-no-webhook 1
    rm tests/fixtures/razorpay/*.json
    python -m scripts.testmode export tests/fixtures/razorpay
    python -m pytest -q -rs tests/test_real_payloads.py

`check` compares every payment with Razorpay's payment and refund APIs and with what the merchant
mock fulfilled. `export` saves each payment's events with customer details redacted; read the files
before committing them. The tests replay them forwards and backwards, and send the webhook ones
through the endpoint. `-rs` shows why a test was skipped: none should be once webhooks are exported.
