# Razorpay Test Mode run

Checks PaySentinel against the real Razorpay API instead of the bundled simulator. No real money
moves.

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
3. Start with an empty database (`down -v` deletes the local one):

       docker compose down -v
       docker compose -f docker-compose.yml -f docker-compose.testmode.yml --profile reconcile up --build -d

4. Give port 8000 a public HTTPS URL. Razorpay blocks `ngrok.io` and `loca.lt`; its docs suggest
   zrok. A deployed domain also works.
5. In the Dashboard add a webhook for `https://<public-url>/webhooks/razorpay` with the same
   webhook secret, and enable `payment.authorized`, `payment.captured`, `payment.failed`,
   `refund.processed` and `refund.failed`. The Test Mode OTP is `754081`.

## 2. Run the scenarios

Create payment links for ₹2,000 (Dashboard → Payment Links; Test Mode allows 30). Open each one,
pay with any method and choose Success or Failure. Run the commands from the repository root.

| # | Do this | Expect |
|---|---|---|
| 1 | Pay, Success | `captured`, one fulfilment |
| 2 | Pay, Failure | `failed`, no fulfilment |
| 3 | `python -m scripts.testmode refund pay_... 10000` | `partially_refunded` |
| 4 | Refund `200000` on another payment | `refunded` |
| 5 | Refund `2468` on a third (Razorpay fails this amount) | ends `captured`, with a `refund_failed` update |
| 6 | `docker compose stop app`, pay, wait 90 s, `docker compose start app` | `captured`, repaired by the reconciler (`/repairs`) |

If a successful payment stays `authorized`, check the capture settings in the Dashboard. Test Mode
cannot simulate late authorization.

## 3. Verify and record

    python -m scripts.testmode check
    python -m scripts.testmode export tests/fixtures/razorpay
    python -m pytest -q tests/test_real_payloads.py

`check` compares every payment with Razorpay's payment and refund APIs, and with what the merchant
mock fulfilled. `export` saves each payment's events with customer details redacted; read the files
before committing them. The test replays them forwards and backwards.

## 4. The open question

Scenario 5 prints `amount_refunded` while the refund is pending and after it fails. Put the answer
in the Limits section of the README. Some accounts have no `pending` state; if yours does not,
record that instead.
