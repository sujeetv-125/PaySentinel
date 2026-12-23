# PaySentinel Load Test Report

**Sustained 200.5 req/s (target 200) for 60s: p95 39 ms, p99 53 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 40u_5r |
| users | 40 |
| rate_per_user | 5.0 |
| target_rps | 200.0 |
| duration | 60 |
| workers | 3 |
| delivery_workers | 2 |
| drain_timeout | 120 |
| merchant_faults | False |
| merchant_fail_rate | 0.0 |
| merchant_ack_loss_rate | 0.0 |

## Latency

| Request | Requests | Failures | RPS | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| Aggregated | 11840 | 0 | 200.5 | 26 | 39 | 53 |
| webhook_new | 8323 | 0 | 141.0 | 27 | 40 | 55 |
| webhook_duplicate | 3517 | 0 | 59.6 | 24 | 38 | 51 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=8401, found=8401, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=8401, dead=0 |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 8401 |
| locust_webhook_new_requests | 8323 |
| locust_csv_undercount | 78 |
| events_in_db | 8401 |
| unacked_events_in_db | 0 |
| webhook_duplicate_requests | 3517 |
| locust_exit_code | 0 |
| elapsed_seconds | 61.02 |
| drain_seconds | 2.04 |
| dead_rows_replayed | 0 |
| outbox_pending | 0 |
| outbox_delivered | 8401 |
| outbox_dead | 0 |
| merchant_unique | 8401 |
| merchant_redundant_deliveries | 0 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
