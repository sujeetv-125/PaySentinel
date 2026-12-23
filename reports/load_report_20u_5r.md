# PaySentinel Load Test Report

**Sustained 100.3 req/s (target 100) for 60s: p95 27 ms, p99 43 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 20u_5r |
| users | 20 |
| rate_per_user | 5.0 |
| target_rps | 100.0 |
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
| Aggregated | 5920 | 0 | 100.3 | 17 | 27 | 43 |
| webhook_new | 4070 | 0 | 68.9 | 18 | 28 | 45 |
| webhook_duplicate | 1850 | 0 | 31.3 | 15 | 24 | 39 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=4107, found=4107, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=4107, dead=0 |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 4107 |
| locust_webhook_new_requests | 4070 |
| locust_csv_undercount | 37 |
| events_in_db | 4107 |
| unacked_events_in_db | 0 |
| webhook_duplicate_requests | 1850 |
| locust_exit_code | 0 |
| elapsed_seconds | 61.19 |
| drain_seconds | 0.01 |
| dead_rows_replayed | 0 |
| outbox_pending | 0 |
| outbox_delivered | 4107 |
| outbox_dead | 0 |
| merchant_unique | 4107 |
| merchant_redundant_deliveries | 0 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
