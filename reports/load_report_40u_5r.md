# PaySentinel Load Test Report

**Sustained 200.3 req/s (target 200) for 60s: p95 81 ms, p99 110 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 40u_5r |
| users | 40 |
| rate_per_user | 5.0 |
| target_rps | 200.0 |
| duration | 60 |
| workers | 1 |
| delivery_workers | 1 |
| drain_timeout | 120 |
| merchant_faults | False |
| merchant_fail_rate | 0.0 |
| merchant_ack_loss_rate | 0.0 |

## Latency

| Request | Requests | Failures | RPS | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| Aggregated | 11840 | 0 | 200.3 | 51 | 81 | 110 |
| webhook_new | 8297 | 0 | 140.4 | 52 | 82 | 110 |
| webhook_duplicate | 3543 | 0 | 59.9 | 50 | 79 | 100 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=8346, found=8346, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=8346, dead=0 |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 8346 |
| locust_webhook_new_requests | 8297 |
| locust_csv_undercount | 49 |
| events_in_db | 8346 |
| unacked_events_in_db | 0 |
| webhook_duplicate_requests | 3543 |
| locust_exit_code | 0 |
| elapsed_seconds | 61.96 |
| drain_seconds | 0.04 |
| dead_rows_replayed | 0 |
| outbox_pending | 0 |
| outbox_delivered | 8346 |
| outbox_dead | 0 |
| merchant_unique | 8346 |
| merchant_redundant_deliveries | 0 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 1 |
| delivery_replicas | 1 |
