# PaySentinel Load Test Report

**Sustained 200.5 req/s (target 200) for 60s: p95 43 ms, p99 58 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 40u_faults |
| users | 40 |
| rate_per_user | 5.0 |
| target_rps | 200.0 |
| duration | 60 |
| workers | 3 |
| delivery_workers | 2 |
| drain_timeout | 180.0 |
| merchant_faults | True |
| merchant_fail_rate | 0.2 |
| merchant_ack_loss_rate | 0.2 |

## Latency

| Request | Requests | Failures | RPS | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| Aggregated | 11840 | 0 | 200.5 | 27 | 43 | 58 |
| webhook_new | 8318 | 0 | 140.9 | 27 | 44 | 59 |
| webhook_duplicate | 3522 | 0 | 59.6 | 25 | 42 | 57 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=8399, found=8399, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=8399, dead=0 (replayed 17 dead once) |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 8399 |
| locust_webhook_new_requests | 8318 |
| locust_csv_undercount | 81 |
| events_in_db | 8399 |
| unacked_events_in_db | 0 |
| webhook_duplicate_requests | 3522 |
| locust_exit_code | 0 |
| elapsed_seconds | 61.02 |
| drain_seconds | 24.3 |
| dead_rows_replayed | 17 |
| outbox_pending | 0 |
| outbox_delivered | 8399 |
| outbox_dead | 0 |
| merchant_unique | 8399 |
| merchant_redundant_deliveries | 2051 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
