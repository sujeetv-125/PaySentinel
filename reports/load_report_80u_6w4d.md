# PaySentinel Load Test Report

**Sustained 393.9 req/s (target 400) for 60s: p95 180 ms, p99 280 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 80u_6w4d |
| users | 80 |
| rate_per_user | 5.0 |
| target_rps | 400.0 |
| duration | 60 |
| workers | 6 |
| delivery_workers | 4 |
| drain_timeout | 120 |
| merchant_faults | False |
| merchant_fail_rate | 0.0 |
| merchant_ack_loss_rate | 0.0 |

## Latency

| Request | Requests | Failures | RPS | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| Aggregated | 23431 | 0 | 393.9 | 53 | 180 | 280 |
| webhook_new | 16448 | 0 | 276.5 | 54 | 180 | 280 |
| webhook_duplicate | 6983 | 0 | 117.4 | 50 | 170 | 260 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=16548, found=16548, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=16568, dead=0 |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 16548 |
| locust_webhook_new_requests | 16448 |
| locust_csv_undercount | 100 |
| events_in_db | 16568 |
| unacked_events_in_db | 20 |
| webhook_duplicate_requests | 6983 |
| locust_exit_code | 0 |
| elapsed_seconds | 62.47 |
| drain_seconds | 101.61 |
| dead_rows_replayed | 0 |
| outbox_pending | 0 |
| outbox_delivered | 16568 |
| outbox_dead | 0 |
| merchant_unique | 16568 |
| merchant_redundant_deliveries | 0 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 6 |
| delivery_replicas | 4 |
