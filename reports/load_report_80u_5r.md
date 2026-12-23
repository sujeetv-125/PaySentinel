# PaySentinel Load Test Report

**Sustained 400.0 req/s (target 400) for 60s: p95 88 ms, p99 100 ms, 0 failed, 0 lost, 0 duplicate effects.**

## Configuration

| Parameter | Value |
| --- | --- |
| label | 80u_5r |
| users | 80 |
| rate_per_user | 5.0 |
| target_rps | 400.0 |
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
| Aggregated | 23644 | 0 | 400.0 | 62 | 88 | 100 |
| webhook_new | 16643 | 0 | 281.6 | 63 | 89 | 100 |
| webhook_duplicate | 7001 | 0 | 118.4 | 61 | 86 | 100 |

## Checks

| ID | Check | Status | Detail |
| --- | --- | --- | --- |
| L1 | no failed requests | PASS | 0 failures |
| L2 | every acked event persisted | PASS | acked=16840, found=16840, missing=0 |
| L3 | fully processed | PASS | 0 unprocessed |
| L4 | fully delivered | PASS | pending=0, delivered=16840, dead=0 |
| L5 | no duplicate effects | PASS | max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0 |

## Facts

| Metric | Value |
| --- | --- |
| lost | 0 |
| duplicate_effects | 0 |
| acked_new_events | 16840 |
| locust_webhook_new_requests | 16643 |
| locust_csv_undercount | 197 |
| events_in_db | 16840 |
| unacked_events_in_db | 0 |
| webhook_duplicate_requests | 7001 |
| locust_exit_code | 0 |
| elapsed_seconds | 61.31 |
| drain_seconds | 60.7 |
| dead_rows_replayed | 0 |
| outbox_pending | 0 |
| outbox_delivered | 16840 |
| outbox_dead | 0 |
| merchant_unique | 16840 |
| merchant_redundant_deliveries | 0 |
| max_fulfilments_per_payment | 1 |
| missing_at_merchant | 0 |
| unexpected_at_merchant | 0 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
