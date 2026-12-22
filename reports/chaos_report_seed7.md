# PaySentinel Chaos Report

**FAILED: I4, I5, I6**

## Fault configuration

| Parameter | Value |
| --- | --- |
| payments | 1000 |
| seed | 7 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
| drop_rate | 0.2 |
| duplicate_rate | 0.3 |
| max_delay_ms | 3000 |
| sim_max_retries | 1 |
| sim_retry_backoff_ms | 100 |
| gateway_rate_limit | 3 |
| merchant_fail_rate | 0.2 |
| merchant_ack_loss_rate | 0.2 |
| kill_interval | 4 |
| kill_duration | 30 |
| app_outage_seconds | 8 |
| skip_reconciler | False |
| timeout | 240 |

## What happened

| Metric | Value |
| --- | --- |
| payments | 1000 |
| worker_replicas | 3 |
| delivery_replicas | 2 |
| sim_max_retries | 1 |
| sim_retry_backoff_ms | 100 |
| events_generated | 1996 |
| events_dropped | 429 |
| events_duplicated | 457 |
| events_gave_up | 104 |
| delivery_failed_attempts | 491 |
| kills | 5 |
| app_outage_seconds | 8 |
| repairs_made | 0 |
| repairs_missing | 0 |
| repairs_stale | 0 |
| rate_limit_backoffs | 9 |
| dead_rows_replayed | 0 |
| merchant_unique | 0 |
| merchant_redundant_deliveries | 0 |
| converged | True |
| elapsed_seconds | 36.86 |
| seed | 7 |
| refunded_without_captured | 87 |

## Invariants

| ID | Name | Status | Detail |
| --- | --- | --- | --- |
| I1 | state matches gateway truth | PASS | 1000/1000 matched, 0 missing, 0 mismatched |
| I2 | no unprocessed events | PASS | 0 unprocessed |
| I3 | all deliveries completed | PASS | pending=0, delivered=1488, dead=0 |
| I4 | merchant keys equal outbox keys | FAIL | 1488 missing at merchant, 0 unexpected at merchant |
| I5 | no duplicate effects | FAIL | 822 violations |
| I6 | merchant final state equals truth | FAIL | 1000 violations |

## Notes

Refunded payments whose `captured` event was lost are repaired straight to `refunded`, so the merchant may never see a `captured` transition for them (informational count: 87).
