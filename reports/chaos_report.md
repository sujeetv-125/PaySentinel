# PaySentinel Chaos Report

**0 lost and 0 duplicate effects across 1000 payments (1986 gateway events) under the fault configuration below.**

## Fault configuration

| Parameter | Value |
| --- | --- |
| payments | 1000 |
| seed | 99 |
| db_wiped | True |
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
| db_wiped | True |
| worker_replicas | 3 |
| delivery_replicas | 2 |
| sim_max_retries | 1 |
| sim_retry_backoff_ms | 100 |
| events_generated | 1986 |
| events_dropped | 399 |
| events_duplicated | 456 |
| events_gave_up | 0 |
| delivery_failed_attempts | 402 |
| kills | 5 |
| app_outage_seconds | 8 |
| repairs_made | 217 |
| repairs_missing | 56 |
| repairs_stale | 161 |
| rate_limit_backoffs | 12 |
| dead_rows_replayed | 5 |
| merchant_unique | 1462 |
| merchant_redundant_deliveries | 345 |
| converged | True |
| elapsed_seconds | 48.99 |
| seed | 99 |
| refunded_without_captured | 44 |

## Invariants

| ID | Name | Status | Detail |
| --- | --- | --- | --- |
| I1 | state matches gateway truth | PASS | 1000/1000 matched, 0 missing, 0 mismatched |
| I2 | no unprocessed events | PASS | 0 unprocessed |
| I3 | all deliveries completed | PASS | pending=0, delivered=1462, dead=0 |
| I4 | merchant keys equal outbox keys | PASS | 0 missing at merchant, 0 unexpected at merchant |
| I5 | no duplicate effects | PASS | 0 violations |
| I6 | merchant final state equals truth | PASS | 0 violations |

## Notes

Refunded payments whose `captured` event was lost are repaired straight to `refunded`, so the merchant may never see a `captured` transition for them (informational count: 44).
