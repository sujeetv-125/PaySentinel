"""Run an end-to-end fault-injection chaos scenario against PaySentinel."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import threading
import time

import httpx
import psycopg
from psycopg.conninfo import conninfo_to_dict

from chaos_checks import (
    evaluate_invariants,
    refunded_without_captured_delivery,
    render_report,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def run_compose(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


def query_db(
    db_url: str,
    payment_ids: list[str],
    *,
    include_keys: bool = False,
) -> tuple[dict[str, str], int, dict[str, int], list[str], set[str]]:
    outbox_counts = {"pending": 0, "delivered": 0, "dead": 0}
    if not payment_ids:
        return {}, 0, outbox_counts, [], set()

    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        states = dict(
            conn.execute(
                """
                SELECT gateway_payment_id, state
                FROM payments
                WHERE gateway = 'razorpay' AND gateway_payment_id = ANY(%s)
                """,
                (payment_ids,),
            ).fetchall()
        )
        unprocessed = conn.execute(
            """
            SELECT COUNT(*)
            FROM events
            WHERE gateway = 'razorpay'
              AND gateway_payment_id = ANY(%s)
              AND processed_at IS NULL
            """,
            (payment_ids,),
        ).fetchone()[0]
        for status, count in conn.execute(
            """
            SELECT o.status, COUNT(*)
            FROM outbox o
            JOIN payments p ON p.id = o.payment_id
            WHERE p.gateway = 'razorpay'
              AND p.gateway_payment_id = ANY(%s)
            GROUP BY o.status
            """,
            (payment_ids,),
        ).fetchall():
            if status in outbox_counts:
                outbox_counts[status] = count
        dead_ids = [
            str(row[0])
            for row in conn.execute(
                """
                SELECT o.id
                FROM outbox o
                JOIN payments p ON p.id = o.payment_id
                WHERE p.gateway = 'razorpay'
                  AND p.gateway_payment_id = ANY(%s)
                  AND o.status = 'dead'
                """,
                (payment_ids,),
            ).fetchall()
        ]
        outbox_keys: set[str] = set()
        if include_keys:
            outbox_keys = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT o.idempotency_key
                    FROM outbox o
                    JOIN payments p ON p.id = o.payment_id
                    WHERE p.gateway = 'razorpay'
                      AND p.gateway_payment_id = ANY(%s)
                    """,
                    (payment_ids,),
                ).fetchall()
            }

    return states, unprocessed, outbox_counts, dead_ids, outbox_keys


def admin_auth() -> tuple[str, str] | None:
    """Login for the app's API, taken from the same variables the app uses."""
    password = os.environ.get("ADMIN_PASSWORD")
    return (os.environ.get("ADMIN_USERNAME", "admin"), password) if password else None


ALLOWED_WIPE_HOSTS = frozenset({"localhost", "127.0.0.1", "db"})
PIPELINE_TABLES = ("events", "payments", "payment_transitions", "outbox", "repairs", "refunds")
VERIFY_EMPTY_TABLES = ("events", "payments", "outbox", "repairs")


def check_db_health(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        conn.execute("SELECT 1")


def get_db_host(db_url: str) -> str | None:
    try:
        return conninfo_to_dict(db_url).get("host")
    except Exception:
        return None


def wipe_pipeline_tables(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        conn.execute(
            "TRUNCATE events, payments, payment_transitions, outbox, repairs, refunds "
            "RESTART IDENTITY CASCADE"
        )


def verify_pipeline_empty(db_url: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        for table in VERIFY_EMPTY_TABLES:
            counts[table] = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    return counts


def count_compose_replicas(service: str) -> int:
    res = run_compose("ps", "-q", service)
    if res.returncode != 0:
        return 0
    return sum(1 for line in res.stdout.splitlines() if line.strip())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run PaySentinel end-to-end chaos test and write reports."
    )
    parser.add_argument("--payments", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--delivery-workers", type=int, default=2)
    parser.add_argument("--drop-rate", type=float, default=0.2)
    parser.add_argument("--duplicate-rate", type=float, default=0.3)
    parser.add_argument("--partial-refund-rate", type=float, default=0.1)
    parser.add_argument("--late-auth-rate", type=float, default=0.05)
    parser.add_argument("--failed-refund-rate", type=float, default=0.05)
    parser.add_argument("--refund-pending-ms", type=int, default=25000)
    parser.add_argument("--max-delay-ms", type=int, default=3000)
    parser.add_argument("--sim-max-retries", type=int, default=1)
    parser.add_argument("--sim-retry-backoff-ms", type=int, default=100)
    parser.add_argument("--gateway-rate-limit", type=int, default=3)
    parser.add_argument("--merchant-fail-rate", type=float, default=0.2)
    parser.add_argument("--merchant-ack-loss-rate", type=float, default=0.2)
    parser.add_argument("--kill-interval", type=float, default=4)
    parser.add_argument("--kill-duration", type=float, default=30)
    parser.add_argument("--app-outage-seconds", type=float, default=8)
    parser.add_argument("--skip-reconciler", action="store_true")
    parser.add_argument("--timeout", type=float, default=240)
    parser.add_argument("--sim", default="http://localhost:9100")
    parser.add_argument("--app", default="http://localhost:8000")
    parser.add_argument("--merchant", default="http://localhost:9000")
    parser.add_argument(
        "--db",
        default="postgresql://paysentinel:paysentinel@localhost:5433/paysentinel",
    )
    parser.add_argument("--report-dir", default="reports")
    return parser.parse_args()


def print_invariant_table(results: list[dict]) -> None:
    print(f"{'ID':<4} {'Status':<6} {'Invariant':<35} Detail")
    print("-" * 80)
    for result in results:
        status = "PASS" if result["passed"] else "FAIL"
        print(
            f"{result['id']:<4} {status:<6} {result['name']:<35} {result['detail']}"
        )


def main() -> int:
    args = parse_args()
    seed = args.seed if args.seed is not None else random.randint(0, 2**31 - 1)
    print(f"Chaos seed: {seed}", flush=True)

    sim_url = args.sim.rstrip("/")
    app_url = args.app.rstrip("/")
    merchant_url = args.merchant.rstrip("/")

    with httpx.Client(timeout=10.0, auth=admin_auth()) as client:
        # 1. Health checks (sim, app, merchant, db)
        for name, url in (
            ("sim", sim_url),
            ("app", app_url),
            ("merchant", merchant_url),
        ):
            try:
                resp = client.get(f"{url}/health")
                if resp.status_code != 200:
                    print(
                        f"Preflight failed: {name} ({url}/health) returned {resp.status_code}",
                        flush=True,
                    )
                    return 2
            except Exception as exc:
                print(
                    f"Preflight failed: {name} ({url}/health) error: {exc}",
                    flush=True,
                )
                return 2

        try:
            check_db_health(args.db)
        except Exception as exc:
            print(f"Preflight failed: db error: {exc}", flush=True)
            return 2

        # 2. Always stop reconciler first so it cannot act on leftovers
        run_compose("--profile", "reconcile", "stop", "reconciler")
        # "docker compose up --build" skips profile services, so the reconciler image
        # can be older than the rest of the code. Rebuild it before using it.
        built = run_compose("--profile", "reconcile", "build", "reconciler")
        if built.returncode != 0:
            print(f"Preflight failed: could not build the reconciler: {built.stderr.strip()}", flush=True)
            return 2

        # 3. Reset simulator to empty gateway truth
        client.post(f"{sim_url}/sim/reset").raise_for_status()

        # 4. Stop all worker and delivery replicas
        run_compose("stop", "worker", "delivery")

        # 5. Wipe pipeline tables (local/test DB safety guard; never truncate schema_migrations)
        db_host = get_db_host(args.db)
        if db_host not in ALLOWED_WIPE_HOSTS:
            print(
                f"Refusing to truncate database host {db_host!r}; "
                f"allowed hosts are {sorted(ALLOWED_WIPE_HOSTS)}",
                flush=True,
            )
            return 2
        wipe_pipeline_tables(args.db)
        print(
            "WIPED pipeline tables (" + ", ".join(PIPELINE_TABLES) + ")",
            flush=True,
        )

        # 6. Verify pipeline tables are empty
        table_counts = verify_pipeline_empty(args.db)
        if any(count != 0 for count in table_counts.values()):
            print(
                f"Preflight failed: pipeline tables not empty after wipe: {table_counts}",
                flush=True,
            )
            return 2

        stop_event = threading.Event()
        kills_lock = threading.Lock()
        kills_count = 0
        dead_rows_replayed = 0
        kill_thread: threading.Thread | None = None
        outage_thread: threading.Thread | None = None
        converged = False

        def kill_loop() -> None:
            nonlocal kills_count
            deadline = time.monotonic() + args.kill_duration
            round_idx = 0
            while not stop_event.is_set() and time.monotonic() < deadline:
                if stop_event.wait(args.kill_interval):
                    break
                if time.monotonic() >= deadline:
                    break
                target = "worker" if round_idx % 2 == 0 else "delivery"
                round_idx += 1
                res = run_compose("kill", "-s", "SIGKILL", target)
                if res.returncode == 0:
                    with kills_lock:
                        kills_count += 1
                stop_event.wait(1.0)
                run_compose("start", "worker", "delivery")

        def outage_task() -> None:
            if stop_event.wait(1.0):
                return
            run_compose("stop", "app")
            stop_event.wait(args.app_outage_seconds)
            run_compose("start", "app")
            health_deadline = time.monotonic() + 30.0
            with httpx.Client(timeout=2.0) as health_client:
                while time.monotonic() < health_deadline:
                    try:
                        resp = health_client.get(f"{app_url}/health")
                        if resp.status_code == 200:
                            return
                    except Exception:
                        pass
                    if stop_event.wait(0.5):
                        return

        try:
            # 7. Reset and configure merchant mock
            client.post(f"{merchant_url}/admin/reset").raise_for_status()
            client.post(
                f"{merchant_url}/admin/config",
                json={
                    "fail_rate": args.merchant_fail_rate,
                    "ack_loss_rate": args.merchant_ack_loss_rate,
                },
            ).raise_for_status()

            # 8. Configure simulator
            client.post(
                f"{sim_url}/sim/config",
                json={
                    "drop_rate": args.drop_rate,
                    "duplicate_rate": args.duplicate_rate,
                    "max_delay_ms": args.max_delay_ms,
                    "max_retries": args.sim_max_retries,
                    "retry_backoff_ms": args.sim_retry_backoff_ms,
                    "rate_limit_per_sec": args.gateway_rate_limit,
                },
            ).raise_for_status()

            # 9. Scale workers and delivery workers, then verify running replica counts
            run_compose(
                "up",
                "-d",
                "--scale",
                f"worker={args.workers}",
                "--scale",
                f"delivery={args.delivery_workers}",
                "worker",
                "delivery",
            )
            worker_replicas = count_compose_replicas("worker")
            delivery_replicas = count_compose_replicas("delivery")
            if worker_replicas < args.workers or delivery_replicas < args.delivery_workers:
                print(
                    f"Preflight failed: expected worker={args.workers} "
                    f"delivery={args.delivery_workers}, got "
                    f"worker={worker_replicas} delivery={delivery_replicas}",
                    flush=True,
                )
                return 2

            # 10. Start reconciler unless --skip-reconciler was requested
            if not args.skip_reconciler:
                run_compose("--profile", "reconcile", "up", "-d", "reconciler")

            # 11. Snapshot repairs and start timestamp, then trigger simulation
            repairs_before = (
                client.get(f"{app_url}/repairs/stats").raise_for_status().json()
            )
            start_utc = datetime.now(timezone.utc)
            start_rfc3339 = start_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            start_mono = time.monotonic()

            client.post(
                f"{sim_url}/sim/run",
                json={
                    "payments": args.payments,
                    "seed": seed,
                    "partial_refund_rate": args.partial_refund_rate,
                    "late_auth_rate": args.late_auth_rate,
                    "failed_refund_rate": args.failed_refund_rate,
                    "refund_pending_ms": args.refund_pending_ms,
                },
            ).raise_for_status()

            if args.kill_interval > 0:
                kill_thread = threading.Thread(target=kill_loop, daemon=True)
                kill_thread.start()
            if args.app_outage_seconds > 0:
                outage_thread = threading.Thread(target=outage_task, daemon=True)
                outage_thread.start()

            # 5. Poll loop
            consecutive_converged = 0
            poll_deadline = start_mono + args.timeout
            while time.monotonic() < poll_deadline:
                truth: dict[str, dict] | None = None
                sim_stats: dict | None = None
                try:
                    truth_resp = client.get(f"{sim_url}/sim/truth")
                    truth_resp.raise_for_status()
                    truth = truth_resp.json()
                    stats_resp = client.get(f"{sim_url}/sim/stats")
                    stats_resp.raise_for_status()
                    sim_stats = stats_resp.json()
                except Exception as exc:
                    elapsed = time.monotonic() - start_mono
                    print(f"[{elapsed:5.1f}s] sim poll error: {exc}", flush=True)
                    consecutive_converged = 0
                    stop_event.wait(3.0)
                    continue

                payment_ids = list(truth.keys())
                ps_states, unprocessed, outbox_counts, dead_ids, _ = query_db(
                    args.db, payment_ids
                )

                for dead_id in dead_ids:
                    try:
                        replay_resp = client.post(f"{app_url}/outbox/{dead_id}/replay")
                        if replay_resp.status_code == 200:
                            dead_rows_replayed += 1
                    except Exception:
                        pass

                matched = sum(
                    1
                    for pid, info in truth.items()
                    if ps_states.get(pid) == info.get("expected_state", info["status"])
                )
                total = len(truth)
                in_flight = sim_stats["in_flight"]
                with kills_lock:
                    kills_now = kills_count
                elapsed = time.monotonic() - start_mono
                print(
                    f"[{elapsed:5.1f}s] matched={matched}/{total} "
                    f"unprocessed={unprocessed} "
                    f"outbox=p:{outbox_counts['pending']}/d:{outbox_counts['dead']} "
                    f"kills={kills_now} in_flight={in_flight}",
                    flush=True,
                )

                kill_done = kill_thread is None or not kill_thread.is_alive()
                outage_done = outage_thread is None or not outage_thread.is_alive()
                all_matched = matched == total
                is_ready = (
                    in_flight == 0
                    and kill_done
                    and outage_done
                    and all_matched
                    and unprocessed == 0
                    and outbox_counts["pending"] == 0
                    and outbox_counts["dead"] == 0
                )
                if is_ready:
                    consecutive_converged += 1
                    if consecutive_converged >= 2:
                        converged = True
                        break
                else:
                    consecutive_converged = 0

                if time.monotonic() + 3.0 >= poll_deadline:
                    remaining = max(0.0, poll_deadline - time.monotonic())
                    if remaining > 0:
                        stop_event.wait(remaining)
                    break
                stop_event.wait(3.0)

            stop_event.set()
            if kill_thread is not None:
                kill_thread.join(timeout=60)
            if outage_thread is not None:
                outage_thread.join(timeout=60)

            # 6. Collect final data
            truth = client.get(f"{sim_url}/sim/truth").raise_for_status().json()
            sim_stats = client.get(f"{sim_url}/sim/stats").raise_for_status().json()
            ps_states, unprocessed, outbox_counts, _, outbox_keys = query_db(
                args.db, list(truth.keys()), include_keys=True
            )
            merchant = client.get(f"{merchant_url}/received").raise_for_status().json()
            repairs_after = (
                client.get(f"{app_url}/repairs/stats").raise_for_status().json()
            )

            log_res = run_compose(
                "--profile",
                "reconcile",
                "logs",
                "reconciler",
                "--since",
                start_rfc3339,
            )
            rate_limit_backoffs: int | None
            if log_res.returncode == 0:
                rate_limit_backoffs = sum(
                    1
                    for line in log_res.stdout.splitlines()
                    if "rate limited" in line
                )
            else:
                rate_limit_backoffs = None

            # 7. Evaluate invariants and build report data
            results = evaluate_invariants(
                truth,
                ps_states,
                unprocessed,
                outbox_counts,
                outbox_keys,
                merchant,
            )
            refunded_missing_captured = refunded_without_captured_delivery(
                truth, merchant
            )
            elapsed_seconds = round(time.monotonic() - start_mono, 2)
            with kills_lock:
                final_kills = kills_count

            config = {
                "payments": args.payments,
                "seed": seed,
                "db_wiped": True,
                "worker_replicas": worker_replicas,
                "delivery_replicas": delivery_replicas,
                "drop_rate": args.drop_rate,
                "duplicate_rate": args.duplicate_rate,
                "partial_refund_rate": args.partial_refund_rate,
                "late_auth_rate": args.late_auth_rate,
                "failed_refund_rate": args.failed_refund_rate,
                "refund_pending_ms": args.refund_pending_ms,
                "max_delay_ms": args.max_delay_ms,
                "sim_max_retries": args.sim_max_retries,
                "sim_retry_backoff_ms": args.sim_retry_backoff_ms,
                "gateway_rate_limit": args.gateway_rate_limit,
                "merchant_fail_rate": args.merchant_fail_rate,
                "merchant_ack_loss_rate": args.merchant_ack_loss_rate,
                "kill_interval": args.kill_interval,
                "kill_duration": args.kill_duration,
                "app_outage_seconds": args.app_outage_seconds,
                "skip_reconciler": args.skip_reconciler,
                "timeout": args.timeout,
            }
            facts = {
                "payments": sim_stats["payments"],
                "db_wiped": True,
                "worker_replicas": worker_replicas,
                "delivery_replicas": delivery_replicas,
                "sim_max_retries": args.sim_max_retries,
                "sim_retry_backoff_ms": args.sim_retry_backoff_ms,
                "events_generated": sim_stats["events_generated"],
                "events_dropped": sim_stats["events_dropped"],
                "events_duplicated": sim_stats["events_duplicated"],
                "events_gave_up": sim_stats["events_gave_up"],
                "delivery_failed_attempts": sim_stats["delivery_failed_attempts"],
                "kills": final_kills,
                "failed_refunds": sum(1 for info in truth.values() if "refund.failed" in info["events"]),
                "app_outage_seconds": args.app_outage_seconds,
                "repairs_made": repairs_after["total"] - repairs_before["total"],
                "repairs_missing": repairs_after["missing"] - repairs_before["missing"],
                "repairs_stale": repairs_after["stale"] - repairs_before["stale"],
                "rate_limit_backoffs": rate_limit_backoffs,
                "dead_rows_replayed": dead_rows_replayed,
                "merchant_unique": merchant["unique"],
                "merchant_redundant_deliveries": merchant["duplicates"],
                "converged": converged,
                "elapsed_seconds": elapsed_seconds,
                "seed": seed,
                "refunded_without_captured": refunded_missing_captured,
            }

            # 8. Write reports
            report_dir = Path(args.report_dir)
            report_dir.mkdir(parents=True, exist_ok=True)
            report_md = render_report(config, facts, results)
            (report_dir / "chaos_report.md").write_text(report_md, encoding="utf-8")
            (report_dir / "chaos_report.json").write_text(
                json.dumps({"config": config, "facts": facts, "results": results}, indent=2)
                + "\n",
                encoding="utf-8",
            )
        finally:
            # 9. Always restore simulator, merchant, and core services
            stop_event.set()
            if kill_thread is not None:
                kill_thread.join(timeout=60)
            if outage_thread is not None:
                outage_thread.join(timeout=60)
            try:
                client.post(
                    f"{sim_url}/sim/config",
                    json={
                        "drop_rate": 0.0,
                        "duplicate_rate": 0.0,
                        "max_delay_ms": 0,
                        "rate_limit_per_sec": 0,
                    },
                )
            except Exception:
                pass
            try:
                client.post(
                    f"{merchant_url}/admin/config",
                    json={"fail_rate": 0.0, "ack_loss_rate": 0.0},
                )
            except Exception:
                pass
            run_compose(
                "up",
                "-d",
                "--scale",
                f"worker={args.workers}",
                "--scale",
                f"delivery={args.delivery_workers}",
                "app",
                "worker",
                "delivery",
            )

    verdict_line = report_md.splitlines()[2]
    print()
    print(verdict_line)
    print()
    print_invariant_table(results)
    if args.app_outage_seconds > 0 and facts["events_gave_up"] == 0:
        print("WARNING: the outage did not cause any gateway give-ups", flush=True)

    all_passed = all(result["passed"] for result in results)
    return 0 if (all_passed and converged) else 1


if __name__ == "__main__":
    sys.exit(main())
