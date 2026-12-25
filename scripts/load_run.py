"""Run a Dockerized Locust load test against PaySentinel and write reports."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import httpx
import psycopg
from psycopg.conninfo import conninfo_to_dict

from load_report import parse_acked_ids, parse_locust_stats, render_report

PROJECT_ROOT = Path(__file__).resolve().parent.parent
def admin_auth() -> tuple[str, str] | None:
    """Login for the app's API, taken from the same variables the app uses."""
    password = os.environ.get("ADMIN_PASSWORD")
    return (os.environ.get("ADMIN_USERNAME", "admin"), password) if password else None


ALLOWED_WIPE_HOSTS = frozenset({"localhost", "127.0.0.1", "db"})
PIPELINE_TABLES = ("events", "payments", "payment_transitions", "outbox", "repairs", "refunds")
VERIFY_EMPTY_TABLES = ("events", "payments", "outbox", "repairs")
WEBHOOK_GATEWAY = "razorpay"


def run_compose(
    *args: str,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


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


def query_db_state(
    db_url: str,
    *,
    include_keys: bool = False,
) -> tuple[int, int, dict[str, int], set[str]]:
    outbox_counts = {"pending": 0, "delivered": 0, "dead": 0}
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        events_total = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        unprocessed = conn.execute(
            "SELECT COUNT(*) FROM events WHERE processed_at IS NULL"
        ).fetchone()[0]
        for status, count in conn.execute(
            "SELECT status, COUNT(*) FROM outbox GROUP BY status"
        ).fetchall():
            if status in outbox_counts:
                outbox_counts[status] = count
        outbox_keys: set[str] = set()
        if include_keys:
            outbox_keys = {
                row[0]
                for row in conn.execute(
                    "SELECT idempotency_key FROM outbox"
                ).fetchall()
            }
    return events_total, unprocessed, outbox_counts, outbox_keys


def count_acked_events_in_db(db_url: str, event_ids: list[str]) -> int:
    if not event_ids:
        return 0
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM events WHERE gateway = %s AND gateway_event_id = ANY(%s)",
            (WEBHOOK_GATEWAY, event_ids),
        ).fetchone()[0]


def _format_rate(rate: float) -> str:
    return str(int(rate)) if rate.is_integer() else str(rate)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a Locust load test against PaySentinel via Docker Compose."
    )
    parser.add_argument("--users", type=int, default=20)
    parser.add_argument("--rate-per-user", type=float, default=5)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--delivery-workers", type=int, default=2)
    parser.add_argument("--drain-timeout", type=float, default=120)
    parser.add_argument("--label", default=None)
    parser.add_argument("--merchant-faults", action="store_true")
    parser.add_argument("--app", default="http://localhost:8000")
    parser.add_argument("--merchant", default="http://localhost:9000")
    parser.add_argument(
        "--db",
        default="postgresql://paysentinel:paysentinel@localhost:5433/paysentinel",
    )
    return parser.parse_args()


def _drain(
    db_url: str,
    timeout: float,
    start_mono: float,
) -> tuple[float | str, int, int, dict[str, int]]:
    deadline = start_mono + timeout
    while True:
        events_total, unprocessed, outbox_counts, _ = query_db_state(db_url)
        if unprocessed == 0 and outbox_counts["pending"] == 0:
            return round(time.monotonic() - start_mono, 2), events_total, unprocessed, outbox_counts
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return "timeout", events_total, unprocessed, outbox_counts
        time.sleep(min(2.0, remaining))


def main() -> int:
    args = parse_args()
    rate_str = _format_rate(args.rate_per_user)
    label = args.label if args.label is not None else f"{args.users}u_{rate_str}r"
    app_url = args.app.rstrip("/")
    merchant_url = args.merchant.rstrip("/")
    fail_rate = 0.2 if args.merchant_faults else 0.0
    ack_loss_rate = 0.2 if args.merchant_faults else 0.0
    target_rps = args.users * args.rate_per_user

    with httpx.Client(timeout=10.0, auth=admin_auth()) as client:
        # a) Health checks and stop reconciler
        for name, url in (("app", app_url), ("merchant", merchant_url)):
            try:
                resp = client.get(f"{url}/health")
                if resp.status_code != 200:
                    print(
                        f"Setup failed: {name} ({url}/health) returned {resp.status_code}",
                        flush=True,
                    )
                    return 2
            except Exception as exc:
                print(
                    f"Setup failed: {name} ({url}/health) error: {exc}",
                    flush=True,
                )
                return 2

        try:
            check_db_health(args.db)
        except Exception as exc:
            print(f"Setup failed: db error: {exc}", flush=True)
            return 2

        stop_rec = run_compose("--profile", "reconcile", "stop", "reconciler")
        if stop_rec.returncode != 0:
            print(
                f"Setup failed: could not stop reconciler: {stop_rec.stderr.strip()}",
                flush=True,
            )
            return 2

        # b) Stop worker and delivery, wipe pipeline tables, verify empty
        stop_workers = run_compose("stop", "worker", "delivery")
        if stop_workers.returncode != 0:
            print(
                f"Setup failed: could not stop workers: {stop_workers.stderr.strip()}",
                flush=True,
            )
            return 2

        db_host = get_db_host(args.db)
        if db_host not in ALLOWED_WIPE_HOSTS:
            print(
                f"Refusing to truncate database host {db_host!r}; "
                f"allowed hosts are {sorted(ALLOWED_WIPE_HOSTS)}",
                flush=True,
            )
            return 2

        try:
            wipe_pipeline_tables(args.db)
            print(
                "WIPED pipeline tables (" + ", ".join(PIPELINE_TABLES) + ")",
                flush=True,
            )
            table_counts = verify_pipeline_empty(args.db)
        except Exception as exc:
            print(f"Setup failed: database wipe/verify error: {exc}", flush=True)
            return 2

        if any(count != 0 for count in table_counts.values()):
            print(
                f"Setup failed: pipeline tables not empty after wipe: {table_counts}",
                flush=True,
            )
            return 2

        try:
            # c) Reset and configure merchant mock
            try:
                client.post(f"{merchant_url}/admin/reset").raise_for_status()
                client.post(
                    f"{merchant_url}/admin/config",
                    json={"fail_rate": fail_rate, "ack_loss_rate": ack_loss_rate},
                ).raise_for_status()
            except Exception as exc:
                print(f"Setup failed: merchant reset/config error: {exc}", flush=True)
                return 2

            # d) Scale worker and delivery and verify replica counts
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
                    f"Setup failed: expected worker={args.workers} "
                    f"delivery={args.delivery_workers}, got "
                    f"worker={worker_replicas} delivery={delivery_replicas}",
                    flush=True,
                )
                return 2

            # e) Prepare reports/load directory (writable by Locust container user)
            load_dir = PROJECT_ROOT / "reports" / "load"
            os.makedirs(load_dir, exist_ok=True)
            os.chmod(load_dir, 0o777)
            for old_csv in load_dir.glob("load_*.csv"):
                old_csv.unlink()
            acked_ids_path = load_dir / "load_acked_ids.txt"
            acked_ids_path.unlink(missing_ok=True)

            # f) Run Locust
            locust_env = os.environ.copy()
            locust_env["USERS"] = str(args.users)
            locust_env["RATE_PER_USER"] = str(args.rate_per_user)
            locust_env["RUN_TIME"] = f"{args.duration}s"

            start_mono = time.monotonic()
            locust_res = run_compose(
                "--profile",
                "loadtest",
                "run",
                "--rm",
                "locust",
                env=locust_env,
            )
            end_mono = time.monotonic()
            elapsed_seconds = round(end_mono - start_mono, 2)

            if locust_res.stdout:
                print(locust_res.stdout, end="", flush=True)
            if locust_res.stderr:
                print(locust_res.stderr, end="", file=sys.stderr, flush=True)

            # g) Read Locust stats CSV
            stats_path = load_dir / "load_stats.csv"
            if not stats_path.exists():
                print(
                    f"Locust did not produce {stats_path} (exit code {locust_res.returncode})",
                    flush=True,
                )
                return 2
            stats = parse_locust_stats(stats_path.read_text(encoding="utf-8"))

            # h) Drain unprocessed events and pending outbox rows
            drain_seconds, events_total, unprocessed, outbox_counts = _drain(
                args.db, args.drain_timeout, end_mono
            )

            # Replay dead outbox rows once if any exist, then re-drain/recheck
            dead_rows_replayed = 0
            if outbox_counts["dead"] > 0:
                try:
                    replay_resp = client.post(f"{app_url}/outbox/replay-dead")
                    if replay_resp.status_code == 200:
                        dead_rows_replayed = replay_resp.json().get("replayed", 0)
                except Exception as exc:
                    print(f"Replay-dead error: {exc}", flush=True)
                replay_deadline = time.monotonic() + min(args.drain_timeout, 60.0)
                while True:
                    events_total, unprocessed, outbox_counts, _ = query_db_state(args.db)
                    if outbox_counts["pending"] == 0 or time.monotonic() >= replay_deadline:
                        break
                    time.sleep(2.0)

            # Collect final DB keys, acked event IDs, and merchant state
            events_total, unprocessed, outbox_counts, outbox_keys = query_db_state(
                args.db, include_keys=True
            )
            acked_ids_exists = acked_ids_path.exists()
            acked_ids = (
                parse_acked_ids(acked_ids_path.read_text(encoding="utf-8"))
                if acked_ids_exists
                else []
            )
            acked_count = len(acked_ids)
            unique_acked_ids = list(dict.fromkeys(acked_ids))
            unique_acked = len(unique_acked_ids)
            found_in_db = (
                count_acked_events_in_db(args.db, unique_acked_ids)
                if acked_ids_exists
                else 0
            )
            missing_count = unique_acked - found_in_db
            merchant = client.get(f"{merchant_url}/received").raise_for_status().json()

            # i) Evaluate checks L1-L5
            agg = stats.get("Aggregated", {})
            webhook_new = stats.get("webhook_new", {})
            webhook_dup = stats.get("webhook_duplicate", {})

            failures = int(agg.get("failures", 0))
            webhook_new_requests = int(webhook_new.get("requests", 0))
            webhook_dup_requests = int(webhook_dup.get("requests", 0))

            merchant_events = merchant["events"]
            merchant_keys = {event["idempotency_key"] for event in merchant_events}
            missing_at_merchant = outbox_keys - merchant_keys
            unexpected_at_merchant = merchant_keys - outbox_keys

            fulfilments = merchant["fulfilments"]
            dup_violations = {pid for pid, count in fulfilments.items() if count > 1}
            max_fulfilments = max(fulfilments.values(), default=0)

            l1_passed = failures == 0
            l2_passed = (
                acked_ids_exists
                and unique_acked == acked_count
                and acked_count > 0
                and missing_count == 0
            )
            l2_detail = (
                f"acked={acked_count}, found={found_in_db}, missing={missing_count}"
                if acked_ids_exists
                else "no acked ids file"
            )
            l3_passed = unprocessed == 0
            l4_passed = outbox_counts["pending"] == 0 and outbox_counts["dead"] == 0
            l5_passed = (
                not dup_violations
                and not missing_at_merchant
                and not unexpected_at_merchant
            )

            checks = [
                {
                    "id": "L1",
                    "name": "no failed requests",
                    "passed": l1_passed,
                    "detail": f"{failures} failures",
                },
                {
                    "id": "L2",
                    "name": "every acked event persisted",
                    "passed": l2_passed,
                    "detail": l2_detail,
                },
                {
                    "id": "L3",
                    "name": "fully processed",
                    "passed": l3_passed,
                    "detail": f"{unprocessed} unprocessed",
                },
                {
                    "id": "L4",
                    "name": "fully delivered",
                    "passed": l4_passed,
                    "detail": (
                        f"pending={outbox_counts['pending']}, "
                        f"delivered={outbox_counts['delivered']}, "
                        f"dead={outbox_counts['dead']}"
                        + (
                            f" (replayed {dead_rows_replayed} dead once)"
                            if dead_rows_replayed
                            else ""
                        )
                    ),
                },
                {
                    "id": "L5",
                    "name": "no duplicate effects",
                    "passed": l5_passed,
                    "detail": (
                        f"max_fulfilments={max_fulfilments}, "
                        f"dup_violations={len(dup_violations)}, "
                        f"missing_keys={len(missing_at_merchant)}, "
                        f"unexpected_keys={len(unexpected_at_merchant)}"
                    ),
                },
            ]

            config = {
                "label": label,
                "users": args.users,
                "rate_per_user": args.rate_per_user,
                "target_rps": target_rps,
                "duration": args.duration,
                "workers": args.workers,
                "delivery_workers": args.delivery_workers,
                "drain_timeout": args.drain_timeout,
                "merchant_faults": args.merchant_faults,
                "merchant_fail_rate": fail_rate,
                "merchant_ack_loss_rate": ack_loss_rate,
            }
            facts = {
                "lost": missing_count,
                "duplicate_effects": len(dup_violations),
                "acked_new_events": acked_count,
                "locust_webhook_new_requests": webhook_new_requests,
                "locust_csv_undercount": acked_count - webhook_new_requests,
                "events_in_db": events_total,
                "unacked_events_in_db": events_total - found_in_db,
                "webhook_duplicate_requests": webhook_dup_requests,
                "locust_exit_code": locust_res.returncode,
                "elapsed_seconds": elapsed_seconds,
                "drain_seconds": drain_seconds,
                "dead_rows_replayed": dead_rows_replayed,
                "outbox_pending": outbox_counts["pending"],
                "outbox_delivered": outbox_counts["delivered"],
                "outbox_dead": outbox_counts["dead"],
                "merchant_unique": merchant["unique"],
                "merchant_redundant_deliveries": merchant["duplicates"],
                "max_fulfilments_per_payment": max_fulfilments,
                "missing_at_merchant": len(missing_at_merchant),
                "unexpected_at_merchant": len(unexpected_at_merchant),
                "worker_replicas": worker_replicas,
                "delivery_replicas": delivery_replicas,
            }

            # j) Write reports and print Markdown
            reports_dir = PROJECT_ROOT / "reports"
            reports_dir.mkdir(parents=True, exist_ok=True)
            report_md = render_report(config, stats, checks, facts)
            (reports_dir / f"load_report_{label}.md").write_text(
                report_md, encoding="utf-8"
            )
            (reports_dir / f"load_report_{label}.json").write_text(
                json.dumps(
                    {
                        "config": config,
                        "stats": stats,
                        "checks": checks,
                        "facts": facts,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
            print()
            print(report_md)

            return 0 if all(check["passed"] for check in checks) else 1
        finally:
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
                "worker",
                "delivery",
            )


if __name__ == "__main__":
    sys.exit(main())
