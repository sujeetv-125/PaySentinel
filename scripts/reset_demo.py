"""Empty the public demo's data (safe to run from cron). Refuses unless DEMO_MODE is on.

    docker compose -f docker-compose.prod.yml -f docker-compose.demo.yml exec -T app python -m scripts.reset_demo
"""

import psycopg

from app.config import get_settings


def main() -> None:
    settings = get_settings()
    if not settings.DEMO_MODE:
        raise SystemExit("Refusing: DEMO_MODE is off, so this database may hold real payments.")
    with psycopg.connect(settings.DATABASE_URL) as conn:
        conn.execute("TRUNCATE events, payments, payment_transitions, outbox, repairs, refunds CASCADE")
    print("demo data cleared")


if __name__ == "__main__":
    main()
