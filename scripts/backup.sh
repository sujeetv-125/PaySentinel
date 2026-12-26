#!/bin/sh
# Database backup for cron, e.g.:  0 2 * * * /path/to/PaySentinel/scripts/backup.sh
# Copy the files off the server too; a backup on the same disk is not enough.
set -eu
umask 077  # dumps hold payment data: readable by the owner only
cd "$(dirname "$0")/.."
mkdir -p backups
file="backups/paysentinel-$(date +%Y%m%d-%H%M%S).dump"
docker compose -f docker-compose.prod.yml exec -T db pg_dump -U paysentinel -Fc paysentinel > "$file.partial"
mv "$file.partial" "$file"
find backups -name 'paysentinel-*.dump' -mtime +14 -delete
echo "$file"
