#!/bin/sh
# Резервна копія й відновлення бази PostgreSQL (етап 21).
#   backup [назва]  — pg_dump у форматі custom з standby (primary не навантажується)
#   restore <назва> — pg_restore на primary однією транзакцією: таблиці замінюються
#                     вмістом копії (--clean), невдале відновлення не змінює нічого
# Запускає scripts/backup (сервіс backup-postgres у docker-compose.tools.yml).
set -eu
action=${1:-backup}
name=${2:-}
hosts=${PG_HOSTS:-postgres:5432,postgres-replica:5432}
db=${POSTGRES_DB:-dnd}
base="postgresql://${POSTGRES_USER:-dnd}:${POSTGRES_PASSWORD:-dnd}@$hosts/$db"

case "$action" in
  backup)
    name=${name:-$(date -u +%Y%m%d-%H%M%S)}
    dir="/backups/$name"
    mkdir -p "$dir"
    pg_dump --format=custom --file="$dir/postgres-$db.dump" "$base?target_session_attrs=prefer-standby"
    psql --quiet --tuples-only --no-align "$base?target_session_attrs=prefer-standby" --command "
      SELECT json_build_object('users', (SELECT count(*) FROM users), 'likes', (SELECT count(*) FROM likes),
                               'adventure_activity', (SELECT count(*) FROM adventure_activity),
                               'user_reviews', (SELECT count(*) FROM user_reviews))" > "$dir/postgres-counts.json"
    echo "копію PostgreSQL збережено: backups/$name ($(du -h "$dir/postgres-$db.dump" | cut -f1))"
    ;;
  restore)
    [ -n "$name" ] || { echo "вкажіть назву копії: restore <назва>" >&2; exit 2; }
    file="/backups/$name/postgres-$db.dump"
    [ -f "$file" ] || { echo "немає копії $file" >&2; exit 2; }
    pg_restore --clean --if-exists --no-owner --single-transaction --dbname="$base?target_session_attrs=read-write" "$file"
    echo "PostgreSQL відновлено з backups/$name"
    ;;
  *)
    echo "дія: backup [назва] або restore <назва>" >&2
    exit 2
    ;;
esac
