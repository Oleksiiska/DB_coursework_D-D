#!/usr/bin/env bash
# Резервні копії першоджерел (MongoDB, PostgreSQL) і відновлення з них (етап 21).
#   ./scripts/backup.sh [НАЗВА]                       — копія в backups/НАЗВА/
#   ./scripts/backup.sh --restore НАЗВА [--rebuild]   — відновлення (процеси застосунку
#                                                       зупиняються на цей час)
#   --only mongo|postgres                             — лише одне сховище
# Проекції (Elasticsearch, Neo4j, ClickHouse) не копіюються: їх перебудовують з
# MongoDB (--rebuild або scripts/rebuild.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
restore=0 rebuild=0 only=all name=""
while [ $# -gt 0 ]; do
  case "$1" in
    --restore) restore=1; name="${2:-}"; shift 2 || shift ;;
    --rebuild) rebuild=1; shift ;;
    --only) only="$2"; shift 2 ;;
    -*) echo "невідомий параметр $1" >&2; exit 2 ;;
    *) name="$1"; shift ;;
  esac
done
case "$only" in all|mongo|postgres) ;; *) echo "--only: mongo або postgres" >&2; exit 2 ;; esac
mkdir -p backups
run() { docker compose "${files[@]}" run --rm --no-deps "$@"; }

if [ "$restore" = 0 ]; then
  name="${name:-$(date +%Y%m%d-%H%M%S)}"
  if [ "$only" != postgres ]; then run backup-mongo backup "$name"; fi
  if [ "$only" != mongo ]; then run backup-postgres backup "$name"; fi
  echo "Копію збережено: backups/$name"
  exit 0
fi
if [ -z "$name" ] || [ ! -d "backups/$name" ]; then
  echo "Вкажіть наявну копію: --restore НАЗВА. Наявні:" >&2
  ls -1 backups >&2 || true
  exit 2
fi
read -r -p "Відновити дані з backups/$name ($only)? Процеси застосунку буде зупинено. Введіть RESTORE: " answer
[ "$answer" = RESTORE ] || { echo "Скасовано."; exit 0; }
docker compose -f docker-compose.cluster.yml stop api ingest-worker generator reader csv-loader crawler analytics-sync
trap 'docker compose -f docker-compose.cluster.yml start api ingest-worker reader analytics-sync' EXIT
if [ "$only" != mongo ]; then run backup-postgres restore "$name"; fi
if [ "$only" != postgres ]; then run backup-mongo restore "$name"; fi
if [ "$rebuild" = 1 ] && [ "$only" != postgres ]; then run tools tools.rebuild; fi
echo "Відновлено з backups/$name. Генератор і краулер: ./scripts/start.sh"
