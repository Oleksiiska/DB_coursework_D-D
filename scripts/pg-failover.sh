#!/usr/bin/env bash
# Реплікація PostgreSQL (етап 21): стан вузлів і ручне підвищення standby.
#   ./scripts/pg-failover.sh [status] — хто primary, хто standby, відставання
#   ./scripts/pg-failover.sh promote  — підвищити standby, якщо primary недоступний
#                                        (якщо доступний — відмова: було б два primary)
# Старий primary після запуску (docker compose start <вузол>) перемотує дані
# pg_rewind і стає standby. Те саме — кнопка «Підвищити standby» на сторінці «Система».
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
code=0
case "${1:-status}" in
  status) ;;
  promote) docker compose "${files[@]}" run --rm --no-deps tools tools.drill promote || code=$? ;;
  *) echo "використання: $0 [status|promote]" >&2; exit 2 ;;
esac
docker compose "${files[@]}" run --rm --no-deps tools tools.drill state
exit "$code"
