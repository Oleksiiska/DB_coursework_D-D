#!/usr/bin/env bash
# Перебудова проекцій з першоджерела MongoDB (етап 21).
#   ./scripts/rebuild.sh index|graph|clickhouse|all [--kind adventure ...]
# index і graph — tools.rebuild (ідемпотентно, можна переривати й повторювати);
# clickhouse — analytics-sync зупиняється, стан потоку змін скидається, після запуску
# процес завантажує пригоди заново.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
files=(-f docker-compose.cluster.yml -f docker-compose.tools.yml)
target="${1:-}"; shift || true
case "$target" in index|graph|clickhouse|all) ;; *) echo "використання: $0 index|graph|clickhouse|all [--kind ВИД ...]" >&2; exit 2 ;; esac
if [ "$target" != clickhouse ]; then
  args=("$@")
  [ "$target" = all ] || args+=(--target "$target")
  docker compose "${files[@]}" run --rm --no-deps tools tools.rebuild "${args[@]}"
fi
if [ "$target" = clickhouse ] || [ "$target" = all ]; then
  docker compose -f docker-compose.cluster.yml stop analytics-sync
  # процес зупинено щойно, тож його стан у кеші ще не зник — --force
  code=0
  docker compose "${files[@]}" run --rm --no-deps tools tools.migrate analytics-reset --force || code=$?
  docker compose -f docker-compose.cluster.yml start analytics-sync
  [ "$code" = 0 ] && echo "analytics-sync завантажує пригоди заново; хід — сторінка «Система»."
  exit "$code"
fi
