#!/usr/bin/env bash
# Реплікація документного сховища (етап 21): набори реплік по 3 вузли або по 1.
#   ./scripts/replicas.sh on [--force]  — ще два вузли сервера конфігурації й кожного
#                                         шарду (профіль replicas); mongo-init додає їх
#                                         у набори по одному: наступний — після того, як
#                                         попередній скопіював дані первинного. Спершу —
#                                         перевірка пам'яті Docker (10+ ГБ) і обсягу даних
#                                         (понад 4 ГБ — спершу видалити згенеровані);
#                                         --force — продовжити попри неї
#   ./scripts/replicas.sh off [--force] — повернення до одного вузла; --force — примусово,
#                                         якщо більшості вже немає (останній засіб)
#   ./scripts/replicas.sh status        — стан наборів реплік і вузлів PostgreSQL
# Налаштування — у .env (MONGO_REPLICAS, COMPOSE_PROFILES). Пам'ять: ~3 ГБ понад звичайне.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
extra=(mongo-config-b mongo-config-c mongo-shard-1b mongo-shard-1c mongo-shard-2b mongo-shard-2c mongo-shard-3b mongo-shard-3c)
dc() { docker compose -f docker-compose.cluster.yml "$@"; }

# Значення в .env: порожнє — рядок видаляється
set_env() {
  touch .env
  grep -v -E "^[[:space:]]*$1[[:space:]]*=" .env > .env.tmp || true
  if [ -n "$2" ]; then echo "$1=$2" >> .env.tmp; export "$1=$2"; else unset "$1"; fi
  mv .env.tmp .env
}

# Перевірка перед «on» (ризик R18 у docs/RISKS.md): кожен новий вузол копіює всі дані
# свого набору; пам'ять для восьми вузлів і час копіювання оцінюються до запуску
MIN_MEMORY_GB=10 MAX_COPY_GB=4
preflight() {
  local memory size memory_gb data_gb problems=0
  memory="$(docker info --format '{{.MemTotal}}' 2>/dev/null)" || { echo "Docker недоступний" >&2; exit 1; }
  size="$(dc exec -T mongos mongosh --quiet --eval \
    'print(Number(db.adminCommand({ listDatabases: 1 }).totalSize))' 2>/dev/null | tail -1 | tr -d '\r')" \
    || { echo "mongos недоступний: спершу ./scripts/start.sh" >&2; exit 1; }
  memory_gb="$(awk -v b="$memory" 'BEGIN { printf "%.1f", b / 1073741824 }')"
  data_gb="$(awk -v b="$size" 'BEGIN { printf "%.1f", b / 1073741824 }')"
  echo "Перевірка: Docker — $memory_gb ГБ пам'яті; MongoDB — $data_gb ГБ даних на диску (їх скопіюють нові вузли)"
  if awk -v m="$memory_gb" -v t="$MIN_MEMORY_GB" 'BEGIN { exit !(m < t) }'; then
    echo "Docker має $memory_gb ГБ пам'яті, а системі з вісьмома додатковими вузлами потрібно щонайменше $MIN_MEMORY_GB ГБ." >&2
    problems=1
  fi
  if awk -v d="$data_gb" -v t="$MAX_COPY_GB" 'BEGIN { exit !(d > t) }'; then
    echo "Даних $data_gb ГБ: два нові вузли кожного набору скопіюють їх по черзі (довго). Спершу видаліть" \
         "згенеровані пригоди: ./scripts/purge.sh --kind adventure --origin generated --yes" >&2
    problems=1
  fi
  if [ "$problems" = 1 ]; then
    [ "${1:-}" = --force ] || { echo "Набори реплік не змінено. Продовжити попри це: $0 on --force" >&2; exit 3; }
    echo "--force: продовжуємо попри перевірку."
  fi
}

mongo_init() {
  dc up -d --force-recreate --no-deps mongo-init
  local id code
  id="$(dc ps -a -q mongo-init | head -1)"
  echo "mongo-init переналаштовує набори реплік: вузли додаються по одному, кожен — після того, як попередній скопіював дані..."
  docker logs -f "$id" || true   # журнал наживо: хід копіювання кожного нового вузла — раз на 30 с
  code="$(docker wait "$id")"
  [ "$code" = 0 ] || { echo "mongo-init завершився з кодом $code" >&2; exit 1; }
}

status() { docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm --no-deps tools tools.drill state; }

case "${1:-}" in
  status) status ;;
  on)
    preflight "${2:-}"
    set_env MONGO_REPLICAS 3
    set_env COMPOSE_PROFILES replicas
    set_env MONGO_REPLICAS_SHRINK ""
    set_env MONGO_REPLICAS_FORCE ""
    dc up -d --no-recreate "${extra[@]}"
    mongo_init
    dc up -d
    status
    echo "Набори реплік — по 3 вузли. Демонстрація: ./scripts/drill.sh shard-primary" ;;
  off)
    set_env MONGO_REPLICAS 1
    set_env MONGO_REPLICAS_SHRINK 1
    [ "${2:-}" = --force ] && set_env MONGO_REPLICAS_FORCE 1
    trap 'set_env MONGO_REPLICAS_SHRINK ""; set_env MONGO_REPLICAS_FORCE ""' EXIT
    mongo_init
    set_env MONGO_REPLICAS_SHRINK ""
    set_env MONGO_REPLICAS_FORCE ""
    dc rm -s -f "${extra[@]}"
    # томи вузлів b і c — лише копії: наступне «on» почне з чистої синхронізації
    for v in config-b-data config-c-data shard1b-data shard1c-data shard2b-data shard2c-data shard3b-data shard3c-data; do
      docker volume rm "dnd-cluster_$v" >/dev/null 2>&1 || true
    done
    set_env COMPOSE_PROFILES ""
    dc up -d
    status
    echo "Набори реплік — по 1 вузлу." ;;
  *) echo "використання: $0 on [--force] | off [--force] | status" >&2; exit 2 ;;
esac
