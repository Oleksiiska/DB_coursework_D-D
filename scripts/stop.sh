#!/usr/bin/env bash
# Зупинка системи.
#   ./scripts/stop.sh            — контейнери видаляються, дані лишаються в томах
#   ./scripts/stop.sh --pause    — лише зупинити контейнери (docker compose stop)
#   ./scripts/stop.sh --wipe     — видалити й дані сховищ (наступний запуск з нуля, по
#                                  одному вузлу в наборах реплік — налаштування в .env
#                                  скидаються; резервна копія перед цим — ./scripts/backup.sh)
set -euo pipefail
cd "$(dirname "$0")/.."
# --profile replicas: додаткові вузли наборів реплік зупиняються разом з усім
dc() { docker compose -f docker-compose.cluster.yml --profile replicas "$@"; }
case "${1:-}" in
  "")
    dc down -t 60
    echo "Контейнери видалено, дані збережено; наступний запуск: ./scripts/start.sh" ;;
  --pause)
    dc stop -t 60
    echo "Контейнери зупинено; продовжити: docker compose -f docker-compose.cluster.yml start" ;;
  --wipe)
    read -r -p "Видалити всі дані сховищ? Для підтвердження введіть WIPE: " answer
    if [ "$answer" != WIPE ]; then echo "Скасовано."; exit 0; fi
    dc down -v -t 60
    # томів вузлів b і c більше немає: налаштування наборів реплік — до одного вузла
    if [ -f .env ] && grep -Eq '^[[:space:]]*(MONGO_REPLICAS|MONGO_REPLICAS_SHRINK|MONGO_REPLICAS_FORCE|COMPOSE_PROFILES)[[:space:]]*=' .env; then
      grep -v -E '^[[:space:]]*(MONGO_REPLICAS|MONGO_REPLICAS_SHRINK|MONGO_REPLICAS_FORCE|COMPOSE_PROFILES)[[:space:]]*=' .env > .env.tmp || true
      mv .env.tmp .env
      echo "Налаштування наборів реплік у .env скинуто: наступний запуск — по одному вузлу в наборі."
    fi
    echo "Контейнери й дані видалено." ;;
  *) echo "невідомий параметр: $1" >&2; exit 2 ;;
esac
