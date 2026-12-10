#!/usr/bin/env bash
# Скільки шардів обслуговують дані (етап E).
#   ./scripts/zones.sh status
#   ./scripts/zones.sh set --shards 1   # 2, 3
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.zones "$@"
