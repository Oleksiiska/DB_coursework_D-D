#!/usr/bin/env bash
# Довгий замір швидкості запису (етап E).
#   ./scripts/long-run.sh run --minutes 30 --rate 5000
#   ./scripts/long-run.sh run --minutes 40 --pause-at 15 --pause-minutes 3 --label pause
#   ./scripts/long-run.sh report logs/long-run/<файл>.csv
# Результати — logs/long-run/<мітка>-<час>.csv, .md, .svg.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.long_run "$@"
