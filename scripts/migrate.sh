#!/usr/bin/env bash
# Міграції (етап 16): версії схем і перенесення даних між СУБД — tools.migrate у контейнері.
#   ./scripts/migrate.sh status
#   ./scripts/migrate.sh schema
#   ./scripts/migrate.sh data --plan accounts-to-postgres [--verify-only] [--restart]
#   ./scripts/migrate.sh data --plan accounts-to-mongo        (відкат облікових даних)
#   ./scripts/migrate.sh analytics-reset                      (див. scripts/rebuild.sh)
# Перерваний запуск продовжується з місця зупинки. Журнал — logs/migrate.log.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
exec docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm --no-deps tools tools.migrate "$@"
