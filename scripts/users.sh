#!/usr/bin/env bash
# Облікові записи з консолі (блок K): перший адміністратор, ролі, паролі.
#   ./scripts/users.sh create --login admin --role admin
#   ./scripts/users.sh role --login bob --role admin
#   ./scripts/users.sh list
# Параметри — python -m tools.users --help. Пароль запитується без відлуння.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.users "$@"
