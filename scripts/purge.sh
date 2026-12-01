#!/usr/bin/env bash
# Часткове або повне видалення даних з усіх сховищ без зупинки системи.
#   ./scripts/purge.sh [параметри засобу]
# Параметри — python -m tools.purge --help, наприклад:
#   ./scripts/purge.sh --kind adventure --origin generated
#   ./scripts/purge.sh --kind adventure --zone 2 --yes
#   ./scripts/purge.sh --all
# Спершу засіб показує, скільки документів підпадає під умови, і питає
# підтвердження (введіть DELETE); з --yes не питає. Повне очищення разом
# із томами — ./scripts/stop.sh --wipe.
set -euo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
docker compose -f docker-compose.cluster.yml -f docker-compose.purge.yml run --rm purge "$@"
