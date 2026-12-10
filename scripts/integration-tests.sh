#!/usr/bin/env bash
# Інтеграційні тести на сховищах кластера однією командою (мережа кластера, бази dnd_test*, Redis № 15).
#   ./scripts/integration-tests.sh                 # усі
#   ./scripts/integration-tests.sh -k users        # за виразом
#   ./scripts/integration-tests.sh tests/integration/test_orm.py
set -uo pipefail
cd "$(dirname "$0")/.."
export APP_UID="${APP_UID:-$(id -u)}" APP_GID="${APP_GID:-$(id -g)}"
mkdir -p logs
docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm -T tests "$@" 2>&1 | tee logs/integration-tests.txt
exit "${PIPESTATUS[0]}"
