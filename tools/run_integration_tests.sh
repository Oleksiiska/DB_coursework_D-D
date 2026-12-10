#!/bin/sh
# Інтеграційні тести в мережі кластера: scripts/integration-tests.ps1 | .sh.
# Запускається всередині контейнера `tests` (docker-compose.tools.yml): адреси
# сховищ задано в його середовищі, тож нічого не потрібно відкривати на хост
# і виставляти вручну. Тестові бази — dnd_test*, Redis — база № 15; база
# системи dnd і її черга не змінюються.
set -e
export PYTHONUSERBASE=/tmp/pyuser PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
echo "Встановлюю pytest (лише для цього запуску)…"
pip install --quiet --user "pytest==9.1.1" "pytest-asyncio==1.4.0"
cd /app
exec python -m pytest tests/integration -v -p no:cacheprovider -rfEs --tb=short "$@"
