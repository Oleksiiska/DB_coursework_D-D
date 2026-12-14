"""Запуск інтеграційних тестів однією командою: контейнер `tests` у мережі кластера
не повинен торкатися бази системи, черги й сеансів."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _service() -> dict:
    compose = yaml.safe_load((ROOT / "docker-compose.tools.yml").read_text(encoding="utf-8"))
    return compose["services"]["tests"]


def test_tests_service_uses_internal_addresses_of_all_stores() -> None:
    env = _service()["environment"]
    assert env["MONGO_URI"] == "mongodb://mongos:27017,mongos-2:27017"
    assert env["SEARCH_URL"] == "http://elasticsearch:9200"
    assert env["GRAPH_URI"] == "bolt://neo4j:7687"
    assert env["CACHE_URL"].startswith("redis://redis:6379")
    assert "@postgres:5432,postgres-replica:5432/" in env["POSTGRES_URL"]
    assert env["CLICKHOUSE_URL"] == "http://clickhouse:8123"


def test_tests_do_not_touch_the_relational_or_columnar_databases_of_the_system() -> None:
    env = _service()["environment"]
    assert env["POSTGRES_URL"].endswith("/dnd_test")
    assert env["CLICKHOUSE_DATABASE"] == "analytics_test"


def test_tests_do_not_touch_the_database_or_redis_of_the_system() -> None:
    """flushdb у тестах Redis чистить базу з CACHE_URL: це має бути не база 0,
    де лежать черга, сеанси й лічильники системи; база Mongo — не `dnd`."""
    env = _service()["environment"]
    for name in ("CACHE_URL", "QUEUE_URL", "LOG_STREAM_URL"):
        assert env[name].endswith("/15"), name
    assert env["MONGO_DATABASE"].startswith("dnd_test") and env["MONGO_DATABASE"] != "dnd"


def test_tests_service_waits_for_the_stores_and_mounts_tests_read_only() -> None:
    service = _service()
    assert {"mongos", "elasticsearch", "neo4j", "redis", "mongo-init"} <= set(service["depends_on"])
    assert "./tests:/app/tests:ro" in service["volumes"]
    script = service["entrypoint"][-1]
    assert (ROOT / script.replace("/app/", "", 1)).is_file()


def test_runner_scripts_exist_and_pass_arguments_through() -> None:
    ps1 = (ROOT / "scripts" / "integration-tests.ps1").read_text(encoding="utf-8-sig")
    assert "tests @args" in ps1 and "docker-compose.tools.yml" in ps1
    sh = (ROOT / "scripts" / "integration-tests.sh").read_text(encoding="utf-8")
    assert '"$@"' in sh and "tests" in sh
    assert 'pytest tests/integration' not in sh  # пускач у контейнері, а не на хості
    inner = (ROOT / "tools" / "run_integration_tests.sh").read_text(encoding="utf-8")
    assert "tests/integration" in inner and '"$@"' in inner
