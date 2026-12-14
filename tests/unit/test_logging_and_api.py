"""Журнали (п. 4.10) і маршрути API (таблиця 4.15) — без сховищ."""

from __future__ import annotations

import logging
import logging.handlers
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from app.application.dto import LiveStatsDTO, NicheReportDTO, RateSettingDTO, SearchResultDTO
from app.domain.errors import EntityNotFound, ValidationError
from app.domain.values import LogRecord
from app.infrastructure.config import Container, Settings
from app.infrastructure.observability import LoggingConfigurator

PROJECT = Path(__file__).resolve().parents[2]
CONFIG = PROJECT / "config" / "logging.yaml"


@pytest.fixture
def restore_logging():
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    for handler in handlers:
        root.addHandler(handler)
    root.setLevel(level)


def test_logging_yaml_matches_section_4_10() -> None:
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    assert config["formatters"]["plain"]["format"] == "%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    file_handler = config["handlers"]["file"]
    assert file_handler["class"] == "logging.handlers.RotatingFileHandler"
    assert (file_handler["filename"], file_handler["maxBytes"], file_handler["backupCount"]) == (
        "/app/logs/{process}.log", 10485760, 5)
    assert config["root"] == {"level": "INFO", "handlers": ["console", "file"]}
    assert config["loggers"]["db"] == {"level": "INFO"} and config["loggers"]["crawler"] == {"level": "INFO"}


def test_yaml_is_applied_with_process_name(tmp_path, restore_logging) -> None:
    path = LoggingConfigurator(tmp_path, process="generator-abc", config_path=CONFIG).configure()
    assert path.name == "generator-abc.log"
    logging.getLogger("generator").info("перевірка")
    assert "INFO    generator: перевірка" in path.read_text(encoding="utf-8")
    assert any(isinstance(h, logging.handlers.RotatingFileHandler) for h in logging.getLogger().handlers)


def test_builtin_config_and_level_override(tmp_path, restore_logging) -> None:
    path = LoggingConfigurator(tmp_path, process="api", config_path=tmp_path / "missing.yaml").configure("DEBUG")
    assert path == tmp_path / "api.log" and logging.getLogger().level == logging.DEBUG


def test_level_override_reaches_application_loggers_but_not_libraries(tmp_path, restore_logging) -> None:
    """LOG_LEVEL=DEBUG вмикає тривалість звернень до сховищ (журнал db, у файлі
    закріплений на INFO), а журнали драйверів лишаються на WARNING."""
    LoggingConfigurator(tmp_path, process="ingest-worker", config_path=CONFIG).configure("DEBUG")
    assert logging.getLogger("db.mongo").isEnabledFor(logging.DEBUG)
    assert logging.getLogger("crawler").isEnabledFor(logging.DEBUG)
    assert not logging.getLogger("pymongo").isEnabledFor(logging.INFO)
    assert not logging.getLogger("neo4j.io").isEnabledFor(logging.INFO)
    LoggingConfigurator(tmp_path, process="ingest-worker", config_path=CONFIG).configure()
    assert not logging.getLogger("db.mongo").isEnabledFor(logging.DEBUG)


def test_scaled_processes_write_own_files(tmp_path, restore_logging) -> None:
    settings = Settings(log_dir=str(tmp_path), log_config=str(tmp_path / "none.yaml"), hostname="c0ffee")
    assert Container(settings).configure_logging("ingest").name == "ingest-worker-c0ffee.log"
    assert Container(settings).configure_logging("csv").name == "csv-loader.log"


# --- API на заглушках вхідних портів ---


class _Search:
    async def handle(self, query):
        return SearchResultDTO(total=0, normalized_query=query.raw_text)


class _Missing:
    async def handle(self, *args):
        raise EntityNotFound("adventure", "x")


class _Rate:
    async def handle(self, setting):
        setting.validate()
        return setting

    async def current(self, source_name="generator"):
        return RateSettingDTO(100)


class _Live:
    async def handle(self):
        return LiveStatsDTO(generated_at=datetime.now(timezone.utc))


class _Niches:
    async def handle(self, query):
        query.validate()
        return NicheReportDTO(dimension=query.dimension, scope=query.scope, order=query.order, limit=query.limit,
                              generated_at=datetime.now(timezone.utc))


def _log(sequence: int, level: str, logger: str, message: str, process: str = "ingest-worker-a") -> LogRecord:
    return LogRecord(f"1764500000{sequence:03d}-0", datetime(2026, 11, 30, 12, 0, sequence, tzinfo=timezone.utc),
                     level, logger, process, message)


JOURNAL = [
    _log(1, "INFO", "ingest", "пакет від generated:adventure: отримано 500, збережено 500"),
    _log(2, "DEBUG", "db.mongo", "adventures.add_many 500 док. — 120 мс"),
    _log(3, "WARNING", "db.mongo", "розділ zone2 досі недоступний"),
    _log(4, "ERROR", "ingest", "пакет 1-0 не записано: shard2 unreachable"),
    _log(5, "INFO", "search", "adventures «cursed village» — FOUND", process="api"),
]


@pytest.fixture
def client():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.presentation.rest import RouteRegistry

    from app.application.commands import ConfigureLogLevelHandler
    from app.application.queries import GetLogLevelsHandler, SearchLogsHandler, TailLogsHandler
    from tests.unit.fakes import FakeLogJournal, user_use_cases

    registry = RouteRegistry()
    missing = _Missing()
    journal = FakeLogJournal(JOURNAL)
    users, _ = user_use_cases()
    registry.bind(SimpleNamespace(
        search_adventures=_Search(), search_monsters=_Search(), search_encounters=_Search(),
        adventure_card=missing, monster_card=missing, character_card=missing, author_card=missing,
        recommendations=missing, play_statistics=missing, niche_analytics=_Niches(), live_stats=_Live(),
        configure_rate=_Rate(), search_logs=SearchLogsHandler(journal), tail_logs=TailLogsHandler(journal),
        log_levels=GetLogLevelsHandler(journal), configure_log_level=ConfigureLogLevelHandler(journal),
        **users,
    ))
    app = FastAPI()
    registry.register(app, data_dir=PROJECT / "app" / "data")
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def admin(client):
    """Той самий клієнт після входу адміністратора: cookie сеансу зберігається."""
    assert client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).status_code == 200
    return client


def test_routes_of_table_4_15(client) -> None:
    paths = {route.path for route in client.app.routes}
    for path in ("/api/search/{kind}", "/api/adventures/{adventure_id}", "/api/monsters/{monster_id}",
                 "/api/characters/{character_id}", "/api/authors/{author_id}", "/api/adventures/{adventure_id}/similar",
                 "/api/adventures/{adventure_id}/chain", "/api/statistics/{report}", "/api/analytics/niches",
                 "/api/stats/stream", "/api/rate", "/api/logs", "/api/logs/stream", "/api/logs/levels",
                 "/api/logs/level", "/"):
        assert path in paths, path


def test_log_window_routes(admin) -> None:
    """Сервісне вікно «Журнал» (п. 4.10): пошук за рівнем, підсистемою з
    дочірніми, процесом і текстом; сторінки від новіших до старіших; зміна
    рівня на льоту й повернення рівня з конфігурації. Доступне адміністратору."""
    client = admin
    page = client.get("/api/logs", params={"level": "WARNING"}).json()
    assert [r["message"][:5] for r in page["items"]] == ["пакет", "розді"] and page["exhausted"]
    assert [r["logger"] for r in client.get("/api/logs", params={"logger": "db"}).json()["items"]] == [
        "db.mongo", "db.mongo"]
    assert len(client.get("/api/logs", params={"q": "ZONE2"}).json()["items"]) == 1
    assert client.get("/api/logs", params={"process": "api"}).json()["items"][0]["logger"] == "search"
    first = client.get("/api/logs", params={"limit": 2}).json()
    assert len(first["items"]) == 2 and first["next_before"] == first["items"][-1]["id"]
    rest = client.get("/api/logs", params={"limit": 10, "before": first["next_before"]}).json()
    assert len(rest["items"]) == 3 and rest["exhausted"]
    assert client.get("/api/logs", params={"level": "TRACE"}).status_code == 422
    levels = client.post("/api/logs/level", json={"logger": "db", "level": "debug"}).json()
    assert levels["overrides"] == {"db": "DEBUG"} and "db.mongo" in levels["subsystems"]
    assert client.post("/api/logs/level", json={"logger": "pymongo", "level": "DEBUG"}).status_code == 422
    assert client.post("/api/logs/level", json={"logger": "db"}).json()["overrides"] == {}
    assert client.get("/api/logs/levels").json()["processes"][0]["process"] == "api"


def test_storage_unavailable_is_503_and_a_warning(caplog) -> None:
    from app.domain.errors import StorageUnavailable
    from app.presentation.rest import ErrorTranslator

    with caplog.at_level(logging.WARNING):
        status, body = ErrorTranslator().to_response(StorageUnavailable("розділ zone2 недоступний", ("zone2",)))
    assert status == 503 and body["partitions"] == ["zone2"]
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_search_and_error_translation(admin) -> None:
    client = admin
    assert client.get("/api/search/adventures", params={"q": "cursed village", "level": 3}).json()["total"] == 0
    assert client.get("/api/search/planets").status_code == 422
    assert client.get("/api/search/adventures", params={"level": 99}).status_code == 422
    assert client.get("/api/adventures/x").status_code == 404
    assert client.post("/api/rate", json={"documents_per_second": 9000}).status_code == 422
    assert client.post("/api/rate", json={"documents_per_second": 2000}).json()["documents_per_second"] == 2000
    assert client.get("/api/rate").json()["documents_per_second"] == 100
    report = client.get("/api/analytics/niches", params={"dimension": "system", "order": "rating", "limit": 5}).json()
    assert (report["dimension"], report["order"], report["limit"]) == ("system", "rating", 5)
    assert client.get("/api/analytics/niches", params={"dimension": "planet"}).status_code == 422
    assert client.get("/api/analytics/niches", params={"limit": 0}).status_code == 422


def test_static_page_and_manual_lists(client) -> None:
    """Сторінка застосунку з п'ятьма розділами (п. 4.9) і всі її ресурси —
    скрипти, стилі й шрифти — віддаються з того самого процесу api."""
    page = client.get("/")
    assert page.status_code == 200
    for section in ("Пригоди", "Бестіарій", "Хроніки", "Зала слави", "Кузня"):
        assert section in page.text
    for asset in ("chart.umd.min.js", "fx.js", "app.js", "styles.css", "fonts/forum-cyrillic-400-normal.woff2"):
        assert asset in page.text
        assert client.get(f"/static/{asset}").status_code == 200
    assert len(client.get("/static/data/settings.json").json()) == 13


def test_expected_errors_do_not_reach_the_server(admin, caplog) -> None:
    """404 і 422 сценаріїв — відповіді, а не збої: виняток не доходить до
    сервера й не пишеться в журнал рівня ERROR (таблиця 4.17)."""
    from fastapi.testclient import TestClient

    strict = TestClient(admin.app, cookies=admin.cookies)  # виняток, що дійшов до сервера, піднявся б тут
    with caplog.at_level(logging.INFO):
        assert strict.get("/api/adventures/x").status_code == 404
        assert strict.post("/api/rate", json={"documents_per_second": 1}).status_code == 422
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_error_translator_maps_domain_errors() -> None:
    from app.presentation.rest import ErrorTranslator

    assert ErrorTranslator().to_response(ValidationError("rate", ["поза діапазоном"]))[0] == 422
    assert ErrorTranslator().to_response(EntityNotFound("monster", "m"))[0] == 404
    assert ErrorTranslator().to_response(RuntimeError("x"))[0] == 500


def test_a_stored_document_failing_the_read_model_is_a_server_error_and_logged(caplog) -> None:
    """Помилка моделі читання (pydantic) називається так само, як доменна ValidationError, але це не 422:
    збережений документ не відповідає моделі — збій даних на сервері. Раніше картка пригоди з таким
    документом показувала «422: 1 validation error for AdventureDocument…», а журнал мовчав."""
    from pydantic import BaseModel
    from pydantic import ValidationError as ModelValidationError

    from app.presentation.rest import ErrorTranslator

    class Stored(BaseModel):
        text: str

    with pytest.raises(ModelValidationError) as caught:
        Stored.model_validate({"text": None})
    with caplog.at_level(logging.ERROR):
        status, body = ErrorTranslator().to_response(caught.value)
    assert status == 500 and body["error"] == "ValidationError"
    assert [r for r in caplog.records if r.levelno >= logging.ERROR]
    # доменна помилка запиту з тією ж назвою лишається 422
    assert ErrorTranslator().to_response(ValidationError("rate", ["поза діапазоном"]))[0] == 422
