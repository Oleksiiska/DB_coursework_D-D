"""Реєстрація маршрутів у веб-застосунку (таблиця 4.15).

Виокремлено від контролерів, щоб зміна фреймворку не торкалася
логіки перекладу DTO: FastAPI перевіряє типи параметрів на межі шару
подання, а контролери перетворюють їх на об'єкти передачі даних.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, Query, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.application.dto import dto_to_dict
from app.presentation.rest.controllers import (
    ActivityController,
    AdminController,
    AdminDataController,
    AnalyticsController,
    AuthController,
    CardController,
    DeferredController,
    ErrorTranslator,
    LogController,
    MigrationController,
    SearchController,
    ShardController,
    StatisticsController,
    SystemController,
    log_query,
)
from app.presentation.stream import LogStream, StatsStream

#: Статична сторінка без етапу збирання: index.html, app.js, styles.css, Chart.js
STATIC_DIR = Path(__file__).resolve().parents[1] / "static"


class ErrorResponseMiddleware:
    """Переклад винятків сценаріїв у відповіді JSON (проміжний шар ASGI).

    Обробник винятків загального класу Exception фреймворк передає серверу
    повторно, і той записав би трасування рівня ERROR навіть для очікуваних
    відповідей 404 і 422. Тут виняток перехоплюється до сервера: в журнал
    рівня ERROR потрапляють лише справжні збої (таблиця 4.17).
    """

    def __init__(self, app: Any, translator: ErrorTranslator) -> None:
        self._app = app
        self._translator = translator

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        started = False

        async def tracked_send(message: dict) -> None:
            nonlocal started
            started = started or message["type"] == "http.response.start"
            await send(message)

        try:
            await self._app(scope, receive, tracked_send)
        except Exception as error:  # noqa: BLE001 — переклад у відповідь, а не обрив з'єднання
            if started:
                raise
            status, body = self._translator.to_response(error)
            # 503 через межу ресурсу: клієнт бачить, коли повторити (Retry-After, RFC 9110)
            headers = {"Retry-After": str(body["retry_after"])} if "retry_after" in body else None
            await JSONResponse(body, status_code=status, headers=headers)(scope, receive, send)


def revalidated(files: Any) -> Any:
    """Обгортка ASGI для статичних файлів: відповіді дістають `Cache-Control: no-cache`.

    Браузер зберігає файл, але перед кожним використанням питає сервер
    (за ETag; файл не змінився — відповідь 304 без тіла). Без заголовка браузер
    сам вирішує, як довго файл «свіжий» (евристика: десята частина часу від
    його зміни), і після оновлення образу годинами показує стару сторінку, хоча
    API уже новий: здається, що `scripts\\start.ps1 -Build` нічого не змінив.
    """

    async def app(scope: dict, receive: Any, send: Any) -> None:
        async def send_revalidated(message: dict) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers") or [])
                if not any(name.lower() == b"cache-control" for name, _ in headers):
                    headers.append((b"cache-control", b"no-cache"))
                message = {**message, "headers": headers}
            await send(message)

        await files(scope, receive, send_revalidated)

    return app


class RateRequest(BaseModel):
    """Тіло POST /api/rate; діапазон 10–5000 перевіряє сценарій; adaptive —
    увімкнути чи вимкнути регулятор швидкості генератора (без поля — не змінювати)."""

    documents_per_second: int
    adaptive: bool | None = None


class ReadRateRequest(BaseModel):
    """Тіло POST /api/read-rate; діапазон 0–2000 перевіряє сценарій."""

    reads_per_second: int


class StepDownRequest(BaseModel):
    """Тіло POST /api/admin/replication/stepdown: набір реплік (cfg, shard1…shard3)."""

    replica_set: str


class MigrationRequest(BaseModel):
    """Тіло POST /api/admin/migrations: план, «з нуля» чи лише звірка."""

    plan: str
    restart: bool = False
    verify_only: bool = False
    sample_size: int = 200


class ShardsRequest(BaseModel):
    """Тіло POST /api/admin/shards; допустимі значення 1–3 перевіряє сценарій."""

    shards: int


class DeferredRestoreRequest(BaseModel):
    """Тіло POST /api/admin/deferred/restore: ім'я файла з переліку вивантажених."""

    file: str


class RelocationRequest(BaseModel):
    """Тіло POST /api/admin/deferred/relocation: перерозподіляти записи
    недоступної зони між живими шардами чи відкладати їх."""

    enabled: bool


class LogLevelRequest(BaseModel):
    """Тіло POST /api/logs/level; порожній рівень — рівень із конфігурації."""

    logger: str
    level: str | None = None


class CredentialsRequest(BaseModel):
    """Тіло POST /api/auth/register і /api/auth/login; правила логіна й
    пароля перевіряє сценарій (відповідь 422)."""

    login: str
    password: str


class ReviewRequest(BaseModel):
    """Тіло відгуку: оцінка 1–5 і текст; межі перевіряє сценарій."""

    rating: int
    text: str = ""


class PurgeConditionsRequest(BaseModel):
    """Умови часткового видалення адміністратором (ті самі, що в tools/purge)."""

    kinds: list[str] = []
    origins: list[str] = []
    older_than: str | None = None
    zone: int | None = None
    tag: str | None = None
    ids: list[str] = []
    batch_size: int = 2000


#: Назва cookie сеансу браузера (HttpOnly, SameSite=Strict)
SESSION_COOKIE = "session"


def token_of(request: Request) -> str | None:
    """Токен сеансу: заголовок Authorization: Bearer (клієнти API, Locust) або
    cookie сеансу (браузер; EventSource надсилає cookie сам)."""
    header = request.headers.get("authorization") or ""
    if header[:7].lower() == "bearer ":
        return header[7:].strip() or None
    return request.cookies.get(SESSION_COOKIE) or None


class RouteRegistry:
    """Маршрути API, їхні контролери й вхідні порти (таблиця 4.15)."""

    ROUTES: tuple[tuple[str, str, str], ...] = (
        ("GET", "/api/search/{kind}", "SearchController → SearchUseCase"),
        ("GET", "/api/adventures/{adventure_id}", "CardController → GetAdventureCardUseCase"),
        ("GET", "/api/monsters/{monster_id}", "CardController → GetMonsterCardUseCase"),
        ("GET", "/api/characters/{character_id}", "CardController → GetCharacterCardUseCase"),
        ("GET", "/api/authors/{author_id}", "CardController → GetAuthorCardUseCase"),
        ("GET", "/api/adventures/{adventure_id}/similar", "CardController → GetRecommendationsUseCase"),
        ("GET", "/api/adventures/{adventure_id}/chain", "CardController → GetRecommendationsUseCase"),
        ("GET", "/api/statistics/{report}", "StatisticsController → GetPlayStatisticsUseCase"),
        ("GET", "/api/analytics/niches", "AnalyticsController → GetNicheAnalyticsUseCase"),
        ("GET", "/api/stats/stream", "StatsStream → GetLiveStatsUseCase"),
        ("GET", "/api/rate", "AdminController → ConfigureRateUseCase"),
        ("POST", "/api/rate", "AdminController → ConfigureRateUseCase (admin)"),
        ("GET", "/api/read-rate", "AdminController → ConfigureReadRateUseCase"),
        ("POST", "/api/read-rate", "AdminController → ConfigureReadRateUseCase (admin)"),
        ("GET", "/api/logs", "LogController → SearchLogsUseCase (admin)"),
        ("GET", "/api/logs/stream", "LogStream → TailLogsUseCase (admin)"),
        ("GET", "/api/logs/levels", "LogController → GetLogLevelsUseCase (admin)"),
        ("POST", "/api/logs/level", "LogController → ConfigureLogLevelUseCase (admin)"),
        ("POST", "/api/auth/register", "AuthController → RegisterUserUseCase"),
        ("POST", "/api/auth/login", "AuthController → LoginUseCase"),
        ("POST", "/api/auth/logout", "AuthController → LogoutUseCase"),
        ("GET", "/api/auth/me", "AuthController → AuthenticateUseCase"),
        ("GET", "/api/adventures/{adventure_id}/activity", "ActivityController → GetAdventureActivityUseCase"),
        ("POST", "/api/adventures/{adventure_id}/like", "ActivityController → LikeAdventureUseCase (user)"),
        ("DELETE", "/api/adventures/{adventure_id}/like", "ActivityController → LikeAdventureUseCase (user)"),
        ("POST", "/api/adventures/{adventure_id}/reviews", "ActivityController → ReviewAdventureUseCase (user)"),
        ("PATCH", "/api/adventures/{adventure_id}/reviews/me", "ActivityController → ReviewAdventureUseCase (user)"),
        ("DELETE", "/api/adventures/{adventure_id}/reviews/me", "ActivityController → ReviewAdventureUseCase (user)"),
        ("DELETE", "/api/adventures/{adventure_id}/reviews/{user_id}",
         "ActivityController → ReviewAdventureUseCase (admin)"),
        ("POST", "/api/adventures/{adventure_id}/download", "ActivityController → DownloadAdventureUseCase (user)"),
        ("DELETE", "/api/adventures/{adventure_id}", "AdminDataController → DeleteDataUseCase (admin)"),
        ("POST", "/api/admin/purge/plan", "AdminDataController → DeleteDataUseCase (admin)"),
        ("POST", "/api/admin/purge", "AdminDataController → DeleteDataUseCase (admin)"),
        ("GET", "/api/admin/shards", "ShardController → ConfigureShardLayoutUseCase (admin)"),
        ("POST", "/api/admin/shards", "ShardController → ConfigureShardLayoutUseCase (admin)"),
        ("GET", "/api/admin/deferred", "DeferredController → ManageDeferredUseCase (admin)"),
        ("POST", "/api/admin/deferred/dump", "DeferredController → ManageDeferredUseCase (admin)"),
        ("POST", "/api/admin/deferred/restore", "DeferredController → ManageDeferredUseCase (admin)"),
        ("POST", "/api/admin/deferred/clear", "DeferredController → ManageDeferredUseCase (admin)"),
        ("POST", "/api/admin/deferred/relocation", "DeferredController → ManageDeferredUseCase (admin)"),
        ("GET", "/api/system", "SystemController → GetSystemStateUseCase"),
        ("GET", "/api/health", "SystemController → GetSystemStateUseCase"),
        ("GET", "/api/health/live", "процес API відповідає (перевірка контейнера)"),
        ("POST", "/api/admin/replication/stepdown", "SystemController → ManageReplicationUseCase (admin)"),
        ("POST", "/api/admin/replication/promote", "SystemController → ManageReplicationUseCase (admin)"),
        ("GET", "/api/admin/migrations", "MigrationController → MigrateDataUseCase (admin)"),
        ("POST", "/api/admin/migrations", "MigrationController → MigrateDataUseCase (admin)"),
        ("GET", "/", "статичні файли"),
        ("GET", "/static/…", "статичні файли"),
    )

    def __init__(self) -> None:
        self._search: SearchController | None = None
        self._cards: CardController | None = None
        self._statistics: StatisticsController | None = None
        self._analytics: AnalyticsController | None = None
        self._admin: AdminController | None = None
        self._stream: StatsStream | None = None
        self._logs: LogController | None = None
        self._log_stream: LogStream | None = None
        self._auth: AuthController | None = None
        self._activity: ActivityController | None = None
        self._admin_data: AdminDataController | None = None
        self._shards: ShardController | None = None
        self._deferred: DeferredController | None = None
        self._system: SystemController | None = None
        self._migrations: MigrationController | None = None
        self._errors = ErrorTranslator()

    def bind(self, use_cases: Any) -> None:
        """Контролери над вхідними портами, складеними композиційним коренем."""
        self._search = SearchController(use_cases.search_adventures, use_cases.search_monsters,
                                        use_cases.search_encounters)
        self._cards = CardController(use_cases.adventure_card, use_cases.monster_card, use_cases.character_card,
                                     use_cases.author_card, use_cases.recommendations)
        self._statistics = StatisticsController(use_cases.play_statistics)
        self._analytics = AnalyticsController(use_cases.niche_analytics)
        self._admin = AdminController(use_cases.configure_rate, getattr(use_cases, "configure_read_rate", None))
        self._stream = StatsStream(use_cases.live_stats)
        self._logs = LogController(use_cases.search_logs, use_cases.log_levels, use_cases.configure_log_level)
        self._log_stream = LogStream(use_cases.tail_logs)
        self._auth = AuthController(use_cases.register, use_cases.login, use_cases.logout, use_cases.authenticate)
        self._activity = ActivityController(use_cases.adventure_activity, use_cases.like, use_cases.review,
                                            use_cases.download)
        self._admin_data = AdminDataController(use_cases.delete_data)
        self._shards = ShardController(use_cases.configure_shards)
        self._deferred = DeferredController(getattr(use_cases, "manage_deferred", None))
        self._system = SystemController(use_cases.system_state, use_cases.replication)
        self._migrations = MigrationController(use_cases.migrate_data)

    def register(self, app: FastAPI, data_dir: Path | None = None) -> None:
        """Маршрути таблиці 4.15, статичні файли та переклад помилок.

        Списки вручну (світи, системи, псевдоніми тегів) віддаються як
        статичні файли /static/data/… — з них інтерфейс будує фільтри.
        """
        registry = self
        app.add_middleware(ErrorResponseMiddleware, translator=self._errors)

        @app.get("/api/search/{kind}")
        async def search(
            kind: Literal["adventures", "monsters", "encounters"],
            q: str = "",
            sort: Literal["relevance", "rating", "reviews", "year", "duration", "duration_desc", "likes",
                          "downloads"] = "relevance",
            page: int = Query(1, ge=1),
            level: int | None = Query(None, ge=1, le=20),
            players: int | None = Query(None, ge=1, le=12),
            system: str | None = None,
            difficulty: int | None = Query(None, ge=1, le=5),
            tags: list[str] = Query([]),
            setting_id: str | None = None,
            is_free: bool | None = None,
            max_duration_hours: float | None = Query(None, gt=0),
            min_duration_hours: float | None = Query(None, gt=0),
            publication_language: str | None = None,
            year_from: int | None = None,
            year_to: int | None = None,
            challenge_min: float | None = Query(None, ge=0),
            challenge_max: float | None = Query(None, ge=0),
            party_level: int | None = Query(None, ge=1, le=20),
            creature_type: str | None = None,
            environment: str | None = None,
            command: str | None = None,
            min_rounds: int | None = Query(None, ge=0),
            max_rounds: int | None = Query(None, ge=0),
            exclude_abandoned: bool = True,
        ) -> dict:
            params = {
                "q": q, "sort": sort, "page": page, "level": level, "players": players, "system": system,
                "difficulty": difficulty, "tags": tags, "setting_id": setting_id, "is_free": is_free,
                "max_duration_hours": max_duration_hours, "min_duration_hours": min_duration_hours,
                "publication_language": publication_language,
                "year_from": year_from, "year_to": year_to, "challenge_min": challenge_min,
                "challenge_max": challenge_max, "party_level": party_level, "creature_type": creature_type,
                "environment": environment, "command": command, "min_rounds": min_rounds,
                "max_rounds": max_rounds, "exclude_abandoned": exclude_abandoned,
            }
            return await registry._search.search(kind, params)

        @app.get("/api/adventures/{adventure_id}")
        async def adventure_card(adventure_id: str) -> dict:
            return await registry._cards.adventure(adventure_id)

        @app.get("/api/adventures/{adventure_id}/similar")
        async def similar(adventure_id: str, limit: int = Query(10, ge=1, le=50)) -> list:
            return await registry._cards.similar(adventure_id, limit)

        @app.get("/api/adventures/{adventure_id}/chain")
        async def chain(
            adventure_id: str,
            level_from: int = Query(1, ge=1, le=20),
            level_to: int = Query(10, ge=1, le=20),
        ) -> list:
            return await registry._cards.campaign(
                {"adventure_id": adventure_id, "level_from": level_from, "level_to": level_to})

        @app.get("/api/monsters/{monster_id}")
        async def monster_card(monster_id: str) -> dict:
            return await registry._cards.monster(monster_id)

        @app.get("/api/characters/{character_id}")
        async def character_card(character_id: str) -> dict:
            return await registry._cards.character(character_id)

        @app.get("/api/authors/{author_id}")
        async def author_card(author_id: str) -> dict:
            return await registry._cards.author(author_id)

        @app.get("/api/statistics/{report}")
        async def statistics(
            report: Literal["monsters", "spells", "party", "combat"],
            char_class: str | None = None,
            level: int | None = Query(None, ge=1, le=20),
            limit: int = Query(10, ge=1, le=100),
        ) -> dict:
            return await registry._statistics.play_stats(
                {"report": report, "char_class": char_class, "level": level, "limit": limit})

        @app.get("/api/analytics/niches")
        async def niche_analytics(
            dimension: Literal["tag", "system", "setting", "tier", "year"] = "tag",
            scope: Literal["all", "collected", "generated"] = "all",
            order: Literal["count", "rating"] = "count",
            limit: int = Query(20, ge=1, le=100),
            refresh: bool = False,
            engine: Literal["mapreduce", "columnar"] = "mapreduce",
        ) -> dict:
            return await registry._analytics.niches(
                {"dimension": dimension, "scope": scope, "order": order, "limit": limit, "refresh": refresh,
                 "engine": engine})

        @app.get("/api/stats/stream")
        async def stats_stream() -> StreamingResponse:
            return StreamingResponse(
                registry._stream.events(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

        @app.get("/api/rate")
        async def get_rate() -> dict:
            return await registry._admin.get_rate()

        @app.post("/api/rate")
        async def set_rate(body: RateRequest, request: Request) -> dict:
            await registry._auth.require(token_of(request), "configure")
            return await registry._admin.set_rate(body.model_dump())

        @app.get("/api/read-rate")
        async def get_read_rate() -> dict:
            return await registry._admin.get_read_rate()

        @app.post("/api/read-rate")
        async def set_read_rate(body: ReadRateRequest, request: Request) -> dict:
            await registry._auth.require(token_of(request), "configure")
            return await registry._admin.set_read_rate(body.model_dump())

        @app.get("/api/logs")
        async def search_logs(
            request: Request,
            level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "DEBUG",
            logger: str | None = None,
            process: str | None = None,
            q: str | None = None,
            since: datetime | None = None,
            before: str | None = None,
            limit: int = Query(200, ge=1, le=500),
        ) -> dict:
            await registry._auth.require(token_of(request), "view_journal")
            return await registry._logs.search({"level": level, "logger": logger, "process": process, "q": q,
                                                "since": since, "before": before, "limit": limit})

        @app.get("/api/logs/stream")
        async def log_stream(
            request: Request,
            level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "DEBUG",
            logger: str | None = None,
            process: str | None = None,
            q: str | None = None,
        ) -> StreamingResponse:
            await registry._auth.require(token_of(request), "view_journal")
            query = log_query({"level": level, "logger": logger, "process": process, "q": q})
            query.validate()
            return StreamingResponse(
                registry._log_stream.events(query),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

        @app.get("/api/logs/levels")
        async def log_levels(request: Request) -> dict:
            await registry._auth.require(token_of(request), "view_journal")
            return await registry._logs.levels()

        @app.post("/api/logs/level")
        async def set_log_level(body: LogLevelRequest, request: Request) -> dict:
            await registry._auth.require(token_of(request), "configure")
            return await registry._logs.set_level(body.model_dump())

        # --- користувачі й дії користувачів (блок K) ---

        @app.post("/api/auth/register", status_code=201)
        async def register(body: CredentialsRequest) -> dict:
            return await registry._auth.register(body.model_dump())

        @app.post("/api/auth/login")
        async def login(body: CredentialsRequest, request: Request) -> JSONResponse:
            """Сеанс — у cookie HttpOnly (браузер; скрипти сторінки токена не
            бачать) і в тілі відповіді (клієнти API передають його в заголовку
            Authorization: Bearer). SameSite=Strict: браузер не надсилає cookie
            із запитами з чужих сайтів (захист від підробки запитів)."""
            session = await registry._auth.login(body.model_dump())
            response = JSONResponse({"user": dto_to_dict(session.user), "token": session.token,
                                     "expires_in": session.expires_in})
            response.set_cookie(SESSION_COOKIE, session.token, max_age=session.expires_in, httponly=True,
                                samesite="strict", secure=request.url.scheme == "https", path="/")
            return response

        @app.post("/api/auth/logout")
        async def logout(request: Request) -> JSONResponse:
            await registry._auth.logout(token_of(request))
            response = JSONResponse({"user": None})
            response.delete_cookie(SESSION_COOKIE, path="/")
            return response

        @app.get("/api/auth/me")
        async def me(request: Request) -> dict:
            return await registry._auth.me(token_of(request))

        async def actor(request: Request):
            return await registry._auth.principal(token_of(request))

        @app.get("/api/adventures/{adventure_id}/activity")
        async def adventure_activity(adventure_id: str, request: Request) -> dict:
            return await registry._activity.activity(adventure_id, await actor(request))

        @app.post("/api/adventures/{adventure_id}/like")
        async def like(adventure_id: str, request: Request) -> dict:
            return await registry._activity.like(adventure_id, await actor(request))

        @app.delete("/api/adventures/{adventure_id}/like")
        async def unlike(adventure_id: str, request: Request) -> dict:
            return await registry._activity.unlike(adventure_id, await actor(request))

        @app.post("/api/adventures/{adventure_id}/reviews", status_code=201)
        async def create_review(adventure_id: str, body: ReviewRequest, request: Request) -> dict:
            return await registry._activity.create_review(adventure_id, body.model_dump(), await actor(request))

        @app.patch("/api/adventures/{adventure_id}/reviews/me")
        async def edit_review(adventure_id: str, body: ReviewRequest, request: Request) -> dict:
            return await registry._activity.edit_review(adventure_id, body.model_dump(), await actor(request))

        @app.delete("/api/adventures/{adventure_id}/reviews/me")
        async def remove_own_review(adventure_id: str, request: Request) -> dict:
            return await registry._activity.remove_review(adventure_id, None, await actor(request))

        @app.delete("/api/adventures/{adventure_id}/reviews/{user_id}")
        async def remove_review(adventure_id: str, user_id: str, request: Request) -> dict:
            return await registry._activity.remove_review(adventure_id, user_id, await actor(request))

        @app.post("/api/adventures/{adventure_id}/download")
        async def download(adventure_id: str, request: Request) -> dict:
            return await registry._activity.download(adventure_id, await actor(request))

        @app.delete("/api/adventures/{adventure_id}")
        async def delete_adventure(adventure_id: str, request: Request) -> dict:
            return await registry._admin_data.delete_adventure(adventure_id, await actor(request))

        @app.post("/api/admin/purge/plan")
        async def purge_plan(body: PurgeConditionsRequest, request: Request) -> dict:
            return await registry._admin_data.plan(body.model_dump(), await actor(request))

        @app.post("/api/admin/purge")
        async def purge(body: PurgeConditionsRequest, request: Request) -> dict:
            return await registry._admin_data.execute(body.model_dump(), await actor(request))

        @app.get("/api/admin/shards")
        async def get_shards(request: Request) -> dict:
            return await registry._shards.layout(await actor(request))

        @app.post("/api/admin/shards")
        async def set_shards(body: ShardsRequest, request: Request) -> dict:
            return await registry._shards.assign(body.model_dump(), await actor(request))

        @app.get("/api/admin/deferred")
        async def deferred_state(request: Request) -> dict:
            return await registry._deferred.state(await actor(request))

        @app.post("/api/admin/deferred/dump")
        async def deferred_dump(request: Request) -> dict:
            return await registry._deferred.dump(await actor(request))

        @app.post("/api/admin/deferred/restore")
        async def deferred_restore(body: DeferredRestoreRequest, request: Request) -> dict:
            return await registry._deferred.restore(body.model_dump(), await actor(request))

        @app.post("/api/admin/deferred/clear")
        async def deferred_clear(request: Request) -> dict:
            return await registry._deferred.clear(await actor(request))

        @app.post("/api/admin/deferred/relocation")
        async def deferred_relocation(body: RelocationRequest, request: Request) -> dict:
            return await registry._deferred.relocation(body.model_dump(), await actor(request))

        # --- стан системи, реплікація, міграції (етапи 16, 21) ---

        @app.get("/api/system")
        async def system_state() -> dict:
            return await registry._system.state()

        @app.get("/api/health")
        async def health() -> JSONResponse:
            status, body = await registry._system.health()
            return JSONResponse(body, status_code=status)

        @app.get("/api/health/live", include_in_schema=False)
        async def health_live() -> dict:
            return {"status": "ok"}

        @app.post("/api/admin/replication/stepdown")
        async def step_down(body: StepDownRequest, request: Request) -> dict:
            return await registry._system.step_down(body.model_dump(), await actor(request))

        @app.post("/api/admin/replication/promote")
        async def promote(request: Request) -> dict:
            return await registry._system.promote(await actor(request))

        @app.get("/api/admin/migrations")
        async def migrations(request: Request) -> dict:
            await registry._auth.require(token_of(request), "configure")
            return await registry._migrations.status()

        @app.post("/api/admin/migrations", status_code=202)
        async def start_migration(body: MigrationRequest, request: Request) -> dict:
            await registry._auth.require(token_of(request), "configure")
            return await registry._migrations.start(body.model_dump())

        @app.get("/", include_in_schema=False)
        async def index() -> FileResponse:
            return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})

        if data_dir is not None:
            app.mount("/static/data", revalidated(StaticFiles(directory=data_dir)), name="data")
        app.mount("/static", revalidated(StaticFiles(directory=STATIC_DIR)), name="static")
