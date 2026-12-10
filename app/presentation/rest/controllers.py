"""Ведучі адаптери: контролери HTTP.

Залежать від вхідних портів, а не від конкретних обробників.
Єдина задача — переклад між транспортом і DTO: перевірені фреймворком
параметри запиту стають об'єктами передачі даних сценаріїв, результати —
JSON-сумісними словниками.
"""

from __future__ import annotations

import logging
from typing import Any

from app.application.dto import (
    CampaignQueryDTO,
    CredentialsDTO,
    LogLevelSettingDTO,
    LogQueryDTO,
    NicheQueryDTO,
    PlayStatisticsQueryDTO,
    PrincipalDTO,
    PurgeRequestDTO,
    RateSettingDTO,
    ReviewRequestDTO,
    SearchQueryDTO,
    SessionDTO,
    dto_to_dict,
    purge_criteria_from_request,
)
from app.application.ports import (
    AuthenticateUseCase,
    ConfigureLogLevelUseCase,
    ConfigureRateUseCase,
    ConfigureShardLayoutUseCase,
    DeleteDataUseCase,
    DownloadAdventureUseCase,
    GetAdventureActivityUseCase,
    GetAdventureCardUseCase,
    GetAuthorCardUseCase,
    GetCharacterCardUseCase,
    GetLogLevelsUseCase,
    GetMonsterCardUseCase,
    GetNicheAnalyticsUseCase,
    GetPlayStatisticsUseCase,
    GetRecommendationsUseCase,
    LikeAdventureUseCase,
    LoginUseCase,
    LogoutUseCase,
    RegisterUserUseCase,
    ReviewAdventureUseCase,
    SearchLogsUseCase,
    SearchUseCase,
)
log = logging.getLogger("api")


class SearchController:
    """`GET /api/search/{kind}`, kind — adventures, monsters або encounters.

    Три екземпляри одного порту `SearchUseCase` — по одному на вид пошуку.
    """

    def __init__(
        self,
        adventures: SearchUseCase,
        monsters: SearchUseCase,
        encounters: SearchUseCase,
    ) -> None:
        self._adventures = adventures
        self._monsters = monsters
        self._encounters = encounters

    async def search(self, kind: str, params: dict[str, Any]) -> dict[str, Any]:
        """Невідомий вид пошуку відхиляє SearchQueryDTO.from_request (відповідь 422)."""
        query = SearchQueryDTO.from_request({**params, "kind": kind})
        use_case = {"adventures": self._adventures, "monsters": self._monsters, "encounters": self._encounters}[kind]
        return dto_to_dict(await use_case.handle(query))

    async def search_adventures(self, params: dict[str, Any]) -> dict[str, Any]:
        return await self.search("adventures", params)

    async def search_monsters(self, params: dict[str, Any]) -> dict[str, Any]:
        return await self.search("monsters", params)

    async def search_encounters(self, params: dict[str, Any]) -> dict[str, Any]:
        return await self.search("encounters", params)


class CardController:
    """Картки й навігація: пригода, монстр, персонаж, автор, схожі, ланцюжок кампанії."""

    def __init__(
        self,
        adventure_card: GetAdventureCardUseCase,
        monster_card: GetMonsterCardUseCase,
        character_card: GetCharacterCardUseCase,
        author_card: GetAuthorCardUseCase,
        recommendations: GetRecommendationsUseCase,
    ) -> None:
        self._adventure_card = adventure_card
        self._monster_card = monster_card
        self._character_card = character_card
        self._author_card = author_card
        self._recommendations = recommendations

    async def adventure(self, adventure_id: str) -> dict[str, Any]:
        return dto_to_dict(await self._adventure_card.handle(adventure_id))

    async def monster(self, monster_id: str) -> dict[str, Any]:
        return dto_to_dict(await self._monster_card.handle(monster_id))

    async def character(self, character_id: str) -> dict[str, Any]:
        return dto_to_dict(await self._character_card.handle(character_id))

    async def author(self, author_id: str) -> dict[str, Any]:
        return dto_to_dict(await self._author_card.handle(author_id))

    async def similar(self, adventure_id: str, limit: int = 10) -> list[dict[str, Any]]:
        return dto_to_dict(await self._recommendations.handle(adventure_id, limit))

    async def campaign(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        query = CampaignQueryDTO(
            adventure_id=params.get("adventure_id"),
            setting_id=params.get("setting_id"),
            level_from=int(params.get("level_from") or 1),
            level_to=int(params.get("level_to") or 10),
        )
        return dto_to_dict(await self._recommendations.campaign_chain(query))


class StatisticsController:
    """`GET /api/statistics/{report}` — статистика реальної гри."""

    def __init__(self, play_statistics: GetPlayStatisticsUseCase) -> None:
        self._play_statistics = play_statistics

    async def play_stats(self, params: dict[str, Any]) -> dict[str, Any]:
        query = PlayStatisticsQueryDTO(
            report=params.get("report", "monsters"),
            char_class=params.get("char_class") or None,
            level=int(params["level"]) if params.get("level") not in (None, "") else None,
            limit=int(params.get("limit") or 10),
        )
        return dto_to_dict(await self._play_statistics.handle(query))


class AnalyticsController:
    """`GET /api/analytics/niches` — аналітика ніш каталогу (група 11)."""

    def __init__(self, niche_analytics: GetNicheAnalyticsUseCase) -> None:
        self._niche_analytics = niche_analytics

    async def niches(self, params: dict[str, Any]) -> dict[str, Any]:
        """Значення вимірів перевіряє сценарій (відповідь 422)."""
        query = NicheQueryDTO(
            dimension=str(params.get("dimension") or "tag"),
            scope=str(params.get("scope") or "all"),
            order=str(params.get("order") or "count"),
            limit=int(params.get("limit") or 20),
            refresh=bool(params.get("refresh")),
        )
        return dto_to_dict(await self._niche_analytics.handle(query))


class AdminController:
    """`GET/POST /api/rate` — керування швидкістю зі слайдера інтерфейсу."""

    def __init__(self, configure_rate: ConfigureRateUseCase) -> None:
        self._configure_rate = configure_rate

    async def set_rate(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Тип значення перевіряє фреймворк, діапазон 10–5000 — сценарій."""
        setting = RateSettingDTO(documents_per_second=int(payload["documents_per_second"]))
        return dto_to_dict(await self._configure_rate.handle(setting))

    async def get_rate(self) -> dict[str, Any]:
        return dto_to_dict(await self._configure_rate.current())


class LogController:
    """`GET /api/logs`, `GET /api/logs/levels`, `POST /api/logs/level` —
    сервісне вікно «Журнал» (п. 4.10)."""

    def __init__(self, search_logs: SearchLogsUseCase, log_levels: GetLogLevelsUseCase,
                 configure_log_level: ConfigureLogLevelUseCase) -> None:
        self._search_logs = search_logs
        self._log_levels = log_levels
        self._configure_log_level = configure_log_level

    async def search(self, params: dict[str, Any]) -> dict[str, Any]:
        return dto_to_dict(await self._search_logs.handle(log_query(params)))

    async def levels(self) -> dict[str, Any]:
        return dto_to_dict(await self._log_levels.handle())

    async def set_level(self, payload: dict[str, Any]) -> dict[str, Any]:
        setting = LogLevelSettingDTO(logger=str(payload.get("logger") or ""), level=payload.get("level") or None)
        return dto_to_dict(await self._configure_log_level.handle(setting))


class AuthController:
    """`/api/auth/*` — реєстрація, вхід, вихід, поточний користувач (блок K);
    перевірка права на дію для решти контролерів."""

    def __init__(self, register: RegisterUserUseCase, login: LoginUseCase, logout: LogoutUseCase,
                 authenticate: AuthenticateUseCase) -> None:
        self._register = register
        self._login = login
        self._logout = logout
        self._authenticate = authenticate

    @staticmethod
    def _credentials(payload: dict[str, Any]) -> CredentialsDTO:
        return CredentialsDTO(login=str(payload.get("login") or ""), password=str(payload.get("password") or ""))

    async def register(self, payload: dict[str, Any]) -> dict[str, Any]:
        return {"user": dto_to_dict(await self._register.handle(self._credentials(payload)))}

    async def login(self, payload: dict[str, Any]) -> SessionDTO:
        return await self._login.handle(self._credentials(payload))

    async def logout(self, token: str | None) -> None:
        if token:
            await self._logout.handle(token)

    async def principal(self, token: str | None) -> PrincipalDTO | None:
        return await self._authenticate.handle(token)

    async def require(self, token: str | None, permission: str) -> PrincipalDTO:
        """Користувач із правом на дію (назва права — з матриці ролей: like,
        review, download, moderate_reviews, delete_data, configure, view_journal)."""
        return await self._authenticate.require(token, permission)

    async def me(self, token: str | None) -> dict[str, Any]:
        principal = await self.principal(token)
        return {"user": dto_to_dict(principal) if principal is not None else None}


class ActivityController:
    """Дії користувачів над пригодою: лайк, відгук, завантаження, активність картки."""

    def __init__(self, activity: GetAdventureActivityUseCase, like: LikeAdventureUseCase,
                 review: ReviewAdventureUseCase, download: DownloadAdventureUseCase) -> None:
        self._activity = activity
        self._like = like
        self._review = review
        self._download = download

    async def activity(self, adventure_id: str, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._activity.handle(adventure_id, actor))

    async def like(self, adventure_id: str, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._like.like(adventure_id, actor))

    async def unlike(self, adventure_id: str, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._like.unlike(adventure_id, actor))

    @staticmethod
    def _review_request(payload: dict[str, Any]) -> ReviewRequestDTO:
        return ReviewRequestDTO(rating=payload.get("rating"), text=str(payload.get("text") or ""))

    async def create_review(self, adventure_id: str, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict:
        return dto_to_dict(await self._review.create(adventure_id, self._review_request(payload), actor))

    async def edit_review(self, adventure_id: str, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict:
        return dto_to_dict(await self._review.edit(adventure_id, self._review_request(payload), actor))

    async def remove_review(self, adventure_id: str, user_id: str | None, actor: PrincipalDTO | None) -> dict:
        return dto_to_dict(await self._review.remove(adventure_id, user_id, actor))

    async def download(self, adventure_id: str, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._download.handle(adventure_id, actor))


class AdminDataController:
    """Часткове видалення даних адміністратором (блок K): план, виконання за
    умовами, видалення пригоди з усіма її слідами."""

    def __init__(self, delete_data: DeleteDataUseCase) -> None:
        self._delete_data = delete_data

    @staticmethod
    def _request(payload: dict[str, Any]) -> PurgeRequestDTO:
        return PurgeRequestDTO(purge_criteria_from_request(payload), batch_size=int(payload.get("batch_size") or 2000))

    async def plan(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._delete_data.plan(self._request(payload), actor))

    async def execute(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._delete_data.execute(self._request(payload), actor))

    async def delete_adventure(self, adventure_id: str, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._delete_data.delete_adventure(adventure_id, actor))


class ShardController:
    """`GET/POST /api/admin/shards` — куди кластер складає дані: розміщення за
    шардами й зміна кількості шардів, що тримають дані (етап E, адміністратор)."""

    def __init__(self, configure_shards: ConfigureShardLayoutUseCase) -> None:
        self._configure_shards = configure_shards

    async def layout(self, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._configure_shards.current(actor))

    async def assign(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._configure_shards.handle(int(payload["shards"]), actor))


def log_query(params: dict[str, Any]) -> LogQueryDTO:
    """Параметри запиту журналу → LogQueryDTO; рівень і межу перевіряє сценарій."""
    return LogQueryDTO(
        level=str(params.get("level") or "DEBUG").upper(),
        logger=params.get("logger") or None,
        process=params.get("process") or None,
        text=params.get("q") or None,
        since=params.get("since"),
        before=params.get("before") or None,
        limit=int(params.get("limit") or 200),
    )


class ErrorTranslator:
    """Переклад доменних помилок у коди відповіді.

    Домен не знає про HTTP, тому відображення живе тут.
    """

    MAPPING: dict[str, int] = {
        "AuthenticationRequired": 401,
        "AccessDenied": 403,
        "EntityNotFound": 404,
        "Conflict": 409,
        "ValidationError": 422,
        "UnknownVocabularyTerm": 422,
        "TooManyAttempts": 429,
        "DomainError": 500,
        "StorageUnavailable": 503,
        "ConnectionError": 503,
    }

    def to_response(self, error: Exception) -> tuple[int, dict[str, Any]]:
        """Код за найближчим відомим класом помилки в ієрархії; невідома
        помилка — 500 і запис рівня ERROR (таблиця 4.17). Недоступне
        сховище чи його розділ — 503 і попередження: це стан середовища,
        а не помилка коду (п. 4.4)."""
        for cls in type(error).__mro__:
            if cls.__name__ in self.MAPPING:
                status = self.MAPPING[cls.__name__]
                break
        else:
            status = 500
        body: dict[str, Any] = {"error": type(error).__name__, "detail": str(error)}
        reasons = getattr(error, "reasons", None)
        if reasons:
            body["reasons"] = list(reasons)
        partitions = getattr(error, "partitions", None)
        if partitions:
            body["partitions"] = list(partitions)
        retry_after = getattr(error, "retry_after_seconds", None)
        if retry_after:
            body["retry_after"] = int(retry_after)
        if status == 503:
            log.warning("сховище недоступне: %s", error)
        elif status >= 500:
            log.error("необроблений виняток у сценарії: %s: %s", type(error).__name__, error, exc_info=error)
        return status, body
