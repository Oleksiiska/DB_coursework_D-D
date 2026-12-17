"""Ведучі адаптери: контролери HTTP.

Залежать від вхідних портів, а не від конкретних обробників.
Єдина задача — переклад між транспортом і DTO: перевірені фреймворком
параметри запиту стають об'єктами передачі даних сценаріїв, результати —
JSON-сумісними словниками.
"""

from __future__ import annotations

import logging
import socket
from typing import Any

from app.application.dto import (
    CampaignQueryDTO,
    CredentialsDTO,
    LogLevelSettingDTO,
    LogQueryDTO,
    MigrationRequestDTO,
    NicheQueryDTO,
    PlayStatisticsQueryDTO,
    PrincipalDTO,
    PurgeRequestDTO,
    RateSettingDTO,
    ReadRateSettingDTO,
    ReviewRequestDTO,
    SearchQueryDTO,
    SessionDTO,
    dto_to_dict,
    purge_criteria_from_request,
)
from app.application.ports import (
    AuthenticateUseCase,
    GetSystemStateUseCase,
    ManageReplicationUseCase,
    MigrateDataUseCase,
    ConfigureLogLevelUseCase,
    ConfigureRateUseCase,
    ConfigureReadRateUseCase,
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
    ManageDeferredUseCase,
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
            engine=str(params.get("engine") or "mapreduce"),
        )
        return dto_to_dict(await self._niche_analytics.handle(query))


class AdminController:
    """`GET/POST /api/rate` і `GET/POST /api/read-rate` — керування швидкістю
    запису (генератор і його регулятор) і фонового читання зі слайдерів інтерфейсу."""

    def __init__(self, configure_rate: ConfigureRateUseCase,
                 configure_read_rate: ConfigureReadRateUseCase | None = None) -> None:
        self._configure_rate = configure_rate
        self._configure_read_rate = configure_read_rate

    async def set_rate(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Тип значення перевіряє фреймворк, діапазон 10–5000 — сценарій."""
        adaptive = payload.get("adaptive")
        setting = RateSettingDTO(documents_per_second=int(payload["documents_per_second"]),
                                 adaptive=None if adaptive is None else bool(adaptive))
        return dto_to_dict(await self._configure_rate.handle(setting))

    async def get_rate(self) -> dict[str, Any]:
        return dto_to_dict(await self._configure_rate.current())

    async def set_read_rate(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Діапазон 0–2000 запитів за секунду перевіряє сценарій."""
        setting = ReadRateSettingDTO(reads_per_second=int(payload["reads_per_second"]))
        return dto_to_dict(await self._read_rate().handle(setting))

    async def get_read_rate(self) -> dict[str, Any]:
        return dto_to_dict(await self._read_rate().current())

    def _read_rate(self) -> ConfigureReadRateUseCase:
        if self._configure_read_rate is None:
            raise ConnectionError("фонове читання не налаштоване в цьому процесі")
        return self._configure_read_rate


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


class DeferredController:
    """`GET /api/admin/deferred`, `POST /api/admin/deferred/dump`, `…/restore`,
    `…/clear`, `…/relocation` — відкладені частини, коли їх забагато: стан,
    вивантаження на диск, повернення з диска, очищення й перерозподіл записів
    недоступної зони між живими шардами (п. 4.4, адміністратор)."""

    def __init__(self, manage_deferred: ManageDeferredUseCase | None) -> None:
        self._manage_deferred = manage_deferred

    def _use_case(self) -> ManageDeferredUseCase:
        if self._manage_deferred is None:
            raise ConnectionError("дії з відкладеним не налаштовані в цьому процесі")
        return self._manage_deferred

    async def state(self, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._use_case().state(actor))

    async def dump(self, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._use_case().dump(actor))

    async def restore(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._use_case().restore(str(payload["file"]), actor))

    async def clear(self, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._use_case().clear(actor))

    async def relocation(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._use_case().relocation(bool(payload["enabled"]), actor))


class SystemController:
    """`GET /api/system`, `/api/health` — стан вузлів і процесів (етап 21);
    `POST /api/admin/replication/…` — перевибори й підвищення standby."""

    def __init__(self, system_state: GetSystemStateUseCase, replication: ManageReplicationUseCase) -> None:
        self._system_state = system_state
        self._replication = replication

    async def state(self) -> dict[str, Any]:
        return dto_to_dict(await self._system_state.handle())

    async def health(self) -> tuple[int, dict[str, Any]]:
        """Зведення для перевірок і засобу навчальних відмов: 200 — система
        працює (зокрема з деградацією), 503 — недоступне те, без чого вона не працює."""
        state = await self._system_state.handle()
        body = {"status": state.status, "taken_at": state.taken_at.isoformat(), "problems": state.problems}
        return (503 if state.status == "down" else 200), body

    async def step_down(self, payload: dict[str, Any], actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._replication.step_down(str(payload["replica_set"]), actor))

    async def promote(self, actor: PrincipalDTO | None) -> dict[str, Any]:
        return dto_to_dict(await self._replication.promote(actor))


class MigrationController:
    """`GET/POST /api/admin/migrations` — версії схем і перенесення даних між
    СУБД (етап 16, адміністратор). Перенесення триває у фоні процесу API, його
    хід видно в стані (місця зупинки оновлюються після кожного пакета)."""

    def __init__(self, migrate: MigrateDataUseCase) -> None:
        self._migrate = migrate
        self._running: Any = None
        self._last: dict[str, Any] | None = None

    async def status(self) -> dict[str, Any]:
        status = dto_to_dict(await self._migrate.status())
        status["running"] = self._running is not None and not self._running.done()
        status["last"] = self._last
        return status

    async def start(self, payload: dict[str, Any]) -> dict[str, Any]:
        import asyncio

        request = MigrationRequestDTO(
            plan=str(payload.get("plan") or ""), restart=bool(payload.get("restart")),
            verify=True, copy=not bool(payload.get("verify_only")),
            sample_size=int(payload.get("sample_size") or 200))
        request.validate()
        if self._running is not None and not self._running.done():
            return {"started": False, "plan": request.plan, "message": "перенесення вже триває — дочекайтеся завершення"}

        async def run() -> None:
            try:
                self._last = dto_to_dict(await self._migrate.handle(request))
            except Exception as error:  # noqa: BLE001 — результат показує стан
                self._last = {"plan": request.plan, "error": f"{type(error).__name__}: {error}"}

        self._last = None
        self._running = asyncio.create_task(run())
        return {"started": True, "plan": request.plan}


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
    """Переклад доменних помилок у коди відповіді й у слова для читача.

    Домен не знає про HTTP, тому відображення живе тут. Окрім коду й технічних
    полів (`error`, `detail` — для журналу й засобів), тіло відповіді несе
    `message`: що сталося, сказане словами для людини, без кодів і назв винятків.
    Сторінка показує саме його.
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
        "ResourceExhausted": 503,
        "ConnectionError": 503,
    }

    #: Класи помилок цих бібліотек за назвою можуть збігатися з доменними (ValidationError моделі pydantic)
    #: і не відображаються: це помилка даних на боці сервера, а не запиту
    FOREIGN_MODULES: tuple[str, ...] = ("pydantic",)

    #: Збій з'єднання драйвера сховища, який сценарій не переклав у StorageUnavailable,
    #: — теж стан середовища (503), а не помилка коду (500): сховище не відповідає
    STORAGE_MODULES: tuple[str, ...] = ("pymongo", "motor", "neo4j", "elastic_transport", "elasticsearch", "redis",
                                        "asyncpg", "sqlalchemy", "httpx", "httpcore")
    CONNECTION_ERRORS: frozenset[str] = frozenset({
        "ServiceUnavailable", "SessionExpired", "ConnectionFailure", "AutoReconnect", "ServerSelectionTimeoutError",
        "NetworkTimeout", "ExecutionTimeout", "WaitQueueTimeoutError", "ConnectionError", "ConnectionTimeout",
        "ConnectError", "ConnectTimeout", "ReadTimeout", "PoolTimeout", "TimeoutError", "OperationalError",
        "InterfaceError", "CannotConnectNowError", "ConnectionDoesNotExistError",
    })

    #: Що читач бачить замість коду відповіді — за сховищем, яке не відповідає
    STORAGE_MESSAGES: dict[str, str] = {
        "graph": "Графове сховище зараз не відповідає, тож рекомендації й зв'язки тимчасово недоступні. "
                 "Решта сайту працює; спробуйте за хвилину.",
        "search": "Пошуковий індекс зараз не відповідає, тож пошук тимчасово недоступний. "
                  "Картки пригод відкриваються за посиланнями; спробуйте за хвилину.",
        "redis": "Сервіс черги й сеансів зараз не відповідає: вхід і дії користувача тимчасово недоступні, "
                 "а нові документи чекають. Спробуйте за хвилину.",
        "postgres": "Сховище облікових записів зараз не відповідає: вхід, лайки й відгуки тимчасово недоступні. "
                    "Каталог і пошук працюють.",
        "clickhouse": "Стовпцеве сховище аналітики зараз не відповідає. Той самий звіт можна порахувати "
                      "через MapReduce на шардах.",
        "primary": "Довідники (автори, теги, монстри, персонажі) зараз недоступні: первинний шард бази не відповідає. "
                   "Дані не втрачено — вони з'являться, щойно шард повернеться.",
        "zone": "Частина каталогу зараз недоступна: шард {zones} не відповідає. Дані не втрачено — "
                "вони з'являться, щойно шард повернеться; решта каталогу працює.",
        "mongo": "Документне сховище зараз не відповідає. Спробуйте за хвилину.",
        "disk": "Тека на диску зараз недоступна (немає місця чи доступу), тож дію не виконано.",
        "": "Сховище зараз не відповідає, тож дію не виконано. Спробуйте за хвилину.",
    }
    #: Решта кодів — коротко й без технічних подробиць
    STATUS_MESSAGES: dict[int, str] = {
        401: "Потрібно увійти.",
        403: "Для цієї дії бракує прав.",
        404: "Такого запису немає.",
        409: "Дія суперечить поточному стану.",
        422: "Перевірте введені дані.",
        429: "Забагато спроб — зачекайте трохи й повторіть.",
        500: "Сталася внутрішня помилка. Її записано в журнал; спробуйте ще раз.",
    }

    def to_response(self, error: Exception) -> tuple[int, dict[str, Any]]:
        """Код за найближчим відомим класом помилки в ієрархії; невідома
        помилка — 500 і запис рівня ERROR (таблиця 4.17). Недоступне
        сховище чи його розділ — 503 і попередження: це стан середовища,
        а не помилка коду (п. 4.4); так само й збій з'єднання драйвера
        сховища, якого сценарій не переклав. Клас збігається за назвою лише з
        власних модулів і стандартної бібліотеки: збережений документ, що
        не проходить модель читання (ValidationError pydantic), — невідома
        помилка, а не 422, і потрапляє в журнал."""
        for cls in type(error).__mro__:
            if cls.__name__ in self.MAPPING and not cls.__module__.startswith(self.FOREIGN_MODULES):
                status = self.MAPPING[cls.__name__]
                break
        else:
            status = 503 if self.is_storage_disconnect(error) else 500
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
        body["message"] = self.message(status, error)
        if status == 503:
            log.warning("%s: %s", "ресурс на межі" if type(error).__name__ == "ResourceExhausted"
                        else "сховище недоступне", error)
        elif status >= 500:
            log.error("необроблений виняток у сценарії: %s: %s", type(error).__name__, error, exc_info=error)
        return status, body

    @classmethod
    def is_storage_disconnect(cls, error: BaseException) -> bool:
        """Збій з'єднання бібліотеки сховища (чи тайм-аут), а не помилка коду — за
        самою помилкою або її причинами: драйвер часто загортає мережеву помилку
        у власну. Ім'я вузла, що не розв'язується (socket.gaierror), — завжди стан
        середовища: так виглядає зупинений контейнер сховища (neo4j кидає тоді
        ValueError «Cannot resolve address neo4j:7687» з цією причиною)."""
        for item in _causes(error):
            if isinstance(item, socket.gaierror):
                return True
            for cls_ in type(item).__mro__:
                if cls_.__name__ in cls.CONNECTION_ERRORS and (
                        cls_.__module__.startswith(cls.STORAGE_MODULES) or cls_.__module__ == "builtins"):
                    return True
        return False

    def message(self, status: int, error: BaseException) -> str:
        """Слова для читача: що недоступне й що з цим робити — без кодів."""
        name = type(error).__name__
        if status == 503 and name == "ResourceExhausted":
            seconds = getattr(error, "retry_after_seconds", None)
            return ("Система зараз розвантажується (бракує пам'яті), тож цю дію тимчасово відхилено"
                    + (f" — повторіть за {int(seconds)} с." if seconds else "."))
        if status == 503:
            component, zones = self._component(error)
            return self.STORAGE_MESSAGES[component].format(zones=zones)
        if status == 429:
            seconds = getattr(error, "retry_after_seconds", None)
            return (f"Забагато невдалих спроб — повторіть за {max(1, round(int(seconds) / 60))} хв."
                    if seconds else self.STATUS_MESSAGES[429])
        if status in (409, 422):
            reasons = getattr(error, "reasons", None)
            text = "; ".join(str(r) for r in reasons) if reasons else str(error)
            return _sentence(text) or self.STATUS_MESSAGES[status]
        return self.STATUS_MESSAGES.get(status, self.STATUS_MESSAGES[500])

    @staticmethod
    def _component(error: BaseException) -> tuple[str, str]:
        """Яке сховище не відповідає: за розділами помилки, за бібліотекою, з якої
        вона прийшла (разом із причинами), або за текстом повідомлення."""
        partitions = [str(p) for p in getattr(error, "partitions", None) or ()]
        zones = sorted(p.replace("zone", "") for p in partitions if p.startswith("zone"))
        for partition in ("graph", "postgres", "primary"):
            if partition in partitions:
                return partition, ""
        if zones:
            return "zone", " і ".join(zones)
        chain = _causes(error)
        modules = {"neo4j": "graph", "elastic": "search", "redis": "redis", "asyncpg": "postgres",
                   "sqlalchemy": "postgres", "httpx": "clickhouse", "pymongo": "mongo", "motor": "mongo"}

        def match(module: str) -> str | None:
            return next((component for prefix, component in modules.items() if module.startswith(prefix)), None)

        # клас помилки з бібліотеки сховища
        for item in chain:
            component = match(type(item).__module__)
            if component:
                return component, ""
        # вбудований клас (ValueError, OSError), кинутий усередині бібліотеки сховища:
        # де його кинуто — найглибший кадр трасування
        for item in chain:
            for module in _raised_in(item):
                component = match(module)
                if component:
                    return component, ""
        text = " ".join(str(item) for item in chain).lower()
        for keyword, component in (("граф", "graph"), ("neo4j", "graph"), ("clickhouse", "clickhouse"),
                                   ("redis", "redis"), ("postgres", "postgres"), ("elasticsearch", "search"),
                                   ("тека", "disk"), ("adventures_idx", "search"), ("індекс", "search"),
                                   ("mongo", "mongo")):
            if keyword in text:
                return component, ""
        return "", ""


def _causes(error: BaseException, depth: int = 6) -> list[BaseException]:
    """Помилка і її причини — явна (raise … from) і неявна, як їх показує Python."""
    chain: list[BaseException] = []
    current: BaseException | None = error
    while current is not None and len(chain) < depth and current not in chain:
        chain.append(current)
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return chain


def _raised_in(error: BaseException) -> list[str]:
    """Модулі кадрів трасування помилки — від місця, де її кинуто, назовні."""
    modules = []
    tb = error.__traceback__
    while tb is not None:
        modules.append(str(tb.tb_frame.f_globals.get("__name__", "")))
        tb = tb.tb_next
    return modules[::-1]


def _sentence(text: str) -> str:
    """Повідомлення домену як речення: з великої літери й з крапкою в кінці."""
    text = text.strip()
    if not text:
        return ""
    text = text[0].upper() + text[1:]
    return text if text.endswith((".", "!", "?", "…")) else text + "."
