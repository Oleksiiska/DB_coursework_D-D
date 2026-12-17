"""Вхідні порти — сценарії використання, доступні ведучим адаптерам.

Розміщені в шарі сценаріїв, а не в доменному: контракт вхідного порту
оперує об'єктами передачі даних, які є межовими, а не доменними
поняттями. Якби порти лежали в `domain`, доменний шар залежав би від
DTO, чим правило залежностей було б порушено.

Вихідні порти, навпаки, оголошені в доменному шарі: без цього
неможлива інверсія залежності від сховищ.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from app.application.dto import (
    ActivityDTO,
    ActivitySyncReportDTO,
    AnalyticsSyncReportDTO,
    AnalyticsSyncRequestDTO,
    AdventureCardDTO,
    AuthorCardDTO,
    CampaignQueryDTO,
    CharacterCardDTO,
    CredentialsDTO,
    DeferredActionDTO,
    DeferredStateDTO,
    DownloadDTO,
    IngestReport,
    LiveStatsDTO,
    LogLevelSettingDTO,
    LogLevelsDTO,
    LogPageDTO,
    LogQueryDTO,
    LogTailDTO,
    MigrationReportDTO,
    MigrationRequestDTO,
    MigrationStatusDTO,
    MonsterCardDTO,
    NicheQueryDTO,
    NicheReportDTO,
    PlayStatisticsDTO,
    PlayStatisticsQueryDTO,
    PrincipalDTO,
    PurgeReportDTO,
    PurgeRequestDTO,
    RateSettingDTO,
    RateStateDTO,
    ReadRateSettingDTO,
    ReadRateStateDTO,
    RecommendationDTO,
    ReconcileReportDTO,
    RebuildReportDTO,
    RebuildRequestDTO,
    ReconcileRequestDTO,
    ReplicationActionDTO,
    ReviewRequestDTO,
    SchemaStatusDTO,
    SearchQueryDTO,
    SearchResultDTO,
    SessionDTO,
    ShardLayoutDTO,
    SystemStateDTO,
)

# --------------------------------------------------------------------------
# Шлях запитів
# --------------------------------------------------------------------------


@runtime_checkable
class SearchUseCase(Protocol):
    """Повнотекстовий пошук (групи запитів 1, 2, 3, 6, 9).

    Один контракт — шаблон `CachedSearchHandler` і три його нащадки:
    пошук пригод, монстрів і зустрічей. Зі складеного запиту групи 6
    накладає обмеження за кількістю гравців і тривалістю («на трьох
    гравців, кожна — на один вечір»), а ланцюжок будує
    GetRecommendationsUseCase (п. 3.3.1).
    """

    async def handle(self, query: SearchQueryDTO) -> SearchResultDTO:
        ...


@runtime_checkable
class GetAdventureCardUseCase(Protocol):
    """Картка пригоди за ключем (група 4)."""

    async def handle(self, adventure_id: str) -> AdventureCardDTO:
        ...


@runtime_checkable
class GetMonsterCardUseCase(Protocol):
    """Картка монстра з переліком пригод, де він зустрічається, і монстрами,
    що трапляються з ним у тих самих боях (групи 4, 5, 8)."""

    async def handle(self, monster_id: str) -> MonsterCardDTO:
        ...


@runtime_checkable
class GetCharacterCardUseCase(Protocol):
    """Картка персонажа гравця: клас, раса, рівень, закляття (група 4)."""

    async def handle(self, character_id: str) -> CharacterCardDTO:
        ...


@runtime_checkable
class GetAuthorCardUseCase(Protocol):
    """Картка автора з іншими роботами та співавторами (групи 4, 5)."""

    async def handle(self, author_id: str) -> AuthorCardDTO:
        ...


@runtime_checkable
class GetRecommendationsUseCase(Protocol):
    """Рекомендації та ланцюжок кампанії (групи 6, 8)."""

    async def handle(self, adventure_id: str, limit: int = 10) -> list[RecommendationDTO]:
        """Схожі пригоди за спільними тегами й монстрами."""
        ...

    async def campaign_chain(self, query: CampaignQueryDTO) -> list[RecommendationDTO]:
        """Послідовність пригод одного світу без повторів монстрів."""
        ...


@runtime_checkable
class GetPlayStatisticsUseCase(Protocol):
    """Статистика реальної гри (група 7)."""

    async def handle(self, query: PlayStatisticsQueryDTO) -> PlayStatisticsDTO:
        ...


@runtime_checkable
class GetNicheAnalyticsUseCase(Protocol):
    """Аналітика ніш каталогу (група 11): показники пригод за тегом, системою,
    світом, рівнем гри чи роком по всій шардованій колекції — часткові
    агрегати шардів і їх зведення (map-reduce, п. 4.12)."""

    async def handle(self, query: NicheQueryDTO) -> NicheReportDTO:
        ...


@runtime_checkable
class GetLiveStatsUseCase(Protocol):
    """Стан системи для панелі моніторингу (група 10)."""

    async def handle(self) -> LiveStatsDTO:
        ...


# --------------------------------------------------------------------------
# Шлях команд
# --------------------------------------------------------------------------


@runtime_checkable
class IngestDocumentUseCase(Protocol):
    async def handle(self, batch: list[dict], source_name: str, relocate: bool = False) -> IngestReport:
        """relocate — пригоди недоступних зон записати в живі зони (перерозподіл,
        п. 4.4), а не повертати для відкладеного запису."""
        ...


@runtime_checkable
class ConfigureRateUseCase(Protocol):
    """Зміна й читання цільової сумарної швидкості генерації (п. 3.6.3) разом зі
    станом регулятора: скільки система справді записує й чи досяжна ціль (п. 4.8)."""

    async def handle(self, setting: RateSettingDTO) -> RateStateDTO:
        ...

    async def current(self, source_name: str = "generator") -> RateStateDTO:
        ...


@runtime_checkable
class ConfigureReadRateUseCase(Protocol):
    """Зміна й читання цільової швидкості фонового читання з бази (повзунок
    читання в шедоу-режимі, методичні вказівки, п. 3)."""

    async def handle(self, setting: ReadRateSettingDTO) -> ReadRateStateDTO:
        ...

    async def current(self) -> ReadRateStateDTO:
        ...


@runtime_checkable
class ConfigureShardLayoutUseCase(Protocol):
    """Куди кластер складає дані: читання розміщення за шардами й зміна кількості
    шардів, що тримають дані (етап E; лише адміністратор)."""

    async def current(self, actor: PrincipalDTO | None) -> ShardLayoutDTO:
        ...

    async def handle(self, shards: int, actor: PrincipalDTO | None) -> ShardLayoutDTO:
        ...


@runtime_checkable
class ManageDeferredUseCase(Protocol):
    """Відкладені частини, коли їх забагато (п. 4.4): стан, вивантаження на
    диск, повернення з диска, очищення, перерозподіл записів недоступної зони
    між живими (лише адміністратор; очищення — з правом видаляти дані)."""

    async def state(self, actor: PrincipalDTO | None) -> DeferredStateDTO:
        ...

    async def dump(self, actor: PrincipalDTO | None) -> DeferredActionDTO:
        ...

    async def restore(self, name: str, actor: PrincipalDTO | None) -> DeferredActionDTO:
        ...

    async def clear(self, actor: PrincipalDTO | None) -> DeferredActionDTO:
        ...

    async def relocation(self, enabled: bool, actor: PrincipalDTO | None) -> DeferredActionDTO:
        ...


@runtime_checkable
class ReturnRelocatedUseCase(Protocol):
    """Повернення тимчасово розміщених пригод у домашні зони, щойно ті знову
    доступні (процес запису, раз на такт, п. 4.4)."""

    async def handle(self) -> int:
        ...


@runtime_checkable
class CleanDiscardedUseCase(Protocol):
    """Прибирання записів індексу й графа для очищених відкладених пригод —
    порціями, щойно їхні розділи доступні (процес запису, п. 4.4)."""

    async def handle(self, limit: int = 500) -> int:
        ...


# --------------------------------------------------------------------------
# Обслуговування: журнал подій, розмір сховищ, видалення даних
# --------------------------------------------------------------------------


@runtime_checkable
class SearchLogsUseCase(Protocol):
    """Пошук у спільному журналі всіх процесів (сервісне вікно «Журнал», п. 4.10)."""

    async def handle(self, query: LogQueryDTO) -> LogPageDTO:
        ...


@runtime_checkable
class TailLogsUseCase(Protocol):
    """Нові записи журналу для потоку SSE: від курсора, з тими самими умовами,
    що й пошук; перший виклик без курсора лише ставить курсор на кінець журналу."""

    async def handle(self, query: LogQueryDTO, cursor: str | None) -> LogTailDTO:
        ...


@runtime_checkable
class GetLogLevelsUseCase(Protocol):
    """Підсистеми, перевизначені рівні й процеси, що пишуть у журнал."""

    async def handle(self) -> LogLevelsDTO:
        ...


@runtime_checkable
class ConfigureLogLevelUseCase(Protocol):
    """Зміна рівня журналу підсистеми на льоту — без перезапуску процесів."""

    async def handle(self, setting: LogLevelSettingDTO) -> LogLevelsDTO:
        ...


@runtime_checkable
class MonitorStorageUseCase(Protocol):
    """Зріз розміру сховищ і диска для панелі й журналу (п. 4.8)."""

    async def handle(self) -> dict:
        ...


@runtime_checkable
class PurgeDocumentsUseCase(Protocol):
    """Часткове або повне видалення даних з усіх сховищ (консольний засіб tools/purge)."""

    async def handle(self, request: PurgeRequestDTO) -> PurgeReportDTO:
        ...


# --------------------------------------------------------------------------
# Користувачі й дії користувачів (блок K)
# --------------------------------------------------------------------------


@runtime_checkable
class RegisterUserUseCase(Protocol):
    """Відкрита реєстрація: новий користувач отримує роль user."""

    async def handle(self, credentials: CredentialsDTO) -> PrincipalDTO:
        ...


@runtime_checkable
class LoginUseCase(Protocol):
    """Вхід за логіном і паролем; обмеження невдалих спроб."""

    async def handle(self, credentials: CredentialsDTO) -> SessionDTO:
        ...


@runtime_checkable
class LogoutUseCase(Protocol):
    async def handle(self, token: str) -> None:
        ...


@runtime_checkable
class AuthenticateUseCase(Protocol):
    """Хто діє за токеном сеансу; перевірка права на дію за матрицею ролей."""

    async def handle(self, token: str | None) -> PrincipalDTO | None:
        ...

    async def require(self, token: str | None, permission: str) -> PrincipalDTO:
        """Назва права з матриці ролей (Permission.value): ведучі адаптери не
        залежать від доменного переліку."""
        ...


@runtime_checkable
class GetAdventureActivityUseCase(Protocol):
    """Лічильники, відгуки користувачів і стан «мій лайк / мій відгук»."""

    async def handle(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        ...


@runtime_checkable
class LikeAdventureUseCase(Protocol):
    async def like(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        ...

    async def unlike(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        ...


@runtime_checkable
class ReviewAdventureUseCase(Protocol):
    """Власний відгук: створити, змінити, видалити; чужий — видаляє адміністратор."""

    async def create(self, adventure_id: str, request: ReviewRequestDTO, actor: PrincipalDTO | None) -> ActivityDTO:
        ...

    async def edit(self, adventure_id: str, request: ReviewRequestDTO, actor: PrincipalDTO | None) -> ActivityDTO:
        ...

    async def remove(self, adventure_id: str, user_id: str | None, actor: PrincipalDTO | None) -> ActivityDTO:
        ...


@runtime_checkable
class DownloadAdventureUseCase(Protocol):
    async def handle(self, adventure_id: str, actor: PrincipalDTO | None) -> DownloadDTO:
        ...


@runtime_checkable
class SyncActivityUseCase(Protocol):
    """Фонова синхронізація: буфер завантажень, звіряння лайків, популярність в індексі."""

    async def handle(self) -> ActivitySyncReportDTO:
        ...


@runtime_checkable
class DeleteDataUseCase(Protocol):
    """Часткове видалення даних адміністратором з інтерфейсу: план, виконання
    за умовами, видалення пригоди з усіма її слідами."""

    async def plan(self, request: PurgeRequestDTO, actor: PrincipalDTO | None) -> PurgeReportDTO:
        ...

    async def execute(self, request: PurgeRequestDTO, actor: PrincipalDTO | None) -> PurgeReportDTO:
        ...

    async def delete_adventure(self, adventure_id: str, actor: PrincipalDTO | None) -> PurgeReportDTO:
        ...


@runtime_checkable
class ReconcileDocumentsUseCase(Protocol):
    """Звірка сховищ за ключами: чи є кожен документ у документному сховищі,
    індексі й графі (доказ «втрат 0» після відмови шарда, етап F)."""

    async def handle(self, request: ReconcileRequestDTO) -> ReconcileReportDTO:
        ...


# --------------------------------------------------------------------------
# Міграції (етап 16) і стовпцеве сховище аналітики
# --------------------------------------------------------------------------


@runtime_checkable
class MigrateSchemaUseCase(Protocol):
    """Версійні міграції схем усіх сховищ: стан і застосування відсутніх
    (одноразовий процес migrate перед стартом системи, tools/migrate)."""

    async def status(self) -> SchemaStatusDTO:
        ...

    async def handle(self) -> SchemaStatusDTO:
        ...


@runtime_checkable
class MigrateDataUseCase(Protocol):
    """Перенесення даних між СУБД за планом: пакетами за зростанням ключа,
    з продовженням після перерви й звіркою кількостей і вибірки (етап 16)."""

    async def handle(self, request: MigrationRequestDTO) -> MigrationReportDTO:
        ...

    async def status(self) -> MigrationStatusDTO:
        ...


@runtime_checkable
class SyncAnalyticsUseCase(Protocol):
    """Ведення стовпцевого сховища аналітики потоком змін документного сховища
    (процес analytics-sync): початкове завантаження й далі — зміни за токеном."""

    async def handle(self, request: AnalyticsSyncRequestDTO) -> AnalyticsSyncReportDTO:
        ...


@runtime_checkable
class RebuildProjectionsUseCase(Protocol):
    """Перебудова проекцій (пошуковий індекс, граф) з документного сховища —
    відновлення після втрати томів індексу чи графа (етап 21)."""

    async def handle(self, request: RebuildRequestDTO) -> RebuildReportDTO:
        ...


# --------------------------------------------------------------------------
# Стан системи й реплікація (етап 21)
# --------------------------------------------------------------------------


@runtime_checkable
class GetSystemStateUseCase(Protocol):
    """Зведений стан вузлів і процесів (сторінка «Система», навчальні відмови)."""

    async def handle(self) -> SystemStateDTO:
        ...


@runtime_checkable
class ManageReplicationUseCase(Protocol):
    """Дії адміністратора над реплікацією: перевибори в наборі реплік шарда чи
    сервера конфігурації, підвищення standby реляційного сховища."""

    async def step_down(self, replica_set: str, actor: PrincipalDTO | None) -> ReplicationActionDTO:
        ...

    async def promote(self, actor: PrincipalDTO | None) -> ReplicationActionDTO:
        ...


#: Відповідність груп запитів (таблиця 1.2) вхідним портам.
#: Перевіряється тестом: кожна група має обслуговуватися хоча б одним портом.
QUERY_GROUP_COVERAGE: dict[int, tuple[type, ...]] = {
    1: (SearchUseCase,),
    2: (SearchUseCase,),
    3: (SearchUseCase,),
    4: (GetAdventureCardUseCase, GetMonsterCardUseCase, GetCharacterCardUseCase, GetAuthorCardUseCase),
    5: (GetAuthorCardUseCase, GetMonsterCardUseCase),
    6: (GetRecommendationsUseCase, SearchUseCase),
    7: (GetPlayStatisticsUseCase,),
    8: (GetRecommendationsUseCase, GetMonsterCardUseCase),
    9: (SearchUseCase,),
    10: (GetLiveStatsUseCase,),
    11: (GetNicheAnalyticsUseCase,),
    # дії користувачів (етап K): вхід, активність пригоди, лайк, відгук, завантаження
    12: (RegisterUserUseCase, LoginUseCase, AuthenticateUseCase, GetAdventureActivityUseCase,
         LikeAdventureUseCase, ReviewAdventureUseCase, DownloadAdventureUseCase),
}


__all__ = [
    "AuthenticateUseCase",
    "CleanDiscardedUseCase",
    "GetSystemStateUseCase",
    "ManageReplicationUseCase",
    "MigrateDataUseCase",
    "MigrateSchemaUseCase",
    "SyncAnalyticsUseCase",
    "ConfigureLogLevelUseCase",
    "ConfigureRateUseCase",
    "ConfigureReadRateUseCase",
    "ConfigureShardLayoutUseCase",
    "DeleteDataUseCase",
    "DownloadAdventureUseCase",
    "GetAdventureActivityUseCase",
    "GetAdventureCardUseCase",
    "GetAuthorCardUseCase",
    "GetCharacterCardUseCase",
    "GetLiveStatsUseCase",
    "GetLogLevelsUseCase",
    "GetMonsterCardUseCase",
    "GetNicheAnalyticsUseCase",
    "GetPlayStatisticsUseCase",
    "GetRecommendationsUseCase",
    "IngestDocumentUseCase",
    "LikeAdventureUseCase",
    "LoginUseCase",
    "LogoutUseCase",
    "ManageDeferredUseCase",
    "MonitorStorageUseCase",
    "PurgeDocumentsUseCase",
    "QUERY_GROUP_COVERAGE",
    "RebuildProjectionsUseCase",
    "ReconcileDocumentsUseCase",
    "RegisterUserUseCase",
    "ReviewAdventureUseCase",
    "SearchLogsUseCase",
    "SearchUseCase",
    "SyncActivityUseCase",
    "TailLogsUseCase",
]
