"""Вихідні порти — залежності ядра від зовнішнього світу.

Оголошені як `Protocol`: структурна типізація дозволяє адаптеру
задовольняти контракт без успадкування, тобто infrastructure
не імпортує domain навіть заради базового класу.
"""

from __future__ import annotations

from typing import Any, AsyncIterator, Mapping, Protocol, Sequence, TypeVar, runtime_checkable

from datetime import datetime

from app.domain.entities import (
    Adventure,
    AdventureActivity,
    Encounter,
    Like,
    Monster,
    PlayerCharacter,
    SearchLogEntry,
    User,
    UserReview,
)
from app.domain.values import (
    ActivityDelta,
    AnalyticsRow,
    AnalyticsSyncState,
    CatalogDimension,
    CatalogScope,
    ChangeBatch,
    DatabaseNode,
    DeferredPart,
    DocumentKind,
    LogRecord,
    MemoryState,
    MergedAggregate,
    MigrationCheckpoint,
    MigrationDataset,
    MigrationPlan,
    MigrationWrite,
    ReplicaSetStatus,
    SchemaVersion,
    StoreKind,
    Page,
    PurgeCriteria,
    QueuedBatch,
    ReadSnapshot,
    RelocationOutcome,
    Role,
    SearchHits,
    SearchSpecification,
    Session,
    ShardLayout,
    SortOrder,
    SourceBatch,
    SpoolFile,
    ZoneBounds,
    ZonePartial,
)

T = TypeVar("T")


# --------------------------------------------------------------------------
# Репозиторії
# --------------------------------------------------------------------------


@runtime_checkable
class CrudRepository(Protocol[T]):
    """Узагальнений контракт сховища агрегату.

    Спільні операції оголошено один раз. Автори, теги, ігрові світи й
    записи участі монстрів задовольняються цим контрактом без
    спеціалізації; решта сутностей розширює його власними запитами.
    """

    async def get(self, entity_id: str) -> T | None:
        """Читання за ключем. Основний шлях картки об'єкта."""
        ...

    async def get_many(self, entity_ids: Sequence[str]) -> list[T]:
        """Пакетне читання зі збереженням порядку ключів після пошуку."""
        ...

    async def add(self, entity: T) -> None:
        ...

    async def add_many(self, entities: Sequence[T]) -> int:
        """Пакетний запис — основний чинник пропускної здатності."""
        ...

    async def update(self, entity: T) -> bool:
        ...

    async def delete(self, entity_id: str) -> bool:
        ...

    async def count(self, spec: SearchSpecification | None = None) -> int:
        ...


@runtime_checkable
class AdventureRepository(CrudRepository[Adventure], Protocol):
    """Репозиторій пригод — шардована колекція."""

    async def find_by_author(self, author_id: str, limit: int = 50) -> list[Adventure]:
        """Інші роботи автора (група запитів 5), від новіших."""
        ...

    async def count_by_shard(self) -> dict[str, int]:
        """Кількість документів пригод на кожному шарді з метаданих колекції
        (агрегація $collStats з параметром count, без сканування документів).

        Для шардованого кластера підрахунок інколи неточний: панель показує
        динаміку й співвідношення шардів, а точні кількості для розділу 6 дає
        countDocuments за діапазоном shard_key кожної зони (п. 4.9).
        """
        ...

    async def count_by_zone(self, zones: Sequence[ZoneBounds]) -> dict[int, int | None]:
        """Кількість документів кожної зони окремим запитом, який маршрутизатор
        спрямовує лише на шард зони: підрахунок живих шардів, коли один шард
        недоступний і $collStats (запит на всі шарди) відмовляє. None —
        зону зараз не пораховано (її шард недоступний)."""
        ...

    async def author_stats(self, author_ids: Sequence[str]) -> dict[str, dict]:
        """Похідні поля авторів (таблиця 2.14), перераховані за їхніми роботами:
        adventures_count, avg_rating, first_published_year, co_author_ids.

        Значення перераховуються, а не накопичуються, тож повторна доставка
        пакета їх не спотворює.
        """
        ...

    async def read_snapshot(self, zone: ZoneBounds | None = None) -> ReadSnapshot | None:
        """Момент у часі кластера для узгодженого читання кількох зон (читання
        snapshot); проба читає зону `zone`. None — сховище такого читання не
        підтримує (один вузол без набору реплік) або шард зони недоступний."""
        ...

    async def niche_partial(
        self,
        zone: ZoneBounds,
        dimension: CatalogDimension,
        scope: CatalogScope,
        snapshot: ReadSnapshot | None = None,
    ) -> ZonePartial:
        """Етап map аналітики ніш для однієї зони (група запитів 11, п. 4.12).

        Запит обмежено діапазоном shard_key зони, тож маршрутизатор надсилає
        його на один шард. Шард групує свої документи й повертає лише часткові
        агрегати груп. Збій сховища — ConnectionError: зону позначає сценарій.
        """
        ...

    async def niche_merged(
        self,
        dimension: CatalogDimension,
        scope: CatalogScope,
        snapshot: ReadSnapshot | None = None,
    ) -> MergedAggregate:
        """Той самий запит однією агрегацією через маршрутизатор, який сам ділить
        конвеєр між шардами й злиттям, — для звірки результату й часу."""
        ...

    # --- перерозподіл записів недоступної зони (п. 4.4) ---

    async def add_relocated(self, entities: Sequence[Adventure]) -> RelocationOutcome:
        """Запис пригод, чия зона недоступна, у живі зони: кожна отримує ключ
        розподілу тимчасового розміщення (ShardKeyService.relocation_keys) і
        позначку домашньої зони. Читання за ключем знаходить такий документ і
        поки домашня зона недоступна; повертає його додому `return_relocated`."""
        ...

    async def return_relocated(self, zone: ZoneBounds, limit: int) -> int:
        """Повернення до `limit` тимчасово розміщених пригод домашньої зони `zone`
        у неї: запис із домашнім ключем (правило версій), потім вилучення копій.
        Скільки повернуто; недоступна домашня зона — StorageUnavailable."""
        ...

    async def count_relocated(self, zones: Sequence[ZoneBounds]) -> dict[str, int]:
        """Скільки пригод тимчасово розміщено в зонах `zones`, за домашніми
        зонами («zone2» → кількість); зона, що не відповіла, пропускається."""
        ...


@runtime_checkable
class MonsterRepository(CrudRepository[Monster], Protocol):
    async def most_played(self, limit: int = 20) -> list[Monster]:
        """Найпопулярніші монстри реальних ігор (група запитів 7); play_count
        надходить у monsters.csv (крок 3 таблиці 2.4)."""
        ...


@runtime_checkable
class CharacterRepository(CrudRepository[PlayerCharacter], Protocol):
    async def typical_spells(self, char_class: str, level: int, limit: int = 10) -> list[tuple[str, int]]:
        """Типові закляття класу — агрегація по вкладеному масиву."""
        ...

    async def class_race_distribution(self) -> list[tuple[str, str, int]]:
        ...


@runtime_checkable
class EncounterRepository(CrudRepository[Encounter], Protocol):
    async def median_duration(self, exclude_abandoned: bool = True) -> float | None:
        """Медіана тривалості в секундах, а не середнє: розподіл містить викиди."""
        ...

    async def median_rounds(self, exclude_abandoned: bool = True) -> float | None:
        ...

    async def party_composition(self, level: int | None = None) -> list[tuple[str, int]]:
        """Типовий склад партії за класами (група запитів 7)."""
        ...


# --------------------------------------------------------------------------
# Пошук, граф, кеш
# --------------------------------------------------------------------------


@runtime_checkable
class SearchIndex(Protocol):
    """Порт повнотекстового пошуку.

    Один контракт — три екземпляри: індекси пригод, монстрів і зустрічей.
    """

    async def search(
        self,
        text: str,
        spec: SearchSpecification,
        page: Page,
        sort: SortOrder = SortOrder.RELEVANCE,
        brief: bool = False,
    ) -> SearchHits:
        """brief — лише сторінка: без точного підрахунку всіх збігів, кількостей
        за тегами й підсвічування; total — кількість документів сторінки."""
        ...

    async def index_many(self, documents: Sequence[dict]) -> int:
        ...

    async def delete(self, document_id: str) -> bool:
        ...


@runtime_checkable
class GraphRepository(Protocol):
    """Порт обходу зв'язків."""

    async def similar_adventures(self, adventure_id: str, limit: int = 10) -> list[str]:
        """Рекомендації за спільними тегами й монстрами (група запитів 8)."""
        ...

    async def adventures_with_monster(self, monster_id: str, limit: int = 20) -> list[tuple[str, str]]:
        """Зворотний пошук: у яких пригодах зустрічається монстр.

        Граф зберігає ідентифікатори й назви (таблиця 4.5), тож повертаються
        пари (adventure_id, title).
        """
        ...

    async def co_authors(self, author_id: str) -> list[str]:
        ...

    async def seen_together(self, monster_id: str, limit: int = 10) -> list[tuple[str, int]]:
        """Монстри, що трапляються разом у реальних боях: обхід
        «монстр — зустріч — монстр» із кількістю спільних боїв (група 8)."""
        ...

    async def campaign_chain(
        self, setting_id: str, level_from: int, level_to: int, through: str | None = None
    ) -> list[str]:
        """Послідовність пригод одного світу без повторення монстрів (група 6).

        Шаблон шляху змінної довжини за ребрами продовження з умовами на
        вузли: неперервні рівні в межах [level_from, level_to], жодного
        спільного монстра. `through` — пригода, через яку має пройти ланцюжок.
        """
        ...

    async def merge_nodes_and_edges(self, batch: Sequence[dict]) -> int:
        """Ідемпотентне оновлення вузлів і ребер пакетом."""
        ...


@runtime_checkable
class CacheStore(Protocol):
    """Порт кешу та спільного стану між процесами."""

    async def get(self, key: str) -> bytes | None:
        ...

    async def set(self, key: str, value: bytes, ttl_seconds: int | None = None) -> None:
        ...

    async def delete(self, key: str) -> bool:
        ...

    async def incr(self, key: str, amount: int = 1) -> int:
        ...

    async def push_capped(self, key: str, value: bytes, max_length: int) -> None:
        """Черга останніх N елементів — стрічка запитів на панелі."""
        ...

    async def heartbeat(self, group: str, member: str, window_seconds: int) -> int:
        """Позначає учасника групи живим і повертає кількість учасників, що
        подавали сигнал протягом останніх `window_seconds` секунд.

        Застарілі позначки видаляються тією самою атомарною операцією, тож
        аварійно зупинений екземпляр перестає враховуватися через вікно (п. 4.8).
        """
        ...


# --------------------------------------------------------------------------
# Джерела, черга, метрики, якість даних
# --------------------------------------------------------------------------


@runtime_checkable
class DocumentSource(Protocol):
    """Спільний контракт усіх джерел документів.

    Його реалізують читання CSV, генератор і краулер. Конвеєр обробки
    не розрізняє, звідки прийшов документ.
    """

    @property
    def name(self) -> str:
        ...

    async def stream(self, batch_size: int = 500) -> AsyncIterator[SourceBatch]:
        """Асинхронний потік пакетів сирих документів зі звітом джерела (SourceBatch)."""
        ...

    async def set_rate(self, documents_per_second: int) -> None:
        """Цільова швидкість. Для CSV і краулера — верхня межа."""
        ...


@runtime_checkable
class EventPublisher(Protocol):
    """Порт публікації пакетів у чергу — сторона виробника."""

    async def publish(self, topic: str, batch: Sequence[dict]) -> None:
        ...

    async def queue_depth(self, topic: str) -> int:
        """Глибина черги робить вузьке місце видимим."""
        ...


@runtime_checkable
class EventConsumer(Protocol):
    """Порт читання з черги — сторона споживача.

    Відокремлений від публікації за принципом розділення інтерфейсів:
    джерелам не потрібне читання, процесу запису — публікація.
    """

    async def consume(self, topic: str, batch_size: int = 500) -> AsyncIterator[QueuedBatch]:
        """Пакети разом з ідентифікаторами для підтвердження."""
        ...

    async def acknowledge(self, topic: str, batch_id: str) -> None:
        """Підтвердження обробки пакета: без нього пакет буде доставлено повторно."""
        ...


@runtime_checkable
class MetricsSink(Protocol):
    """Порт лічильників і журналу запитів."""

    async def record_query(self, entry: SearchLogEntry) -> None:
        ...

    async def inc(self, counter: str, amount: int = 1) -> None:
        ...

    async def inc_many(self, counters: Mapping[str, int]) -> None:
        """Кілька лічильників одним зверненням — підсумки етапів пакета (п. 4.8)."""
        ...

    async def observe_latency(self, operation: str, milliseconds: int) -> None:
        ...

    async def snapshot(self) -> dict:
        """Зріз для панелі моніторингу."""
        ...

    async def rates(self) -> dict[str, float]:
        """Лише середні швидкості лічильників за останні 5 с — для регулятора
        швидкості джерела, якому решта зрізу не потрібна."""
        ...


@runtime_checkable
class DataQualityLog(Protocol):
    """Порт журналів якості даних.

    Журнал браку та журнал нерозпізнаних значень словників — вимоги
    предметної області, тому оголошені портом, а не викликами логера.
    """

    async def rejected(self, document: dict, reasons: list[str]) -> None:
        ...

    async def unknown_term(self, vocabulary: str, term: str) -> None:
        ...


# --------------------------------------------------------------------------
# Доступність розділів і відкладений запис (п. 4.4)
# --------------------------------------------------------------------------


@runtime_checkable
class StorageHealth(Protocol):
    """Стан розділів документного сховища, яким його бачить процес.

    Розділ — зона шардованої колекції («zone2») або первинний шард
    нешардованих колекцій («primary»). Розділ, на якому запис чи читання
    щойно впали, вважається недоступним до спроби-перевірки.
    """

    async def available(self, partition: str) -> bool:
        """Звертатися до розділу варто: він доступний або настав час перевірки."""
        ...

    async def confirmed(self, partition: str) -> bool:
        """Розділ доступний без застережень: останнє звернення вдалося."""
        ...

    async def snapshot(self) -> dict[str, dict]:
        """Недоступні розділи: з якого часу, остання помилка, наступна перевірка."""
        ...


@runtime_checkable
class DeferredQueue(Protocol):
    """Відкладені частини пакетів — документи недоступних розділів.

    Частина чекає поза основною чергою й повертається в неї, коли розділ
    знову доступний; поки вона чекає, пакет, з якого її взято, уже
    підтверджено, тож документи не губляться й не блокують решту запису.
    """

    async def defer(self, topic: str, documents: Sequence[dict], partitions: Sequence[str],
                    attempt: int, delay_seconds: float, reason: str) -> None:
        ...

    async def deferred(self, topic: str, limit: int = 50) -> list[dict]:
        """Відкладені частини в порядку готовності: id, partitions, attempt, due, documents (кількість)."""
        ...

    async def release(self, topic: str, entry_id: str) -> bool:
        """Атомарне повернення частини в основну чергу; False — її вже повернув інший процес."""
        ...

    async def deferred_depth(self, topic: str) -> tuple[int, int]:
        """Скільки частин і документів чекають відновлення розділів."""
        ...


@runtime_checkable
class RelocationSwitch(Protocol):
    """Чи перерозподіляти записи недоступної зони між живими (п. 4.4):
    вибір адміністратора, спільний для всіх процесів запису."""

    async def relocation_enabled(self, topic: str) -> bool:
        ...

    async def set_relocation(self, topic: str, enabled: bool) -> None:
        ...


@runtime_checkable
class DeferredArchive(Protocol):
    """Дії адміністратора з відкладеними частинами, коли їх стало забагато:
    вивантажити на диск, повернути з диска, очистити (п. 4.4).

    Окремий вузький порт: процесу запису й джерелам ці дії не потрібні.
    Ключі відкинутих документів (очищення) чекають тут прибирання їхніх
    проекцій — запису в індексі й графі, який шлях запису зробив раніше.
    """

    async def deferred_parts(self, topic: str, chunk: int = 20) -> AsyncIterator[list[DeferredPart]]:
        """Усі відкладені частини з документами, порціями в порядку готовності;
        частину, яку тим часом повернуто в чергу, пропускає."""
        ...

    async def remove_deferred(self, topic: str, entry_ids: Sequence[str]) -> list[str]:
        """Атомарне вилучення частин; повертає ті, які справді вилучено (решту
        тим часом повернув у чергу процес запису)."""
        ...

    async def restore_deferred(self, topic: str, parts: Sequence[DeferredPart]) -> int:
        """Повернення частин у відкладені з готовністю «зараз»; частина, що вже
        там є, не дублюється. Повертає кількість доданих."""
        ...

    async def discard_keys(self, topic: str, keys: Sequence[str]) -> int:
        """Ключі відкинутих документів — до прибирання їхніх проекцій."""
        ...

    async def discarded_keys(self, topic: str, limit: int) -> list[str]:
        """До `limit` ключів, що чекають прибирання (без вилучення)."""
        ...

    async def forget_discarded(self, topic: str, keys: Sequence[str]) -> int:
        """Ключі, проекції яких уже прибрано."""
        ...

    async def discarded_count(self, topic: str) -> int:
        ...


@runtime_checkable
class DeferredSpool(Protocol):
    """Файли вивантажених відкладених частин на диску (JSON Lines)."""

    @property
    def location(self) -> str:
        """Де лежать файли — для підказки адміністраторові."""
        ...

    async def save(self, parts: AsyncIterator[list[DeferredPart]]) -> SpoolFile | None:
        """Запис порцій у новий файл; файл з'являється під своїм ім'ям лише
        повністю записаним (тимчасове ім'я, fsync, перейменування). None — частин не було."""
        ...

    async def drop_parts(self, name: str, entry_ids: Sequence[str]) -> SpoolFile:
        """Файл без частин, які вивантаження не вилучило з черги (їх тим часом
        повернув у чергу процес запису) — щоб повернення не повторило їх."""
        ...

    async def files(self) -> list[SpoolFile]:
        """Файли, які ще можна повернути, від новіших."""
        ...

    async def load(self, name: str, chunk: int = 20) -> AsyncIterator[list[DeferredPart]]:
        ...

    async def archive(self, name: str) -> None:
        """Файл повернуто: він лишається на диску з позначкою й більше не пропонується."""
        ...


# --------------------------------------------------------------------------
# Видалення даних (консольний засіб tools/purge)
# --------------------------------------------------------------------------


@runtime_checkable
class DocumentEraser(Protocol):
    """Видалення з документного сховища — окремий вузький порт: сценаріям
    читання й запису він не потрібен."""

    async def count_matching(self, criteria: PurgeCriteria) -> int:
        ...

    async def key_batches(self, criteria: PurgeCriteria, batch_size: int,
                          fields: Sequence[str] = ()) -> AsyncIterator[list[dict]]:
        """Документи (ключ і вказані поля) пакетами за зростанням ключа —
        видалення можна перервати й продовжити."""
        ...

    async def delete_keys(self, keys: Sequence[str]) -> int:
        ...

    async def delete_all(self) -> int:
        ...


@runtime_checkable
class IndexEraser(Protocol):
    async def delete_many(self, document_ids: Sequence[str]) -> int:
        ...

    async def delete_all(self) -> int:
        ...


@runtime_checkable
class GraphEraser(Protocol):
    async def delete_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> int:
        """Вузли виду разом із ребрами; для тегів ключ — назва тегу."""
        ...

    async def remove_participations(self, rows: Sequence[dict]) -> int:
        """Записи участі: мітки екземплярів знімаються з ребер зустріч — монстр."""
        ...

    async def prune_co_authors(self, author_ids: Sequence[str]) -> int:
        """Ребра співавторства, яких більше не підтримує жодна спільна пригода."""
        ...

    async def delete_all(self) -> int:
        ...


@runtime_checkable
class CacheEraser(Protocol):
    async def delete_prefix(self, prefix: str) -> int:
        ...


# --------------------------------------------------------------------------
# Спостереження: журнал подій процесів і розмір сховищ (п. 4.10)
# --------------------------------------------------------------------------


@runtime_checkable
class LogJournal(Protocol):
    """Спільний журнал подій усіх процесів і керування рівнями журналів."""

    async def read_backward(self, before: str | None, count: int) -> list[LogRecord]:
        """Записи, старші за `before` (None — від найновішого), від новіших до старіших."""
        ...

    async def read_forward(self, after: str, count: int, block_ms: int) -> list[LogRecord]:
        """Записи, новіші за `after` («$» — лише ті, що з'являться); чекає до `block_ms`."""
        ...

    async def levels(self) -> dict[str, str]:
        """Перевизначені рівні: підсистема → рівень."""
        ...

    async def set_level(self, logger: str, level: str | None) -> None:
        """Перевизначення рівня підсистеми; None — повернути рівень із конфігурації."""
        ...

    async def processes(self) -> list[dict]:
        """Процеси, що пишуть у журнал: назва, хост, коли подавали сигнал, рівні, які застосовано."""
        ...


@runtime_checkable
class ResourceMonitor(Protocol):
    """Зріз пам'яті, від якої залежить запис (п. 4.8, ризик R18): Redis, машина
    з контейнерами й власна межа контейнера процесу. За ним джерела стають на
    паузу, а дії, що додали б навантаження, відхиляються, — замість аварії."""

    async def memory(self) -> MemoryState:
        ...


@runtime_checkable
class StorageInspector(Protocol):
    """Розмір сховищ і диска — для діагностики падіння швидкості запису."""

    async def snapshot(self) -> dict[str, Any]:
        ...



# --------------------------------------------------------------------------
# Користувачі, сеанси й дії користувачів (блок K)
# --------------------------------------------------------------------------


@runtime_checkable
class UserRepository(Protocol):
    """Облікові записи користувачів; логін унікальний."""

    async def get(self, user_id: str) -> User | None:
        ...

    async def find_by_login(self, login: str) -> User | None:
        ...

    async def add(self, user: User) -> bool:
        """False — логін уже зайнятий (зокрема одночасною реєстрацією)."""
        ...

    async def set_role(self, login: str, role: Role) -> bool:
        ...

    async def set_password_hash(self, login: str, password_hash: str) -> bool:
        ...

    async def list_users(self, limit: int = 100) -> list[User]:
        ...

    async def count_users(self) -> int:
        ...


@runtime_checkable
class LikeRepository(Protocol):
    """Лайки: пара «користувач, пригода» — не більше одного лайка."""

    async def add(self, like: Like) -> bool:
        """False — цей користувач уже лайкнув пригоду."""
        ...

    async def remove(self, user_id: str, adventure_id: str) -> bool:
        ...

    async def liked(self, user_id: str, adventure_ids: Sequence[str]) -> set[str]:
        """Які з пригод користувач лайкнув."""
        ...

    async def count_for(self, adventure_ids: Sequence[str]) -> dict[str, int]:
        """Точна кількість лайків пригод — основа звіряння лічильника."""
        ...

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        ...

    async def delete_all(self) -> int:
        ...


@runtime_checkable
class ActivityRepository(Protocol):
    """Лічильники й відгуки користувачів — окремо від документа пригоди:
    повторна доставка пригоди їх не затирає."""

    async def get(self, adventure_id: str, reviews_limit: int | None = None,
                  fresh: bool = True) -> AdventureActivity | None:
        """Активність пригоди; reviews_limit — лише останні N відгуків (None — усі).

        fresh=False — досить трохи застарілих даних (гість не міг щойно нічого
        змінити): сховище може прочитати з репліки, а не з первинного вузла."""
        ...

    async def get_many(self, adventure_ids: Sequence[str]) -> list[AdventureActivity]:
        """Лічильники кількох пригод (без масивів відгуків)."""
        ...

    async def review_of(self, adventure_id: str, user_id: str) -> UserReview | None:
        ...

    async def add_review(self, adventure_id: str, review: UserReview) -> bool:
        """Атомарно: відгук, кількість і сума оцінок. False — відгук уже є."""
        ...

    async def edit_review(self, adventure_id: str, user_id: str, rating: int, text: str,
                          edited_at: datetime) -> bool:
        ...

    async def remove_review(self, adventure_id: str, user_id: str) -> UserReview | None:
        ...

    async def add_counts(self, changes: Mapping[str, ActivityDelta]) -> int:
        """Атомарний приріст лічильників лайків і завантажень пакетом."""
        ...

    async def set_likes(self, counts: Mapping[str, int]) -> int:
        """Звіряння лічильника лайків з кількістю лайків."""
        ...

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        ...

    async def delete_all(self) -> int:
        ...


@runtime_checkable
class PasswordHasher(Protocol):
    """Хешування паролів: відкритий пароль ніде не зберігається."""

    async def hash(self, password: str) -> str:
        ...

    async def verify(self, password: str, encoded: str) -> bool:
        ...


@runtime_checkable
class SessionStore(Protocol):
    """Сеанси після входу й лічильник невдалих спроб входу."""

    async def issue(self, session: Session, ttl_seconds: int) -> str:
        """Новий сеанс; повертає токен, який клієнт показує в кожному запиті."""
        ...

    async def resolve(self, token: str) -> Session | None:
        """Сеанс за токеном; None — токен невідомий або сеанс закінчився."""
        ...

    async def revoke(self, token: str) -> None:
        ...

    async def revoke_user(self, user_id: str) -> None:
        """Закрити всі сеанси користувача (після зміни ролі чи пароля): він
        входить знову, і новий сеанс несе нову роль."""
        ...

    async def failures(self, login: str) -> int:
        """Невдалі спроби входу за поточне вікно."""
        ...

    async def register_failure(self, login: str, window_seconds: int) -> int:
        ...

    async def reset_failures(self, login: str) -> None:
        ...


@runtime_checkable
class ActivityBuffer(Protocol):
    """Зміни активності між сховищем і пошуковим індексом.

    Буфер завантажень (режим buffered): прирости накопичуються в Redis і
    скидаються пакетом — гарячий документ отримує одну операцію $inc за
    інтервал замість сотень. Множина змінених пригод — що синхронізувати з
    індексом (популярність) і звірити (лічильник лайків).
    """

    async def add_downloads(self, adventure_id: str, amount: int = 1) -> None:
        ...

    async def pending_downloads(self, adventure_ids: Sequence[str]) -> dict[str, int]:
        ...

    async def drain_downloads(self, limit: int) -> dict[str, int]:
        """Атомарно забирає накопичені прирости (не більше `limit` пригод)."""
        ...

    async def restore_downloads(self, counts: Mapping[str, int]) -> None:
        """Повертає прирости, які не вдалося записати."""
        ...

    async def mark_changed(self, adventure_ids: Sequence[str]) -> None:
        ...

    async def take_changed(self, limit: int) -> list[str]:
        ...

    async def with_activity(self, adventure_ids: Sequence[str]) -> list[str]:
        """Які з пригод уже мають активність: їх повторна індексація має
        повернути в індекс поля популярності."""
        ...


@runtime_checkable
class PopularityIndex(Protocol):
    """Поля популярності пошукового індексу — часткове оновлення пакетом."""

    async def update_popularity(self, rows: Sequence[dict]) -> int:
        ...



# --------------------------------------------------------------------------
# Звірка сховищ (демонстрація відмови шарда, етап F)
# --------------------------------------------------------------------------


@runtime_checkable
class IndexPresence(Protocol):
    """Які з документів є в пошуковому індексі."""

    async def existing(self, document_ids: Sequence[str]) -> set[str]:
        ...


@runtime_checkable
class GraphPresence(Protocol):
    """Які з вузлів виду є в графі."""

    async def existing_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> set[str]:
        ...


@runtime_checkable
class ShardLayoutControl(Protocol):
    """Куди документне сховище складає дані: зони ключа розподілу й шарди (етап E).

    `assign` лише перепризначає зони; фрагменти колекцій на нові шарди переносить
    балансувальник сховища у фоні, тож метод повертається одразу, а `layout().settled`
    показує, чи перенесення завершено."""

    async def layout(self) -> ShardLayout:
        ...

    async def assign(self, shards: int) -> ShardLayout:
        ...


# --------------------------------------------------------------------------
# Міграції (етап 16): версії схем і перенесення даних між СУБД
# --------------------------------------------------------------------------


@runtime_checkable
class SchemaMigrator(Protocol):
    """Версійні міграції схеми одного сховища.

    Міграції застосовуються по черзі за номером версії, кожна — один раз:
    сховище веде журнал застосованих разом із контрольними сумами, і зміну
    файлу вже застосованої міграції видно одразу. Одночасний запуск двох
    процесів міграції виключено блокуванням у самому сховищі.
    """

    @property
    def store(self) -> StoreKind:
        ...

    async def applied(self) -> list[SchemaVersion]:
        ...

    async def pending(self) -> list[SchemaVersion]:
        ...

    async def apply(self) -> list[SchemaVersion]:
        """Застосовує відсутні міграції; повертає застосовані цим викликом."""
        ...


@runtime_checkable
class MigrationSource(Protocol):
    """Звідки переносяться дані: набори плану міграції за зростанням ключа."""

    async def count(self, dataset: MigrationDataset) -> int:
        ...

    async def batches(self, dataset: MigrationDataset, after: str | None,
                      size: int) -> AsyncIterator[list[tuple[str, Any]]]:
        """Пари (ключ, сутність) пакетами за зростанням ключа, починаючи після `after`."""
        ...

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        """Сутності за ключами — для вибіркової звірки з ціллю."""
        ...

    async def sample_keys(self, dataset: MigrationDataset, size: int) -> list[str]:
        """Випадкова вибірка ключів набору."""
        ...

    async def position(self) -> int | None:
        """Поточний час кластера (для передачі потоку змін після початкового
        завантаження); None — сховище такого часу не має."""
        ...


@runtime_checkable
class MigrationTarget(Protocol):
    """Куди переносяться дані: запис за ключем, тож повтор пакета нічого не дублює."""

    async def write(self, dataset: MigrationDataset, items: Sequence[Any]) -> MigrationWrite:
        ...

    async def count(self, dataset: MigrationDataset) -> int:
        ...

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        ...

    async def clear(self, dataset: MigrationDataset) -> int:
        """Очищення набору перед перенесенням «з нуля» (--restart)."""
        ...


@runtime_checkable
class MigrationLedger(Protocol):
    """Місця зупинки й підсумки запусків міграції даних."""

    async def load(self, plan: MigrationPlan, dataset: MigrationDataset) -> MigrationCheckpoint | None:
        ...

    async def save(self, checkpoint: MigrationCheckpoint) -> None:
        ...

    async def reset(self, plan: MigrationPlan) -> None:
        ...

    async def record(self, report: Mapping[str, Any]) -> None:
        """Підсумок завершеного запуску — для журналу міграцій."""
        ...

    async def history(self, limit: int = 20) -> list[dict[str, Any]]:
        ...


# --------------------------------------------------------------------------
# Аналітичне сховище й потік змін (п. 4.12)
# --------------------------------------------------------------------------


@runtime_checkable
class ChangeFeed(Protocol):
    """Потік змін документного сховища (change data capture) — пригоди."""

    async def position(self) -> int | None:
        ...

    async def changes(self, token: str | None, start_at: int | None, batch_size: int,
                      max_wait_ms: int) -> AsyncIterator[ChangeBatch]:
        """Пакети змін після `token` (або від часу кластера `start_at`); порожній
        пакет — змін не було `max_wait_ms` мілісекунд."""
        ...


@runtime_checkable
class AnalyticsStore(Protocol):
    """Стовпцеве сховище аналітики: рядки-проєкції пригод і групування ніш."""

    async def write_rows(self, rows: Sequence[AnalyticsRow]) -> int:
        ...

    async def size(self) -> int:
        """Скільки пригод у сховищі (без надгробків видалених)."""
        ...

    async def niche(self, dimension: CatalogDimension, scope: CatalogScope) -> MergedAggregate:
        ...

    async def load_state(self) -> AnalyticsSyncState | None:
        ...

    async def save_state(self, state: AnalyticsSyncState) -> None:
        ...

    async def truncate(self) -> None:
        ...


# --------------------------------------------------------------------------
# Реплікація й стан вузлів (етап 21)
# --------------------------------------------------------------------------


@runtime_checkable
class ClusterInspector(Protocol):
    """Стан вузлів усіх сховищ: набори реплік документного сховища, вузли
    реляційного з реплікацією, решта сховищ."""

    async def routers(self) -> list[dict[str, Any]]:
        """Маршрутизатори документного сховища: адреса, доступність, затримка."""
        ...

    async def replica_sets(self) -> list[ReplicaSetStatus]:
        """Сервер конфігурації й шарди — набори реплік з членами й ролями."""
        ...

    async def relational(self) -> list[DatabaseNode]:
        ...

    async def services(self) -> dict[str, dict[str, Any]]:
        """Пошуковий рушій, граф, Redis, стовпцеве сховище: доступність і головні числа."""
        ...


@runtime_checkable
class ReplicationControl(Protocol):
    """Керування ролями вузлів (дії адміністратора під час демонстрації й відновлення)."""

    async def step_down(self, replica_set: str, seconds: int = 30) -> str:
        """Первинний вузол набору поступається роллю: набір обирає новий. Повертає
        адресу вузла, що поступився."""
        ...

    async def promote_standby(self) -> str:
        """Standby реляційного сховища стає primary (після втрати primary)."""
        ...

