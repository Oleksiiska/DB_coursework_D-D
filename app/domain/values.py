"""Об'єкти-значення та переліки предметної області.

Доменний шар не залежить ні від чого: лише стандартна бібліотека.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field, fields
from datetime import datetime
from enum import Enum
from typing import Any, ClassVar, Protocol, runtime_checkable

#: Основа просторів імен детермінованих ключів (п. 2.8.3). Простір імен
#: виду документа — UUIDv5 від цієї адреси з назвою колекції в кінці,
#: наприклад …/settings для ігрових світів (app/data/README.md)
ID_NAMESPACE_URL = "https://github.com/Oleksiiska/DB_coursework_D-D/"


class SourceOrigin(str, Enum):
    """Шлях надходження документа (п. 2.1.2).

    Разом із видом документа однозначно вказує джерело з таблиці 2.1:
    підготовлені CSV — це SRD, FIREBALL або каталог itch.io залежно від виду.
    MANUAL — списки, складені вручну (app/data/): ігрові світи.
    """

    CSV = "csv"
    GENERATED = "generated"
    CRAWLER = "crawler"
    MANUAL = "manual"


class DocumentKind(str, Enum):
    """Вид документа на шляху запису.

    За видом конвеєр обирає сховище, індекс і правила валідації.
    Кожному виду відповідає власний файл підготовлених даних; ігрові
    світи — список, складений вручну, у тому самому форматі.
    """

    ADVENTURE = "adventure"
    AUTHOR = "author"
    TAG = "tag"
    SETTING = "setting"
    MONSTER = "monster"
    CHARACTER = "character"
    ENCOUNTER = "encounter"
    PARTICIPATION = "participation"

    @property
    def is_indexed(self) -> bool:
        """Чи індексується текст документів цього виду для повнотекстового пошуку.

        Правило предметної області, а не обробника: новий вид документа
        оголошується тут і не потребує зміни коду шляху запису.
        """
        return self in (DocumentKind.ADVENTURE, DocumentKind.MONSTER, DocumentKind.ENCOUNTER)

    @property
    def plural(self) -> str:
        """Назва колекції й виду пошуку: adventures, monsters, encounters…"""
        return f"{self.value}s"

    def natural_id(self, natural_key: str) -> str:
        """Детермінований ключ документа — UUID версії 5 від природного ключа (п. 2.8.3).

        Природний ключ: itch_id для пригод із каталогу, index SRD для
        монстрів, profile_url або псевдонім для авторів, нормалізована
        назва для тегів, slug для світів, пара «name:controller_id» для
        персонажів. Повторно завантажений документ отримує той самий ключ,
        тож запис ідемпотентний.
        """
        namespace = uuid.uuid5(uuid.NAMESPACE_URL, ID_NAMESPACE_URL + self.plural)
        return str(uuid.uuid5(namespace, natural_key))


class HpStatus(str, Enum):
    """Статус здоров'я. Перелік виміряний на реальних даних (п. 2.5.4)."""

    HEALTHY = "Healthy"
    INJURED = "Injured"
    BLOODIED = "Bloodied"
    CRITICAL = "Critical"
    DEAD = "Dead"


class TagCategory(str, Enum):
    TYPE = "Types"
    GAMEPLAY = "Gameplay"
    FORMAT = "Format"
    THEME = "Theme"


class QueryStatus(str, Enum):
    FOUND = "FOUND"
    EMPTY = "EMPTY"


class SortOrder(str, Enum):
    """Порядок видачі (група запитів 9)."""

    RELEVANCE = "relevance"
    RATING = "rating"
    REVIEWS = "reviews"
    YEAR = "year"
    #: Тривалість: коротші спершу; DURATION_DESC — довші спершу, тож зміна
    #: верхньої межі тривалості змінює й першу сторінку видачі
    DURATION = "duration"
    DURATION_DESC = "duration_desc"
    #: Популярність за діями користувачів (блок K): поля індексу оновлюються
    #: пакетом раз на кілька секунд, а не на кожну подію (п. 4.4)
    LIKES = "likes"
    DOWNLOADS = "downloads"


@dataclass(frozen=True, slots=True)
class LevelRange:
    """Діапазон рівнів персонажів. Межі можуть бути невідомі."""

    minimum: int | None = None
    maximum: int | None = None

    def covers(self, level: int) -> bool:
        """Чи підходить пригода партії вказаного рівня.

        Невідомий діапазон не підходить жодному рівню: запис доступний
        через пошук, але не потрапляє у видачу з фільтром (таблиця 1.5).
        """
        if self.minimum is None or self.maximum is None:
            return False
        return self.minimum <= level <= self.maximum

    def overlaps(self, other: LevelRange) -> bool:
        """Чи перетинаються діапазони — для побудови ланцюжка кампанії."""
        if None in (self.minimum, self.maximum, other.minimum, other.maximum):
            return False
        return self.minimum <= other.maximum and other.minimum <= self.maximum  # type: ignore[operator]


@dataclass(frozen=True, slots=True)
class PartySize:
    minimum: int | None = None
    maximum: int | None = None

    def fits(self, players: int) -> bool:
        """Чи розрахована пригода на вказану кількість гравців (невідомо — ні)."""
        if self.minimum is None or self.maximum is None:
            return False
        return self.minimum <= players <= self.maximum


@dataclass(frozen=True, slots=True)
class Money:
    """Ціна після нормалізації валют (у джерелі — $, £, EUR)."""

    amount: float | None = None
    currency: str = "USD"

    @property
    def is_free(self) -> bool:
        """Безкоштовна — ціна нульова або відсутня (таблиця А.2, поле is_free)."""
        return self.amount is None or self.amount == 0


def challenge_window(level: int, party_size: int = 4) -> tuple[float, float]:
    """Діапазон рівня небезпеки супротивника для партії (групи запитів 3 і 6).

    Нижня межа — чверть рівня партії: слабші істоти загрожують лише
    великою групою. Верхня — рівень партії + 2 з поправкою на розмір
    партії відносно типових чотирьох гравців. Тим самим правилом генератор
    добирає монстрів пригоди (таблиця 2.13), а пошук — монстрів під партію.
    """
    level = max(1, min(20, level))
    high = level + 2 + (party_size - 4) / 2
    low = level / 4
    return low, max(low, high)


def _canonical_json(values: dict[str, Any]) -> str:
    return json.dumps(values, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _active_values(spec: Any) -> dict[str, Any]:
    """Задані поля специфікації: без None і порожніх переліків;
    значення-переліки впорядковано, тож порядок вибору не змінює ключа."""
    values: dict[str, Any] = {}
    for f in fields(spec):
        value = getattr(spec, f.name)
        if value is None or (isinstance(value, (tuple, list, set, frozenset)) and not value):
            continue
        if isinstance(value, (tuple, list, set, frozenset)):
            value = sorted(value)
        values[f.name] = value
    return values


# --------------------------------------------------------------------------
# Специфікації пошуку
# --------------------------------------------------------------------------


@runtime_checkable
class SearchSpecification(Protocol):
    """Спільний контракт обмежень видачі.

    Кожен вид пошуку має власний набір фільтрів, але всі вони
    однаково беруть участь у формуванні ключа кешу.
    """

    def is_empty(self) -> bool:
        ...

    def cache_fragment(self) -> str:
        """Стабільне впорядковане представлення для ключа кешу."""
        ...


@dataclass(frozen=True, slots=True)
class AdventureFilters:
    """Обмеження видачі пригод (групи запитів 2 і 6).

    Поля відповідають фільтрам інтерфейсу (таблиця 4.16): рівень
    персонажів, кількість гравців, тривалість (від і до), система,
    складність, світ, теги, безкоштовність, мова видання, рік. Потреба в
    додаткових книгах правил не визначається (таблиця 1.5), тому такого
    фільтра немає.
    """

    level: int | None = None
    players: int | None = None
    system: str | None = None
    difficulty: int | None = None
    tags: tuple[str, ...] = ()
    setting_id: str | None = None
    is_free: bool | None = None
    max_duration_hours: float | None = None
    #: Нижня межа тривалості: «від 4 год» відсікає короткі пригоди, тож видача
    #: «від 4» і «від 8» різна навіть без верхньої межі
    min_duration_hours: float | None = None
    publication_language: str | None = None
    year_from: int | None = None
    year_to: int | None = None

    def is_empty(self) -> bool:
        return not _active_values(self)

    def cache_fragment(self) -> str:
        return _canonical_json(_active_values(self))


@dataclass(frozen=True, slots=True)
class MonsterFilters:
    """Обмеження видачі монстрів (група запитів 3).

    Рівень партії перекладається в діапазон рівня небезпеки
    (`challenge_window`); явно задані межі його звужують.
    """

    challenge_min: float | None = None
    challenge_max: float | None = None
    party_level: int | None = None
    creature_type: str | None = None
    environment: str | None = None

    def is_empty(self) -> bool:
        return not _active_values(self)

    def cache_fragment(self) -> str:
        return _canonical_json(_active_values(self))

    def challenge_bounds(self) -> tuple[float | None, float | None]:
        """Підсумкові межі рівня небезпеки з урахуванням рівня партії."""
        low, high = self.challenge_min, self.challenge_max
        if self.party_level is not None:
            party_low, party_high = challenge_window(self.party_level)
            low = party_low if low is None else max(low, party_low)
            high = party_high if high is None else min(high, party_high)
        return low, high


@dataclass(frozen=True, slots=True)
class EncounterFilters:
    """Обмеження видачі зустрічей для пошуку за наративом (таблиця 4.12).

    Зустрічі-викиди тривалістю понад 8 годин за замовчуванням виключено
    (п. 2.5.6): це політика видачі, а не фільтр користувача, тож порожньою
    вважається специфікація, у якій лише вона й задана.
    """

    command: str | None = None
    min_rounds: int | None = None
    max_rounds: int | None = None
    exclude_abandoned: bool = True

    def is_empty(self) -> bool:
        return self.command is None and self.min_rounds is None and self.max_rounds is None and self.exclude_abandoned

    def cache_fragment(self) -> str:
        return _canonical_json(_active_values(self))


@dataclass(frozen=True, slots=True)
class Page:
    """Сторінка видачі: 20 результатів (п. 4.6)."""

    number: int = 1
    size: int = 20

    @property
    def offset(self) -> int:
        return (max(1, self.number) - 1) * self.size


@dataclass(frozen=True, slots=True)
class Snippet:
    """Фрагмент тексту з позиціями збігів для підсвічування.

    Позиції — пари [початок, кінець) у символах `text`; розмітку
    (тег mark) накладає подання, домен про HTML не знає.
    """

    field_name: str
    text: str
    highlights: tuple[tuple[int, int], ...] = ()


@dataclass(frozen=True, slots=True)
class SearchHits:
    """Результат пошуку в індексі.

    Індекс повертає лише ідентифікатори й фрагменти; повні документи
    читаються з документного сховища за ключами.
    """

    ids: tuple[str, ...] = ()
    snippets: dict[str, tuple[Snippet, ...]] = field(default_factory=dict)
    total: int = 0
    #: Кількість знайдених документів за кожним тегом — агрегація в тому
    #: самому запиті, що й пошук (група запитів 2, таблиця 1.2)
    tag_counts: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class QueuedBatch:
    """Пакет документів, отриманий із черги.

    Ідентифікатор потрібен для підтвердження обробки: непідтверджений
    пакет черга доставить повторно.
    """

    batch_id: str
    documents: list[dict] = field(default_factory=list)
    #: Номер спроби: 0 — пакет від джерела, 1 і далі — відкладена частина,
    #: повернута в чергу після відновлення розділу сховища (п. 4.4)
    attempt: int = 0


@dataclass(frozen=True, slots=True)
class SourceStats:
    """Звіт джерела про один пакет (п. 4.8, таблиця 4.14).

    Скільки ресурсів запитано, скільки отримано успішно, скільки запитів
    завершилися помилкою чи обмеженням частоти, скільки адрес пропущено
    за robots.txt. Для краулера додано етап обходу та кількість адрес
    етапу, виявлених і оброблених у цьому пакеті, — з них панель показує
    поточний етап. Читання CSV і генератор звітують лише кількістю записів.
    """

    requested: int = 0
    succeeded: int = 0
    failed: int = 0
    throttled: int = 0
    robots_skipped: int = 0
    stage: str | None = None
    discovered: int = 0
    completed: int = 0


@dataclass(frozen=True, slots=True)
class SourceBatch:
    """Пакет від джерела: сирі документи разом зі звітом джерела.

    Лічильники рахуються там, де ресурси завантажуються, а адаптери
    джерел не залежать від інших портів: процес-джерело сам передає
    звіт у MetricsSink.
    """

    documents: list[dict] = field(default_factory=list)
    stats: SourceStats = field(default_factory=SourceStats)


@dataclass(frozen=True, slots=True)
class ShardKey:
    """Ключ розподілу документа між вузлами.

    `value` — номер кошика 0–1023 рядком із чотирьох цифр («0517»), саме
    він зберігається в полі shard_key; `shard_index` — шард, за яким
    закріплено зону з цим кошиком.
    """

    value: str
    shard_index: int


@dataclass(frozen=True, slots=True)
class ZoneBounds:
    """Зона — діапазон значень shard_key [lower, upper), закріплений за одним
    шардом (п. 4.3). Кошики shard_key — логічні партиції колекції пригод, зона
    об'єднує суміжні кошики одного шарда; None на краях — MinKey і MaxKey.
    """

    index: int
    lower: str | None
    upper: str | None

    @property
    def last(self) -> str | None:
        """Останній кошик зони; None — зона тягнеться до MaxKey."""
        return None if self.upper is None else f"{int(self.upper) - 1:04d}"

    @property
    def label(self) -> str:
        """Перший і останній кошик зони: «0000–0341»."""
        return f"{self.lower or '0000'}–{self.last or '1023'}"


# --------------------------------------------------------------------------
# Аналітика ніш каталогу (група запитів 11, п. 4.12)
# --------------------------------------------------------------------------


class CatalogDimension(str, Enum):
    """За чим групуються пригоди в аналітиці ніш."""

    TAG = "tag"
    SYSTEM = "system"
    SETTING = "setting"
    TIER = "tier"
    YEAR = "year"


class CatalogScope(str, Enum):
    """Частина каталогу, за якою рахується аналітика: увесь каталог, модулі
    itch.io (підготовлені CSV і краулер) або згенеровані пригоди."""

    ALL = "all"
    COLLECTED = "collected"
    GENERATED = "generated"

    @property
    def origins(self) -> tuple[str, ...] | None:
        """Значення provenance.origin частини; None — без обмеження."""
        if self is CatalogScope.COLLECTED:
            return (SourceOrigin.CSV.value, SourceOrigin.CRAWLER.value)
        if self is CatalogScope.GENERATED:
            return (SourceOrigin.GENERATED.value,)
        return None


class NicheOrder(str, Enum):
    """Порядок ніш у звіті: за насиченістю (кількістю пригод) або за оцінкою."""

    COUNT = "count"
    RATING = "rating"


#: Рівні гри (tiers of play) D&D 5e: межі рівнів персонажів кожного з чотирьох
PLAY_TIERS: tuple[tuple[int, int], ...] = ((1, 4), (5, 10), (11, 16), (17, 20))


def play_tier(level: int | None) -> int | None:
    """Рівень гри за мінімальним рівнем персонажів пригоди: 1–4 → 1, 5–10 → 2,
    11–16 → 3, 17–20 → 4; невідомий рівень — None."""
    if level is None:
        return None
    for tier, (_, highest) in enumerate(PLAY_TIERS, start=1):
        if level <= highest:
            return tier
    return len(PLAY_TIERS)


#: Кошики гістограми оцінок по 0,5 бала на шкалі 0–5 itch.io
RATING_BINS = 10


@dataclass(frozen=True, slots=True)
class NicheStats:
    """Агрегат ніші — моноїд: `combine` асоціативне й комутативне, одиниця —
    порожній агрегат. Тому часткові агрегати зон зводяться в будь-якому
    порядку й групуванні, а результат не залежить від того, котрий шард
    відповів першим (етап reduce, п. 4.12).

    Усі поля розкладні: кількості й суми додаються (дистрибутивні показники),
    середні обчислюються зі зведених сум і кількостей (алгебраїчні), мінімум
    і максимум року теж дистрибутивні. Медіана — холістичний показник, її не
    скласти з медіан зон, тож агрегат несе гістограму оцінок `rating_bins`.
    """

    adventures: int = 0
    #: Пригоди з каталогу itch.io (origin csv або crawler)
    collected: int = 0
    rated: int = 0
    rating_sum: float = 0.0
    rating_bins: tuple[int, ...] = (0,) * RATING_BINS
    ratings_total: int = 0
    reviews_total: int = 0
    free: int = 0
    #: Платні пригоди (ціна понад 0 у доларах) і сума їхніх цін
    priced: int = 0
    price_sum: float = 0.0
    #: Пригоди з відомою тривалістю й сума тривалостей у годинах
    timed: int = 0
    duration_sum: float = 0.0
    year_min: int | None = None
    year_max: int | None = None

    def combine(self, other: NicheStats) -> NicheStats:
        return NicheStats(
            adventures=self.adventures + other.adventures,
            collected=self.collected + other.collected,
            rated=self.rated + other.rated,
            rating_sum=self.rating_sum + other.rating_sum,
            rating_bins=tuple(a + b for a, b in zip(self.rating_bins, other.rating_bins)),
            ratings_total=self.ratings_total + other.ratings_total,
            reviews_total=self.reviews_total + other.reviews_total,
            free=self.free + other.free,
            priced=self.priced + other.priced,
            price_sum=self.price_sum + other.price_sum,
            timed=self.timed + other.timed,
            duration_sum=self.duration_sum + other.duration_sum,
            year_min=_least(self.year_min, other.year_min, min),
            year_max=_least(self.year_max, other.year_max, max),
        )

    @property
    def avg_rating(self) -> float | None:
        return self.rating_sum / self.rated if self.rated else None

    @property
    def free_share(self) -> float | None:
        return self.free / self.adventures if self.adventures else None

    @property
    def avg_price(self) -> float | None:
        """Середня ціна платних пригод у доларах."""
        return self.price_sum / self.priced if self.priced else None

    @property
    def avg_duration(self) -> float | None:
        return self.duration_sum / self.timed if self.timed else None

    @property
    def collected_share(self) -> float | None:
        return self.collected / self.adventures if self.adventures else None

    def median_rating(self) -> float | None:
        """Оцінка медіани за гістограмою з лінійною інтерполяцією всередині
        кошика; похибка не більша за ширину кошика (0,5 бала)."""
        if not self.rated:
            return None
        width = 5 / RATING_BINS
        half = self.rated / 2
        seen = 0
        for index, count in enumerate(self.rating_bins):
            if count and seen + count >= half:
                return round(index * width + (half - seen) / count * width, 2)
            seen += count
        return 5.0


def _least(a: int | None, b: int | None, pick) -> int | None:
    """Мінімум або максимум, у якому невідоме значення не бере участі."""
    if a is None:
        return b
    if b is None:
        return a
    return pick(a, b)


@dataclass(frozen=True, slots=True)
class ReadSnapshot:
    """Момент у часі кластера, на якому читаються всі зони одного запиту.

    Часткові результати шардів узгоджені між собою, навіть коли генератор
    безперервно пише нові пригоди (читання snapshot). `token` — непрозоре для
    домену значення сховища, `at` — відповідний час для показу.
    """

    token: str
    at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ZonePartial:
    """Результат етапу map для однієї зони: агрегати груп, обчислені на шарді
    зони, — назад передаються лише вони, а не документи.

    `groups` — агрегат за ключем групи (порожній рядок — значення не вказано),
    `documents` — скільки пригод зони потрапило в запит, `shard` — шард, на
    який маршрутизатор надіслав запит (за планом explain), `host` — вузол
    набору реплік цього шарда, обраний за перевагою читання аналітики (з
    наборами реплік — вторинний, тож запит не займає первинного, що приймає запис).
    """

    zone: ZoneBounds
    groups: dict[str, NicheStats] = field(default_factory=dict)
    documents: int = 0
    shard: str | None = None
    elapsed_ms: int = 0
    host: str | None = None


@dataclass(frozen=True, slots=True)
class MergedAggregate:
    """Той самий запит, виконаний сховищем як одна розподілена агрегація.

    Маршрутизатор сам ділить конвеєр на частину, що виконується на кожному
    шарді (`shards_part`), і частину злиття (`merger_part`); `merge_type` —
    де відбувається злиття. Результат слугує звіркою для явного map-reduce.
    """

    groups: dict[str, NicheStats] = field(default_factory=dict)
    documents: int = 0
    elapsed_ms: int = 0
    shards: tuple[str, ...] = ()
    shards_part: tuple[str, ...] = ()
    merger_part: tuple[str, ...] = ()
    merge_type: str | None = None


@dataclass(slots=True)
class Provenance:
    """Походження документа, перелік похідних полів і версія.

    Версія — час, коли джерело передало документ у чергу, у мікросекундах
    від початку епохи (його ставить спільний крок публікації, п. 4.8).
    Повторна доставка того самого пакета версію не змінює, тож запис
    старішої версії поверх новішої сховища пропускають (п. 4.4). Нуль —
    версія невідома: документ, опублікований до появи версій.
    """

    origin: SourceOrigin
    derived_fields: list[str] = field(default_factory=list)
    version: int = 0

    def mark_derived(self, field_name: str) -> None:
        """Позначає поле як отримане обчисленням або розбором тексту."""
        if field_name not in self.derived_fields:
            self.derived_fields.append(field_name)


# --------------------------------------------------------------------------
# Розділи документного сховища й відкладений запис (п. 4.4)
# --------------------------------------------------------------------------

#: Розділ нешардованих колекцій — первинний шард бази
PRIMARY_PARTITION = "primary"


def zone_partition(zone_index: int) -> str:
    """Назва розділу зони: «zone1» для зони з індексом 0 — як у docker/mongo-init.js."""
    return f"zone{zone_index + 1}"


#: Межа відкладених частин відносно межі черги: понад стільки частин джерела
#: стають на паузу (зворотний тиск), а адміністратор отримує сповіщення про
#: переповнення й обирає дію — вивантажити частини на диск чи очистити (п. 4.4)
DEFERRED_LIMIT_FACTOR = 3


@dataclass(frozen=True, slots=True)
class DeferredPart:
    """Відкладена частина пакета — документи розділів, недоступних на момент запису.

    `payload` — документи JSON-масивом саме в тому вигляді, в якому частину
    відкладено: вивантаження на диск і повернення переносять його без розбору,
    тож документ повертається в чергу байт у байт (з тією самою версією).
    """

    entry_id: str
    partitions: tuple[str, ...]
    attempt: int
    documents: int
    payload: str
    due: float = 0.0
    deferred_at: str | None = None
    reason: str = ""


@dataclass(frozen=True, slots=True)
class SpoolFile:
    """Файл вивантажених на диск відкладених частин (JSON Lines: рядок — частина)."""

    name: str
    parts: int
    documents: int
    size_bytes: int
    created_at: datetime
    partitions: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RelocationOutcome:
    """Підсумок перерозподілу: документи недоступних зон записано в живі (п. 4.4).

    `targets` — ключ документа → зона, куди його тимчасово розміщено;
    `failed_keys` — документи, яких не вдалося розмістити (живої зони немає або
    й вона впала), і `partitions` — їхні домашні зони: ці документи йдуть у
    відкладений запис, як і без перерозподілу.
    """

    saved: int = 0
    targets: dict[str, str] = field(default_factory=dict)
    failed_keys: tuple[str, ...] = ()
    partitions: tuple[str, ...] = ()


# --------------------------------------------------------------------------
# Журнал подій процесів (п. 4.10)
# --------------------------------------------------------------------------

#: Рівні журналу від найдокладнішого; CRITICAL показується разом з ERROR
LOG_LEVELS: tuple[str, ...] = ("DEBUG", "INFO", "WARNING", "ERROR")
_LOG_RANK = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}


def log_level_rank(level: str) -> int:
    """Числовий рівень за назвою; невідома назва — як INFO."""
    return _LOG_RANK.get(str(level).upper(), 20)


@dataclass(frozen=True, slots=True)
class LogRecord:
    """Запис журналу будь-якого процесу: ідентифікатор у спільному потоці,
    час, рівень, підсистема (ім'я журналу), процес і текст."""

    record_id: str
    time: datetime
    level: str
    logger: str
    process: str
    message: str


@dataclass(frozen=True, slots=True)
class LogFilter:
    """Умови відбору записів журналу: мінімальний рівень, підсистема разом
    із дочірніми (db охоплює db.mongo), процес і підрядок без урахування регістру."""

    min_level: str = "DEBUG"
    logger: str | None = None
    process: str | None = None
    text: str | None = None

    def __post_init__(self) -> None:
        if str(self.min_level).upper() not in LOG_LEVELS:
            raise ValueError(f"min_level: невідомий рівень {self.min_level!r}")

    def matches(self, record: LogRecord) -> bool:
        if log_level_rank(record.level) < log_level_rank(self.min_level):
            return False
        if self.logger and not (record.logger == self.logger or record.logger.startswith(self.logger + ".")):
            return False
        if self.process and not record.process.startswith(self.process):
            return False
        if self.text:
            needle = self.text.casefold()
            return needle in record.message.casefold() or needle in record.logger.casefold()
        return True


# --------------------------------------------------------------------------
# Видалення даних з консолі
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PurgeCriteria:
    """Що видалити. Порожні умови для вибраних видів — усі документи цих
    видів; дата, зона й тег стосуються лише пригод (лише вони мають час
    додавання, ключ розподілу й теги). `everything` — усі види в усіх сховищах.
    """

    kinds: tuple[DocumentKind, ...] = ()
    origins: tuple[SourceOrigin, ...] = ()
    created_before: datetime | None = None
    #: Номер зони з командного рядка (1 — перша) і її межі shard_key,
    #: які підставляє сценарій видалення за доменною службою ключа розподілу
    zone: int | None = None
    zone_bounds: ZoneBounds | None = None
    tag: str | None = None
    everything: bool = False
    #: Конкретні документи за ключами — видалення пригоди адміністратором з
    #: інтерфейсу (блок K) і прибирання перевірочних документів (tools/failover)
    ids: tuple[str, ...] = ()

    def validate(self, zone_count: int) -> list[str]:
        reasons: list[str] = []
        if self.everything and (self.kinds or self.origins or self.created_before or self.zone is not None
                                or self.tag or self.ids):
            reasons.append("--all не поєднується з іншими умовами")
        if not self.everything and not self.kinds:
            reasons.append("вкажіть --all або хоча б один --kind")
        only_adventures = self.created_before is not None or self.zone is not None or self.tag
        if only_adventures and tuple(self.kinds) != (DocumentKind.ADVENTURE,):
            reasons.append("--older-than, --zone і --tag застосовні лише до --kind adventure")
        if self.ids and len(self.kinds) != 1:
            reasons.append("ключі документів застосовні лише до одного виду")
        if self.zone is not None and not 1 <= self.zone <= zone_count:
            reasons.append(f"--zone: зона від 1 до {zone_count}")
        return reasons

    def describe(self) -> str:
        if self.everything:
            return "усі документи всіх видів"
        parts = [", ".join(kind.value for kind in self.kinds)]
        if self.origins:
            parts.append("походження " + ", ".join(origin.value for origin in self.origins))
        if self.created_before is not None:
            parts.append(f"додані раніше {self.created_before.isoformat()}")
        if self.zone is not None:
            parts.append(f"зона {self.zone}")
        if self.tag:
            parts.append(f"тег {self.tag}")
        if self.ids:
            shown = ", ".join(self.ids[:3]) + (f" і ще {len(self.ids) - 3}" if len(self.ids) > 3 else "")
            parts.append(f"ключі {shown}")
        return "; ".join(parts)


# --------------------------------------------------------------------------
# Користувачі, ролі й дії користувачів (блок K)
# --------------------------------------------------------------------------


class Role(str, Enum):
    """Роль зареєстрованого користувача.

    Гість (без входу) ролі не має: він читає й шукає, але не змінює даних.
    user — лайк, власний відгук, завантаження; admin — те саме, а також
    часткове видалення даних, модерація відгуків, керування швидкістю
    генерації, рівнями журналу й розміщенням даних за шардами та перегляд
    журналу.
    """

    USER = "user"
    ADMIN = "admin"


class Permission(str, Enum):
    """Дія, право на яку перевіряє сценарій (матриця «дія × роль»)."""

    LIKE = "like"
    REVIEW = "review"
    DOWNLOAD = "download"
    #: Видалення чужого відгуку
    MODERATE_REVIEWS = "moderate_reviews"
    #: Часткове видалення даних: пригода з усіма її слідами, видалення за умовами
    DELETE_DATA = "delete_data"
    #: Швидкість генерації, рівні журналу й розміщення даних за шардами
    CONFIGURE = "configure"
    #: Сервісне вікно «Журнал»
    VIEW_JOURNAL = "view_journal"


#: Матриця «дія × роль». Гість — порожня множина: лише читання й пошук
ROLE_PERMISSIONS: dict[Role | None, frozenset[Permission]] = {
    None: frozenset(),
    Role.USER: frozenset({Permission.LIKE, Permission.REVIEW, Permission.DOWNLOAD}),
    Role.ADMIN: frozenset(Permission),
}


def permissions_of(role: Role | None) -> frozenset[Permission]:
    """Права ролі; None — гість."""
    return ROLE_PERMISSIONS[role]


@dataclass(frozen=True, slots=True)
class Session:
    """Сеанс користувача після входу: хто діє і з якою роллю.

    Сам токен сеансу в домені не з'являється: його видає й перевіряє
    сховище сеансів, а сценарії отримують лише цей об'єкт.
    """

    user_id: str
    login: str
    role: Role
    #: Час входу, секунди від початку епохи
    issued_at: float = 0.0

    def can(self, permission: Permission) -> bool:
        return permission in permissions_of(self.role)


@dataclass(frozen=True, slots=True)
class ActivityDelta:
    """Приріст лічильників активності пригоди за один крок запису."""

    likes: int = 0
    downloads: int = 0

    def __add__(self, other: "ActivityDelta") -> "ActivityDelta":
        return ActivityDelta(self.likes + other.likes, self.downloads + other.downloads)

    @property
    def is_zero(self) -> bool:
        return self.likes == 0 and self.downloads == 0


@dataclass(frozen=True, slots=True)
class ShardLayout:
    """Куди документне сховище складає дані (етап E, «1 вузол проти 3»).

    Ключ розподілу ділить пригоди на зони; кожну зону обслуговує один або
    кілька шардів. `in_use` — скільки шардів тримають дані (1–3), якщо
    призначення стандартне, і `None`, якщо зони розкладено інакше. `settled`
    — фрагменти колекцій уже лежать на шардах своїх зон: після зміни
    призначення балансувальник переносить їх у фоні й перенесення триває.
    """

    #: Кластер шардований і відповідає; на одному вузлі без mongos — ні
    available: bool = False
    #: Усі шарди кластера за назвою
    shards: tuple[str, ...] = ()
    #: Зона → шарди, що її обслуговують
    zones: dict[str, tuple[str, ...]] = field(default_factory=dict)
    #: Колекція → шард → кількість фрагментів
    chunks: dict[str, dict[str, int]] = field(default_factory=dict)
    #: Скільки фрагментів лежить на шардах, що вже не обслуговують жодної зони, і
    #: чекає перенесення (з 3 шардів на 1 — це фрагменти shard2 і shard3)
    moving: int = 0
    settled: bool = True
    in_use: int | None = None

    #: Допустима кількість шардів, що тримають дані
    VALID_COUNTS: ClassVar[tuple[int, ...]] = (1, 2, 3)


# --------------------------------------------------------------------------
# Міграції (етап 16): версії схем сховищ і перенесення даних між СУБД
# --------------------------------------------------------------------------


class StoreKind(str, Enum):
    """Сховище, схему якого ведуть версійні міграції (етап 16)."""

    MONGO = "mongo"
    POSTGRES = "postgres"
    CLICKHOUSE = "clickhouse"


@dataclass(frozen=True, slots=True)
class SchemaVersion:
    """Версійна міграція схеми одного сховища: застосована або очікувана.

    Номер версії — порядок застосування; контрольна сума — від тексту
    міграції: змінений після застосування файл видно одразу, а не тоді,
    коли розійдуться два стенди.
    """

    store: StoreKind
    version: int
    name: str
    checksum: str
    applied_at: datetime | None = None
    duration_ms: int | None = None

    @property
    def label(self) -> str:
        return f"{self.version:04d}_{self.name}"


class MigrationDataset(str, Enum):
    """Набір даних, що переноситься між сховищами за один крок плану."""

    USERS = "users"
    LIKES = "likes"
    ACTIVITY = "activity"
    ADVENTURES = "adventures"


class MigrationPlan(str, Enum):
    """План перенесення даних між СУБД (етап 16).

    accounts-to-postgres — користувачі, лайки й активність пригод (лічильники
    й відгуки) з MongoDB у PostgreSQL: реляційні дані з зовнішніми ключами й
    транзакціями переїжджають у реляційне сховище; accounts-to-mongo —
    зворотний план (відкат перемикання). adventures-to-clickhouse — початкове
    завантаження пригод у стовпцеве сховище аналітики, далі його веде потік
    змін (п. 4.12).
    """

    ACCOUNTS_TO_POSTGRES = "accounts-to-postgres"
    ACCOUNTS_TO_MONGO = "accounts-to-mongo"
    ADVENTURES_TO_CLICKHOUSE = "adventures-to-clickhouse"

    @property
    def datasets(self) -> tuple[MigrationDataset, ...]:
        """Набори в порядку перенесення: користувачі першими — лайки й відгуки
        посилаються на них зовнішнім ключем."""
        if self is MigrationPlan.ADVENTURES_TO_CLICKHOUSE:
            return (MigrationDataset.ADVENTURES,)
        return (MigrationDataset.USERS, MigrationDataset.LIKES, MigrationDataset.ACTIVITY)

    @property
    def source(self) -> StoreKind:
        return StoreKind.POSTGRES if self is MigrationPlan.ACCOUNTS_TO_MONGO else StoreKind.MONGO

    @property
    def target(self) -> StoreKind:
        if self is MigrationPlan.ACCOUNTS_TO_POSTGRES:
            return StoreKind.POSTGRES
        if self is MigrationPlan.ADVENTURES_TO_CLICKHOUSE:
            return StoreKind.CLICKHOUSE
        return StoreKind.MONGO


@dataclass(slots=True)
class MigrationCheckpoint:
    """Місце зупинки перенесення одного набору даних.

    Ключі переносяться за зростанням, тож перерваний запуск продовжується
    після `last_key`; повторний запис уже перенесеного нічого не дублює —
    ціль записує за ключем.
    """

    plan: MigrationPlan
    dataset: MigrationDataset
    last_key: str | None = None
    copied: int = 0
    skipped: int = 0
    started_at: datetime | None = None
    updated_at: datetime | None = None
    finished_at: datetime | None = None
    #: Ключі пропущених записів (не більше тисячі) — для звірки після перерви
    skipped_keys: list[str] = field(default_factory=list)

    @property
    def finished(self) -> bool:
        return self.finished_at is not None


@dataclass(frozen=True, slots=True)
class MigrationWrite:
    """Результат запису пакета в ціль: записано, пропущено й чому
    (наприклад, лайк користувача, якого немає, — порушення зовнішнього ключа)."""

    written: int
    skipped: int = 0
    reasons: tuple[str, ...] = ()
    #: Ключі пропущених записів — звірка не вважає їх розбіжністю
    skipped_keys: tuple[str, ...] = ()


# --------------------------------------------------------------------------
# Аналітичне (стовпцеве) сховище й потік змін (п. 4.12, етап 16)
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class AnalyticsRow:
    """Рядок стовпцевого сховища аналітики — проєкція пригоди на виміри й
    показники аналітики ніш.

    Групи кожного виміру й внесок пригоди обчислено заздалегідь тими самими
    правилами, що й еталон NicheAggregator (`group_keys`, `contribution`), тож
    запит групування стовпцевого сховища зводиться до підрахунків і сум за
    готовими стовпцями й дає той самий результат, що й map-reduce по шардах.
    `version` — момент зміни в документному сховищі (час кластера): з кількох
    версій рядка лишається новіша; `deleted` — ознака видалення (надгробок).
    """

    adventure_id: str
    origin: str = ""
    title: str = ""
    collected: bool = False
    tag_keys: tuple[str, ...] = ("",)
    system_key: str = ""
    setting_key: str = ""
    tier_key: str = ""
    year_key: str = ""
    published_year: int | None = None
    rating: float | None = None
    rating_bin: int | None = None
    ratings_count: int = 0
    reviews_count: int = 0
    is_free: bool = True
    price: float | None = None
    duration_hours: float | None = None
    created_at: datetime | None = None
    version: int = 0
    deleted: bool = False

    def key_for(self, dimension: "CatalogDimension") -> tuple[str, ...]:
        """Групи рядка за виміром — ті самі, що `NicheAggregator.group_keys`."""
        if dimension is CatalogDimension.TAG:
            return self.tag_keys
        return ({
            CatalogDimension.SYSTEM: self.system_key,
            CatalogDimension.SETTING: self.setting_key,
            CatalogDimension.TIER: self.tier_key,
            CatalogDimension.YEAR: self.year_key,
        }[dimension],)

    def stats(self) -> "NicheStats":
        """Внесок рядка в агрегат групи — розгортка `NicheAggregator.contribution`."""
        bins = [0] * RATING_BINS
        if self.rating_bin is not None:
            bins[self.rating_bin] = 1
        return NicheStats(
            adventures=1,
            collected=int(self.collected),
            rated=int(self.rating is not None),
            rating_sum=float(self.rating) if self.rating is not None else 0.0,
            rating_bins=tuple(bins),
            ratings_total=self.ratings_count,
            reviews_total=self.reviews_count,
            free=int(self.is_free),
            priced=int(self.price is not None),
            price_sum=float(self.price) if self.price is not None else 0.0,
            timed=int(self.duration_hours is not None),
            duration_sum=float(self.duration_hours) if self.duration_hours is not None else 0.0,
            year_min=self.published_year,
            year_max=self.published_year,
        )


def cluster_position(seconds: int, increment: int) -> int:
    """Час кластера документного сховища (секунди й порядковий номер операції)
    одним 64-бітним числом: порядок чисел — порядок змін, тож воно слугує
    версією рядка стовпцевого сховища."""
    return (int(seconds) << 32) | (int(increment) & 0xFFFFFFFF)


def position_time(position: int) -> datetime | None:
    """Момент часу кластера з `cluster_position`; 0 — невідомо."""
    from datetime import timezone

    return datetime.fromtimestamp(position >> 32, tz=timezone.utc) if position else None


@dataclass(frozen=True, slots=True)
class ChangeBatch:
    """Пакет змін документного сховища з потоку змін (CDC).

    `upserts` — пари (сутність, версія) для нових і змінених документів,
    `deletes` — пари (ключ, версія) видалених; `token` — непрозоре значення
    сховища, з якого потік продовжується після цього пакета; `position` —
    час кластера останньої зміни пакета.
    """

    upserts: tuple[tuple[Any, int], ...] = ()
    deletes: tuple[tuple[str, int], ...] = ()
    token: str | None = None
    position: int = 0
    #: Потік змін утратив позицію (журнал операцій уже перезаписано):
    #: стовпцеве сховище треба завантажити заново
    history_lost: bool = False

    @property
    def size(self) -> int:
        return len(self.upserts) + len(self.deletes)


@dataclass(frozen=True, slots=True)
class AnalyticsSyncState:
    """Де зупинилося ведення стовпцевого сховища потоком змін.

    `phase` — backfill (початкове завантаження ще триває) або stream (сховище
    наздогнало документне й веде його зміни); `position` — час кластера
    останньої застосованої зміни, з якого рахується відставання.
    """

    phase: str = "backfill"
    token: str | None = None
    position: int = 0
    applied_at: datetime | None = None
    events: int = 0
    started_at: datetime | None = None


# --------------------------------------------------------------------------
# Реплікація й стан вузлів (етап 21)
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReplicaMember:
    """Член набору реплік документного сховища, яким його бачить набір."""

    host: str
    state: str
    healthy: bool
    priority: float | None = None
    votes: int | None = None
    #: Відставання від первинного вузла, секунди (час останньої застосованої операції)
    lag_seconds: float | None = None
    uptime_seconds: int | None = None
    ping_ms: int | None = None
    sync_source: str | None = None
    message: str | None = None


@dataclass(frozen=True, slots=True)
class ReplicaSetStatus:
    """Набір реплік: шард або сервер конфігурації.

    Записує лише первинний вузол; більшість голосів потрібна і для виборів,
    і для підтвердження запису з w: majority, тож набір із трьох вузлів
    переживає втрату одного без зупинки запису.
    """

    name: str
    members: tuple[ReplicaMember, ...] = ()
    error: str | None = None
    #: config — сервер конфігурації кластера, shard — шард
    role: str = "shard"

    @property
    def primary(self) -> str | None:
        return next((m.host for m in self.members if m.state == "PRIMARY"), None)

    @property
    def voting(self) -> int:
        return sum(1 for m in self.members if (m.votes if m.votes is not None else 1) > 0)

    @property
    def majority(self) -> int:
        return self.voting // 2 + 1

    @property
    def healthy_voting(self) -> int:
        return sum(1 for m in self.members if m.healthy and (m.votes if m.votes is not None else 1) > 0)


@dataclass(frozen=True, slots=True)
class DatabaseNode:
    """Вузол реляційного сховища з потоковою реплікацією: primary приймає запис,
    standby застосовує журнал WAL і віддає лише читання."""

    host: str
    up: bool
    role: str = "unknown"
    #: Відставання standby: скільки байтів WAL ще не застосовано і скільки секунд тому
    #: застосовано останню транзакцію (для primary — None)
    lag_bytes: int | None = None
    lag_seconds: float | None = None
    #: async | sync | potential — як primary чекає на цей standby
    sync_state: str | None = None
    timeline: int | None = None
    message: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryState:
    """Пам'ять, від якої залежить запис (п. 4.8, ризик R18).

    `redis_*` — сховище в пам'яті, де чекають черга, відкладені частини,
    кеш і журнал; `host_*` — машина, на якій працюють контейнери (для Docker
    Desktop — його віртуальна машина: усі сховища ділять її пам'ять);
    `process_*` — власна межа контейнера процесу (cgroup, `mem_limit`).
    None — значення невідоме (межу не задано чи зріз не вдався).
    """

    redis_used: int | None = None
    redis_max: int | None = None
    host_total: int | None = None
    host_available: int | None = None
    process_rss: int | None = None
    process_limit: int | None = None

    @property
    def redis_share(self) -> float | None:
        """Частка межі maxmemory, яку займає Redis."""
        if self.redis_used is None or not self.redis_max:
            return None
        return self.redis_used / self.redis_max

    @property
    def host_free_share(self) -> float | None:
        """Частка пам'яті машини, яку ще можна віддати процесам (MemAvailable)."""
        if self.host_available is None or not self.host_total:
            return None
        return self.host_available / self.host_total

    @property
    def process_share(self) -> float | None:
        """Частка власної межі пам'яті контейнера, яку займає процес."""
        if self.process_rss is None or not self.process_limit:
            return None
        return self.process_rss / self.process_limit

    def to_dict(self) -> dict[str, Any]:
        return {
            "redis_used": self.redis_used, "redis_max": self.redis_max, "redis_share": self.redis_share,
            "host_total": self.host_total, "host_available": self.host_available,
            "host_free_share": self.host_free_share,
            "process_rss": self.process_rss, "process_limit": self.process_limit,
            "process_share": self.process_share,
        }
