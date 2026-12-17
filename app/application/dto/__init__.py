"""Об'єкти передачі даних між шарами.

DTO відрізняються від сутностей навмисно: за CQRS модель читання є зрізом
під конкретну видачу й не містить повного тексту пригоди.
"""

from __future__ import annotations

import dataclasses
import enum
import types
import typing
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, ClassVar, Generic, TypeVar

from app.domain.errors import ValidationError
from app.domain.values import (
    AdventureFilters,
    CatalogDimension,
    CatalogScope,
    DocumentKind,
    EncounterFilters,
    LOG_LEVELS,
    MonsterFilters,
    NicheOrder,
    NicheStats,
    Page,
    SearchSpecification,
    Snippet,
    SortOrder,
)

TCard = TypeVar("TCard")

#: Вид пошуку в маршруті /api/search/{kind} → тип фільтрів (таблиця 4.15)
SEARCH_FILTERS: dict[str, type] = {
    "adventures": AdventureFilters,
    "monsters": MonsterFilters,
    "encounters": EncounterFilters,
}

# --------------------------------------------------------------------------
# Вхідні DTO
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SearchQueryDTO:
    """Пошуковий запит. Спільний для пошуку пригод, монстрів і зустрічей;
    вид фільтрів визначає обробник."""

    raw_text: str
    filters: SearchSpecification = field(default_factory=AdventureFilters)
    page: Page = field(default_factory=Page)
    sort: SortOrder = SortOrder.RELEVANCE
    #: Коротка видача — лише сторінка: без точної кількості збігів, кількостей
    #: за тегами й підсвічування (добірки головної сторінки)
    brief: bool = False
    #: Фонове читання (процес reader, повзунок читання в «Кузні»): видача та сама,
    #: але запит не потрапляє в стрічку останніх запитів користувачів і в журнал
    #: рівня INFO — інакше сотні запитів за секунду витіснили б запити людей
    shadow: bool = False

    @classmethod
    def from_request(cls, params: dict) -> "SearchQueryDTO":
        """Розбір параметрів HTTP-запиту: kind (adventures, monsters,
        encounters), q, sort, page, brief і фільтри цього виду пошуку.

        Значення приводяться до типів полів фільтра; помилка формату —
        ValidationError, тобто відповідь 422, а не збій сценарію.
        """
        kind = params.get("kind", "adventures")
        if kind not in SEARCH_FILTERS:
            raise ValidationError("search", [f"kind: невідомий вид пошуку {kind!r}"])
        filters_type = SEARCH_FILTERS[kind]
        hints = typing.get_type_hints(filters_type)
        values: dict[str, Any] = {}
        reasons: list[str] = []
        for f in dataclasses.fields(filters_type):
            raw = params.get(f.name)
            if raw is None or raw == "" or raw == []:
                continue
            try:
                values[f.name] = _parse_value(raw, hints[f.name])
            except (TypeError, ValueError):
                reasons.append(f"{f.name}: невірне значення {raw!r}")
        try:
            sort = SortOrder(params.get("sort") or SortOrder.RELEVANCE.value)
        except ValueError:
            reasons.append(f"sort: невідомий порядок {params.get('sort')!r}")
            sort = SortOrder.RELEVANCE
        try:
            page = Page(number=max(1, int(params.get("page") or 1)))
        except (TypeError, ValueError):
            reasons.append(f"page: невірне значення {params.get('page')!r}")
            page = Page()
        brief = str(params.get("brief") or "").lower()
        if brief not in ("", "0", "1", "false", "true"):
            reasons.append(f"brief: невірне значення {params.get('brief')!r}")
        if reasons:
            raise ValidationError("search", reasons)
        return cls(raw_text=str(params.get("q") or ""), filters=filters_type(**values), page=page, sort=sort,
                   brief=brief in ("1", "true"))


@dataclass(frozen=True, slots=True)
class PlayStatisticsQueryDTO:
    """Запит статистики реальної гри (група запитів 7).

    `report` — розділ статистики з маршруту /api/statistics/{report}:
    monsters — найпопулярніші монстри, spells — типові закляття класу й
    рівня, party — розподіл класів і рас і склад партії, combat — медіани
    тривалості й раундів бою.
    """

    report: str = "monsters"
    char_class: str | None = None
    level: int | None = None
    limit: int = 10

    REPORTS: ClassVar[tuple[str, ...]] = ("monsters", "spells", "party", "combat")

    def validate(self) -> None:
        reasons: list[str] = []
        if self.report not in self.REPORTS:
            reasons.append(f"report: невідомий розділ {self.report!r}")
        if self.report == "spells" and (not self.char_class or self.level is None):
            reasons.append("spells: потрібні клас і рівень персонажа")
        if not 1 <= self.limit <= 100:
            reasons.append("limit: від 1 до 100")
        if reasons:
            raise ValidationError("statistics", reasons)


@dataclass(frozen=True, slots=True)
class CampaignQueryDTO:
    """Запит ланцюжка кампанії (група запитів 6).

    З маршруту /api/adventures/{id}/chain приходить пригода, через яку має
    пройти ланцюжок, — світ береться з неї; без пригоди потрібен світ.
    """

    adventure_id: str | None = None
    setting_id: str | None = None
    level_from: int = 1
    level_to: int = 10

    def validate(self) -> None:
        reasons: list[str] = []
        if not self.adventure_id and not self.setting_id:
            reasons.append("потрібна пригода або ігровий світ")
        if not 1 <= self.level_from <= self.level_to <= 20:
            reasons.append("рівні: 1 ≤ level_from ≤ level_to ≤ 20")
        if reasons:
            raise ValidationError("campaign", reasons)


@dataclass(frozen=True, slots=True)
class NicheQueryDTO:
    """Запит аналітики ніш каталогу (група запитів 11).

    `dimension` — за чим групуються пригоди: tag, system, setting, tier
    (рівень гри) або year; `scope` — увесь каталог (all), модулі itch.io
    (collected) чи згенеровані (generated); `order` і `limit` — порядок і
    кількість ніш у звіті; `refresh` — перерахувати, не беручи результат з кешу.
    """

    dimension: str = CatalogDimension.TAG.value
    scope: str = CatalogScope.ALL.value
    order: str = NicheOrder.COUNT.value
    limit: int = 20
    refresh: bool = False
    #: mapreduce — розподілений запит до шардів документного сховища (п. 4.12);
    #: columnar — той самий запит у стовпцевому сховищі аналітики (ClickHouse)
    engine: str = "mapreduce"

    MAX_LIMIT: ClassVar[int] = 100
    ENGINES: ClassVar[tuple[str, ...]] = ("mapreduce", "columnar")

    def validate(self) -> None:
        reasons: list[str] = []
        for name, values in (("dimension", CatalogDimension), ("scope", CatalogScope), ("order", NicheOrder)):
            if getattr(self, name) not in {v.value for v in values}:
                reasons.append(f"{name}: невідоме значення {getattr(self, name)!r}")
        if self.engine not in self.ENGINES:
            reasons.append(f"engine: {' або '.join(self.ENGINES)}, отримано {self.engine!r}")
        if not 1 <= self.limit <= self.MAX_LIMIT:
            reasons.append(f"limit: від 1 до {self.MAX_LIMIT}")
        if reasons:
            raise ValidationError("analytics", reasons)


@dataclass(frozen=True, slots=True)
class RateSettingDTO:
    """Цільова сумарна швидкість генерації, керована слайдером інтерфейсу;
    `adaptive` — увімкнути (True) чи вимкнути (False) регулятор швидкості
    генератора, None — не змінювати (п. 4.8)."""

    documents_per_second: int
    source_name: str = "generator"
    adaptive: bool | None = None

    MIN_RATE: ClassVar[int] = 10
    MAX_RATE: ClassVar[int] = 5000

    def validate(self) -> None:
        if not self.MIN_RATE <= self.documents_per_second <= self.MAX_RATE:
            raise ValidationError(
                "rate", [f"швидкість має бути від {self.MIN_RATE} до {self.MAX_RATE} документів за секунду"]
            )


@dataclass(slots=True)
class RateStateDTO:
    """Керування швидкістю запису після зміни: ціль оператора, чи діє регулятор,
    ефективна швидкість генератора й виміряна межа запису (з останнього кроку
    регулятора), режим регулятора й попередження, якщо ціль недосяжна (п. 4.8)."""

    documents_per_second: int
    source_name: str = "generator"
    adaptive: bool = True
    effective_rate: float | None = None
    capacity: float | None = None
    mode: str | None = None
    warning: str | None = None


@dataclass(slots=True)
class ReadRateSettingDTO:
    """Цільова сумарна швидкість фонового читання з бази (методичні вказівки,
    п. 3: повзунок читання у шедоу-режимі); 0 — фонове читання зупинено."""

    reads_per_second: int

    MIN_RATE: ClassVar[int] = 0
    MAX_RATE: ClassVar[int] = 2000

    def validate(self) -> None:
        if not self.MIN_RATE <= self.reads_per_second <= self.MAX_RATE:
            raise ValidationError(
                "read_rate", [f"швидкість читання має бути від {self.MIN_RATE} до {self.MAX_RATE} запитів за секунду"]
            )


@dataclass(slots=True)
class ReadRateStateDTO:
    """Керування фоновим читанням: ціль, межа повзунка, межа частки повторів
    (20 %) і попередження, якщо ціль зараз недосяжна."""

    reads_per_second: int
    max_rate: int = 2000
    repeat_share_limit: float = 0.2
    warning: str | None = None


# --------------------------------------------------------------------------
# Вихідні DTO: картки
# --------------------------------------------------------------------------


@dataclass(slots=True)
class ReviewDTO:
    author_name: str
    text: str
    author_profile_url: str | None = None
    posted_at: datetime | None = None


@dataclass(slots=True)
class AdventureCardDTO:
    """Картка пригоди. Без повного тексту — він потрібен лише індексу.

    Автори, монстри й світ подано ключами: їхні картки відкриваються
    окремими маршрутами (таблиця 4.15), а назви світів — зі списку вручну.
    """

    adventure_id: str
    title: str
    synopsis: str | None = None
    hook: str | None = None
    system: str | None = None
    edition: str | None = None
    publication_language: str | None = None
    genre: str | None = None
    level_min: int | None = None
    level_max: int | None = None
    players_min: int | None = None
    players_max: int | None = None
    duration_hours: float | None = None
    session_count: int | None = None
    difficulty: int | None = None
    published_year: int | None = None
    page_count: int | None = None
    publisher: str | None = None
    required_books: list[str] = field(default_factory=list)
    author_ids: list[str] = field(default_factory=list)
    setting_id: str | None = None
    tags: list[str] = field(default_factory=list)
    monster_ids: list[str] = field(default_factory=list)
    location_names: list[str] = field(default_factory=list)
    prev_adventure_id: str | None = None
    next_adventure_id: str | None = None
    price: float | None = None
    is_free: bool = False
    rating_avg: float | None = None
    ratings_count: int | None = None
    reviews_count: int = 0
    reviews: list[ReviewDTO] = field(default_factory=list)
    cover_image_url: str | None = None
    source_url: str | None = None
    similar_urls: list[str] = field(default_factory=list)
    status: str | None = None
    origin: str | None = None
    snippets: list[Snippet] = field(default_factory=list)

    @classmethod
    def from_entity(cls, entity, snippets: list[Snippet] | None = None, with_reviews: bool = False) -> "AdventureCardDTO":
        """Зріз пригоди під видачу; відгуки — лише в повній картці."""
        return cls(
            adventure_id=entity.adventure_id,
            title=entity.title,
            synopsis=entity.synopsis,
            hook=entity.hook,
            system=entity.system,
            edition=entity.edition,
            publication_language=entity.publication_language,
            genre=entity.genre,
            level_min=entity.levels.minimum,
            level_max=entity.levels.maximum,
            players_min=entity.party.minimum,
            players_max=entity.party.maximum,
            duration_hours=entity.duration_hours,
            session_count=entity.session_count,
            difficulty=entity.difficulty,
            published_year=entity.published_year,
            page_count=entity.page_count,
            publisher=entity.publisher,
            required_books=list(entity.required_books),
            author_ids=list(entity.author_ids),
            setting_id=entity.setting_id,
            tags=list(entity.tags),
            monster_ids=list(entity.monster_ids),
            location_names=list(entity.location_names),
            prev_adventure_id=entity.prev_adventure_id,
            next_adventure_id=entity.next_adventure_id,
            price=entity.price.amount,
            is_free=entity.is_free,
            rating_avg=entity.rating_avg,
            ratings_count=entity.ratings_count,
            reviews_count=entity.reviews_count(),
            reviews=[
                ReviewDTO(r.author_name, r.text, r.author_profile_url, r.posted_at) for r in entity.reviews
            ] if with_reviews else [],
            cover_image_url=entity.cover_image_url,
            source_url=entity.source_url,
            similar_urls=list(entity.similar_urls),
            status=entity.status,
            origin=entity.provenance.origin.value,
            snippets=list(snippets or []),
        )


@dataclass(slots=True)
class MonsterCardDTO:
    monster_id: str
    name: str
    type: str
    challenge_rating: float
    subtype: str | None = None
    size: str | None = None
    xp: int | None = None
    alignment: str | None = None
    environment: list[str] = field(default_factory=list)
    lore: str | None = None
    image_url: str | None = None
    play_count: int = 0
    statblock: dict = field(default_factory=dict)
    #: Пригоди, де зустрічається монстр: пари (adventure_id, title) з графа
    appears_in: list[tuple[str, str]] = field(default_factory=list)
    #: Монстри, що найчастіше трапляються з цим у тих самих реальних боях:
    #: (monster_id, назва, кількість спільних боїв) — група запитів 8
    seen_together: list[tuple[str, str, int]] = field(default_factory=list)
    snippets: list[Snippet] = field(default_factory=list)
    #: Пояснення, якщо зв'язки з графа зараз недоступні (графове сховище не
    #: відповідає): картка показує решту даних, а такий стан не кешується
    links_unavailable: str | None = None

    @classmethod
    def from_entity(cls, entity, snippets: list[Snippet] | None = None) -> "MonsterCardDTO":
        return cls(
            monster_id=entity.monster_id,
            name=entity.name,
            type=entity.type,
            challenge_rating=entity.challenge_rating,
            subtype=entity.subtype,
            size=entity.size,
            xp=entity.xp,
            alignment=entity.alignment,
            environment=list(entity.environment),
            lore=entity.lore,
            image_url=entity.image_url,
            play_count=entity.play_count,
            statblock=dto_to_dict(entity.statblock),
            snippets=list(snippets or []),
        )


@dataclass(slots=True)
class EncounterCardDTO:
    """Картка реальної зустрічі — результат пошуку за наративом."""

    encounter_id: str
    started_at: datetime
    ended_at: datetime | None = None
    duration_minutes: float | None = None
    rounds_count: int | None = None
    participants_count: int | None = None
    commands: list[str] = field(default_factory=list)
    is_abandoned: bool = False
    player_character_ids: list[str] = field(default_factory=list)
    narrative_excerpt: str | None = None
    snippets: list[Snippet] = field(default_factory=list)

    EXCERPT_LENGTH: ClassVar[int] = 300

    @classmethod
    def from_entity(cls, entity, snippets: list[Snippet] | None = None) -> "EncounterCardDTO":
        narrative = entity.narrative_text or ""
        excerpt = narrative[: cls.EXCERPT_LENGTH] + ("…" if len(narrative) > cls.EXCERPT_LENGTH else "")
        return cls(
            encounter_id=entity.encounter_id,
            started_at=entity.started_at,
            ended_at=entity.ended_at,
            duration_minutes=None if entity.duration_seconds is None else round(entity.duration_seconds / 60, 1),
            rounds_count=entity.rounds_count,
            participants_count=entity.participants_count,
            commands=sorted(set(entity.commands)),
            is_abandoned=entity.is_abandoned,
            player_character_ids=list(entity.player_character_ids),
            narrative_excerpt=excerpt or None,
            snippets=list(snippets or []),
        )


@dataclass(slots=True)
class CharacterCardDTO:
    """Картка персонажа гравця з реальної гри (група запитів 4)."""

    character_id: str
    name: str
    race: str | None = None
    char_class: str | None = None
    level: int | None = None
    is_multiclass: bool = False
    classes: list[tuple[str, int]] = field(default_factory=list)
    hp_current: int | None = None
    hp_max: int | None = None
    hp_status: str | None = None
    spells: list[str] = field(default_factory=list)
    attacks: list[str] = field(default_factory=list)
    encounter_ids: list[str] = field(default_factory=list)
    encounters_count: int = 0

    @classmethod
    def from_entity(cls, entity) -> "CharacterCardDTO":
        return cls(
            character_id=entity.character_id,
            name=entity.name,
            race=entity.race,
            char_class=entity.char_class,
            level=entity.level,
            is_multiclass=entity.is_multiclass,
            classes=[(c.char_class, c.level) for c in entity.classes_all],
            hp_current=entity.hp.current,
            hp_max=entity.hp.maximum,
            hp_status=entity.hp.status.value if entity.hp.status else None,
            spells=list(entity.spells),
            attacks=list(entity.combat_payload.attacks),
            encounter_ids=list(entity.encounter_ids),
            encounters_count=len(entity.encounter_ids),
        )


@dataclass(slots=True)
class AuthorCardDTO:
    """Картка автора: інші роботи та співавтори (група запитів 5)."""

    author_id: str
    name: str
    bio: str | None = None
    profile_url: str | None = None
    platform: str | None = None
    avg_rating: float | None = None
    adventures_count: int = 0
    first_published_year: int | None = None
    origin: str | None = None
    adventures: list[AdventureCardDTO] = field(default_factory=list)
    #: Співавтори: пари (author_id, ім'я)
    co_authors: list[tuple[str, str]] = field(default_factory=list)
    #: Пояснення, якщо співавторів із графа зараз не отримано (не кешується)
    links_unavailable: str | None = None


@dataclass(slots=True)
class RecommendationDTO:
    """Рекомендація з поясненням підстави — потрібне для панелі."""

    adventure_id: str
    title: str
    score: float
    shared_tags: list[str] = field(default_factory=list)
    shared_monsters: list[str] = field(default_factory=list)
    reason: str | None = None
    level_min: int | None = None
    level_max: int | None = None


# --------------------------------------------------------------------------
# Вихідні DTO: результати та статистика
# --------------------------------------------------------------------------


@dataclass(slots=True)
class SearchResultDTO(Generic[TCard]):
    """Результат пошуку. Параметризований типом картки."""

    items: list[TCard] = field(default_factory=list)
    total: int = 0
    page: int = 1
    page_size: int = 20
    cache_hit: bool = False
    latency_ms: int = 0
    normalized_query: str = ""
    #: Кількість пригод за кожним тегом у видачі — насиченість тем
    #: (група запитів 2, таблиця 1.2); для монстрів і зустрічей порожня
    tag_counts: dict[str, int] = field(default_factory=dict)
    #: Скільки знайдених рушієм документів сторінки не показано, бо їхні
    #: розділи документного сховища недоступні (п. 4.4); така видача не кешується
    unavailable: int = 0
    unavailable_partitions: list[str] = field(default_factory=list)


@dataclass(slots=True)
class PlayStatisticsDTO:
    """Статистика реальної гри. Медіани — через викиди в розподілах."""

    report: str = "monsters"
    #: (monster_id, назва, кількість появ у зустрічах)
    popular_monsters: list[tuple[str, str, int]] = field(default_factory=list)
    typical_spells: list[tuple[str, int]] = field(default_factory=list)
    class_race: list[tuple[str, str, int]] = field(default_factory=list)
    party_composition: list[tuple[str, int]] = field(default_factory=list)
    median_duration_minutes: float | None = None
    median_rounds: float | None = None
    char_class: str | None = None
    level: int | None = None


@dataclass(slots=True)
class ZoneRunDTO:
    """Етап map однієї зони: шард, що виконав запит, скільки пригод і груп
    він повернув, час виконання на шарді або причина недоступності."""

    index: int
    label: str
    shard: str | None = None
    documents: int = 0
    groups: int = 0
    elapsed_ms: int = 0
    error: str | None = None
    #: Вузол набору реплік шарда, з якого читав етап map (з наборами реплік — вторинний)
    host: str | None = None


@dataclass(slots=True)
class MergedRunDTO:
    """Звірка з вбудованою розподіленою агрегацією сховища: час, збіг
    результату з явним map-reduce і поділ конвеєра маршрутизатором."""

    elapsed_ms: int | None = None
    documents: int = 0
    groups: int = 0
    #: Чи збігся результат із зведеним; None — порівняння неможливе (зону не прочитано)
    matches: bool | None = None
    shards: list[str] = field(default_factory=list)
    shards_part: list[str] = field(default_factory=list)
    merger_part: list[str] = field(default_factory=list)
    merge_type: str | None = None
    error: str | None = None


@dataclass(slots=True)
class ColumnarRunDTO:
    """Той самий запит аналітики ніш у стовпцевому сховищі: час запиту,
    скільки рядків у сховищі, наскільки воно відстає від документного (потік змін)."""

    elapsed_ms: int = 0
    rows: int | None = None
    phase: str | None = None
    synced_at: datetime | None = None
    lag_seconds: float | None = None
    error: str | None = None


@dataclass(slots=True)
class NicheRowDTO:
    """Рядок звіту аналітики ніш: показники групи після зведення зон."""

    key: str
    adventures: int
    #: Частка пригод запиту, що належать ніші; для тегів частки не додаються до 1
    share: float | None = None
    collected_share: float | None = None
    rated: int = 0
    avg_rating: float | None = None
    median_rating: float | None = None
    ratings_total: int = 0
    reviews_total: int = 0
    free_share: float | None = None
    avg_price: float | None = None
    avg_duration: float | None = None
    year_min: int | None = None
    year_max: int | None = None
    #: Скільки пригод ніші дала кожна зона — внесок шардів
    by_zone: list[int] = field(default_factory=list)

    @classmethod
    def from_stats(cls, key: str, stats: NicheStats, documents: int, by_zone: list[int]) -> "NicheRowDTO":
        return cls(
            key=key,
            adventures=stats.adventures,
            share=_rounded(stats.adventures / documents if documents else None, 4),
            collected_share=_rounded(stats.collected_share, 4),
            rated=stats.rated,
            avg_rating=_rounded(stats.avg_rating),
            median_rating=stats.median_rating(),
            ratings_total=stats.ratings_total,
            reviews_total=stats.reviews_total,
            free_share=_rounded(stats.free_share, 4),
            avg_price=_rounded(stats.avg_price),
            avg_duration=_rounded(stats.avg_duration, 1),
            year_min=stats.year_min,
            year_max=stats.year_max,
            by_zone=list(by_zone),
        )


@dataclass(slots=True)
class NicheRunDTO:
    """Обчислений запит аналітики ніш до впорядкування: усі групи після
    reduce, внесок зон і параметри виконання.

    Кешується саме він, тож зміна порядку чи кількості ніш у звіті не запускає
    обчислення повторно.
    """

    dimension: str
    scope: str
    generated_at: datetime
    snapshot: str | None = None
    snapshot_at: datetime | None = None
    zones: list[ZoneRunDTO] = field(default_factory=list)
    documents: int = 0
    groups: dict[str, NicheStats] = field(default_factory=dict)
    by_zone: dict[str, list[int]] = field(default_factory=dict)
    #: Найдовший і сумарний час етапу map на шардах: паралельне виконання проти послідовного
    map_max_ms: int = 0
    map_sum_ms: int = 0
    #: Час зведення часткових результатів у застосунку
    reduce_ms: float = 0.0
    #: Повний час збору: від розсилання зонам до останньої відповіді й зведення
    gather_ms: int = 0
    merged: MergedRunDTO = field(default_factory=MergedRunDTO)
    engine: str = "mapreduce"
    columnar: ColumnarRunDTO | None = None
    #: Скільки пригод шлях запису записав, поки зони рахували (за лічильником
    #: ingest.saved.adventure): аналітика не зупиняє запису; None — невідомо
    written_during: int | None = None

    @property
    def complete(self) -> bool:
        return all(zone.error is None for zone in self.zones)


@dataclass(slots=True)
class NicheReportDTO:
    """Звіт аналітики ніш (група запитів 11, п. 4.12): верхні ніші за обраним
    порядком і перебіг розподіленого обчислення — етап map кожної зони,
    reduce у застосунку та звірка з вбудованою агрегацією сховища."""

    dimension: str
    scope: str
    order: str
    limit: int
    generated_at: datetime
    cache_hit: bool = False
    #: Чи відповіли всі зони; частка зон, що відповіли
    complete: bool = True
    coverage: float = 1.0
    snapshot: str | None = None
    snapshot_at: datetime | None = None
    documents: int = 0
    groups_total: int = 0
    zones: list[ZoneRunDTO] = field(default_factory=list)
    map_max_ms: int = 0
    map_sum_ms: int = 0
    reduce_ms: float = 0.0
    gather_ms: int = 0
    merged: MergedRunDTO = field(default_factory=MergedRunDTO)
    rows: list[NicheRowDTO] = field(default_factory=list)
    engine: str = "mapreduce"
    columnar: ColumnarRunDTO | None = None
    written_during: int | None = None


@dataclass(slots=True)
class IngestReport:
    """Підсумок обробки пакета на шляху запису."""

    source_name: str
    received: int = 0
    saved: int = 0
    rejected: int = 0
    indexed: int = 0
    graph_edges: int = 0
    unknown_terms: list[str] = field(default_factory=list)
    duration_ms: int = 0
    #: Тривалість етапів, мс: prepare, write (запис паралельно в три
    #: сховища), mongo, es, neo4j і other — решта (п. 4.8)
    stage_ms: dict[str, int] = field(default_factory=dict)
    #: Документи недоступних розділів у вигляді, в якому їх отримано з
    #: черги, — для відкладеного запису (п. 4.4)
    deferred: list[dict] = field(default_factory=list)
    deferred_partitions: tuple[str, ...] = ()
    #: Пригоди недоступних зон, тимчасово записані в живі зони (перерозподіл, п. 4.4)
    relocated: int = 0

    @property
    def throughput(self) -> float:
        """Документів за секунду на цьому пакеті."""
        return self.saved * 1000 / self.duration_ms if self.duration_ms > 0 else float(self.saved)


@dataclass(slots=True)
class QueryLogItemDTO:
    """Рядок стрічки останніх запитів на панелі моніторингу."""

    raw_query: str
    kind: str
    status: str
    results_count: int
    latency_ms: int
    cache_hit: bool
    created_at: datetime


@dataclass(slots=True)
class LiveStatsDTO:
    """Зріз стану системи, що віддається потоком раз на секунду (таблиця 4.16).

    `counters` — підсумки лічильників таблиці 4.14, `rates` — їхня середня
    швидкість за останні 5 с; `shards` — кількість документів пригод на
    кожному шарді з метаданих колекції; `fill` — частка пригод із заповненим
    полем окремо для зібраних і згенерованих.
    """

    generated_at: datetime
    counters: dict[str, int] = field(default_factory=dict)
    rates: dict[str, float] = field(default_factory=dict)
    target_rate: int = 0
    generator_instances: int = 0
    queue_depth: int = 0
    queue_limit: int = 50
    shards: dict[str, int] = field(default_factory=dict)
    adventures_total: int = 0
    cache_hit_ratio: float | None = None
    latency_p50_ms: float | None = None
    latency_p95_ms: float | None = None
    recent_queries: list[QueryLogItemDTO] = field(default_factory=list)
    fill: dict[str, dict[str, float | None]] = field(default_factory=dict)
    crawler_stage: dict[str, Any] | None = None
    #: Середня тривалість етапів пакета за останні 5 с, мс: total, prepare,
    #: mongo, es, neo4j, other; batches — пакетів за секунду (п. 4.8)
    pipeline: dict[str, float | None] = field(default_factory=dict)
    #: Розмір сховищ і диска — останній зріз, що його раз на 30 с робить API
    storage: dict[str, Any] | None = None
    #: Недоступні розділи документного сховища: розділ → з якого часу, помилка, процес
    partitions: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: Відкладені частини пакетів і документи в них — чекають відновлення розділів
    deferred_batches: int = 0
    deferred_documents: int = 0
    #: Кількість документів на шардах — з останнього вдалого підрахунку
    #: (хоча б для одного шарда: його назва — у shards_unavailable)
    shards_stale: bool = False
    #: Звідки кількості на шардах: collstats — метадані колекції з усіх шардів
    #: одним запитом; zones — окремі запити в зони живих шардів, коли один шард
    #: недоступний і запит на всі шарди відмовляє (п. 4.4, 4.9)
    shards_source: str = "collstats"
    shards_unavailable: list[str] = field(default_factory=list)
    #: Межа відкладених частин: понад неї — переповнення, джерела на паузі, а
    #: адміністратор обирає дію (вивантажити на диск, очистити чи перерозподілити, п. 4.4)
    deferred_limit: int = 150
    #: Перерозподіл записів недоступної зони між живими: чи увімкнено й скільки
    #: пригод тимчасово розміщено в живих зонах — за домашньою зоною («zone2» → N)
    relocation: bool = False
    relocated: dict[str, int] = field(default_factory=dict)
    #: Регулятор швидкості генератора (п. 4.8): чи увімкнено, останнє рішення
    #: (ефективна швидкість, режим, причина) і межа запису — скільки сховища
    #: встигають записати; basis — звідки межа: регулятор чи насичена черга
    adaptive: bool = True
    governor: dict[str, Any] | None = None
    write_capacity: float | None = None
    write_capacity_basis: str | None = None
    #: Пам'ять (ризик R18): зріз Redis і машини та причина паузи джерел, якщо тиск є
    memory: dict[str, Any] | None = None
    memory_pressure: str | None = None
    #: Фонове читання (повзунок читання): ціль, екземпляри, читань за секунду,
    #: у польоті, частка повторів і влучань у кеш, затримка, збої, пропущені
    reader: dict[str, Any] = field(default_factory=dict)

    #: Поля пригод із неповним покриттям у каталозі (таблиця А.2), для яких
    #: панель показує заповненість окремо для зібраних і згенерованих
    FILL_FIELDS: ClassVar[tuple[str, ...]] = (
        "level_min", "players_min", "duration_hours", "price", "publication_language",
        "published_year", "synopsis", "system", "genre", "rating_avg", "reviews",
    )


# --------------------------------------------------------------------------
# Перетворення DTO на JSON-сумісні значення й назад — для кешу й транспорту
# --------------------------------------------------------------------------


def dto_to_dict(value: Any) -> Any:
    """DTO (або вкладене значення) → словники, списки й рядки ISO для дат."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: dto_to_dict(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple, set, frozenset)):
        return [dto_to_dict(item) for item in value]
    if isinstance(value, dict):
        return {str(k): dto_to_dict(v) for k, v in value.items()}
    return value


def dto_from_dict(cls: type, data: dict[str, Any]) -> Any:
    """Відновлення DTO з результату `dto_to_dict` за анотаціями полів."""
    return _restore(data, cls)


def _restore(value: Any, hint: Any) -> Any:
    if value is None or hint is Any:
        return value
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):
        options = [a for a in typing.get_args(hint) if a is not type(None)]
        return _restore(value, options[0]) if len(options) == 1 else value
    if isinstance(hint, type) and dataclasses.is_dataclass(hint):
        hints = typing.get_type_hints(hint)
        names = {f.name for f in dataclasses.fields(hint) if f.init}
        return hint(**{k: _restore(v, hints[k]) for k, v in value.items() if k in names})
    if isinstance(hint, type) and issubclass(hint, enum.Enum):
        return hint(value)
    if hint is datetime and isinstance(value, str):
        return datetime.fromisoformat(value)
    if origin in (list, set, frozenset):
        (item,) = typing.get_args(hint) or (Any,)
        return origin(_restore(v, item) for v in value)
    if origin is tuple:
        args = typing.get_args(hint)
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(_restore(v, args[0]) for v in value)
        return tuple(_restore(v, a) for v, a in zip(value, args))
    if origin is dict:
        _, item = typing.get_args(hint) or (Any, Any)
        return {k: _restore(v, item) for k, v in value.items()}
    return value


def _rounded(value: float | None, digits: int = 2) -> float | None:
    return None if value is None else round(value, digits)


def _parse_value(raw: Any, hint: Any) -> Any:
    """Значення параметра запиту → тип поля фільтра."""
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):
        options = [a for a in typing.get_args(hint) if a is not type(None)]
        hint = options[0]
        origin = typing.get_origin(hint)
    if origin is tuple:
        items = raw if isinstance(raw, (list, tuple)) else str(raw).split(",")
        return tuple(sorted({str(item).strip() for item in items if str(item).strip()}))
    if hint is bool:
        if isinstance(raw, bool):
            return raw
        text = str(raw).strip().lower()
        if text in ("1", "true", "yes", "так"):
            return True
        if text in ("0", "false", "no", "ні"):
            return False
        raise ValueError(raw)
    if hint is int:
        return int(raw)
    if hint is float:
        return float(raw)
    return str(raw).strip()


__all__ = [
    "AdventureCardDTO",
    "AuthorCardDTO",
    "CampaignQueryDTO",
    "CharacterCardDTO",
    "DeferredActionDTO",
    "DeferredFileDTO",
    "DeferredStateDTO",
    "EncounterCardDTO",
    "IngestReport",
    "LiveStatsDTO",
    "MergedRunDTO",
    "MonsterCardDTO",
    "NicheQueryDTO",
    "NicheReportDTO",
    "NicheRowDTO",
    "NicheRunDTO",
    "PlayStatisticsDTO",
    "PlayStatisticsQueryDTO",
    "QueryLogItemDTO",
    "RateSettingDTO",
    "RateStateDTO",
    "ReadRateSettingDTO",
    "ReadRateStateDTO",
    "RecommendationDTO",
    "ReviewDTO",
    "SEARCH_FILTERS",
    "SearchQueryDTO",
    "SearchResultDTO",
    "ShardLayoutDTO",
    "ZoneRunDTO",
    "dto_from_dict",
    "dto_to_dict",
]


# --------------------------------------------------------------------------
# Журнал подій процесів (п. 4.10)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class LogQueryDTO:
    """Пошук у журналі: рівень не нижчий за `level`, підсистема з дочірніми,
    процес, підрядок; `before` — ідентифікатор, старіше за який шукати
    (наступна сторінка), `since` — не раніше цього часу."""

    level: str = "DEBUG"
    logger: str | None = None
    process: str | None = None
    text: str | None = None
    since: datetime | None = None
    before: str | None = None
    limit: int = 200

    MAX_LIMIT: ClassVar[int] = 500

    def validate(self) -> None:
        reasons = []
        if str(self.level).upper() not in LOG_LEVELS:
            reasons.append(f"level: один із {', '.join(LOG_LEVELS)}")
        if not 1 <= self.limit <= self.MAX_LIMIT:
            reasons.append(f"limit: від 1 до {self.MAX_LIMIT}")
        if reasons:
            raise ValidationError("logs", reasons)


@dataclass(slots=True)
class LogRecordDTO:
    id: str
    time: datetime
    level: str
    logger: str
    process: str
    message: str


@dataclass(slots=True)
class LogPageDTO:
    """Сторінка журналу від новіших записів до старіших. `next_before` —
    звідки продовжити; `scanned` — скільки записів переглянуто; `exhausted` —
    журнал переглянуто до найстарішого збереженого запису."""

    items: list[LogRecordDTO] = field(default_factory=list)
    next_before: str | None = None
    scanned: int = 0
    exhausted: bool = False


#: Підсистеми журналу (п. 4.10): «root» — усі журнали застосунку разом
LOG_SUBSYSTEMS: tuple[str, ...] = (
    "root", "api", "search", "analytics", "ingest", "generator", "crawler", "csv-loader", "storage-check",
    "launcher", "purge", "db", "db.mongo", "db.es", "db.neo4j", "db.redis",
)


@dataclass(slots=True)
class LogTailDTO:
    """Нові записи журналу після `cursor` (від старіших до новіших) і курсор,
    з якого продовжити; записи, що не підходять під умови, вже відкинуто."""

    items: list[LogRecordDTO] = field(default_factory=list)
    cursor: str = "0-0"


@dataclass(slots=True)
class LogLevelSettingDTO:
    """Зміна рівня підсистеми на льоту; level = None — рівень із конфігурації."""

    logger: str
    level: str | None = None

    def validate(self, subsystems: tuple[str, ...]) -> None:
        reasons = []
        if self.logger not in subsystems:
            reasons.append(f"logger: одна з підсистем {', '.join(subsystems)}")
        if self.level is not None and str(self.level).upper() not in LOG_LEVELS:
            reasons.append(f"level: один із {', '.join(LOG_LEVELS)} або порожньо")
        if reasons:
            raise ValidationError("log-level", reasons)


@dataclass(slots=True)
class LogLevelsDTO:
    """Підсистеми, перевизначені рівні й процеси, що пишуть у журнал."""

    subsystems: list[str] = field(default_factory=list)
    overrides: dict[str, str] = field(default_factory=dict)
    processes: list[dict[str, Any]] = field(default_factory=list)


# --------------------------------------------------------------------------
# Видалення даних (tools/purge)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class PurgeRequestDTO:
    """Що видалити й як: без `execute` — лише план (скільки документів
    підпадає під умови), нічого не видаляється."""

    criteria: Any
    execute: bool = False
    batch_size: int = 2000

    def validate(self, zone_count: int) -> None:
        reasons = list(self.criteria.validate(zone_count))
        if not 100 <= self.batch_size <= 20_000:
            reasons.append("batch_size: від 100 до 20 000")
        if reasons:
            raise ValidationError("purge", reasons)


@dataclass(slots=True)
class PurgeReportDTO:
    """План або підсумок видалення: документи за видом у документному
    сховищі й видалене з індексу, графа й кешу."""

    description: str
    executed: bool
    matched: dict[str, int] = field(default_factory=dict)
    deleted: dict[str, int] = field(default_factory=dict)
    index_deleted: int = 0
    graph_deleted: int = 0
    cache_deleted: int = 0
    deferred_deleted: int = 0
    recounted: dict[str, int] = field(default_factory=dict)
    queue_depth: int = 0
    elapsed_seconds: float = 0.0
    remaining: dict[str, int] = field(default_factory=dict)
    #: Каскад видалення пригод (блок K): активність і лайки видалених пригод
    activity_deleted: int = 0
    likes_deleted: int = 0


def purge_criteria_from_request(params: dict[str, Any]) -> Any:
    """Умови видалення з тіла запиту адміністратора (JSON): kinds, origins,
    older_than (дата ISO 8601, без поясу — UTC), zone, tag, ids. Повне
    видалення через API не передбачено — лише консоллю (tools/purge)."""
    from datetime import timezone

    from app.domain.values import DocumentKind, PurgeCriteria, SourceOrigin

    reasons: list[str] = []

    def parse(values: Any, kind: type, name: str) -> tuple:
        result = []
        for value in values or []:
            try:
                result.append(kind(value))
            except ValueError:
                reasons.append(f"{name}: невідоме значення {value!r}")
        return tuple(dict.fromkeys(result))

    kinds = parse(params.get("kinds"), DocumentKind, "kinds")
    origins = parse(params.get("origins"), SourceOrigin, "origins")
    created_before = None
    if params.get("older_than"):
        try:
            created_before = datetime.fromisoformat(str(params["older_than"]))
            if created_before.tzinfo is None:
                created_before = created_before.replace(tzinfo=timezone.utc)
        except ValueError:
            reasons.append(f"older_than: очікувалася дата ISO 8601, отримано {params['older_than']!r}")
    zone = params.get("zone")
    try:
        zone = int(zone) if zone not in (None, "") else None
    except (TypeError, ValueError):
        reasons.append(f"zone: очікувалося ціле число, отримано {zone!r}")
        zone = None
    if params.get("all") or params.get("everything"):
        reasons.append("повне видалення — лише з консолі (tools/purge --all)")
    if reasons:
        raise ValidationError("purge", reasons)
    return PurgeCriteria(kinds=kinds, origins=origins, created_before=created_before, zone=zone,
                         tag=(params.get("tag") or None),
                         ids=tuple(dict.fromkeys(str(i) for i in params.get("ids") or [] if str(i).strip())))


# --------------------------------------------------------------------------
# Користувачі, сеанси й дії користувачів (блок K)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class CredentialsDTO:
    """Логін і пароль з форми входу чи реєстрації; пароль не зберігається."""

    login: str
    password: str

    def __repr__(self) -> str:  # пароль не потрапляє в журнали навіть випадково
        return f"CredentialsDTO(login={self.login!r}, password=***)"


@dataclass(slots=True)
class PrincipalDTO:
    """Хто діє: користувач після входу, його роль і права (для інтерфейсу)."""

    user_id: str
    login: str
    role: str
    permissions: list[str] = field(default_factory=list)

    @classmethod
    def of(cls, user_id: str, login: str, role: Any) -> "PrincipalDTO":
        from app.domain.values import Role, permissions_of

        role = Role(role)
        return cls(user_id=user_id, login=login, role=role.value,
                   permissions=sorted(permission.value for permission in permissions_of(role)))

    def can(self, permission: Any) -> bool:
        return getattr(permission, "value", permission) in self.permissions


@dataclass(slots=True)
class SessionDTO:
    """Результат входу: токен сеансу, термін дії й користувач."""

    token: str
    expires_in: int
    user: PrincipalDTO

    def __repr__(self) -> str:
        return f"SessionDTO(token=***, expires_in={self.expires_in}, user={self.user!r})"


@dataclass(slots=True)
class ReviewRequestDTO:
    """Оцінка 1–5 і текст відгуку (до 2000 символів)."""

    rating: int
    text: str = ""


@dataclass(slots=True)
class UserReviewDTO:
    user_id: str
    login: str
    rating: int
    text: str
    created_at: datetime | None = None
    edited_at: datetime | None = None

    @classmethod
    def from_entity(cls, review: Any) -> "UserReviewDTO":
        return cls(user_id=review.user_id, login=review.login, rating=review.rating, text=review.text,
                   created_at=review.created_at, edited_at=review.edited_at)


@dataclass(slots=True)
class ActivityDTO:
    """Активність пригоди для картки: лічильники, середня оцінка користувачів,
    останні відгуки й те, що стосується того, хто дивиться (його лайк і відгук)."""

    adventure_id: str
    likes_count: int = 0
    liked: bool = False
    downloads_count: int = 0
    reviews_count: int = 0
    rating_avg: float | None = None
    reviews: list[UserReviewDTO] = field(default_factory=list)
    my_review: UserReviewDTO | None = None


@dataclass(slots=True)
class DeferredFileDTO:
    """Файл вивантажених на диск відкладених частин (панель «Відкладені документи»)."""

    name: str
    parts: int
    documents: int
    size_bytes: int
    created_at: datetime
    partitions: list[str] = field(default_factory=list)


@dataclass(slots=True)
class DeferredStateDTO:
    """Відкладені частини й дії з ними (панель «Відкладені документи» в «Кузні»,
    лише адміністратор, п. 4.4).

    `overflow` — частин понад межу `limit`: джерела стоять на паузі, і
    адміністратор обирає дію. `partitions` — по розділу: скільки частин і
    документів чекає, коли відкладено найдавнішу. `discarded_pending` — ключі
    очищених документів, чиї записи в індексі й графі ще чекають прибирання
    (воно йде, щойно розділ документа знову доступний).
    """

    parts: int = 0
    documents: int = 0
    limit: int = 150
    overflow: bool = False
    partitions: list[dict[str, Any]] = field(default_factory=list)
    files: list[DeferredFileDTO] = field(default_factory=list)
    #: Тека файлів вивантаження; помилка — якщо тека зараз недоступна
    spool: str = ""
    spool_error: str | None = None
    discarded_pending: int = 0
    #: Чи перерозподіляються записи недоступної зони між живими, і скільки пригод
    #: зараз тимчасово розміщено в живих зонах — за домашньою зоною («zone2» → N)
    relocation: bool = False
    relocated: dict[str, int] = field(default_factory=dict)


@dataclass(slots=True)
class DeferredActionDTO:
    """Підсумок дії з відкладеним: dump — вивантаження на диск, restore —
    повернення з диска, clear — очищення, relocate / keep — увімкнення й
    вимкнення перерозподілу записів недоступної зони між живими (для relocate
    `parts` і `documents` — відкладене, яке перерозподіл допише в живі зони).

    `skipped` — частини, яких дія не торкнулася: при вивантаженні й очищенні їх
    тим часом повернув у чергу процес запису, при поверненні вони вже чекали.
    `discarded_keys` — ключі очищених пригод, чиї проекції буде прибрано.
    """

    action: str
    parts: int = 0
    documents: int = 0
    file: str | None = None
    skipped: int = 0
    discarded_keys: int = 0
    state: DeferredStateDTO | None = None


@dataclass(slots=True)
class ShardLayoutDTO:
    """Куди кластер складає дані (панель «Шарди» в «Кузні», лише адміністратор).

    `in_use` — скільки шардів тримають дані (1–3), якщо зони розкладено
    стандартно; `settled` — фрагменти колекцій уже лежать на шардах своїх зон,
    інакше балансувальник ще переносить їх; `draining` — фрагменти на шардах,
    які вже не обслуговують жодної зони.
    """

    available: bool = False
    shards: list[str] = field(default_factory=list)
    zones: dict[str, list[str]] = field(default_factory=dict)
    chunks: dict[str, dict[str, int]] = field(default_factory=dict)
    in_use: int | None = None
    settled: bool = True
    draining: int = 0


@dataclass(slots=True)
class DownloadDTO:
    """Завантаження: посилання на джерело пригоди й лічильник після дії."""

    adventure_id: str
    source_url: str | None
    downloads_count: int


@dataclass(slots=True)
class ActivitySyncReportDTO:
    """Один крок синхронізації активності (фоновий процес API)."""

    downloads_flushed: int = 0
    adventures_synced: int = 0
    popularity_updated: int = 0
    #: Крок узяв повний пакет — змін, імовірно, більше: наступний крок одразу,
    #: без паузи, щоб черга змінених не росла під навантаженням
    more: bool = False



# --------------------------------------------------------------------------
# Звірка сховищ (демонстрація відмови шарда, етап F)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class ReconcileRequestDTO:
    """Що звірити: вид документа й ключі (наприклад, перевірочні документи
    демонстрації відмови шарда)."""

    kind: Any
    ids: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ReconcileReportDTO:
    """Скільки ключів перевірено й яких бракує в кожному сховищі. `unavailable` —
    ключі розділів документного сховища, недоступних під час звірки: їх не
    вважають втраченими, звірку треба повторити."""

    kind: str
    checked: int = 0
    missing_documents: list[str] = field(default_factory=list)
    missing_index: list[str] = field(default_factory=list)
    missing_graph: list[str] = field(default_factory=list)
    unavailable: list[str] = field(default_factory=list)
    unavailable_partitions: list[str] = field(default_factory=list)

    @property
    def lost(self) -> int:
        return len(set(self.missing_documents) | set(self.missing_index) | set(self.missing_graph))


# --------------------------------------------------------------------------
# Міграції (етап 16)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class SchemaVersionDTO:
    version: int
    name: str
    checksum: str
    applied_at: datetime | None = None
    duration_ms: int | None = None

    @classmethod
    def from_value(cls, value: Any) -> "SchemaVersionDTO":
        return cls(version=value.version, name=value.name, checksum=value.checksum, applied_at=value.applied_at,
                   duration_ms=value.duration_ms)


@dataclass(slots=True)
class SchemaStoreDTO:
    """Версії схеми одного сховища: застосовані, очікувані й застосовані щойно."""

    store: str
    applied: list[SchemaVersionDTO] = field(default_factory=list)
    pending: list[SchemaVersionDTO] = field(default_factory=list)
    applied_now: list[SchemaVersionDTO] = field(default_factory=list)
    error: str | None = None


@dataclass(slots=True)
class SchemaStatusDTO:
    stores: list[SchemaStoreDTO] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(store.error is None and not store.pending for store in self.stores)


@dataclass(frozen=True, slots=True)
class MigrationRequestDTO:
    """Запуск плану перенесення даних (етап 16).

    `restart` — почати з нуля (очистити набори в цілі й місця зупинки);
    інакше перерваний запуск продовжується з останнього перенесеного ключа.
    `verify` — після перенесення звірити кількості й випадкову вибірку
    `sample_size` записів поле за полем; `rate` — обмеження документів за
    секунду (0 — без обмеження), щоб перенесення не забирало сховище в живої
    системи; `version` — версія рядків стовпцевого сховища (час кластера,
    з якого далі веде потік змін).
    """

    plan: str
    restart: bool = False
    verify: bool = True
    batch_size: int = 1000
    sample_size: int = 200
    rate: int = 0
    version: int | None = None
    #: False — лише звірка вже перенесеного, без перенесення
    copy: bool = True

    MAX_BATCH: ClassVar[int] = 10000
    MAX_SAMPLE: ClassVar[int] = 5000

    def validate(self) -> None:
        from app.domain.values import MigrationPlan

        reasons: list[str] = []
        if self.plan not in {p.value for p in MigrationPlan}:
            reasons.append(f"plan: один із {', '.join(p.value for p in MigrationPlan)}")
        if not 1 <= self.batch_size <= self.MAX_BATCH:
            reasons.append(f"batch_size: від 1 до {self.MAX_BATCH}")
        if not 0 <= self.sample_size <= self.MAX_SAMPLE:
            reasons.append(f"sample_size: від 0 до {self.MAX_SAMPLE}")
        if self.rate < 0:
            reasons.append("rate: невід'ємне")
        if reasons:
            raise ValidationError("migration", reasons)


@dataclass(slots=True)
class MigrationStepDTO:
    """Перенесення одного набору даних і його звірка."""

    dataset: str
    copied: int = 0
    skipped: int = 0
    batches: int = 0
    resumed_from: str | None = None
    elapsed_ms: int = 0
    source_count: int | None = None
    target_count: int | None = None
    sampled: int = 0
    mismatched: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    #: Пропущено за весь план (з попередніми запусками) і ключі пропущених у цьому запуску
    skipped_total: int = 0
    skipped_keys: list[str] = field(default_factory=list)

    @property
    def verified(self) -> bool | None:
        """Ціль містить усе з джерела, крім свідомо пропущеного (наприклад,
        лайків користувачів, яких немає), і вибірка однакова; None — звірки не було."""
        if self.source_count is None or self.target_count is None:
            return None
        return self.source_count == self.target_count + self.skipped_total and not self.mismatched


@dataclass(slots=True)
class MigrationReportDTO:
    plan: str
    source: str
    target: str
    started_at: datetime
    finished_at: datetime | None = None
    steps: list[MigrationStepDTO] = field(default_factory=list)
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and all(step.verified is not False for step in self.steps)


@dataclass(slots=True)
class MigrationStatusDTO:
    """Стан міграцій: версії схем сховищ, місця зупинки планів, останні запуски."""

    schema: SchemaStatusDTO | None = None
    checkpoints: list[dict[str, Any]] = field(default_factory=list)
    history: list[dict[str, Any]] = field(default_factory=list)


# --------------------------------------------------------------------------
# Стовпцеве сховище аналітики: потік змін (п. 4.12)
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class AnalyticsSyncRequestDTO:
    """`max_batches` — скільки пакетів змін обробити (None — без кінця, процес
    analytics-sync); `rebuild` — завантажити сховище заново."""

    max_batches: int | None = None
    rebuild: bool = False


@dataclass(slots=True)
class AnalyticsSyncReportDTO:
    phase: str = "stream"
    batches: int = 0
    events: int = 0
    backfilled: int = 0
    position_at: datetime | None = None
    history_lost: bool = False


# --------------------------------------------------------------------------
# Перебудова проекцій з першоджерела (етап 21, відновлення)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class RebuildRequestDTO:
    """Що перебудувати з документного сховища: види документів (порожньо —
    усі, що мають проекції) і цілі — пошуковий індекс, граф або обидва."""

    kinds: list[str] = field(default_factory=list)
    targets: list[str] = field(default_factory=lambda: ["index", "graph"])
    batch_size: int = 500

    TARGETS = ("index", "graph")

    def validate(self) -> None:
        reasons = [f"невідома ціль {t!r} (index, graph)" for t in self.targets if t not in self.TARGETS]
        if not self.targets:
            reasons.append("вкажіть хоча б одну ціль: index або graph")
        known = {kind.value for kind in DocumentKind}
        reasons += [f"невідомий вид {k!r}" for k in self.kinds if k not in known]
        if not 1 <= self.batch_size <= 5000:
            reasons.append("розмір пакета — від 1 до 5000")
        if reasons:
            raise ValidationError("rebuild", reasons)


@dataclass(slots=True)
class RebuildStepDTO:
    kind: str
    documents: int = 0
    indexed: int = 0
    graph_items: int = 0
    elapsed_ms: int = 0
    error: str | None = None


@dataclass(slots=True)
class RebuildReportDTO:
    targets: list[str] = field(default_factory=list)
    steps: list[RebuildStepDTO] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(step.error is None for step in self.steps)


# --------------------------------------------------------------------------
# Стан системи й реплікація (етап 21)
# --------------------------------------------------------------------------


@dataclass(slots=True)
class ReplicaMemberDTO:
    host: str
    state: str
    healthy: bool
    priority: float | None = None
    votes: int | None = None
    lag_seconds: float | None = None
    uptime_seconds: int | None = None
    ping_ms: int | None = None
    sync_source: str | None = None
    message: str | None = None

    @classmethod
    def from_value(cls, member: Any) -> "ReplicaMemberDTO":
        return cls(host=member.host, state=member.state, healthy=member.healthy, priority=member.priority,
                   votes=member.votes, lag_seconds=member.lag_seconds, uptime_seconds=member.uptime_seconds,
                   ping_ms=member.ping_ms, sync_source=member.sync_source, message=member.message)


@dataclass(slots=True)
class ReplicaSetDTO:
    """Набір реплік: сервер конфігурації (role=config) або шард (role=shard).

    `writable` — є первинний вузол; `quorum` — працює більшість голосів, тож
    запис з w: majority підтверджується й нові вибори можливі."""

    name: str
    role: str
    members: list[ReplicaMemberDTO] = field(default_factory=list)
    primary: str | None = None
    zone: str | None = None
    range: str | None = None
    writable: bool = False
    quorum: bool = False
    majority: int = 1
    error: str | None = None


@dataclass(slots=True)
class DatabaseNodeDTO:
    host: str
    up: bool
    role: str = "unknown"
    lag_bytes: int | None = None
    lag_seconds: float | None = None
    sync_state: str | None = None
    timeline: int | None = None
    message: str | None = None

    @classmethod
    def from_value(cls, node: Any) -> "DatabaseNodeDTO":
        return cls(host=node.host, up=node.up, role=node.role, lag_bytes=node.lag_bytes,
                   lag_seconds=node.lag_seconds, sync_state=node.sync_state, timeline=node.timeline,
                   message=node.message)


@dataclass(slots=True)
class SystemEventDTO:
    """Зміна стану вузла, помічена фоновою перевіркою: коли, що і як змінилось."""

    at: datetime
    component: str
    change: str
    level: str = "info"


@dataclass(slots=True)
class SystemStateDTO:
    """Зведений стан системи для сторінки «Система» й засобу навчальних відмов.

    `status` — ok (усе працює), degraded (частина вузлів недоступна, але
    запис і читання тривають: репліка, відкладений запис, деградація
    функції) або down (недоступне те, без чого система не працює).
    """

    taken_at: datetime
    status: str = "ok"
    routers: list[dict[str, Any]] = field(default_factory=list)
    replica_sets: list[ReplicaSetDTO] = field(default_factory=list)
    relational: list[DatabaseNodeDTO] = field(default_factory=list)
    services: dict[str, dict[str, Any]] = field(default_factory=dict)
    analytics: dict[str, Any] = field(default_factory=dict)
    processes: list[dict[str, Any]] = field(default_factory=list)
    queue: dict[str, Any] = field(default_factory=dict)
    settings: dict[str, Any] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)
    #: Що система робить через навантаження, а не через відмову: ціль запису
    #: недосяжна й генератор пригальмовано (п. 4.8) — стан від цього не degraded
    notices: list[str] = field(default_factory=list)
    events: list[SystemEventDTO] = field(default_factory=list)


@dataclass(slots=True)
class ReplicationActionDTO:
    """Результат дії адміністратора над реплікацією."""

    action: str
    target: str
    previous: str | None = None
    message: str = ""

