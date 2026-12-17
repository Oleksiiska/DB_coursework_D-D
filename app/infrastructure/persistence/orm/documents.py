"""Моделі документного сховища на ODM Beanie (етап 17).

Кожна колекція описана моделлю: поля та їхні типи, вкладені об'єкти-значення,
назва колекції й вторинні індекси. З моделі:

* шлях запису серіалізує сутність у документ (`OdmDocumentMapper`), а шлях
  читання перевіряє документ і відновлює з нього сутність;
* кожен процес на старті прив'язує моделі до бази й створює індекси
  (`init_beanie`, композиційний корінь);
* репозиторії користувачів, лайків і активності виконують вставку, пошук,
  оновлення й видалення засобами ODM.

Домен від ODM не залежить: моделі лежать в інфраструктурі, а вкладені типи —
ті самі датакласи предметної області (діапазон рівнів, походження, відгук),
тож опис вкладених структур не дублюється. Склад полів кожної моделі
збігається зі складом полів її сутності — це перевіряє модульний тест, тому
модель і сутність не можуть непомітно розійтися.

Документи каталогу записуються пакетами драйвера (умовна заміна з вставкою,
п. 4.4), але сам документ для пакета готує модель: ODM визначає, *що*
записується, а пакетна операція — *як* (продуктивність шляху запису, п. 4.8).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, ClassVar

from beanie import Document
from pydantic import ConfigDict, Field, field_validator, model_validator
from pymongo import ASCENDING, DESCENDING, IndexModel

from app.domain.entities import (
    Adventure,
    AdventureActivity,
    Author,
    ClassLevel,
    CombatPayload,
    Encounter,
    HitPoints,
    Like,
    Monster,
    MonsterParticipation,
    PlayerCharacter,
    Review,
    Setting,
    StatBlock,
    Tag,
    User,
    UserReview,
)
from app.domain.values import (
    LevelRange,
    Money,
    PartySize,
    Provenance,
    Role,
    SourceOrigin,
    TagCategory,
)

#: Невідомі поля документа ігноруються: старіші документи можуть мати поля,
#: яких модель уже не описує, і читання від цього не ламається
MODEL_CONFIG = ConfigDict(extra="ignore")


def defaults_for_nulls(cls: Any, data: Any) -> Any:
    """null у полі з типовим значенням (порожній перелік, нуль) замінюється
    цим значенням: документ, записаний раніше з null, читається як сутність
    з порожнім переліком, а не відхиляється перевіркою."""
    if not isinstance(data, dict):
        return data
    nulls = [name for name, value in data.items() if value is None]
    if not nulls:
        return data
    cleaned = dict(data)
    for name in nulls:
        info = cls.model_fields.get(name)
        if info is not None and not info.is_required() and info.default is not None:
            del cleaned[name]
    return cleaned


def _legacy_nulls() -> Any:
    """Валідатор `defaults_for_nulls` для моделі (кожній моделі — власний)."""
    return model_validator(mode="before")(classmethod(defaults_for_nulls))


def comments_with_strings(cls: Any, value: Any) -> Any:
    """Коментарі, збережені з null (чи без ключа) у тексті, імені автора або ключі, читаються з порожнім
    рядком: у `Review` ці поля — обов'язкові рядки. Такі документи записувалися, поки порожній рядок
    перетворювався на None (`coerce`), і без цього пригоду з таким коментарем не можна було прочитати."""
    if not isinstance(value, list):
        return value
    fixed = []
    for item in value:
        if isinstance(item, dict):
            item = {**item, **{name: "" for name in ("review_id", "author_name", "text") if item.get(name) is None}}
        fixed.append(item)
    return fixed


def _legacy_comments() -> Any:
    """Валідатор `comments_with_strings` для поля `reviews`."""
    return field_validator("reviews", mode="before")(classmethod(comments_with_strings))


# --------------------------------------------------------------------------
# Каталог: вісім колекцій шляху запису (таблиця 2.3)
# --------------------------------------------------------------------------


class AdventureDocument(Document):
    """Колекція adventures — шардована за { shard_key: 1, _id: 1 } (п. 4.3)."""

    ENTITY: ClassVar[type] = Adventure
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("adventure_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    adventure_id: str
    title: str
    synopsis: str | None
    provenance: Provenance
    slug: str | None = None
    itch_id: str | None = None
    hook: str | None = None
    full_text: str | None = None
    location_names: list[str] = Field(default_factory=list)
    system: str | None = None
    edition: str | None = None
    publication_language: str | None = None
    levels: LevelRange = Field(default_factory=LevelRange)
    party: PartySize = Field(default_factory=PartySize)
    duration_hours: float | None = None
    session_count: int | None = None
    difficulty: int | None = None
    required_books: list[str] = Field(default_factory=list)
    published_year: int | None = None
    page_count: int | None = None
    publisher: str | None = None
    price: Money = Field(default_factory=Money)
    cover_image_url: str | None = None
    source_url: str | None = None
    status: str | None = None
    genre: str | None = None
    author_ids: list[str] = Field(default_factory=list)
    setting_id: str | None = None
    tags: list[str] = Field(default_factory=list)
    monster_ids: list[str] = Field(default_factory=list)
    prev_adventure_id: str | None = None
    next_adventure_id: str | None = None
    similar_urls: list[str] = Field(default_factory=list)
    rating_avg: float | None = None
    ratings_count: int | None = None
    reviews: list[Review] = Field(default_factory=list)
    shard_key: str | None = None
    created_at: datetime | None = None
    indexed_at: datetime | None = None

    _comments = _legacy_comments()

    class Settings:
        name = "adventures"
        #: Роботи автора за роком, видача за тегом і світом (таблиця 4.7); частковий
        #: індекс relocated_zone — лише тимчасово розміщені пригоди недоступної зони
        #: (п. 4.4): повернення додому й підрахунок знаходять їх без перегляду колекції.
        #: Поле relocated моделлю не описується — читання його пропускає (extra="ignore")
        indexes = [
            IndexModel([("author_ids", ASCENDING), ("published_year", DESCENDING)]),
            IndexModel([("tags", ASCENDING)]),
            IndexModel([("setting_id", ASCENDING)]),
            IndexModel([("relocated.zone", ASCENDING)], name="relocated_zone",
                       partialFilterExpression={"relocated.zone": {"$exists": True}}),
        ]


class AuthorDocument(Document):
    """Колекція authors (первинний шард)."""

    ENTITY: ClassVar[type] = Author
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("author_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    author_id: str
    name: str
    provenance: Provenance
    bio: str | None = None
    platform: str | None = None
    profile_url: str | None = None
    adventures_count: int = 0
    avg_rating: float | None = None
    first_published_year: int | None = None
    co_author_ids: list[str] = Field(default_factory=list)

    class Settings:
        name = "authors"


class TagDocument(Document):
    """Колекція tags — контрольований словник тем."""

    ENTITY: ClassVar[type] = Tag
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("tag_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    tag_id: str
    name: str
    provenance: Provenance = Field(default_factory=lambda: Provenance(origin=SourceOrigin.CSV))
    category: TagCategory | None = None
    description: str | None = None
    aliases: list[str] = Field(default_factory=list)
    adventures_count: int = 0

    class Settings:
        name = "tags"


class SettingDocument(Document):
    """Колекція settings — ігрові світи зі списку вручну."""

    ENTITY: ClassVar[type] = Setting
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("setting_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    setting_id: str
    name: str
    provenance: Provenance = Field(default_factory=lambda: Provenance(origin=SourceOrigin.MANUAL))
    description: str | None = None
    genre: str | None = None
    tone: str | None = None
    related_setting_ids: list[str] = Field(default_factory=list)
    adventures_count: int = 0

    class Settings:
        name = "settings"


class MonsterDocument(Document):
    """Колекція monsters — монстри SRD зі статблоком."""

    ENTITY: ClassVar[type] = Monster
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("monster_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    monster_id: str
    name: str
    type: str
    challenge_rating: float
    provenance: Provenance
    slug: str | None = None
    subtype: str | None = None
    size: str | None = None
    xp: int | None = None
    alignment: str | None = None
    lore: str | None = None
    image_url: str | None = None
    environment: list[str] = Field(default_factory=list)
    abilities_text: str | None = None
    play_count: int = 0
    statblock: StatBlock = Field(default_factory=StatBlock)

    class Settings:
        name = "monsters"
        #: Найпопулярніші монстри (група запитів 7)
        indexes = [IndexModel([("play_count", DESCENDING)])]


class CharacterDocument(Document):
    """Колекція characters — персонажі гравців FIREBALL."""

    ENTITY: ClassVar[type] = PlayerCharacter
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("character_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    character_id: str
    name: str
    provenance: Provenance
    race: str | None = None
    char_class: str | None = None
    level: int | None = None
    classes_all: list[ClassLevel] = Field(default_factory=list)
    hp: HitPoints = Field(default_factory=HitPoints)
    spells: list[str] = Field(default_factory=list)
    spells_srd: list[str] = Field(default_factory=list)
    combat_payload: CombatPayload = Field(default_factory=CombatPayload)
    encounter_ids: list[str] = Field(default_factory=list)
    controller_hash: str | None = None

    class Settings:
        name = "characters"
        #: Типові закляття класу й рівня (група запитів 7)
        indexes = [IndexModel([("char_class", ASCENDING), ("level", ASCENDING)])]


class EncounterDocument(Document):
    """Колекція encounters — реальні бойові сцени."""

    ENTITY: ClassVar[type] = Encounter
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("encounter_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    encounter_id: str
    started_at: datetime
    provenance: Provenance
    ended_at: datetime | None = None
    duration_seconds: int | None = None
    dm_hash: str | None = None
    channel_hash: str | None = None
    rounds_count: int | None = None
    participants_count: int | None = None
    player_character_ids: list[str] = Field(default_factory=list)
    narrative_text: str | None = None
    commands: list[str] = Field(default_factory=list)
    messages_count: int | None = None
    is_abandoned: bool = False

    class Settings:
        name = "encounters"


class ParticipationDocument(Document):
    """Колекція participations — асоціативний клас «участь монстра»;
    ключ складений: «зустріч:мітка екземпляра»."""

    ENTITY: ClassVar[type] = MonsterParticipation
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("encounter_id", "instance_label")
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    instance_label: str
    encounter_id: str
    monster_id: str | None = None
    monster_name_raw: str | None = None
    hp: HitPoints = Field(default_factory=HitPoints)
    provenance: Provenance = Field(default_factory=lambda: Provenance(origin=SourceOrigin.CSV))

    class Settings:
        name = "participations"


# --------------------------------------------------------------------------
# Користувачі й дії користувачів (блок K)
# --------------------------------------------------------------------------


class UserDocument(Document):
    """Колекція users (первинний шард): логін унікальний."""

    ENTITY: ClassVar[type] = User
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("user_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    user_id: str
    login: str
    password_hash: str
    role: Role = Role.USER
    created_at: datetime | None = None
    is_active: bool = True

    class Settings:
        name = "users"
        indexes = [IndexModel([("login", ASCENDING)], unique=True, name="login_unique")]


class LikeDocument(Document):
    """Колекція likes (первинний шард). Ключ — пара «користувач:пригода»:
    унікальність лайка забезпечує сам ключ, другого лайка не вставити."""

    ENTITY: ClassVar[type] = Like
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("user_id", "adventure_id")
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    user_id: str
    adventure_id: str
    created_at: datetime | None = None

    class Settings:
        name = "likes"
        #: Підрахунок лайків пригоди (звіряння лічильника) і лайки користувача
        indexes = [
            IndexModel([("adventure_id", ASCENDING)]),
            IndexModel([("user_id", ASCENDING), ("created_at", DESCENDING)]),
        ]


class ActivityDocument(Document):
    """Колекція adventure_activity — лічильники й відгуки користувачів.

    Шардована тим самим ключем { shard_key: 1, _id: 1 } і з тими самими
    зонами, що й пригоди: активність лежить на шарді своєї пригоди.
    """

    ENTITY: ClassVar[type] = AdventureActivity
    KEY_FIELDS: ClassVar[tuple[str, ...]] = ("adventure_id",)
    model_config = MODEL_CONFIG
    _nulls = _legacy_nulls()

    id: str
    adventure_id: str
    shard_key: str | None = None
    likes_count: int = 0
    downloads_count: int = 0
    reviews: list[UserReview] = Field(default_factory=list)
    reviews_count: int = 0
    rating_sum: int = 0
    updated_at: datetime | None = None

    class Settings:
        name = "adventure_activity"


#: Колекції каталогу — у порядку видів документа шляху запису
CATALOG_MODELS: tuple[type[Document], ...] = (
    AdventureDocument, AuthorDocument, TagDocument, SettingDocument,
    MonsterDocument, CharacterDocument, EncounterDocument, ParticipationDocument,
)
#: Колекції дій користувачів
USER_MODELS: tuple[type[Document], ...] = (UserDocument, LikeDocument, ActivityDocument)
#: Усі моделі — їх прив'язує до бази init_beanie
DOCUMENT_MODELS: tuple[type[Document], ...] = CATALOG_MODELS + USER_MODELS


async def bind_document_models(database: Any, *, create_indexes: bool) -> None:
    """Прив'язка моделей ODM до бази (init_beanie).

    Без індексів — на старті кожного процесу, що працює з документним
    сховищем: модель має знати свою колекцію, щоб відображати документи.
    З індексами — у процесах, які готують сховище (API, процес запису):
    індекси з `Settings.indexes` кожної моделі; наявні не змінюються."""
    from beanie import init_beanie

    await init_beanie(database=database, document_models=list(DOCUMENT_MODELS), skip_indexes=not create_indexes)
