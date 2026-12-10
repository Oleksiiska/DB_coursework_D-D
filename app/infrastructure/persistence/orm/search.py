"""Відображення пошукових індексів на Elasticsearch DSL (етап 17, таблиця 4.12).

Склад кожного індексу описано класом документа: тип і аналізатор кожного
поля, вкладений об'єкт відгуків, заборона динамічного розширення схеми.
Адаптер пошуку створює індекс із цього опису, а для наявного індексу
додає нові поля (поля популярності блоку K) без перестворення.

Самі пошукові запити будуються словником у адаптері: це один запит
bool із фільтрами, і DSL тут нічого не спрощує.
"""

from __future__ import annotations

from typing import Any

from elasticsearch.dsl import (
    AsyncDocument,
    Boolean,
    Date,
    Float,
    InnerDoc,
    Integer,
    Keyword,
    MetaField,
    Object,
    Text,
)


def _text() -> Text:
    """Повнотекстове поле з англійським аналізатором — мова корпусу (п. 4.6)."""
    return Text(analyzer="english")


class ReviewTextDocument(InnerDoc):
    """Відгуки каталогу: у пошук іде лише текст."""

    text = _text()


class AdventureIndexDocument(AsyncDocument):
    """Індекс пригод: тексти з вагами, поля фільтрів і сортування."""

    title = _text()
    hook = _text()
    synopsis = _text()
    location_names = _text()
    full_text = _text()
    reviews = Object(ReviewTextDocument)
    tags = Keyword()
    system = Keyword()
    edition = Keyword()
    setting_id = Keyword()
    publication_language = Keyword()
    status = Keyword()
    genre = Keyword()
    origin = Keyword()
    level_min = Integer()
    level_max = Integer()
    players_min = Integer()
    players_max = Integer()
    duration_hours = Float()
    session_count = Integer()
    difficulty = Integer()
    published_year = Integer()
    price = Float()
    rating_avg = Float()
    ratings_count = Integer()
    reviews_count = Integer()
    is_free = Boolean()
    #: Популярність за діями користувачів (блок K) — оновлюється пакетом
    #: раз на кілька секунд частковим оновленням, а не повторною індексацією
    likes_count = Integer()
    downloads_count = Integer()
    user_rating_avg = Float()
    user_reviews_count = Integer()

    class Meta:
        dynamic = MetaField(False)


class MonsterIndexDocument(AsyncDocument):
    """Індекс монстрів: назва, здібності, опис; фільтри за типом і середовищем."""

    name = _text()
    abilities_text = _text()
    lore = _text()
    type = Keyword()
    subtype = Keyword()
    size = Keyword()
    alignment = Keyword()
    environment = Keyword()
    challenge_rating = Float()
    play_count = Integer()

    class Meta:
        dynamic = MetaField(False)


class EncounterIndexDocument(AsyncDocument):
    """Індекс реальних боїв: текст розповіді, команди, тривалість."""

    narrative_text = _text()
    commands = Keyword()
    started_at = Date()
    duration_seconds = Integer()
    rounds_count = Integer()
    participants_count = Integer()
    is_abandoned = Boolean()

    class Meta:
        dynamic = MetaField(False)


#: Клас документа за видом індексу
INDEX_DOCUMENTS: dict[str, type[AsyncDocument]] = {
    "adventures": AdventureIndexDocument,
    "monsters": MonsterIndexDocument,
    "encounters": EncounterIndexDocument,
}


def index_properties(kind: str) -> dict[str, Any]:
    """Властивості відображення індексу — з опису DSL."""
    return INDEX_DOCUMENTS[kind]._doc_type.mapping.to_dict()["properties"]
