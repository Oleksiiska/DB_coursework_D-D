"""Відображення сутностей на документи сховища й назад через моделі ODM
(етап 17) — без сховища."""

from __future__ import annotations

import dataclasses
import enum
import json
from datetime import date, datetime, timezone

import pytest

from app.application.commands.documents import build_entity
from app.domain.entities import (
    Ability,
    AdventureActivity,
    Author,
    ClassLevel,
    Encounter,
    HitPoints,
    Like,
    Monster,
    MonsterParticipation,
    PlayerCharacter,
    Setting,
    StatBlock,
    Tag,
    User,
    UserReview,
)
from app.domain.services import ShardKeyService
from app.domain.values import DocumentKind, HpStatus, Provenance, Role, SourceOrigin, TagCategory
from app.infrastructure.config import Container
from app.infrastructure.persistence.orm import (
    DOCUMENT_MODELS,
    AdventureDocument,
    AuthorDocument,
    LikeDocument,
    OdmDocumentMapper,
    UserDocument,
)
from workers.storage_check import StorageCheck

MODEL_OF = {model.ENTITY: model for model in DOCUMENT_MODELS}


def round_trip(entity):
    mapper = OdmDocumentMapper(MODEL_OF[type(entity)])
    document = mapper.to_document(entity)
    return document, mapper.to_entity(document)


def legacy_document(entity, key_fields: tuple[str, ...]) -> dict:
    """Документ, який записувало попереднє відображення (рекурсивне
    розгортання датакласів до етапу 17) — еталон сумісності: документи,
    уже записані в сховище, мають читатися, а нові — мати той самий вигляд."""

    def encode(value):
        if isinstance(value, enum.Enum):
            return value.value
        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            return {f.name: encode(getattr(value, f.name)) for f in dataclasses.fields(value)}
        if isinstance(value, (list, tuple, set, frozenset)):
            return [encode(item) for item in value]
        if isinstance(value, dict):
            return {str(k): encode(v) for k, v in value.items()}
        if isinstance(value, date) and not isinstance(value, datetime):
            return datetime(value.year, value.month, value.day)
        return value

    document = encode(entity)
    document["_id"] = ":".join(str(getattr(entity, name)) for name in key_fields)
    return document


def bson_plain(value):
    """Переліки str-Enum кодуються в BSON їхнім значенням — порівнюємо так само."""
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, dict):
        return {k: bson_plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [bson_plain(v) for v in value]
    return value


def samples() -> list:
    adventure = StorageCheck.sample(ShardKeyService())
    monster = Monster(
        monster_id="goblin", name="Goblin", type="humanoid", challenge_rating=0.25,
        provenance=Provenance(origin=SourceOrigin.CSV, derived_fields=["environment"], version=7),
        environment=["forest"],
        statblock=StatBlock(armor_class=15, speed={"walk": 30}, abilities_scores={"str": 8},
                            actions=[Ability(name="Scimitar", description="Melee Weapon Attack")]),
    )
    character = PlayerCharacter(
        character_id="pc-1", name="Aria", provenance=Provenance(origin=SourceOrigin.CSV),
        classes_all=[ClassLevel(char_class="Wizard", level=3)],
        hp=HitPoints(current=12, maximum=18, status=HpStatus.INJURED), spells=["Magic Missile"],
    )
    encounter = Encounter(
        encounter_id="enc-1", started_at=datetime(2021, 5, 1, 18, 30, tzinfo=timezone.utc),
        provenance=Provenance(origin=SourceOrigin.CSV), player_character_ids=["pc-1"], commands=["init attack"],
    )
    participation = MonsterParticipation(instance_label="SH1", encounter_id="enc-1", monster_id="skeleton")
    author = Author(author_id="au-1", name="Ann", provenance=Provenance(origin=SourceOrigin.CRAWLER),
                    co_author_ids=["au-2"], adventures_count=3)
    tag = Tag(tag_id="tag-horror", name="horror", category=TagCategory.THEME, aliases=["scary"])
    setting = Setting(setting_id="faerun", name="Faerûn", related_setting_ids=["toril"])
    user = User(user_id="u-1", login="bob", password_hash="scrypt$x", role=Role.ADMIN,
                created_at=datetime(2026, 12, 1, tzinfo=timezone.utc))
    like = Like(user_id="u-1", adventure_id=adventure.adventure_id, created_at=datetime(2026, 12, 1, tzinfo=timezone.utc))
    activity = AdventureActivity(
        adventure_id=adventure.adventure_id, shard_key=adventure.shard_key, likes_count=2, downloads_count=5,
        reviews=[UserReview(user_id="u-1", login="bob", rating=4, text="Добре",
                            created_at=datetime(2026, 12, 1, tzinfo=timezone.utc))],
        reviews_count=1, rating_sum=4,
    )
    return [adventure, monster, character, encounter, participation, author, tag, setting, user, like, activity]


@pytest.mark.parametrize("entity", samples(), ids=lambda e: type(e).__name__)
def test_round_trip_restores_the_entity(entity) -> None:
    document, restored = round_trip(entity)
    assert restored == entity
    assert document["_id"] == OdmDocumentMapper(MODEL_OF[type(entity)]).key_of(entity)


@pytest.mark.parametrize("entity", samples(), ids=lambda e: type(e).__name__)
def test_documents_are_the_same_as_before_the_odm(entity) -> None:
    """ODM записує ті самі документи, що й попереднє відображення: дані, уже
    накопичені в сховищі, не потребують міграції, а читання їх не ламається."""
    model = MODEL_OF[type(entity)]
    document = OdmDocumentMapper(model).to_document(entity)
    assert bson_plain(document) == legacy_document(entity, model.KEY_FIELDS)
    fields = [f.name for f in dataclasses.fields(type(entity))]
    assert [k for k in document if k != "_id"] == fields  # той самий порядок полів


def test_adventure_document_shape() -> None:
    adventure = StorageCheck.sample(ShardKeyService())
    document, restored = round_trip(adventure)
    assert document["shard_key"] == adventure.shard_key  # кошик рядком: «0517»
    assert document["provenance"]["origin"] == "generated"  # перелік — значенням (str-Enum)
    assert document["levels"] == {"minimum": 1, "maximum": 3}  # вкладений об'єкт
    assert document["reviews"][0]["author_name"] == "Game Master"
    assert restored.provenance.origin is SourceOrigin.GENERATED


def test_nested_values_are_restored_as_domain_types() -> None:
    monster = samples()[1]
    _, restored = round_trip(monster)
    assert isinstance(restored.statblock, StatBlock)
    assert isinstance(restored.statblock.actions[0], Ability)
    character = samples()[2]
    _, restored = round_trip(character)
    assert restored.hp.status is HpStatus.INJURED


def test_association_class_and_like_have_composite_keys() -> None:
    participation = MonsterParticipation(instance_label="SH1", encounter_id="enc-1", monster_id="skeleton")
    document, _ = round_trip(participation)
    assert document["_id"] == "enc-1:SH1"
    like = Like(user_id="u-1", adventure_id="a-1")
    assert OdmDocumentMapper(LikeDocument).to_document(like)["_id"] == like.key == "u-1:a-1"


def test_null_in_a_field_with_a_default_reads_as_the_default() -> None:
    """Документ, записаний колись із null у переліку, читається як порожній перелік."""
    document, _ = round_trip(samples()[0])
    document.update(tags=None, author_ids=None, reviews=None)
    restored = OdmDocumentMapper(AdventureDocument).to_entity(document)
    assert restored.tags == [] and restored.author_ids == [] and restored.reviews == []


def test_a_comment_without_text_is_stored_as_an_empty_string() -> None:
    """Коментар лише із зображенням чи емодзі має порожній текст, а коментар без імені — порожнє ім'я автора.
    `coerce` перетворює порожній рядок на None, але в `Review` ці поля — обов'язкові рядки: модель запису
    пропускала готовий екземпляр без перевірки, а модель читання відхиляла збережений документ (422 «reviews.0.text
    Input should be a valid string»). Пригода записувалася, але її картку не можна було відкрити."""
    comments = [{"review_id": "1", "author_name": "Bob", "text": ""},
                {"review_id": "2", "author_name": "   ", "text": "Гарний модуль"}]
    entity = build_entity(DocumentKind.ADVENTURE, {
        "adventure_id": "a-1", "title": "T", "origin": "crawler", "reviews": json.dumps(comments)})  # у CSV — рядок JSON
    assert [(r.author_name, r.text) for r in entity.reviews] == [("Bob", ""), ("", "Гарний модуль")]
    document, restored = round_trip(entity)
    assert [r["text"] for r in document["reviews"]] == ["", "Гарний модуль"]
    assert restored.reviews == entity.reviews


def test_a_stored_comment_with_null_text_reads_as_an_empty_one() -> None:
    """Документи, записані до виправлення, мають null у тексті чи імені коментаря (або без цих ключів):
    пригода читається, а не віддає 422."""
    document, _ = round_trip(samples()[0])
    document["reviews"][0].update(text=None, author_name=None)
    del document["reviews"][0]["review_id"]
    restored = OdmDocumentMapper(AdventureDocument).to_entity(document)
    first = restored.reviews[0]
    assert (first.review_id, first.author_name, first.text) == ("", "", "")
    document["reviews"][0].pop("text")
    assert OdmDocumentMapper(AdventureDocument).to_entity(document).reviews[0].text == ""


def test_unknown_fields_are_ignored_on_read() -> None:
    document, _ = round_trip(samples()[5])
    document["legacy_field"] = 1
    assert OdmDocumentMapper(AuthorDocument).to_entity(document).name == "Ann"


def test_wrong_type_is_rejected_by_the_model() -> None:
    adventure = samples()[0]
    adventure.page_count = "many"  # type: ignore[assignment]
    with pytest.raises(ValueError):
        OdmDocumentMapper(AdventureDocument).to_document(adventure)


def _entity_fields(entity_type) -> list[tuple[str, object]]:
    result = []
    for f in dataclasses.fields(entity_type):
        if not f.init:
            continue
        if f.default is not dataclasses.MISSING:
            default = f.default
        elif f.default_factory is not dataclasses.MISSING:
            default = f.default_factory()
        else:
            default = dataclasses.MISSING
        result.append((f.name, default))
    return result


def _model_fields(model) -> list[tuple[str, object]]:
    result = []
    for name, info in model.model_fields.items():
        if name in ("id", "revision_id"):
            continue
        result.append((name, dataclasses.MISSING if info.is_required() else info.get_default(call_default_factory=True)))
    return result


@pytest.mark.parametrize("model", DOCUMENT_MODELS, ids=lambda m: m.__name__)
def test_model_fields_mirror_entity_fields(model) -> None:
    """Модель описує саме ту сутність, що й домен: ті самі поля, в тому
    самому порядку, з тими самими значеннями за замовчуванням."""
    assert _model_fields(model) == _entity_fields(model.ENTITY)


def test_every_document_kind_has_a_model() -> None:
    """Вид документа без моделі означав би колекцію, яку нема чим записати."""
    assert set(Container.DOCUMENT_MODELS) == set(DocumentKind)
    collections = {model.Settings.name for model in DOCUMENT_MODELS}
    assert len(collections) == len(DOCUMENT_MODELS)
    assert {"users", "likes", "adventure_activity"} <= collections


def test_secondary_indexes_are_declared_by_the_models() -> None:
    keys = {model.Settings.name: [list(index.document["key"].items()) for index in
                                  getattr(model.Settings, "indexes", [])] for model in DOCUMENT_MODELS}
    assert [("author_ids", 1), ("published_year", -1)] in keys["adventures"]
    assert [("play_count", -1)] in keys["monsters"]
    assert [("char_class", 1), ("level", 1)] in keys["characters"]
    unique = [index for index in UserDocument.Settings.indexes if index.document.get("unique")]
    assert [list(index.document["key"]) for index in unique] == [["login"]]
    assert [("adventure_id", 1)] in keys["likes"]
