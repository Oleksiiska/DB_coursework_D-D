"""Модель графа на OGM neomodel (етап 17).

Вузли й ребра графового сховища описано класами: мітка, ключова властивість
з обмеженням унікальності, решта властивостей і зв'язки з напрямком. З цих
класів:

* процес на старті створює обмеження унікальності й індекси
  (`install_labels`), замість переліку інструкцій CREATE CONSTRAINT;
* прості обходи — співавтори автора, пригоди з монстром — виконуються
  засобами OGM без тексту запиту.

Пакетний запис пригод (вузли, потім ребра в однаковому для всіх транзакцій
порядку, п. 4.4) і складні обходи (рекомендації, ланцюжок кампанії,
монстри в спільних боях) лишаються запитами Cypher: OGM записує вузли й
ребра по одному, а пакет має бути однією транзакцією з керованим порядком
блокувань. Назви міток, ключів і типів ребер у запитах і в цій моделі
однакові — це перевіряє модульний тест.
"""

from __future__ import annotations

from neomodel import (
    ArrayProperty,
    AsyncRelationship,
    AsyncRelationshipFrom,
    AsyncRelationshipTo,
    AsyncStructuredNode,
    AsyncStructuredRel,
    AsyncZeroOrOne,
    FloatProperty,
    IntegerProperty,
    StringProperty,
)


class InvolvesRel(AsyncStructuredRel):
    """Ребро INVOLVES «зустріч → монстр»: мітки екземплярів монстра в бою."""

    instances = ArrayProperty(StringProperty(), default=list)


class AdventureNode(AsyncStructuredNode):
    """Пригода: ключ, назва, світ і діапазон рівнів — для обходів і ланцюжка
    кампанії; версія — для умовного оновлення (п. 4.4)."""

    __label__ = "Adventure"

    adventure_id = StringProperty(unique_index=True, required=True)
    title = StringProperty()
    setting_id = StringProperty(index=True)
    level_min = IntegerProperty()
    level_max = IntegerProperty()
    version = IntegerProperty(default=0)

    setting = AsyncRelationshipTo("SettingNode", "IN_SETTING", cardinality=AsyncZeroOrOne)
    tags = AsyncRelationshipTo("TagNode", "HAS_TAG")
    monsters = AsyncRelationshipTo("MonsterNode", "FEATURES")
    authors = AsyncRelationshipFrom("AuthorNode", "WROTE")
    next = AsyncRelationshipTo("AdventureNode", "NEXT")
    previous = AsyncRelationshipFrom("AdventureNode", "NEXT")


class AuthorNode(AsyncStructuredNode):
    """Автор і співавторство (ребро без напрямку)."""

    __label__ = "Author"

    author_id = StringProperty(unique_index=True, required=True)
    name = StringProperty()

    works = AsyncRelationshipTo("AdventureNode", "WROTE")
    co_authors = AsyncRelationship("AuthorNode", "CO_AUTHOR")


class TagNode(AsyncStructuredNode):
    """Тег — ключ за назвою: ребра HAS_TAG створюються з назви тегу пригоди."""

    __label__ = "Tag"

    name = StringProperty(unique_index=True, required=True)
    tag_id = StringProperty()

    adventures = AsyncRelationshipFrom("AdventureNode", "HAS_TAG")


class SettingNode(AsyncStructuredNode):
    """Ігровий світ і пов'язані світи."""

    __label__ = "Setting"

    setting_id = StringProperty(unique_index=True, required=True)
    name = StringProperty()

    adventures = AsyncRelationshipFrom("AdventureNode", "IN_SETTING")
    related = AsyncRelationship("SettingNode", "RELATED")


class MonsterNode(AsyncStructuredNode):
    """Монстр: пригоди, де він зустрічається, і реальні бої з ним."""

    __label__ = "Monster"

    monster_id = StringProperty(unique_index=True, required=True)
    name = StringProperty()
    type = StringProperty()
    challenge_rating = FloatProperty()

    featured_in = AsyncRelationshipFrom("AdventureNode", "FEATURES")
    encounters = AsyncRelationshipFrom("EncounterNode", "INVOLVES", model=InvolvesRel)


class EncounterNode(AsyncStructuredNode):
    """Реальний бій FIREBALL."""

    __label__ = "Encounter"

    encounter_id = StringProperty(unique_index=True, required=True)

    monsters = AsyncRelationshipTo("MonsterNode", "INVOLVES", model=InvolvesRel)


#: Класи вузлів, обмеження й індекси яких створює процес на старті
NODE_MODELS: tuple[type[AsyncStructuredNode], ...] = (
    AdventureNode, AuthorNode, TagNode, SettingNode, MonsterNode, EncounterNode,
)
