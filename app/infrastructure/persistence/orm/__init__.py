"""Об'єктне відображення сховищ (етап 17): моделі ODM Beanie для документного
сховища, OGM neomodel для графа, Redis OM для сеансів, Elasticsearch DSL для
відображень пошукових індексів, і відображення сутностей через моделі ODM."""

from app.infrastructure.persistence.orm.documents import (
    CATALOG_MODELS,
    DOCUMENT_MODELS,
    USER_MODELS,
    ActivityDocument,
    AdventureDocument,
    AuthorDocument,
    CharacterDocument,
    EncounterDocument,
    LikeDocument,
    MonsterDocument,
    ParticipationDocument,
    SettingDocument,
    TagDocument,
    UserDocument,
    bind_document_models,
)
from app.infrastructure.persistence.orm.mapper import DocumentMapper, OdmDocumentMapper

__all__ = [
    "CATALOG_MODELS",
    "DOCUMENT_MODELS",
    "USER_MODELS",
    "ActivityDocument",
    "AdventureDocument",
    "AuthorDocument",
    "CharacterDocument",
    "DocumentMapper",
    "EncounterDocument",
    "LikeDocument",
    "MonsterDocument",
    "OdmDocumentMapper",
    "ParticipationDocument",
    "SettingDocument",
    "TagDocument",
    "UserDocument",
    "bind_document_models",
]
