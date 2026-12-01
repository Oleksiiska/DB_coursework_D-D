"""Вихідні порти: оголошення інтерфейсів у доменному шарі.

Вхідні порти оголошено в шарі сценаріїв (`app.application.ports`).
"""

from app.domain.ports.outbound import (
    AdventureRepository,
    CacheEraser,
    CacheStore,
    CharacterRepository,
    CrudRepository,
    DataQualityLog,
    DeferredQueue,
    DocumentEraser,
    DocumentSource,
    EncounterRepository,
    EventConsumer,
    EventPublisher,
    GraphEraser,
    GraphRepository,
    IndexEraser,
    LogJournal,
    MetricsSink,
    MonsterRepository,
    SearchIndex,
    StorageHealth,
    StorageInspector,
)

__all__ = [
    "AdventureRepository",
    "CacheEraser",
    "CacheStore",
    "CharacterRepository",
    "CrudRepository",
    "DataQualityLog",
    "DeferredQueue",
    "DocumentEraser",
    "DocumentSource",
    "EncounterRepository",
    "EventConsumer",
    "EventPublisher",
    "GraphEraser",
    "GraphRepository",
    "IndexEraser",
    "LogJournal",
    "MetricsSink",
    "MonsterRepository",
    "SearchIndex",
    "StorageHealth",
    "StorageInspector",
]
