"""Адаптери сховищ."""

from app.infrastructure.persistence.graph_adapter import GraphAdapter
from app.infrastructure.persistence.mongo_repository import (
    DataclassDocumentMapper,
    DocumentMapper,
    MongoAdventureRepository,
    MongoCharacterRepository,
    MongoCrudRepository,
    MongoEncounterRepository,
    MongoMonsterRepository,
)
from app.infrastructure.persistence.partition_health import PartitionHealth
from app.infrastructure.persistence.redis_adapter import RedisCacheAdapter, RedisMetricsAdapter
from app.infrastructure.persistence.search_adapter import SearchIndexAdapter
from app.infrastructure.persistence.storage_inspector import StorageInspectorAdapter

__all__ = [
    "DataclassDocumentMapper",
    "DocumentMapper",
    "GraphAdapter",
    "MongoAdventureRepository",
    "MongoCharacterRepository",
    "MongoCrudRepository",
    "MongoEncounterRepository",
    "MongoMonsterRepository",
    "PartitionHealth",
    "RedisCacheAdapter",
    "RedisMetricsAdapter",
    "SearchIndexAdapter",
    "StorageInspectorAdapter",
]
