"""Адаптери сховищ."""

from app.infrastructure.persistence.activity_buffer import RedisActivityBuffer
from app.infrastructure.persistence.graph_adapter import GraphAdapter
from app.infrastructure.persistence.mongo_repository import (
    MongoAdventureRepository,
    MongoCharacterRepository,
    MongoCrudRepository,
    MongoEncounterRepository,
    MongoMonsterRepository,
)
from app.infrastructure.persistence.orm import DocumentMapper, OdmDocumentMapper
from app.infrastructure.persistence.partition_health import PartitionHealth
from app.infrastructure.persistence.redis_adapter import RedisCacheAdapter, RedisMetricsAdapter
from app.infrastructure.persistence.search_adapter import SearchIndexAdapter
from app.infrastructure.persistence.shard_layout import MongoShardLayout
from app.infrastructure.persistence.storage_inspector import StorageInspectorAdapter
from app.infrastructure.persistence.user_repositories import (
    MongoActivityRepository,
    MongoLikeRepository,
    MongoUserRepository,
)

__all__ = [
    "DocumentMapper",
    "MongoActivityRepository",
    "MongoLikeRepository",
    "MongoUserRepository",
    "RedisActivityBuffer",
    "GraphAdapter",
    "MongoAdventureRepository",
    "MongoCharacterRepository",
    "MongoCrudRepository",
    "MongoEncounterRepository",
    "MongoMonsterRepository",
    "MongoShardLayout",
    "OdmDocumentMapper",
    "PartitionHealth",
    "RedisCacheAdapter",
    "RedisMetricsAdapter",
    "SearchIndexAdapter",
    "StorageInspectorAdapter",
]
