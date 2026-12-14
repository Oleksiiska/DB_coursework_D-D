"""Адаптери сховищ."""

from app.infrastructure.persistence.activity_buffer import RedisActivityBuffer
from app.infrastructure.persistence.analytics_store import ClickHouseAnalyticsStore
from app.infrastructure.persistence.change_feed import MongoChangeFeed
from app.infrastructure.persistence.clickhouse_client import ClickHouseHttp
from app.infrastructure.persistence.cluster_inspector import ClusterInspectorAdapter, ReplicationControlAdapter
from app.infrastructure.persistence.graph_adapter import GraphAdapter
from app.infrastructure.persistence.mongo_repository import (
    MongoAdventureRepository,
    MongoCharacterRepository,
    MongoCrudRepository,
    MongoEncounterRepository,
    MongoMonsterRepository,
)
from app.infrastructure.persistence.migration_endpoints import (
    MongoAccountsTarget,
    MongoMigrationSource,
    PostgresAccountsSource,
    PostgresAccountsTarget,
    RedisMigrationLedger,
)
from app.infrastructure.persistence.orm import DocumentMapper, OdmDocumentMapper
from app.infrastructure.persistence.partition_health import PartitionHealth
from app.infrastructure.persistence.postgres_repositories import (
    PostgresActivityRepository,
    PostgresEngines,
    PostgresLikeRepository,
    PostgresUserRepository,
)
from app.infrastructure.persistence.redis_adapter import RedisCacheAdapter, RedisMetricsAdapter
from app.infrastructure.persistence.schema_migrations import (
    ClickHouseSchemaMigrator,
    MongoSchemaMigrator,
    PostgresSchemaMigrator,
)
from app.infrastructure.persistence.search_adapter import SearchIndexAdapter
from app.infrastructure.persistence.shard_layout import MongoShardLayout
from app.infrastructure.persistence.storage_inspector import StorageInspectorAdapter
from app.infrastructure.persistence.user_repositories import (
    MongoActivityRepository,
    MongoLikeRepository,
    MongoUserRepository,
)

__all__ = [
    "ClickHouseAnalyticsStore",
    "ClickHouseHttp",
    "ClickHouseSchemaMigrator",
    "ClusterInspectorAdapter",
    "DocumentMapper",
    "GraphAdapter",
    "MongoAccountsTarget",
    "MongoActivityRepository",
    "MongoAdventureRepository",
    "MongoChangeFeed",
    "MongoCharacterRepository",
    "MongoCrudRepository",
    "MongoEncounterRepository",
    "MongoLikeRepository",
    "MongoMigrationSource",
    "MongoMonsterRepository",
    "MongoSchemaMigrator",
    "MongoShardLayout",
    "MongoUserRepository",
    "OdmDocumentMapper",
    "PartitionHealth",
    "PostgresAccountsSource",
    "PostgresAccountsTarget",
    "PostgresActivityRepository",
    "PostgresEngines",
    "PostgresLikeRepository",
    "PostgresSchemaMigrator",
    "PostgresUserRepository",
    "RedisActivityBuffer",
    "RedisCacheAdapter",
    "RedisMetricsAdapter",
    "RedisMigrationLedger",
    "ReplicationControlAdapter",
    "SearchIndexAdapter",
    "StorageInspectorAdapter",
]
