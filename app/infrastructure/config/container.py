"""Композиційний корінь.

Єдиний модуль, який знає і про порти, і про конкретні реалізації.
Решта коду оперує лише інтерфейсами.
"""

from __future__ import annotations

import csv
import dataclasses
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from app.application.commands import (
    CleanDiscardedHandler,
    ConfigureLogLevelHandler,
    ConfigureRateHandler,
    ConfigureReadRateHandler,
    ConfigureShardLayoutHandler,
    DeleteDataHandler,
    DownloadAdventureHandler,
    IngestDocumentHandler,
    LikeAdventureHandler,
    LoginHandler,
    LogoutHandler,
    ManageDeferredHandler,
    ManageReplicationHandler,
    MigrateDataHandler,
    RebuildProjectionsHandler,
    MigrateSchemaHandler,
    MonitorStorageHandler,
    PurgeDocumentsHandler,
    RegisterUserHandler,
    ReturnRelocatedHandler,
    ReviewAdventureHandler,
    SyncActivityHandler,
    SyncAnalyticsHandler,
)
from app.application.commands.documents import assign_natural_id, build_entity
from app.application.queries import (
    AuthenticateHandler,
    GetAdventureActivityHandler,
    GetAdventureCardHandler,
    GetAuthorCardHandler,
    GetCharacterCardHandler,
    GetLiveStatsHandler,
    GetLogLevelsHandler,
    GetMonsterCardHandler,
    GetNicheAnalyticsHandler,
    GetPlayStatisticsHandler,
    GetRecommendationsHandler,
    GetSystemStateHandler,
    ReconcileDocumentsHandler,
    SearchAdventuresHandler,
    SearchEncountersHandler,
    SearchLogsHandler,
    SearchMonstersHandler,
    TailLogsHandler,
)
from app.domain.ports import (
    ActivityBuffer,
    ActivityRepository,
    AdventureRepository,
    AnalyticsStore,
    CacheStore,
    ClusterInspector,
    CharacterRepository,
    CrudRepository,
    DataQualityLog,
    DeferredArchive,
    DeferredQueue,
    DocumentSource,
    EncounterRepository,
    EventConsumer,
    EventPublisher,
    GraphRepository,
    LikeRepository,
    LogJournal,
    MetricsSink,
    MonsterRepository,
    PasswordHasher,
    ReplicationControl,
    SearchIndex,
    SessionStore,
    ShardLayoutControl,
    StorageHealth,
    StorageInspector,
    UserRepository,
)
from app.domain.services import (
    DocumentValidator,
    EnvironmentClassifier,
    MemoryPolicy,
    NicheAggregator,
    QueryNormalizer,
    ShardKeyService,
    VocabularyNormalizer,
)
from app.domain.values import (
    DEFERRED_LIMIT_FACTOR,
    PRIMARY_PARTITION,
    DocumentKind,
    SourceOrigin,
    StoreKind,
    zone_partition,
)
from app.infrastructure.auth import RedisSessionStore, ScryptPasswordHasher
from app.infrastructure.messaging import FileDeferredSpool, QueueAdapter
from app.infrastructure.observability import (
    FileDataQualityLog,
    LoggingConfigurator,
    MemoryProbeAdapter,
    RedisLogJournal,
)
from app.infrastructure.persistence import (
    ClickHouseAnalyticsStore,
    ClickHouseHttp,
    ClickHouseSchemaMigrator,
    ClusterInspectorAdapter,
    MongoAccountsTarget,
    MongoActivityRepository,
    MongoChangeFeed,
    MongoLikeRepository,
    MongoMigrationSource,
    MongoSchemaMigrator,
    MongoUserRepository,
    PostgresAccountsSource,
    PostgresAccountsTarget,
    PostgresActivityRepository,
    PostgresEngines,
    PostgresLikeRepository,
    PostgresSchemaMigrator,
    PostgresUserRepository,
    RedisMigrationLedger,
    ReplicationControlAdapter,
    RedisActivityBuffer,
    GraphAdapter,
    PartitionHealth,
    StorageInspectorAdapter,
    MongoAdventureRepository,
    MongoCharacterRepository,
    MongoCrudRepository,
    MongoEncounterRepository,
    MongoMonsterRepository,
    MongoShardLayout,
    RedisCacheAdapter,
    RedisMetricsAdapter,
    SearchIndexAdapter,
)
from app.infrastructure.persistence.orm import (
    AdventureDocument,
    AuthorDocument,
    CharacterDocument,
    EncounterDocument,
    MonsterDocument,
    OdmDocumentMapper,
    ParticipationDocument,
    SettingDocument,
    TagDocument,
    bind_document_models,
)
from app.infrastructure.sources import CrawlerSource, CsvSource, GeneratorSource, MarkovTextBuilder, PolitenessPolicy
from app.infrastructure.sources.generator_source import (
    DEFAULT_PROFILES, calibrate_author_pool, calibrate_catalog_shares,
)

#: Каталог пакета app/: списки вручну лежать поруч із кодом і потрапляють
#: в образ разом із ним, тож шлях до них не залежить від робочого каталогу
APP_DIR = Path(__file__).resolve().parents[2]
#: Каталог версійних міграцій схем (етап 16): поруч із пакетом app/ — у
#: репозиторії й у образі (/app/migrations)
MIGRATIONS_DIR = APP_DIR.parent / "migrations"

log = logging.getLogger("launcher")


@dataclass(slots=True)
class Settings:
    """Конфігурація з оточення. Значення за замовчуванням — для розробки."""

    mongo_uri: str = "mongodb://localhost:27017"
    mongo_database: str = "dnd"
    #: Скільки чекати на сховище при старті: у контейнерах воно може
    #: підніматися довше за застосунок
    mongo_timeout_ms: int = 30000
    search_url: str = "http://localhost:9200"
    graph_uri: str = "bolt://localhost:7687"
    cache_url: str = "redis://localhost:6379"
    queue_url: str = "redis://localhost:6379"

    shard_count: int = 3
    csv_dir: str = "./data/csv"
    #: Списки, складені вручну (п. 2.1): світи, системи, видавництва, псевдоніми тегів
    data_dir: str = str(APP_DIR / "data")
    quality_log_dir: str = "./logs"
    #: Каталог журналів процесів; у контейнері монтується з хоста
    log_dir: str = "./logs"
    #: Конфігурація журналів (п. 4.10); у контейнері — /app/config/logging.yaml лише для читання
    log_config: str = "config/logging.yaml"
    #: Якщо задано, перекриває рівень кореневого журналу з конфігурації
    log_level: str = ""
    #: Ім'я хоста контейнера — для файлів журналів масштабованих процесів
    hostname: str = ""
    batch_size: int = 500
    #: Цільова сумарна швидкість генератора до першої зміни з інтерфейсу
    default_rate: int = 100
    #: Швидкість читання CSV, рядків за секунду (п. 4.8)
    csv_rate: int = 1000
    #: Межа глибини черги в пакетах і пауза перед повторною перевіркою (п. 4.8)
    queue_limit: int = 50
    queue_pause_ms: int = 100
    #: Тека файлів, у які адміністратор вивантажує відкладені частини, коли їх
    #: забагато (п. 4.4); у контейнері — /app/spool, змонтована з хоста
    spool_dir: str = "./spool"
    #: Скільки секунд процес після SIGTERM дописує поточну роботу (пакет запису),
    #: перш ніж скасувати її: менше за паузу Docker до SIGKILL (10 с, для
    #: процесу запису — stop_grace_period у docker-compose.cluster.yml)
    shutdown_grace_seconds: int = 8
    #: Через скільки мілісекунд непідтверджений пакет забирає інший екземпляр
    #: процесу запису (повторна доставка, п. 4.4); для показу відмови шарда — менше
    queue_claim_idle_ms: int = 60000
    #: Спільний журнал усіх процесів у Redis для сервісного вікна (п. 4.10);
    #: порожньо — лише файли й стандартний вивід
    log_stream_url: str = ""
    #: Скільки останніх записів зберігає спільний журнал
    log_stream_maxlen: int = 100000
    crawler_base_url: str = "https://itch.io"
    crawler_tag: str = "dnd"
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    #: Сеанс користувача після входу, секунди (блок K)
    auth_session_ttl_seconds: int = 24 * 3600
    #: Режим лічильника завантажень (блок K): direct — $inc у документ
    #: активності на кожне завантаження, buffered — приріст у Redis і
    #: скидання пакетом раз на кілька секунд
    activity_counters: str = "direct"
    #: Інтервал оновлення пошукових індексів (refresh_interval, етап E):
    #: порожньо — значення рушія (1 с); під довгим інтенсивним записом — 5s–30s
    search_refresh_interval: str = ""
    #: Де живуть користувачі, лайки й активність пригод (етап 16): mongo —
    #: документне сховище (як до міграції), postgres — реляційне
    accounts_store: str = "mongo"
    #: Реляційне сховище: адреса libpq, кілька вузлів через кому —
    #: postgresql://dnd:dnd@postgres:5432,postgres-replica:5432/dnd
    postgres_url: str = ""
    #: Перша міграція користувачів з документного сховища в реляційне під час
    #: процесу migrate, якщо реляційне ще порожнє (1 — так, 0 — ні)
    accounts_auto_migrate: int = 1
    #: Стовпцеве сховище аналітики (HTTP-інтерфейс ClickHouse)
    clickhouse_url: str = ""
    clickhouse_database: str = "analytics"
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    #: Каталог версійних міграцій схем
    migrations_dir: str = str(MIGRATIONS_DIR)
    #: Вузлів у кожному наборі реплік документного сховища (1 або 3, профіль
    #: replicas) — для сторінки «Система»
    mongo_replicas: int = 1
    #: Звідки читає аналітика (ніші, статистика гри): secondaryPreferred —
    #: вторинні вузли шардів, якщо вони є; primary — лише первинні
    mongo_analytics_read: str = "secondaryPreferred"
    #: Звідки читають картки й пошук (етап 21): primaryPreferred — з первинного
    #: вузла шарда, а під час виборів нового первинного — з вторинного (можливо,
    #: на частку секунди застаріле), тож читання не зупиняється на ~10 с виборів.
    #: Без реплік не змінює нічого: інших вузлів немає.
    mongo_read_preference: str = "primaryPreferred"
    #: Регулятор швидкості генератора (п. 4.8): 1 — ефективна швидкість
    #: підлаштовується під межу запису, 0 — генератор працює на цілі, а чергу
    #: стримує лише зворотний тиск; змінюється й з «Кузні» без перезапуску
    generator_adaptive: int = 1
    #: Пороги тиску на пам'ять (ризик R18), відсотки: джерела стають на паузу,
    #: коли Redis займає стільки відсотків maxmemory або на машині лишається
    #: менше за стільки відсотків вільної пам'яті; відновлення — на 10 і 5
    #: пунктів нижче й вище відповідно (гістерезис)
    memory_redis_pause_percent: int = 80
    memory_host_min_free_percent: int = 10
    #: Скільки читань фонового читання може бути в польоті одночасно в одному процесі
    reader_max_in_flight: int = 64
    #: Скільки з'єднань і запитів одночасно обслуговує процес API; понад
    #: це — швидка відповідь 503 замість черги в пам'яті (0 — без межі)
    api_max_concurrency: int = 256

    #: Назви індексів за видом документа
    index_names: dict[DocumentKind, str] = field(
        default_factory=lambda: {
            DocumentKind.ADVENTURE: "adventures_idx",
            DocumentKind.MONSTER: "monsters_idx",
            DocumentKind.ENCOUNTER: "encounters_idx",
        }
    )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        """Значення зі змінних середовища з тими самими назвами великими літерами.

        Конфігурація контейнера задається лише змінними середовища,
        тому той самий образ працює локально, у Compose і в оркестраторі.
        """
        env = os.environ if env is None else env
        values: dict[str, Any] = {}
        for f in dataclasses.fields(cls):
            raw = env.get(f.name.upper())
            if raw is None or f.type not in ("str", "int"):
                continue
            values[f.name] = int(raw) if f.type == "int" else raw
        return cls(**values)

    def redacted_mongo_uri(self) -> str:
        """Адреса сховища без пароля: журнал зберігається на диску хоста."""
        return re.sub(r"(://[^:@/]+:)[^@/]*@", r"\1***@", self.mongo_uri)


@dataclass(slots=True)
class Adapters:
    """Набір реалізованих вихідних портів."""

    adventures: AdventureRepository
    monsters: MonsterRepository
    characters: CharacterRepository
    encounters: EncounterRepository
    #: Повний реєстр репозиторіїв за видом документа — для шляху запису
    repositories: dict[DocumentKind, CrudRepository]
    indexes: dict[DocumentKind, SearchIndex]
    graph: GraphRepository
    cache: CacheStore
    metrics: MetricsSink
    publisher: EventPublisher
    consumer: EventConsumer
    quality_log: DataQualityLog
    #: Відкладені частини пакетів і стан розділів документного сховища (п. 4.4)
    deferred: DeferredQueue
    health: StorageHealth
    #: Спільний журнал процесів і розмір сховищ (п. 4.10, 4.8)
    journal: LogJournal
    inspector: StorageInspector
    #: Користувачі й дії користувачів (блок K)
    users: UserRepository
    likes: LikeRepository
    activity: ActivityRepository
    activity_buffer: ActivityBuffer
    sessions: SessionStore
    hasher: PasswordHasher
    #: Розміщення даних за шардами (етап E)
    shard_layout: ShardLayoutControl
    #: Стан вузлів і керування ролями реплік (етап 21)
    cluster: ClusterInspector | None = None
    replication: ReplicationControl | None = None
    #: Стовпцеве сховище аналітики (етап 16); None — не налаштоване
    analytics: AnalyticsStore | None = None
    #: Дії адміністратора з відкладеним, коли його забагато (п. 4.4)
    archive: DeferredArchive | None = None
    sources: dict[str, DocumentSource] = field(default_factory=dict)


@dataclass(slots=True)
class UseCases:
    """Набір реалізованих вхідних портів."""

    search_adventures: SearchAdventuresHandler
    search_monsters: SearchMonstersHandler
    search_encounters: SearchEncountersHandler
    adventure_card: GetAdventureCardHandler
    monster_card: GetMonsterCardHandler
    character_card: GetCharacterCardHandler
    author_card: GetAuthorCardHandler
    recommendations: GetRecommendationsHandler
    play_statistics: GetPlayStatisticsHandler
    niche_analytics: GetNicheAnalyticsHandler
    live_stats: GetLiveStatsHandler
    ingest: IngestDocumentHandler
    configure_rate: ConfigureRateHandler
    #: Фонове читання з бази (повзунок читання, методичні вказівки, п. 3)
    configure_read_rate: ConfigureReadRateHandler
    search_logs: SearchLogsHandler
    tail_logs: TailLogsHandler
    log_levels: GetLogLevelsHandler
    configure_log_level: ConfigureLogLevelHandler
    monitor_storage: MonitorStorageHandler
    #: Користувачі й дії користувачів (блок K)
    register: RegisterUserHandler
    login: LoginHandler
    logout: LogoutHandler
    authenticate: AuthenticateHandler
    adventure_activity: GetAdventureActivityHandler
    like: LikeAdventureHandler
    review: ReviewAdventureHandler
    download: DownloadAdventureHandler
    sync_activity: SyncActivityHandler
    delete_data: DeleteDataHandler
    configure_shards: ConfigureShardLayoutHandler
    #: Відкладені частини, коли їх забагато: вивантаження, повернення, очищення (п. 4.4)
    manage_deferred: ManageDeferredHandler
    #: Стан системи, реплікація й міграції (етапи 16, 21)
    system_state: GetSystemStateHandler
    replication: ManageReplicationHandler
    migrate_schema: MigrateSchemaHandler
    migrate_data: MigrateDataHandler


class Container:
    """Складання об'єктного графа під час запуску.

    Заміна сховища чи джерела зачіпає лише цей клас: сценарії
    використання залежать від інтерфейсів і не змінюються.
    """

    #: Спеціалізовані репозиторії за видом документа; решта видів
    #: (автори, теги, світи, записи участі) — узагальнений `MongoCrudRepository`
    REPOSITORY_CLASSES: dict[DocumentKind, type] = {
        DocumentKind.ADVENTURE: MongoAdventureRepository,
        DocumentKind.MONSTER: MongoMonsterRepository,
        DocumentKind.CHARACTER: MongoCharacterRepository,
        DocumentKind.ENCOUNTER: MongoEncounterRepository,
    }
    GENERIC_REPOSITORY: type = MongoCrudRepository

    #: Шардовані колекції: лише пригоди необмежено ростуть під
    #: навантаженням генератора, решта лежить на первинному шарді (п. 4.3)
    SHARDED_KINDS: frozenset[DocumentKind] = frozenset({DocumentKind.ADVENTURE})

    #: Підготовлені файли за видом документа (таблиця 2.3); ігрові світи —
    #: список вручну, тому їхнє походження manual
    CSV_FILES: dict[DocumentKind, str] = {
        DocumentKind.MONSTER: "monsters.csv",
        DocumentKind.CHARACTER: "characters.csv",
        DocumentKind.ENCOUNTER: "encounters.csv",
        DocumentKind.PARTICIPATION: "participations.csv",
        DocumentKind.ADVENTURE: "adventures.csv",
        DocumentKind.AUTHOR: "authors.csv",
        DocumentKind.TAG: "tags.csv",
    }
    MANUAL_FILES: dict[DocumentKind, str] = {DocumentKind.SETTING: "settings.json"}

    #: Реалізації портів, що не залежать від виду документа
    ADAPTER_CLASSES: dict[str, type] = {
        "index": SearchIndexAdapter,
        "graph": GraphAdapter,
        "cache": RedisCacheAdapter,
        "metrics": RedisMetricsAdapter,
        "queue": QueueAdapter,
        "quality_log": FileDataQualityLog,
    }

    #: Джерела документів за назвою процесу
    SOURCE_CLASSES: dict[str, type] = {
        "csv": CsvSource,
        "generator": GeneratorSource,
        "crawler": CrawlerSource,
    }

    #: Модель ODM колекції для кожного виду (етап 17): модель знає сутність,
    #: назву колекції, поля ключа документа й індекси. Участь монстра власного
    #: ключа не має — ключ складений.
    DOCUMENT_MODELS: dict[DocumentKind, type] = {
        DocumentKind.ADVENTURE: AdventureDocument,
        DocumentKind.AUTHOR: AuthorDocument,
        DocumentKind.TAG: TagDocument,
        DocumentKind.SETTING: SettingDocument,
        DocumentKind.MONSTER: MonsterDocument,
        DocumentKind.CHARACTER: CharacterDocument,
        DocumentKind.ENCOUNTER: EncounterDocument,
        DocumentKind.PARTICIPATION: ParticipationDocument,
    }

    #: Файл журналу за назвою процесу; масштабовані процеси пишуть кожен
    #: у власний файл з ім'ям контейнера (п. 4.10)
    LOG_FILES: dict[str, str] = {"csv": "csv-loader", "ingest": "ingest-worker"}
    SCALED_PROCESSES: frozenset[str] = frozenset({"generator", "ingest", "reader"})

    #: Ключ стану розділу для панелі: недоступність і відновлення (п. 4.4)
    PARTITION_STATE_KEY = "health:partition:{}"
    PARTITION_STATE_TTL_SECONDS = 120

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._services = self._build_services()
        self._documents: Any = None
        self._redis: dict[str, Any] = {}
        self._search: Any = None
        self._graph: Any = None
        self._repositories: dict[DocumentKind, CrudRepository] = {}
        self._health: PartitionHealth | None = None
        self._process = "app"
        self._background: set[Any] = set()
        self._postgres: PostgresEngines | None = None
        self._clickhouse: ClickHouseHttp | None = None
        self._cluster: ClusterInspectorAdapter | None = None
        self._monitor: MemoryProbeAdapter | None = None

    @property
    def settings(self) -> Settings:
        return self._settings

    def configure_logging(self, process: str) -> Path | None:
        """Журнали процесу: config/logging.yaml через dictConfig, за його
        відсутності — вбудована конфігурація INFO; LOG_LEVEL перекриває рівень."""
        name = self.LOG_FILES.get(process, process)
        if process in self.SCALED_PROCESSES and self._settings.hostname:
            name = f"{name}-{self._settings.hostname}"
        self._process = name
        configurator = LoggingConfigurator(
            self._settings.log_dir, process=name, config_path=self._settings.log_config,
            stream_url=self._settings.log_stream_url or None, stream_maxlen=self._settings.log_stream_maxlen,
        )
        return configurator.configure(self._settings.log_level or None)

    # --- клієнти сховищ ---

    async def connect_documents(self) -> None:
        """Клієнт документного сховища. Зв'язок перевіряється одразу:
        процес, що не дістався до сховища, має впасти на старті, а не
        на першому записі."""
        from pymongo import AsyncMongoClient

        self._documents = AsyncMongoClient(
            self._settings.mongo_uri,
            tz_aware=True,
            serverSelectionTimeoutMS=self._settings.mongo_timeout_ms,
            # Запис підтверджується лише після запису в журнал на диску
            # (п. 4.4): у кластері це значення за замовчуванням, а на одному
            # вузлі без явного w запис підтверджувався б ще з пам'яті. З
            # наборами реплік — більшістю вузлів: підтверджений запис
            # переживає втрату первинного вузла (етап 21)
            w="majority",
            readPreference=self._settings.mongo_read_preference or "primary",
        )
        await self._documents.admin.command("ping")
        # Моделі ODM знають свої колекції з цього моменту; індекси створює ensure_storage
        await bind_document_models(self._documents[self._settings.mongo_database], create_indexes=False)

    def documents_database(self) -> Any:
        """База документного сховища з налаштувань — для службових операцій
        (очищення тестових даних), яких порти не передбачають."""
        if self._documents is None:
            raise RuntimeError("документне сховище не під'єднано: спершу connect_documents()")
        return self._documents[self._settings.mongo_database]

    def redis(self, url: str | None = None) -> Any:
        """Клієнт Redis (redis.asyncio) — черга, кеш і лічильники."""
        from redis.asyncio import Redis

        url = url or self._settings.cache_url
        if url not in self._redis:
            self._redis[url] = Redis.from_url(url, health_check_interval=30)
        return self._redis[url]

    def redis_text(self) -> Any:
        """Клієнт Redis, що повертає рядки, — для моделей Redis OM (сеанси)."""
        from redis.asyncio import Redis

        key = f"text:{self._settings.cache_url}"
        if key not in self._redis:
            self._redis[key] = Redis.from_url(self._settings.cache_url, health_check_interval=30, decode_responses=True)
        return self._redis[key]

    def search_client(self) -> Any:
        """Клієнт пошукового рушія (AsyncElasticsearch)."""
        if self._search is None:
            from elasticsearch import AsyncElasticsearch

            self._search = AsyncElasticsearch(self._settings.search_url, request_timeout=30, retry_on_timeout=True)
        return self._search

    @property
    def accounts_in_postgres(self) -> bool:
        store = (self._settings.accounts_store or "mongo").strip().lower()
        if store not in ("mongo", "postgres"):
            raise ValueError(f"ACCOUNTS_STORE: mongo або postgres, отримано {store!r}")
        if store == "postgres" and not self._settings.postgres_url:
            raise ValueError("ACCOUNTS_STORE=postgres потребує POSTGRES_URL")
        return store == "postgres"

    def postgres_engines(self) -> PostgresEngines:
        """Пули з'єднань реляційного сховища: запис — primary, читання — standby."""
        if not self._settings.postgres_url:
            raise RuntimeError("реляційне сховище не налаштоване: задайте POSTGRES_URL")
        if self._postgres is None:
            self._postgres = PostgresEngines(self._settings.postgres_url)
        return self._postgres

    def clickhouse_client(self) -> ClickHouseHttp | None:
        """HTTP-клієнт стовпцевого сховища; None — CLICKHOUSE_URL не задано."""
        if not self._settings.clickhouse_url:
            return None
        if self._clickhouse is None:
            self._clickhouse = ClickHouseHttp(
                self._settings.clickhouse_url, self._settings.clickhouse_database,
                user=self._settings.clickhouse_user, password=self._settings.clickhouse_password)
        return self._clickhouse

    def analytics_store(self) -> ClickHouseAnalyticsStore | None:
        client = self.clickhouse_client()
        return ClickHouseAnalyticsStore(client) if client is not None else None

    def graph_driver(self) -> Any:
        """Асинхронний драйвер графового сховища; автентифікацію в локальному
        стенді вимкнено (таблиця 4.8). Межі часу короткі: недоступне сховище —
        відповідь за секунди (5 с на з'єднання, до 3 с повторів читання), а не
        за 30 с повторів драйвера, поки читач дивиться на порожню сторінку."""
        if self._graph is None:
            from neo4j import AsyncGraphDatabase

            self._graph = AsyncGraphDatabase.driver(self._settings.graph_uri, auth=None, connection_timeout=5.0,
                                                    max_transaction_retry_time=3.0)
        return self._graph

    # --- адаптери ---

    def repository(self, kind: DocumentKind, guarded: bool = True) -> CrudRepository:
        """Репозиторій виду документа: спеціалізований або узагальнений.

        guarded=False — окремий екземпляр без запобіжника розділів: кожне
        звернення справді йде до сховища (заміри навчальних відмов, tools/drill),
        а не відхиляється до часу наступної перевірки розділу."""
        if self._documents is None:
            raise RuntimeError("документне сховище не під'єднано: спершу connect_documents()")
        if kind not in self._repositories or not guarded:
            model = self.DOCUMENT_MODELS[kind]
            repository_class = self.REPOSITORY_CLASSES.get(kind, self.GENERIC_REPOSITORY)
            keys = self.shard_keys()
            sharded = kind in self.SHARDED_KINDS
            repository = repository_class(
                self._documents, model.Settings.name, OdmDocumentMapper(model),
                database=self._settings.mongo_database,
                shard_key_of=keys.key_value if sharded else None,
                partition_of=(lambda entity_id: zone_partition(keys.shard_for(entity_id))) if sharded else None,
                health=self.partition_health() if guarded else None,
                # перерозподіл записів недоступної зони між живими (п. 4.4) — лише для пригод
                shard_keys=keys if kind is DocumentKind.ADVENTURE else None,
            )
            repository.analytics_read_preference = self.analytics_read_preference()
            if not guarded:
                return repository
            self._repositories[kind] = repository
        return self._repositories[kind]

    def analytics_read_preference(self) -> Any:
        """Перевага читання для аналітики (етап 21): secondaryPreferred —
        вторинні вузли шардів, якщо є; без реплік — первинний, як і раніше."""
        from pymongo import ReadPreference

        mode = (self._settings.mongo_analytics_read or "primary").strip()
        preferences = {"primary": None, "primaryPreferred": ReadPreference.PRIMARY_PREFERRED,
                       "secondary": ReadPreference.SECONDARY, "secondaryPreferred": ReadPreference.SECONDARY_PREFERRED,
                       "nearest": ReadPreference.NEAREST}
        if mode not in preferences:
            raise ValueError(f"MONGO_ANALYTICS_READ: одне з {', '.join(preferences)}, отримано {mode!r}")
        return preferences[mode]

    def partition_health(self) -> PartitionHealth:
        """Запобіжник розділів документного сховища — один на процес (п. 4.4);
        кожну зміну стану публікує для панелі моніторингу."""
        if self._health is None:
            self._health = PartitionHealth(on_change=self._publish_partition_state)
        return self._health

    def partitions(self) -> list[str]:
        """Розділи документного сховища: зони шардованих колекцій і первинний шард."""
        return [zone_partition(i) for i in range(self._settings.shard_count)] + [PRIMARY_PARTITION]

    def _publish_partition_state(self, partition: str, state: dict | None) -> None:
        import asyncio
        from datetime import datetime, timezone

        payload = {**state, "process": self._process} if state is not None else {
            "state": "up", "since": datetime.now(timezone.utc).isoformat(), "process": self._process}
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self.cache().set(
            self.PARTITION_STATE_KEY.format(partition), json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            self.PARTITION_STATE_TTL_SECONDS))
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def shard_keys(self) -> ShardKeyService:
        """Доменна служба ключа розподілу: та сама для запису й читання."""
        return self._services["shard_keys"]

    def cache(self) -> RedisCacheAdapter:
        return RedisCacheAdapter(self.redis(self._settings.cache_url))

    def metrics(self) -> RedisMetricsAdapter:
        return RedisMetricsAdapter(self.redis(self._settings.cache_url))

    def queue(self) -> QueueAdapter:
        return QueueAdapter(self.redis(self._settings.queue_url), claim_idle_ms=self._settings.queue_claim_idle_ms)

    def resource_monitor(self) -> MemoryProbeAdapter:
        """Зріз пам'яті Redis черги, машини й власного контейнера — один на процес (ризик R18)."""
        if self._monitor is None:
            self._monitor = MemoryProbeAdapter(self.redis(self._settings.queue_url))
        return self._monitor

    def memory_policy(self) -> MemoryPolicy:
        """Пороги тиску на пам'ять із налаштувань; відновлення — з гістерезисом."""
        redis = self._settings.memory_redis_pause_percent / 100
        free = self._settings.memory_host_min_free_percent / 100
        return MemoryPolicy(redis_pause_share=redis, redis_resume_share=round(max(0.0, redis - 0.10), 4),
                            host_min_free_share=free, host_resume_free_share=round(min(1.0, free + 0.05), 4))

    def journal(self) -> RedisLogJournal:
        return RedisLogJournal(self.redis(self._settings.log_stream_url or self._settings.cache_url))

    def storage_inspector(self) -> StorageInspectorAdapter:
        return StorageInspectorAdapter(
            self.documents_database(), self.search_client(), list(self._settings.index_names.values()),
            self.graph_driver(), self.redis(self._settings.cache_url),
        )

    def indexes(self) -> dict[DocumentKind, SearchIndexAdapter]:
        client = self.search_client()
        refresh = self._settings.search_refresh_interval or None
        return {
            kind: SearchIndexAdapter(client, name, kind=kind.plural, refresh_interval=refresh)
            for kind, name in self._settings.index_names.items()
        }

    def activity_repository(self) -> ActivityRepository:
        """Активність пригод: у документному сховищі — у зоні своєї пригоди (той
        самий ключ розподілу), у реляційному — таблиці adventure_activity і
        user_reviews (ACCOUNTS_STORE=postgres, етап 16)."""
        keys = self.shard_keys()
        if self.accounts_in_postgres:
            return PostgresActivityRepository(self.postgres_engines(), shard_key_of=keys.key_value)
        return MongoActivityRepository(shard_key_of=keys.key_value,
                                       partition_of=lambda adventure_id: zone_partition(keys.shard_for(adventure_id)))

    def account_repositories(self) -> tuple[UserRepository, LikeRepository]:
        if self.accounts_in_postgres:
            engines = self.postgres_engines()
            return PostgresUserRepository(engines), PostgresLikeRepository(engines)
        return MongoUserRepository(), MongoLikeRepository()

    def cluster_inspector(self) -> ClusterInspectorAdapter:
        """Стан вузлів усіх сховищ — один на процес (тримає прямі з'єднання з вузлами)."""
        if self._cluster is None:
            self._cluster = ClusterInspectorAdapter(
                self._documents, self._settings.mongo_uri, search=self.search_client(), graph=self.graph_driver(),
                redis=self.redis(self._settings.cache_url), clickhouse=self.clickhouse_client(),
                postgres_url=self._settings.postgres_url or None)
        return self._cluster

    @property
    def buffered_counters(self) -> bool:
        mode = (self._settings.activity_counters or "direct").strip().lower()
        if mode not in ("direct", "buffered"):
            raise ValueError(f"ACTIVITY_COUNTERS: direct або buffered, отримано {mode!r}")
        return mode == "buffered"

    def quality_log(self) -> FileDataQualityLog:
        """Журнали браку й нерозпізнаних значень — окремі файли для кожного
        екземпляра процесу запису."""
        suffix = f"-{self._settings.hostname}" if self._settings.hostname else ""
        directory = Path(self._settings.quality_log_dir) / "quality"
        return FileDataQualityLog(directory / f"rejected{suffix}.jsonl", directory / f"unknown-terms{suffix}.jsonl")

    async def build_adapters(self) -> Adapters:
        """Створення клієнтів сховищ і адаптерів.

        Автори, теги, світи й записи участі отримують узагальнений
        `MongoCrudRepository` з відображенням через модель ODM своєї колекції.
        """
        if self._documents is None:
            await self.connect_documents()
        repositories = {kind: self.repository(kind) for kind in DocumentKind}
        queue = self.queue()
        users, likes = self.account_repositories()
        cluster = self.cluster_inspector()
        return Adapters(
            adventures=repositories[DocumentKind.ADVENTURE],
            monsters=repositories[DocumentKind.MONSTER],
            characters=repositories[DocumentKind.CHARACTER],
            encounters=repositories[DocumentKind.ENCOUNTER],
            repositories=repositories,
            indexes=self.indexes(),
            graph=GraphAdapter(self.graph_driver(), metrics=self.metrics()),
            cache=self.cache(),
            metrics=self.metrics(),
            publisher=queue,
            consumer=queue,
            quality_log=self.quality_log(),
            deferred=queue,
            health=self.partition_health(),
            journal=self.journal(),
            inspector=self.storage_inspector(),
            users=users,
            likes=likes,
            activity=self.activity_repository(),
            activity_buffer=RedisActivityBuffer(self.redis(self._settings.cache_url)),
            sessions=RedisSessionStore(self.redis_text()),
            hasher=ScryptPasswordHasher(),
            shard_layout=MongoShardLayout(self._documents, self._settings.mongo_database),
            cluster=cluster,
            replication=ReplicationControlAdapter(cluster),
            analytics=self.analytics_store(),
            archive=queue,
        )

    async def ensure_storage(self, adapters: Adapters) -> None:
        """Вторинні індекси документного сховища з моделей ODM (init_beanie),
        пошукові індекси таблиці 4.12 з опису DSL і обмеження графа з моделі
        OGM; повторний виклик нічого не змінює."""
        await bind_document_models(self.documents_database(), create_indexes=True)
        for index in adapters.indexes.values():
            await index.ensure_index()
        await adapters.graph.ensure_schema()

    def build_use_cases(self, adapters: Adapters) -> UseCases:
        """Підстановка адаптерів в обробники."""
        s = self._services
        search_args = dict(cache=adapters.cache, metrics=adapters.metrics, normalizer=s["normalizer"])
        return UseCases(
            search_adventures=SearchAdventuresHandler(
                index=adapters.indexes[DocumentKind.ADVENTURE], repository=adapters.adventures, **search_args),
            search_monsters=SearchMonstersHandler(
                index=adapters.indexes[DocumentKind.MONSTER], repository=adapters.monsters, **search_args),
            search_encounters=SearchEncountersHandler(
                index=adapters.indexes[DocumentKind.ENCOUNTER], repository=adapters.encounters, **search_args),
            adventure_card=GetAdventureCardHandler(adapters.adventures, adapters.cache),
            monster_card=GetMonsterCardHandler(adapters.monsters, adapters.graph, adapters.cache),
            character_card=GetCharacterCardHandler(adapters.characters, adapters.cache),
            author_card=GetAuthorCardHandler(
                adapters.repositories[DocumentKind.AUTHOR], adapters.adventures, adapters.graph, adapters.cache),
            recommendations=GetRecommendationsHandler(adapters.graph, adapters.adventures, adapters.cache),
            play_statistics=GetPlayStatisticsHandler(
                adapters.monsters, adapters.characters, adapters.encounters, adapters.cache),
            niche_analytics=GetNicheAnalyticsHandler(
                adapters.adventures, s["shard_keys"], s["niche_aggregator"], adapters.cache, adapters.analytics,
                metrics=adapters.metrics),
            live_stats=GetLiveStatsHandler(
                adapters.metrics, adapters.cache, adapters.publisher, adapters.adventures,
                queue_limit=self._settings.queue_limit, default_rate=self._settings.default_rate,
                deferred=adapters.deferred, partitions=self.partitions(),
                monitor=self.resource_monitor(), policy=self.memory_policy(),
                default_adaptive=bool(self._settings.generator_adaptive), zones=s["shard_keys"].zones(),
                relocation=adapters.archive),
            ingest=self.ingest_handler(adapters),
            configure_rate=ConfigureRateHandler(adapters.cache, default_rate=self._settings.default_rate,
                                                monitor=self.resource_monitor(), policy=self.memory_policy(),
                                                default_adaptive=bool(self._settings.generator_adaptive)),
            configure_read_rate=ConfigureReadRateHandler(adapters.cache, monitor=self.resource_monitor(),
                                                         policy=self.memory_policy()),
            search_logs=SearchLogsHandler(adapters.journal),
            tail_logs=TailLogsHandler(adapters.journal),
            log_levels=GetLogLevelsHandler(adapters.journal),
            configure_log_level=ConfigureLogLevelHandler(adapters.journal),
            monitor_storage=MonitorStorageHandler(adapters.inspector, adapters.cache),
            **self._user_use_cases(adapters),
        )

    def reader_use_cases(self, adapters: Adapters) -> dict[str, Any]:
        """Сценарії, через які читає процес reader (фонове читання): ті самі
        обробники пошуку й картки, що й в API, — з кешем і нормалізацією."""
        s = self._services
        search_args = dict(cache=adapters.cache, metrics=adapters.metrics, normalizer=s["normalizer"])
        return dict(
            search_adventures=SearchAdventuresHandler(
                index=adapters.indexes[DocumentKind.ADVENTURE], repository=adapters.adventures, **search_args),
            search_monsters=SearchMonstersHandler(
                index=adapters.indexes[DocumentKind.MONSTER], repository=adapters.monsters, **search_args),
            adventure_card=GetAdventureCardHandler(adapters.adventures, adapters.cache),
        )

    def _user_use_cases(self, adapters: Adapters) -> dict[str, Any]:
        """Сценарії користувачів і їхніх дій над пригодами (блок K)."""
        view = GetAdventureActivityHandler(adapters.activity, adapters.likes, adapters.activity_buffer)
        buffered = self.buffered_counters
        return dict(
            register=RegisterUserHandler(adapters.users, adapters.hasher, metrics=adapters.metrics,
                                         sessions=adapters.sessions),
            login=LoginHandler(adapters.users, adapters.hasher, adapters.sessions,
                               ttl_seconds=self._settings.auth_session_ttl_seconds, metrics=adapters.metrics),
            logout=LogoutHandler(adapters.sessions),
            authenticate=AuthenticateHandler(adapters.sessions),
            adventure_activity=view,
            like=LikeAdventureHandler(adapters.adventures, adapters.likes, adapters.activity,
                                      adapters.activity_buffer, view, adapters.metrics),
            review=ReviewAdventureHandler(adapters.adventures, adapters.activity, adapters.activity_buffer, view,
                                          adapters.metrics),
            download=DownloadAdventureHandler(adapters.adventures, adapters.activity, adapters.activity_buffer,
                                              adapters.metrics, buffered=buffered),
            sync_activity=SyncActivityHandler(adapters.activity, adapters.likes, adapters.activity_buffer,
                                              adapters.indexes[DocumentKind.ADVENTURE], adapters.metrics,
                                              buffered=buffered),
            delete_data=DeleteDataHandler(self.purge_handler(adapters)),
            configure_shards=ConfigureShardLayoutHandler(adapters.shard_layout),
            manage_deferred=self.manage_deferred_handler(adapters),
            system_state=self.system_state_handler(adapters),
            replication=ManageReplicationHandler(adapters.replication or ReplicationControlAdapter(
                self.cluster_inspector())),
            migrate_schema=self.migrate_schema_handler(),
            migrate_data=self.migrate_data_handler(adapters),
        )

    # --- стан системи, міграції, стовпцеве сховище (етапи 16, 21) ---

    @property
    def deferred_limit(self) -> int:
        """Межа відкладених частин: понад неї джерела стають на паузу (п. 4.4)."""
        return self._settings.queue_limit * DEFERRED_LIMIT_FACTOR

    def deferred_spool(self) -> FileDeferredSpool:
        return FileDeferredSpool(self._settings.spool_dir)

    def manage_deferred_handler(self, adapters: Adapters) -> ManageDeferredHandler:
        """Дії адміністратора з відкладеним: черга Redis, тека файлів на диску й
        перемикач перерозподілу записів недоступної зони між живими шардами."""
        queue = adapters.archive or self.queue()
        return ManageDeferredHandler(queue, adapters.deferred, self.deferred_spool(), limit=self.deferred_limit,
                                     relocation=queue, adventures=adapters.adventures,
                                     zones=self._services["shard_keys"].zones())

    def return_relocated_handler(self, adapters: Adapters) -> ReturnRelocatedHandler:
        """Повернення тимчасово розміщених пригод у домашні зони (процес запису)."""
        return ReturnRelocatedHandler(adapters.adventures, self.partition_health(),
                                      self._services["shard_keys"].zones(), metrics=adapters.metrics)

    def clean_discarded_handler(self, adapters: Adapters) -> CleanDiscardedHandler:
        """Прибирання проекцій очищених відкладених пригод (процес запису)."""
        return CleanDiscardedHandler(adapters.archive or self.queue(), adapters.adventures,
                                     adapters.indexes[DocumentKind.ADVENTURE], adapters.graph)

    def system_state_handler(self, adapters: Adapters) -> GetSystemStateHandler:
        return GetSystemStateHandler(
            adapters.cluster or self.cluster_inspector(), adapters.cache, adapters.journal, adapters.publisher,
            adapters.deferred, self._services["shard_keys"],
            monitor=self.resource_monitor(), policy=self.memory_policy(),
            settings={
                "mongo_replicas": self._settings.mongo_replicas,
                "write_concern": "majority",
                "analytics_read": self._settings.mongo_analytics_read,
                "read_preference": self._settings.mongo_read_preference,
                "accounts_store": "postgres" if self.accounts_in_postgres else "mongo",
                "clickhouse": bool(self._settings.clickhouse_url),
                "deferred_limit": self.deferred_limit,
            })

    def schema_migrators(self) -> list[Any]:
        """Мігратори схем налаштованих сховищ — документне, реляційне, стовпцеве."""
        directory = Path(self._settings.migrations_dir)
        migrators: list[Any] = [MongoSchemaMigrator(self.documents_database(), directory / "mongo")]
        if self._settings.postgres_url:
            migrators.append(PostgresSchemaMigrator(self._settings.postgres_url, directory / "postgres"))
        client = self.clickhouse_client()
        if client is not None:
            migrators.append(ClickHouseSchemaMigrator(client, directory / "clickhouse"))
        return migrators

    def migrate_schema_handler(self) -> MigrateSchemaHandler:
        return MigrateSchemaHandler(self.schema_migrators())

    def migrate_data_handler(self, adapters: Adapters | None = None) -> MigrateDataHandler:
        """Перенесення даних між СУБД: джерела й цілі всіх налаштованих сховищ."""
        database = self.documents_database()
        sources: dict[StoreKind, Any] = {StoreKind.MONGO: MongoMigrationSource(database)}
        targets: dict[StoreKind, Any] = {StoreKind.MONGO: MongoAccountsTarget(database, self.shard_keys().key_value)}
        if self._settings.postgres_url:
            engines = self.postgres_engines()
            users, likes = PostgresUserRepository(engines), PostgresLikeRepository(engines)
            activity = PostgresActivityRepository(engines, shard_key_of=self.shard_keys().key_value)
            targets[StoreKind.POSTGRES] = PostgresAccountsTarget(users, likes, activity)
            sources[StoreKind.POSTGRES] = PostgresAccountsSource(users, likes, activity, engines)
        analytics = adapters.analytics if adapters is not None else self.analytics_store()
        if analytics is not None:
            targets[StoreKind.CLICKHOUSE] = analytics
        return MigrateDataHandler(sources, targets, RedisMigrationLedger(self.redis(self._settings.cache_url)),
                                  self._services["niche_aggregator"],
                                  metrics=adapters.metrics if adapters is not None else self.metrics(),
                                  schema=self.migrate_schema_handler())

    def change_feed(self) -> MongoChangeFeed:
        return MongoChangeFeed(self.documents_database(), AdventureDocument.Settings.name,
                               OdmDocumentMapper(AdventureDocument), shard_key_of=self.shard_keys().key_value)

    def sync_analytics_handler(self) -> SyncAnalyticsHandler:
        """Процес analytics-sync: потік змін пригод у стовпцеве сховище."""
        store = self.analytics_store()
        if store is None:
            raise RuntimeError("стовпцеве сховище не налаштоване: задайте CLICKHOUSE_URL")
        return SyncAnalyticsHandler(self.change_feed(), store, self.migrate_data_handler(), self._services["niche_aggregator"],
                                    self.metrics(), self.cache())

    def ingest_handler(self, adapters: Adapters) -> IngestDocumentHandler:
        s = self._services
        return IngestDocumentHandler(
            repositories=adapters.repositories,
            indexes=adapters.indexes,
            graph=adapters.graph,
            metrics=adapters.metrics,
            quality_log=adapters.quality_log,
            validator=s["validator"],
            shard_keys=s["shard_keys"],
            classifier=s["classifier"],
            vocabulary=s["vocabulary"],
            activity_changes=adapters.activity_buffer,
        )

    def purge_handler(self, adapters: Adapters) -> PurgeDocumentsHandler:
        """Сценарій видалення (tools/purge і видалення адміністратором з
        інтерфейсу): репозиторії й індекси як порти видалення, граф, кеш,
        перерахунок похідних лічильників процесу запису, каскад активності й
        лайків видалених пригод (блок K)."""
        ingest = self.ingest_handler(adapters)
        return PurgeDocumentsHandler(
            erasers=adapters.repositories,
            indexes=adapters.indexes,
            graph=adapters.graph,
            cache=adapters.cache,
            publisher=adapters.publisher,
            shard_keys=self._services["shard_keys"],
            recount=ingest.recount_derived,
            activity=adapters.activity,
            likes=adapters.likes,
        )

    def rebuild_handler(self, adapters: Adapters) -> RebuildProjectionsHandler:
        """Перебудова пошукового індексу й графа з документного сховища
        (tools/rebuild, відновлення після втрати томів — етап 21)."""
        return RebuildProjectionsHandler(adapters.repositories, adapters.repositories, adapters.indexes,
                                         adapters.graph)

    def reconcile_handler(self, adapters: Adapters) -> ReconcileDocumentsHandler:
        """Звірка сховищ за ключами (tools/failover): репозиторії, індекси й граф."""
        return ReconcileDocumentsHandler(adapters.repositories, adapters.indexes, adapters.graph)

    # --- джерела ---

    def manual_list(self, file_name: str) -> list[dict]:
        """Список, складений вручну, з каталогу app/data/."""
        path = Path(self._settings.data_dir) / file_name
        return json.loads(path.read_text(encoding="utf-8"))

    def file_sources(self) -> dict[DocumentKind, DocumentSource]:
        """Джерела процесу CsvLoader: CSV зі скриптів підготовки (origin = csv)
        і ігрові світи зі списку вручну (origin = manual)."""
        rate = self._settings.csv_rate
        sources: dict[DocumentKind, DocumentSource] = {
            kind: CsvSource(Path(self._settings.csv_dir) / name, kind.value, rate=rate)
            for kind, name in self.CSV_FILES.items()
        }
        for kind, name in self.MANUAL_FILES.items():
            sources[kind] = CsvSource(
                Path(self._settings.data_dir) / name, kind.value, rate=rate, origin=SourceOrigin.MANUAL.value,
            )
        return sources

    def generator_source(self) -> GeneratorSource:
        """Генератор (шлях В): пул монстрів SRD із popularity за FIREBALL і
        середовищем за класифікатором, словник тегів, корпус анотацій каталогу
        й описів монстрів, пул синтетичних авторів, відкалібрований за
        розподілом робіт реальних авторів (п. 2.7)."""
        csv_dir = Path(self._settings.csv_dir)
        classifier: EnvironmentClassifier = self._services["classifier"]
        monster_pool: list[dict] = []
        corpus: list[str] = []
        for row in self._read_csv(csv_dir / self.CSV_FILES[DocumentKind.MONSTER]):
            document = {**row, "origin": row.get("origin") or "csv"}
            # той самий ключ, що й на шляху запису: посилання пригод ведуть на картки монстрів
            assign_natural_id(DocumentKind.MONSTER, document)
            try:
                monster = build_entity(DocumentKind.MONSTER, document)
            except (KeyError, ValueError):
                continue
            if not monster.monster_id:
                continue
            environment = monster.environment or classifier.classify(monster)
            monster_pool.append({
                "monster_id": monster.monster_id, "name": monster.name, "type": monster.type,
                "challenge_rating": monster.challenge_rating, "play_count": monster.play_count,
                "environment": environment,
            })
            corpus.extend(text for text in (monster.lore, monster.build_abilities_text()) if text)
        adventure_rows = self._read_csv(csv_dir / self.CSV_FILES[DocumentKind.ADVENTURE])
        corpus.extend(row["synopsis"] for row in adventure_rows if row.get("synopsis"))
        tags = [row["name"] for row in self._read_csv(csv_dir / self.CSV_FILES[DocumentKind.TAG]) if row.get("name")]
        if not monster_pool:
            log.warning("генератор: %s не знайдено або порожній — пригоди без монстрів", csv_dir / "monsters.csv")
        text_builder = MarkovTextBuilder()
        text_builder.train(corpus)
        pool_size, exponent = calibrate_author_pool(adventure_rows)
        free_share, multi_author_share = calibrate_catalog_shares(adventure_rows)
        return GeneratorSource(
            profiles=DEFAULT_PROFILES,
            text_builder=text_builder,
            monster_pool=monster_pool,
            author_pool=GeneratorSource.synthetic_authors(pool_size, exponent),
            rate=self._settings.default_rate,
            settings=self.manual_list("settings.json"),
            systems=self.manual_list("systems.json"),
            publishers=self.manual_list("publishers.json"),
            tags=tags,
            party_median=self._party_median(csv_dir / self.CSV_FILES[DocumentKind.ENCOUNTER]),
            free_share=free_share,
            multi_author_share=multi_author_share,
        )

    def crawler_source(self) -> CrawlerSource:
        """Краулер каталогу (шлях Б): сталий User-Agent, затримка 1,5–3 с;
        системи розпізнаються за списком вручну."""
        return CrawlerSource(
            self._settings.crawler_base_url, self._settings.crawler_tag, PolitenessPolicy(),
            systems=self.manual_list("systems.json"),
        )

    def _party_median(self, path: Path) -> int:
        """Типовий розмір партії — медіана кількості персонажів гравців у бою
        за encounters.csv (калібрування players_min/max, п. 2.7.3)."""
        sizes = []
        for row in self._read_csv(path):
            raw = row.get("player_character_ids") or ""
            try:
                ids = json.loads(raw) if raw.startswith("[") else [i for i in raw.split("|") if i]
            except json.JSONDecodeError:
                continue
            if ids:
                sizes.append(len(ids))
        if not sizes:
            return 4
        sizes.sort()
        return max(1, sizes[len(sizes) // 2])

    @staticmethod
    def _read_csv(path: Path) -> list[dict]:
        if not path.is_file():
            return []
        csv.field_size_limit(sys.maxsize)
        with path.open(encoding="utf-8", newline="") as stream:
            return list(csv.DictReader(stream))

    def _tag_aliases(self) -> dict[str, str]:
        """Варіант написання → канонічний тег (app/data/tag_aliases.json)."""
        aliases: dict[str, str] = {}
        for entry in self.manual_list("tag_aliases.json"):
            for alias in [entry["name"], *entry["aliases"]]:
                aliases[alias.lower()] = entry["name"]
        return aliases

    def _build_services(self) -> dict:
        """Доменні служби — без зовнішніх залежностей; псевдоніми тегів
        беруться зі списку вручну."""
        return {
            "normalizer": QueryNormalizer(),
            "shard_keys": ShardKeyService(self._settings.shard_count),
            "niche_aggregator": NicheAggregator(),
            "classifier": EnvironmentClassifier(),
            "validator": DocumentValidator(),
            "vocabulary": VocabularyNormalizer(self._tag_aliases()),
        }

    async def shutdown(self) -> None:
        """Коректне закриття з'єднань."""
        if self._documents is not None:
            await self._documents.close()
            self._documents = None
            self._repositories.clear()
        for client in self._redis.values():
            await client.aclose()
        self._redis.clear()
        self._monitor = None
        if self._search is not None:
            await self._search.close()
            self._search = None
        if self._graph is not None:
            await self._graph.close()
            self._graph = None
        if self._cluster is not None:
            await self._cluster.close()
            self._cluster = None
        if self._postgres is not None:
            await self._postgres.dispose()
            self._postgres = None
        if self._clickhouse is not None:
            await self._clickhouse.close()
            self._clickhouse = None
