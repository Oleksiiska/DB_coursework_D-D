"""Обробники команд — шлях запису CQRS."""

from app.application.commands.analytics_sync import SyncAnalyticsHandler
from app.application.commands.activity import (
    DeleteDataHandler,
    DownloadAdventureHandler,
    LikeAdventureHandler,
    ReviewAdventureHandler,
    SyncActivityHandler,
)
from app.application.commands.configure_log_level import ConfigureLogLevelHandler
from app.application.commands.configure_rate import ConfigureRateHandler, ConfigureReadRateHandler
from app.application.commands.configure_shards import ConfigureShardLayoutHandler
from app.application.commands.deferred import CleanDiscardedHandler, ManageDeferredHandler, ReturnRelocatedHandler
from app.application.commands.ingest_document import IngestDocumentHandler
from app.application.commands.migrations import MigrateDataHandler, MigrateSchemaHandler, first_accounts_migration
from app.application.commands.monitor_storage import MonitorStorageHandler
from app.application.commands.purge import PurgeDocumentsHandler
from app.application.commands.rebuild import RebuildProjectionsHandler
from app.application.commands.replication import ManageReplicationHandler
from app.application.commands.users import LoginHandler, LogoutHandler, RegisterUserHandler

__all__ = [
    "CleanDiscardedHandler",
    "ConfigureLogLevelHandler",
    "ConfigureRateHandler",
    "ConfigureReadRateHandler",
    "ConfigureShardLayoutHandler",
    "DeleteDataHandler",
    "DownloadAdventureHandler",
    "IngestDocumentHandler",
    "LikeAdventureHandler",
    "LoginHandler",
    "LogoutHandler",
    "ManageDeferredHandler",
    "ManageReplicationHandler",
    "MigrateDataHandler",
    "MigrateSchemaHandler",
    "MonitorStorageHandler",
    "PurgeDocumentsHandler",
    "RebuildProjectionsHandler",
    "RegisterUserHandler",
    "ReturnRelocatedHandler",
    "ReviewAdventureHandler",
    "SyncActivityHandler",
    "SyncAnalyticsHandler",
    "first_accounts_migration",
]
