"""Обробники команд — шлях запису CQRS."""

from app.application.commands.activity import (
    DeleteDataHandler,
    DownloadAdventureHandler,
    LikeAdventureHandler,
    ReviewAdventureHandler,
    SyncActivityHandler,
)
from app.application.commands.configure_log_level import ConfigureLogLevelHandler
from app.application.commands.configure_rate import ConfigureRateHandler
from app.application.commands.configure_shards import ConfigureShardLayoutHandler
from app.application.commands.ingest_document import IngestDocumentHandler
from app.application.commands.monitor_storage import MonitorStorageHandler
from app.application.commands.purge import PurgeDocumentsHandler
from app.application.commands.users import LoginHandler, LogoutHandler, RegisterUserHandler

__all__ = [
    "ConfigureLogLevelHandler",
    "ConfigureRateHandler",
    "ConfigureShardLayoutHandler",
    "DeleteDataHandler",
    "DownloadAdventureHandler",
    "IngestDocumentHandler",
    "LikeAdventureHandler",
    "LoginHandler",
    "LogoutHandler",
    "MonitorStorageHandler",
    "PurgeDocumentsHandler",
    "RegisterUserHandler",
    "ReviewAdventureHandler",
    "SyncActivityHandler",
]
