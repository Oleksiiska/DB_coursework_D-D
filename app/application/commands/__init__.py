"""Обробники команд — шлях запису CQRS."""

from app.application.commands.configure_log_level import ConfigureLogLevelHandler
from app.application.commands.configure_rate import ConfigureRateHandler
from app.application.commands.ingest_document import IngestDocumentHandler
from app.application.commands.monitor_storage import MonitorStorageHandler
from app.application.commands.purge import PurgeDocumentsHandler

__all__ = [
    "ConfigureLogLevelHandler",
    "ConfigureRateHandler",
    "IngestDocumentHandler",
    "MonitorStorageHandler",
    "PurgeDocumentsHandler",
]
