"""Спільна конфігурація тестів."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: потребує піднятих сховищ")


class OfflineCollection:
    """Колекція без сервера: моделям ODM для відображення документів
    достатньо знати колекцію, звернень до неї модульні тести не роблять."""

    def __init__(self, name: str) -> None:
        self.name = name

    async def index_information(self) -> dict[str, Any]:
        return {"_id_": {"key": [("_id", 1)]}}

    async def create_indexes(self, indexes: list) -> list[str]:
        return [index.document["name"] for index in indexes]


class OfflineDatabase:
    """База без сервера для прив'язки моделей Beanie (init_beanie)."""

    class _Client:
        def append_metadata(self, metadata: Any) -> None:
            pass

    client = _Client()
    name = "dnd"

    async def command(self, command: dict) -> dict:
        return {"version": "8.0.0", "ok": 1}

    async def list_collection_names(self, **kwargs: Any) -> list[str]:
        return []

    def __getitem__(self, name: str) -> OfflineCollection:
        return OfflineCollection(name)


@pytest.fixture(scope="session", autouse=True)
def odm_models_bound() -> None:
    """Моделі ODM прив'язано до бази без сервера: відображення сутностей
    через модель працює в модульних тестах так само, як у процесі.
    Інтеграційні тести прив'язують моделі до справжньої бази самі."""
    from app.infrastructure.persistence.orm import bind_document_models

    asyncio.run(bind_document_models(OfflineDatabase(), create_indexes=False))
