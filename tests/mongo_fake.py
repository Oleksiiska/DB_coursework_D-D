"""Асинхронна обгортка над mongomock — база в пам'яті для моделей Beanie.

Модульні тести адаптерів на ODM (користувачі, лайки, активність) виконують
справжні запити Beanie: фільтри, оператори оновлення ($inc, $push, $pull,
позиційний $), вставку з upsert, унікальні індекси й DuplicateKey — їх
обчислює mongomock. Атомарність і поведінку шардованого кластера
перевіряють інтеграційні тести на справжньому сховищі.
"""

from __future__ import annotations

from typing import Any

import mongomock

#: Параметри драйвера, яких mongomock не знає і які на результат не впливають
_DRIVER_ONLY = ("session", "comment", "let", "hint", "max_time_ms", "allow_disk_use")


def _plain(kwargs: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in kwargs.items() if k not in _DRIVER_ONLY}


class AsyncCursor:
    def __init__(self, items: Any) -> None:
        self._items = list(items)
        self._position = 0

    def __aiter__(self) -> "AsyncCursor":
        return self

    async def __anext__(self) -> Any:
        if self._position >= len(self._items):
            raise StopAsyncIteration
        self._position += 1
        return self._items[self._position - 1]

    async def to_list(self, length: int | None = None) -> list:
        return self._items if length is None else self._items[:length]

    async def close(self) -> None:
        pass


class AsyncCollection:
    def __init__(self, collection: Any) -> None:
        self._collection = collection
        self.name = collection.name

    def find(self, *args: Any, **kwargs: Any) -> AsyncCursor:
        return AsyncCursor(self._collection.find(*args, **_plain(kwargs)))

    async def find_one(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.find_one(*args, **_plain(kwargs))

    async def insert_one(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.insert_one(*args, **_plain(kwargs))

    async def insert_many(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.insert_many(*args, **_plain(kwargs))

    async def update_one(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.update_one(*args, **_plain(kwargs))

    async def update_many(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.update_many(*args, **_plain(kwargs))

    async def find_one_and_update(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.find_one_and_update(*args, **_plain(kwargs))

    async def replace_one(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.replace_one(*args, **_plain(kwargs))

    async def delete_one(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.delete_one(*args, **_plain(kwargs))

    async def delete_many(self, *args: Any, **kwargs: Any) -> Any:
        return self._collection.delete_many(*args, **_plain(kwargs))

    async def count_documents(self, *args: Any, **kwargs: Any) -> int:
        return self._collection.count_documents(*args, **_plain(kwargs))

    async def estimated_document_count(self, **kwargs: Any) -> int:
        return self._collection.estimated_document_count()

    async def distinct(self, *args: Any, **kwargs: Any) -> list:
        return self._collection.distinct(*args, **_plain(kwargs))

    async def bulk_write(self, requests: Any, ordered: bool = True, **kwargs: Any) -> Any:
        """Операції пакета по одній (mongomock не знає нових параметрів
        операцій драйвера); помилка операції в невпорядкованому пакеті не
        зупиняє решти — як у сховищі."""
        from types import SimpleNamespace

        from pymongo import DeleteMany, DeleteOne, InsertOne, ReplaceOne, UpdateMany, UpdateOne
        from pymongo.errors import BulkWriteError, DuplicateKeyError

        result = SimpleNamespace(inserted_count=0, matched_count=0, modified_count=0, deleted_count=0,
                                 upserted_count=0, upserted_ids={})
        errors = []
        for index, op in enumerate(requests):
            try:
                if isinstance(op, InsertOne):
                    self._collection.insert_one(op._doc)
                    result.inserted_count += 1
                elif isinstance(op, (UpdateOne, UpdateMany)):
                    method = self._collection.update_one if isinstance(op, UpdateOne) else self._collection.update_many
                    outcome = method(op._filter, op._doc, upsert=bool(op._upsert), array_filters=op._array_filters)
                    result.matched_count += outcome.matched_count
                    result.modified_count += outcome.modified_count
                    if outcome.upserted_id is not None:
                        result.upserted_count += 1
                        result.upserted_ids[index] = outcome.upserted_id
                elif isinstance(op, ReplaceOne):
                    outcome = self._collection.replace_one(op._filter, op._doc, upsert=bool(op._upsert))
                    result.matched_count += outcome.matched_count
                    result.modified_count += outcome.modified_count
                elif isinstance(op, (DeleteOne, DeleteMany)):
                    method = self._collection.delete_one if isinstance(op, DeleteOne) else self._collection.delete_many
                    result.deleted_count += method(op._filter).deleted_count
                else:
                    raise TypeError(f"невідома операція пакета {type(op).__name__}")
            except DuplicateKeyError as error:
                errors.append({"index": index, "code": 11000, "errmsg": str(error), "op": getattr(op, "_doc", None)})
                if ordered:
                    break
        if errors:
            raise BulkWriteError({"writeErrors": errors, "nInserted": result.inserted_count,
                                  "nMatched": result.matched_count, "nModified": result.modified_count,
                                  "nUpserted": result.upserted_count, "upserted": []})
        return result

    async def aggregate(self, pipeline: Any, **kwargs: Any) -> AsyncCursor:
        return AsyncCursor(self._collection.aggregate(pipeline))

    async def index_information(self) -> dict:
        return self._collection.index_information()

    async def create_indexes(self, indexes: Any, **kwargs: Any) -> list:
        return self._collection.create_indexes(indexes)


class AsyncDatabase:
    """База mongomock з інтерфейсом асинхронного драйвера, достатнім для init_beanie."""

    class _Client:
        def append_metadata(self, metadata: Any) -> None:
            pass

    client = _Client()

    def __init__(self, name: str = "dnd") -> None:
        self._database = mongomock.MongoClient()[name]
        self.name = name

    async def command(self, command: Any, **kwargs: Any) -> dict:
        return {"version": "8.0.0", "ok": 1}

    async def list_collection_names(self, **kwargs: Any) -> list[str]:
        return self._database.list_collection_names()

    def __getitem__(self, name: str) -> AsyncCollection:
        return AsyncCollection(self._database[name])


async def bound_database() -> AsyncDatabase:
    """Нова база в пам'яті з прив'язаними моделями й індексами з моделей."""
    from app.infrastructure.persistence.orm import bind_document_models

    database = AsyncDatabase()
    await bind_document_models(database, create_indexes=True)
    return database
