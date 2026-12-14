"""Джерела й цілі перенесення даних між СУБД (етап 16) і журнал міграцій.

* `MongoMigrationSource` — набори документного сховища: користувачі, лайки,
  активність пригод і самі пригоди (для стовпцевого сховища — без важких
  текстових полів, проєкція виключення).
* `PostgresAccountsTarget` / `PostgresAccountsSource` — реляційне сховище як
  ціль плану accounts-to-postgres і джерело зворотного плану accounts-to-mongo.
* `MongoAccountsTarget` — документне сховище як ціль зворотного плану.
* `RedisMigrationLedger` — місця зупинки й підсумки запусків.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any, AsyncIterator, Callable, Mapping, Sequence

from app.domain.values import MigrationCheckpoint, MigrationDataset, MigrationPlan, MigrationWrite, cluster_position
from app.infrastructure.persistence.orm import (
    ActivityDocument,
    AdventureDocument,
    LikeDocument,
    OdmDocumentMapper,
    UserDocument,
)
from app.infrastructure.persistence.postgres_repositories import (
    PostgresActivityRepository,
    PostgresLikeRepository,
    PostgresUserRepository,
    _guarded,
)

log = logging.getLogger("migrations")

#: Модель ODM кожного набору даних документного сховища
DATASET_MODELS: dict[MigrationDataset, type] = {
    MigrationDataset.USERS: UserDocument,
    MigrationDataset.LIKES: LikeDocument,
    MigrationDataset.ACTIVITY: ActivityDocument,
    MigrationDataset.ADVENTURES: AdventureDocument,
}

#: Поля, без яких рядок стовпцевого сховища обходиться: пригода читається без
#: повних текстів (у сотні разів менше даних на пакет); з коментарів лишається
#: ключ — для кількості відгуків
LIGHT_PROJECTIONS: dict[MigrationDataset, dict[str, int]] = {
    MigrationDataset.ADVENTURES: {
        "full_text": 0, "hook": 0, "location_names": 0, "similar_urls": 0, "required_books": 0,
        "reviews.text": 0, "reviews.author_name": 0, "reviews.author_profile_url": 0, "reviews.posted_at": 0,
    },
}


def account_key(dataset: MigrationDataset, item: Any) -> str:
    if dataset is MigrationDataset.USERS:
        return item.user_id
    if dataset is MigrationDataset.LIKES:
        return item.key
    return item.adventure_id


class MongoMigrationSource:
    """Реалізує порт `MigrationSource` для документного сховища."""

    def __init__(self, database: Any) -> None:
        self._database = database
        self._mappers = {dataset: OdmDocumentMapper(model) for dataset, model in DATASET_MODELS.items()}

    def _collection(self, dataset: MigrationDataset) -> Any:
        return self._database[DATASET_MODELS[dataset].Settings.name]

    def _entity(self, dataset: MigrationDataset, document: dict) -> Any | None:
        try:
            return self._mappers[dataset].to_entity(document)
        except Exception as error:  # noqa: BLE001 — один зіпсований документ не зупиняє перенесення
            log.warning("міграція: %s %s пропущено — документ не проходить модель: %s",
                        dataset.value, document.get("_id"), error)
            return None

    async def count(self, dataset: MigrationDataset) -> int:
        return int(await self._collection(dataset).count_documents({}))

    async def batches(self, dataset: MigrationDataset, after: str | None,
                      size: int) -> AsyncIterator[list[tuple[str, Any]]]:
        """Пакети за зростанням _id: на кожному шарді запит іде індексом _id, а
        маршрутизатор зливає впорядковані відповіді шардів."""
        collection = self._collection(dataset)
        projection = LIGHT_PROJECTIONS.get(dataset)
        while True:
            query = {"_id": {"$gt": after}} if after is not None else {}
            documents = await collection.find(query, projection).sort("_id", 1).limit(size).to_list(None)
            if not documents:
                return
            after = str(documents[-1]["_id"])
            batch = [(str(document["_id"]), entity) for document in documents
                     if (entity := self._entity(dataset, document)) is not None]
            yield batch
            if len(documents) < size:
                return

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        documents = await self._collection(dataset).find(
            {"_id": {"$in": list(keys)}}, LIGHT_PROJECTIONS.get(dataset)).to_list(None)
        return {str(d["_id"]): entity for d in documents if (entity := self._entity(dataset, d)) is not None}

    async def sample_keys(self, dataset: MigrationDataset, size: int) -> list[str]:
        cursor = await self._collection(dataset).aggregate([{"$sample": {"size": size}}, {"$project": {"_id": 1}}])
        return [str(row["_id"]) for row in await cursor.to_list(None)]

    async def position(self) -> int | None:
        reply = await self._database.command("ping")
        timestamp = reply.get("operationTime") or (reply.get("$clusterTime") or {}).get("clusterTime")
        return cluster_position(timestamp.time, timestamp.inc) if timestamp is not None else None


class MongoAccountsTarget:
    """Реалізує порт `MigrationTarget` для документного сховища — ціль
    зворотного плану accounts-to-mongo (відкат перемикання на PostgreSQL)."""

    def __init__(self, database: Any, shard_key_of: Callable[[str], str] | None = None) -> None:
        self._database = database
        self._shard_key_of = shard_key_of
        self._source = MongoMigrationSource(database)
        self._mappers = {dataset: OdmDocumentMapper(model) for dataset, model in DATASET_MODELS.items()}

    @staticmethod
    def _check(dataset: MigrationDataset) -> None:
        if dataset is MigrationDataset.ADVENTURES:
            raise ValueError("пригоди не переносяться в документне сховище цим планом")

    async def write(self, dataset: MigrationDataset, items: Sequence[Any]) -> MigrationWrite:
        from pymongo import ReplaceOne

        self._check(dataset)
        if not items:
            return MigrationWrite(written=0)
        operations = []
        for item in items:
            if dataset is MigrationDataset.ACTIVITY and item.shard_key is None and self._shard_key_of is not None:
                item.shard_key = self._shard_key_of(item.adventure_id)
            document = self._mappers[dataset].to_document(item)
            selector: dict[str, Any] = {"_id": document["_id"]}
            if dataset is MigrationDataset.ACTIVITY and document.get("shard_key") is not None:
                selector["shard_key"] = document["shard_key"]
            operations.append(ReplaceOne(selector, document, upsert=True))
        result = await self._database[DATASET_MODELS[dataset].Settings.name].bulk_write(operations, ordered=False)
        return MigrationWrite(written=result.upserted_count + result.matched_count)

    async def count(self, dataset: MigrationDataset) -> int:
        self._check(dataset)
        return await self._source.count(dataset)

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        self._check(dataset)
        return await self._source.fetch(dataset, keys)

    async def clear(self, dataset: MigrationDataset) -> int:
        self._check(dataset)
        result = await self._database[DATASET_MODELS[dataset].Settings.name].delete_many({})
        return int(result.deleted_count)


class PostgresAccountsTarget:
    """Реалізує порт `MigrationTarget` для реляційного сховища (план accounts-to-postgres)."""

    def __init__(self, users: PostgresUserRepository, likes: PostgresLikeRepository,
                 activity: PostgresActivityRepository) -> None:
        self._users = users
        self._likes = likes
        self._activity = activity

    async def write(self, dataset: MigrationDataset, items: Sequence[Any]) -> MigrationWrite:
        if dataset is MigrationDataset.USERS:
            return MigrationWrite(written=await self._users.upsert_many(items))
        if dataset is MigrationDataset.LIKES:
            written, skipped = await self._likes.upsert_many(items)
            return MigrationWrite(written, len(skipped), ("лайк користувача, якого немає в users (зовнішній ключ)",)
                                  if skipped else (), tuple(skipped))
        if dataset is MigrationDataset.ACTIVITY:
            written, skipped = await self._activity.upsert_many(items)
            return MigrationWrite(written, skipped, ("відгук користувача, якого немає в users (зовнішній ключ)",)
                                  if skipped else ())
        raise ValueError("пригоди не переносяться в реляційне сховище")

    async def count(self, dataset: MigrationDataset) -> int:
        if dataset is MigrationDataset.USERS:
            return await self._users.count_users_exact()
        if dataset is MigrationDataset.LIKES:
            return await self._likes.count_all()
        return await self._activity.count_all()

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        if dataset is MigrationDataset.USERS:
            items = await self._users.get_many(keys)
        elif dataset is MigrationDataset.LIKES:
            items = await self._likes.get_many(keys)
        else:
            items = await self._activity.fetch_many(keys)
        return {account_key(dataset, item): item for item in items}

    async def clear(self, dataset: MigrationDataset) -> int:
        if dataset is MigrationDataset.USERS:
            return await self._users.delete_all()
        if dataset is MigrationDataset.LIKES:
            return await self._likes.delete_all()
        return await self._activity.delete_all()


class PostgresAccountsSource:
    """Реалізує порт `MigrationSource` для реляційного сховища — джерело
    зворотного плану accounts-to-mongo."""

    TABLES = {MigrationDataset.USERS: ("users", "user_id"),
              MigrationDataset.LIKES: ("likes", "user_id || ':' || adventure_id"),
              MigrationDataset.ACTIVITY: ("adventure_activity", "adventure_id")}

    def __init__(self, users: PostgresUserRepository, likes: PostgresLikeRepository,
                 activity: PostgresActivityRepository, engines: Any) -> None:
        self._target = PostgresAccountsTarget(users, likes, activity)
        self._users = users
        self._likes = likes
        self._activity = activity
        self._engines = engines

    async def count(self, dataset: MigrationDataset) -> int:
        return await self._target.count(dataset)

    async def batches(self, dataset: MigrationDataset, after: str | None,
                      size: int) -> AsyncIterator[list[tuple[str, Any]]]:
        reader = {MigrationDataset.USERS: self._users.keys_after, MigrationDataset.LIKES: self._likes.keys_after,
                  MigrationDataset.ACTIVITY: self._activity.keys_after}[dataset]
        while True:
            items = await reader(after, size)
            if not items:
                return
            batch = [(account_key(dataset, item), item) for item in items]
            after = batch[-1][0]
            yield batch
            if len(items) < size:
                return

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, Any]:
        return await self._target.fetch(dataset, keys)

    async def sample_keys(self, dataset: MigrationDataset, size: int) -> list[str]:
        from sqlalchemy import text

        table, key = self.TABLES[dataset]

        async def read() -> list[str]:
            async with self._engines.write.connect() as connection:
                rows = await connection.execute(text(f"SELECT {key} AS k FROM {table} ORDER BY random() LIMIT :n"),
                                                {"n": size})
                return [row.k for row in rows]

        return await _guarded(table, read)

    async def position(self) -> int | None:
        return None


class RedisMigrationLedger:
    """Реалізує порт `MigrationLedger`: місце зупинки — JSON у ключі
    migration:checkpoint:<план>:<набір>, підсумки — обмежений список."""

    CHECKPOINT_KEY = "migration:checkpoint:{}:{}"
    HISTORY_KEY = "migration:history"
    HISTORY_LENGTH = 50

    def __init__(self, redis: Any) -> None:
        self._redis = redis

    @staticmethod
    def _time(value: Any) -> datetime | None:
        return datetime.fromisoformat(value) if value else None

    async def load(self, plan: MigrationPlan, dataset: MigrationDataset) -> MigrationCheckpoint | None:
        raw = await self._redis.get(self.CHECKPOINT_KEY.format(plan.value, dataset.value))
        if not raw:
            return None
        data = json.loads(raw)
        return MigrationCheckpoint(plan=plan, dataset=dataset, last_key=data.get("last_key"),
                                   copied=int(data.get("copied", 0)), skipped=int(data.get("skipped", 0)),
                                   started_at=self._time(data.get("started_at")),
                                   updated_at=self._time(data.get("updated_at")),
                                   finished_at=self._time(data.get("finished_at")),
                                   skipped_keys=list(data.get("skipped_keys") or []))

    async def save(self, checkpoint: MigrationCheckpoint) -> None:
        def iso(value: datetime | None) -> str | None:
            return value.isoformat() if value else None

        payload = {"last_key": checkpoint.last_key, "copied": checkpoint.copied, "skipped": checkpoint.skipped,
                   "started_at": iso(checkpoint.started_at), "updated_at": iso(checkpoint.updated_at),
                   "finished_at": iso(checkpoint.finished_at), "skipped_keys": checkpoint.skipped_keys}
        await self._redis.set(self.CHECKPOINT_KEY.format(checkpoint.plan.value, checkpoint.dataset.value),
                              json.dumps(payload))

    async def reset(self, plan: MigrationPlan) -> None:
        await self._redis.delete(*[self.CHECKPOINT_KEY.format(plan.value, d.value) for d in plan.datasets])

    async def record(self, report: Mapping[str, Any]) -> None:
        await self._redis.lpush(self.HISTORY_KEY, json.dumps(dict(report), ensure_ascii=False, default=str))
        await self._redis.ltrim(self.HISTORY_KEY, 0, self.HISTORY_LENGTH - 1)

    async def history(self, limit: int = 20) -> list[dict[str, Any]]:
        return [json.loads(item) for item in await self._redis.lrange(self.HISTORY_KEY, 0, limit - 1)]
