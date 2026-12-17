"""Потік змін документного сховища (change streams) — реалізація порту `ChangeFeed`.

Потік відкривається через маршрутизатор mongos: він зливає потоки змін усіх
шардів у порядку часу кластера, тож зміни однієї пригоди надходять у тому
порядку, в якому їх записано. Потік змін працює лише з наборами реплік
(журнал операцій oplog) і бачить лише зміни, підтверджені більшістю, тому
відкат на шарді після виборів не потрапить у стовпцеве сховище.

Ціна узгодженості: поки шард недоступний, mongos не може гарантувати порядок
і потік стоїть (стовпцеве сховище відстає, але нічого не губить); з
наборами реплік по три вузли втрата одного вузла потоку не зупиняє.

Перерозподіл записів недоступної зони (п. 4.4) переносить пригоду двічі:
у живу зону, а потім — додому (запис удома, вилучення копії). Вилучення
копії — не видалення пригоди: його ключ документа (documentKey) несе
shard_key копії, а не домашній, і якщо вдома пригода вже є, видалення
пропускається; інакше стовпцеве сховище поставило б надгробок пригоді,
яка нікуди не зникала.
"""

from __future__ import annotations

import logging
import time
from typing import Any, AsyncIterator, Callable

from app.domain.values import ChangeBatch, cluster_position

log = logging.getLogger("analytics.sync")

#: Код помилки: точку відновлення вже витіснено з журналу операцій
CHANGE_STREAM_HISTORY_LOST = 286


class MongoChangeFeed:
    """Реалізує порт `ChangeFeed` для колекції пригод."""

    OPERATIONS = ("insert", "update", "replace", "delete")

    def __init__(self, database: Any, collection: str, mapper: Any,
                 shard_key_of: Callable[[str], str] | None = None) -> None:
        self._database = database
        self._collection = collection
        self._mapper = mapper
        #: Домашній shard_key за ключем пригоди — щоб розпізнати вилучення
        #: тимчасово розміщеної копії (перерозподіл, п. 4.4); None — без перевірки
        self._shard_key_of = shard_key_of

    async def _moved_home(self, document_key: dict) -> bool:
        """Вилучено тимчасово розміщену копію, а пригода вже вдома: shard_key
        ключа документа не домашній, і вдома документ є."""
        if self._shard_key_of is None or "shard_key" not in document_key:
            return False
        entity_id = str(document_key.get("_id"))
        home_key = self._shard_key_of(entity_id)
        if document_key["shard_key"] == home_key:
            return False
        found = await self._database[self._collection].find_one({"_id": entity_id, "shard_key": home_key}, {"_id": 1})
        return found is not None

    async def position(self) -> int | None:
        """Час кластера з відповіді маршрутизатора (operationTime)."""
        reply = await self._database.command("ping")
        timestamp = reply.get("operationTime") or (reply.get("$clusterTime") or {}).get("clusterTime")
        return cluster_position(timestamp.time, timestamp.inc) if timestamp is not None else None

    @staticmethod
    def _token(stream: Any) -> str | None:
        from bson import json_util

        token = stream.resume_token
        return json_util.dumps(token) if token is not None else None

    async def changes(self, token: str | None, start_at: int | None, batch_size: int,
                      max_wait_ms: int) -> AsyncIterator[ChangeBatch]:
        from bson import Timestamp, json_util
        from pymongo.errors import OperationFailure

        options: dict[str, Any] = {"full_document": "updateLookup", "max_await_time_ms": max_wait_ms,
                                   "batch_size": batch_size}
        if token:
            options["resume_after"] = json_util.loads(token)
        elif start_at:
            options["start_at_operation_time"] = Timestamp(start_at >> 32, start_at & 0xFFFFFFFF)
        pipeline = [{"$match": {"operationType": {"$in": list(self.OPERATIONS)}}}]
        collection = self._database[self._collection]
        try:
            async with await collection.watch(pipeline, **options) as stream:
                while True:
                    yield await self._batch(stream, batch_size, max_wait_ms)
        except OperationFailure as error:
            if error.code == CHANGE_STREAM_HISTORY_LOST:
                yield ChangeBatch(history_lost=True)
                return
            raise

    async def _batch(self, stream: Any, batch_size: int, max_wait_ms: int) -> ChangeBatch:
        """Зміни, що надійшли за max_wait_ms (не більше batch_size); остання
        зміна пригоди в пакеті перекриває попередні."""
        upserts: dict[str, tuple[dict, int]] = {}
        deletes: dict[str, int] = {}
        position = 0
        deadline = time.monotonic() + max_wait_ms / 1000
        while len(upserts) + len(deletes) < batch_size:
            change = await stream.try_next()
            if change is None:
                break
            stamp = change.get("clusterTime")
            position = cluster_position(stamp.time, stamp.inc) if stamp is not None else position
            document_key = change.get("documentKey") or {}
            key = str(document_key.get("_id"))
            if change["operationType"] == "delete":
                if await self._moved_home(document_key):
                    continue  # копію перерозподілу вилучено після повернення пригоди додому
                upserts.pop(key, None)
                deletes[key] = position
            else:
                document = change.get("fullDocument")
                if document is None:
                    continue  # документ видалено до читання повної версії — видалення прийде окремою зміною
                deletes.pop(key, None)
                upserts[key] = (document, position)
            if time.monotonic() >= deadline:
                break
        entities = []
        for key, (document, version) in upserts.items():
            try:
                entities.append((self._mapper.to_entity(document), version))
            except Exception as error:  # noqa: BLE001 — документ, що не проходить модель, не зупиняє потік
                log.warning("потік змін: пригоду %s пропущено — документ не проходить модель: %s", key, error)
        return ChangeBatch(upserts=tuple(entities), deletes=tuple(deletes.items()), token=self._token(stream),
                           position=position)
