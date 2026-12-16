"""Точкові запити до шардованої колекції: shard_key у кожному фільтрі
за ідентифікатором (таблиця 4.7). Без сховища — на заглушці колекції."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from pymongo.errors import BulkWriteError, ConnectionFailure

from app.domain.entities import Adventure
from app.domain.errors import PartialRead, PartialWrite, StorageUnavailable
from app.domain.services import ShardKeyService
from app.infrastructure.persistence import MongoCrudRepository, OdmDocumentMapper, PartitionHealth
from app.infrastructure.persistence.orm import AdventureDocument
from workers.storage_check import StorageCheck

KEYS = ShardKeyService()


class _Cursor:
    def __init__(self, documents: list[dict]) -> None:
        self._documents = documents

    async def to_list(self) -> list[dict]:
        return self._documents


def _value(expr, root):
    """Обчислення виразу конвеєра оновлення — лише операторів, які використовує
    MongoCrudRepository.versioned_update; семантику на справжньому сховищі
    перевіряє інтеграційний тест."""
    if isinstance(expr, str):
        if expr == "$$ROOT":
            return root
        if expr.startswith("$"):
            current = root
            for part in expr[1:].split("."):
                current = current.get(part) if isinstance(current, dict) else None
            return current
        return expr
    if isinstance(expr, dict) and len(expr) == 1 and next(iter(expr)).startswith("$"):
        (operator, argument), = expr.items()
        if operator == "$literal":
            return argument
        if operator == "$ifNull":
            value = _value(argument[0], root)
            return value if value is not None else _value(argument[1], root)
        if operator == "$gt":
            return _value(argument[0], root) > _value(argument[1], root)
        if operator == "$cond":
            return _value(argument[1], root) if _value(argument[0], root) else _value(argument[2], root)
        if operator == "$mergeObjects":
            merged: dict = {}
            for part in argument:
                merged.update(_value(part, root))
            return merged
        raise AssertionError(f"невідомий оператор {operator}")
    if isinstance(expr, dict):
        return {k: _value(v, root) for k, v in expr.items()}
    return expr


def apply_update(existing: dict | None, query: dict, pipeline: list[dict]) -> dict:
    """Як сервер: вставка починає з полів рівності фільтра, далі — етапи конвеєра."""
    root = dict(existing) if existing is not None else {k: v for k, v in query.items() if not isinstance(v, dict)}
    for stage in pipeline:
        (operator, argument), = stage.items()
        assert operator == "$replaceWith"
        root = _value(argument, root)
    return root


class RecordingCollection:
    """Запам'ятовує фільтри й зберігає документи за _id."""

    def __init__(self) -> None:
        self.filters: list[dict] = []
        self.documents: dict[str, dict] = {}
        #: Результат пакетного запису з помилками — як від сховища
        self.bulk_errors: dict | None = None

    async def find_one(self, query: dict):
        self.filters.append(query)
        return self.documents.get(query["_id"])

    def find(self, query: dict):
        self.filters.append(query)
        ids = query["_id"]["$in"]
        return _Cursor([self.documents[i] for i in ids if i in self.documents])

    async def update_one(self, query: dict, pipeline: list, upsert: bool = False):
        self.filters.append(query)
        matched = query["_id"] in self.documents
        if matched or upsert:
            self.documents[query["_id"]] = apply_update(self.documents.get(query["_id"]), query, pipeline)
        return SimpleNamespace(matched_count=int(matched))

    async def bulk_write(self, operations, ordered: bool = True):
        if self.bulk_errors is not None:
            raise BulkWriteError(self.bulk_errors)
        matched = 0
        for op in operations:
            self.filters.append(op._filter)
            key = op._filter["_id"]
            matched += key in self.documents
            self.documents[key] = apply_update(self.documents.get(key), op._filter, op._doc)
        return SimpleNamespace(matched_count=matched, upserted_count=len(operations) - matched)

    async def delete_one(self, query: dict):
        self.filters.append(query)
        return SimpleNamespace(deleted_count=int(self.documents.pop(query["_id"], None) is not None))


def repository(sharded: bool) -> tuple[MongoCrudRepository[Adventure], RecordingCollection]:
    collection = RecordingCollection()
    client = {"dnd": {"adventures": collection}}
    mapper = OdmDocumentMapper(AdventureDocument)
    shard_key_of = KEYS.key_value if sharded else None
    return MongoCrudRepository(client, "adventures", mapper, shard_key_of=shard_key_of), collection


async def test_every_query_by_id_carries_the_shard_key() -> None:
    repo, collection = repository(sharded=True)
    adventure = StorageCheck.sample(KEYS)
    await repo.add(adventure)
    assert await repo.get(adventure.adventure_id) == adventure
    assert await repo.update(replace(adventure, title="Нова назва"))
    assert await repo.delete(adventure.adventure_id)
    expected = {"_id": adventure.adventure_id, "shard_key": adventure.shard_key}
    assert collection.filters == [expected] * 4


async def test_batch_read_targets_only_owning_shards() -> None:
    repo, collection = repository(sharded=True)
    batch = [StorageCheck.sample(KEYS) for _ in range(3)]
    assert await repo.add_many(batch) == 3
    ids = [a.adventure_id for a in batch]
    assert [a.adventure_id for a in await repo.get_many(ids)] == ids
    query = collection.filters[-1]
    assert query["shard_key"] == {"$in": sorted({KEYS.key_value(i) for i in ids})}


async def test_batch_read_skips_ids_missing_from_the_store() -> None:
    """П. 4.4.2: ідентифікатор з індексу, якого ще немає в документному
    сховищі, у видачу не потрапляє, а порядок решти зберігається."""
    repo, _ = repository(sharded=True)
    first, last = StorageCheck.sample(KEYS), StorageCheck.sample(KEYS)
    await repo.add_many([first, last])
    pending = StorageCheck.sample(KEYS).adventure_id  # уже в індексі, ще не записаний
    found = await repo.get_many([last.adventure_id, pending, first.adventure_id])
    assert [a.adventure_id for a in found] == [last.adventure_id, first.adventure_id]


async def test_missing_shard_key_is_filled_on_write() -> None:
    repo, collection = repository(sharded=True)
    adventure = replace(StorageCheck.sample(KEYS), shard_key=None)
    await repo.add(adventure)
    assert collection.documents[adventure.adventure_id]["shard_key"] == KEYS.key_value(adventure.adventure_id)


async def test_inconsistent_shard_key_is_rejected() -> None:
    repo, _ = repository(sharded=True)
    adventure = StorageCheck.sample(KEYS)
    wrong = "0000" if adventure.shard_key != "0000" else "0001"
    with pytest.raises(ValueError):
        await repo.add(replace(adventure, shard_key=wrong))


async def test_unsharded_collection_queries_by_id_only() -> None:
    repo, collection = repository(sharded=False)
    adventure = StorageCheck.sample(KEYS)
    await repo.add(adventure)
    await repo.get(adventure.adventure_id)
    assert collection.filters == [{"_id": adventure.adventure_id}] * 2


def _bulk_errors(code: int) -> dict:
    return {"writeErrors": [{"index": 0, "code": code, "errmsg": "test"}], "writeConcernErrors": [],
            "nInserted": 0, "nUpserted": 2, "nMatched": 0, "nModified": 0, "nRemoved": 0, "upserted": []}


async def test_storage_failure_keeps_the_batch_unacknowledged() -> None:
    """П. 4.4: недоступний шард не ковтається — ключі документів розділу
    повертаються для відкладеного запису, а без обробки пакет надійде повторно."""
    repo, collection = repository(sharded=True)
    collection.bulk_errors = _bulk_errors(6)  # HostUnreachable
    batch = [StorageCheck.sample(KEYS) for _ in range(3)]
    with pytest.raises(ConnectionError) as raised:
        await repo.add_many(batch)
    assert isinstance(raised.value, PartialWrite)
    assert raised.value.saved == 0 and sorted(raised.value.failed_keys) == sorted(a.adventure_id for a in batch)
    # стислий опис замість повного переліку операцій із документами
    cause = raised.value.__cause__
    assert str(cause) == "adventures: test (код 6, не записано 1 з 3)"
    assert isinstance(cause.__cause__, BulkWriteError)


async def test_document_error_does_not_stop_the_batch() -> None:
    """Невалідний документ (DocumentValidationFailure) стосується лише себе."""
    repo, collection = repository(sharded=True)
    collection.bulk_errors = _bulk_errors(121)
    assert await repo.add_many([StorageCheck.sample(KEYS) for _ in range(3)]) == 2


class RaceCollection(RecordingCollection):
    """Перша вставка документа програє гонку: інший процес щойно вставив той
    самий ключ (DuplicateKey); повтор застосовує правило версій уже до нього."""

    def __init__(self, winner: dict) -> None:
        super().__init__()
        self._winner = winner
        self.calls = 0

    async def bulk_write(self, operations, ordered: bool = True):
        self.calls += 1
        if self.calls == 1:
            self.documents[self._winner["_id"]] = self._winner
            raise BulkWriteError({"writeErrors": [{"index": 0, "code": 11000, "errmsg": "E11000"}],
                                  "writeConcernErrors": [], "nUpserted": len(operations) - 1, "nMatched": 0})
        return await super().bulk_write(operations, ordered)


@pytest.mark.parametrize("winner_version, expected_title", [(1, "новіша"), (10**16, "переможець")])
async def test_lost_insert_race_is_retried_under_the_version_rule(winner_version, expected_title) -> None:
    repo, _ = repository(sharded=True)
    adventure = replace(StorageCheck.sample(KEYS), title="новіша")
    adventure.provenance.version = 5
    winner = {**repo._to_document(replace(adventure, title="переможець")), "provenance": {
        "origin": "generated", "derived_fields": [], "version": winner_version}}
    collection = RaceCollection(winner)
    repo._documents = collection
    assert await repo.add_many([adventure]) == 1
    assert collection.calls == 2
    assert collection.documents[adventure.adventure_id]["title"] == expected_title


async def test_older_version_does_not_overwrite_newer_and_created_at_is_kept() -> None:
    """П. 4.4: запізнілий пакет зі старішою версією не затирає новішого
    документа, а повторне надходження не змінює часу додавання."""
    repo, collection = repository(sharded=True)
    first = replace(StorageCheck.sample(KEYS), title="v2")
    first.provenance.version = 2
    await repo.add(first)
    created = collection.documents[first.adventure_id]["created_at"]
    stale = replace(first, title="v1", created_at=datetime(2030, 1, 1, tzinfo=timezone.utc))
    stale.provenance = replace(first.provenance, version=1)
    await repo.add(stale)
    assert collection.documents[first.adventure_id]["title"] == "v2"
    newer = replace(first, title="v3", created_at=datetime(2030, 1, 1, tzinfo=timezone.utc))
    newer.provenance = replace(first.provenance, version=3)
    await repo.add(newer)
    stored = collection.documents[first.adventure_id]
    assert stored["title"] == "v3" and stored["created_at"] == created
    assert stored["provenance"]["version"] == 3


def test_versioned_update_passes_the_document_as_a_literal() -> None:
    """Рядок, що починається з «$», не стає шляхом поля."""
    document = {"_id": "a", "title": "$100 adventure", "provenance": {"version": 7}}
    pipeline = MongoCrudRepository.versioned_update(document)
    branch = pipeline[0]["$replaceWith"]["$cond"]
    assert branch[0] == {"$gt": [{"$ifNull": ["$provenance.version", 0]}, 7]}
    assert branch[2] == {"$literal": document}


class _PartitionedCollection(RecordingCollection):
    """Колекція, у якій розділ «zone2» недоступний."""

    def __init__(self, down: set[str]) -> None:
        super().__init__()
        self.down = down

    async def bulk_write(self, operations, ordered: bool = True):
        if any(_zone(op._filter["_id"]) in self.down for op in operations):
            raise BulkWriteError({"writeErrors": [{"index": 0, "code": 133, "errmsg": "shard2 unreachable"}],
                                  "writeConcernErrors": [], "nUpserted": 0, "nMatched": 0})
        return await super().bulk_write(operations, ordered)

    def find(self, query: dict):
        ids = query["_id"]["$in"]
        if any(_zone(i) in self.down for i in ids):
            raise ConnectionFailure("shard2 unreachable")
        return super().find(query)


def _zone(entity_id: str) -> str:
    return f"zone{KEYS.shard_for(entity_id) + 1}"


def partitioned(down: set[str]):
    collection = _PartitionedCollection(down)
    health = PartitionHealth()
    mapper = OdmDocumentMapper(AdventureDocument)
    repo = MongoCrudRepository({"dnd": {"adventures": collection}}, "adventures", mapper,
                               shard_key_of=KEYS.key_value, partition_of=_zone, health=health)
    return repo, collection, health


def _sample_in_every_zone() -> list[Adventure]:
    found: dict[str, Adventure] = {}
    while len(found) < 3:
        adventure = StorageCheck.sample(KEYS)
        found.setdefault(_zone(adventure.adventure_id), adventure)
    return [found[z] for z in sorted(found)]


async def test_unavailable_zone_does_not_stop_writes_to_the_others() -> None:
    """П. 4.4: пакет ділиться за зонами; недоступна зона повертає ключі своїх
    документів, решта записується, а запобіжник далі не чекає на неї."""
    repo, collection, health = partitioned({"zone2"})
    batch = _sample_in_every_zone()
    with pytest.raises(PartialWrite) as raised:
        await repo.add_many(batch)
    assert raised.value.saved == 2 and raised.value.partitions == ("zone2",)
    assert raised.value.failed_keys == [batch[1].adventure_id]
    assert set(collection.documents) == {batch[0].adventure_id, batch[2].adventure_id}
    assert health.is_blocked("zone2") and not health.is_blocked("zone1")
    calls = len(collection.filters)
    with pytest.raises(PartialWrite):
        await repo.add_many([batch[1]])
    assert len(collection.filters) == calls  # запобіжник: до розділу навіть не звертались


async def test_partial_read_returns_documents_of_available_zones() -> None:
    repo, collection, health = partitioned(set())
    batch = _sample_in_every_zone()
    await repo.add_many(batch)
    collection.down = {"zone3"}
    with pytest.raises(PartialRead) as raised:
        await repo.get_many([a.adventure_id for a in batch])
    assert [a.adventure_id for a in raised.value.found] == [batch[0].adventure_id, batch[1].adventure_id]
    assert raised.value.missing_keys == [batch[2].adventure_id] and raised.value.partitions == ("zone3",)
    with pytest.raises(StorageUnavailable):
        await repo.get(batch[2].adventure_id)
    collection.down = set()
    health._outages["zone3"].retry_at = 0  # настав час перевірки
    assert [a.adventure_id for a in await repo.get_many([batch[2].adventure_id])] == [batch[2].adventure_id]
    assert not health.is_blocked("zone3") and await health.confirmed("zone3")


class EncodingCollection(RecordingCollection):
    """Як драйвер: пакет кодується в BSON до надсилання, тож один документ,
    якого не можна закодувати, зупиняє весь виклик bulk_write."""

    async def bulk_write(self, operations, ordered: bool = True):
        import bson

        for op in operations:
            bson.encode({"u": op._doc})
        return await super().bulk_write(operations, ordered)


async def test_unencodable_document_does_not_stop_the_batch() -> None:
    repo, _ = repository(sharded=True)
    collection = EncodingCollection()
    repo._documents = collection
    good = [StorageCheck.sample(KEYS) for _ in range(2)]
    bad = replace(StorageCheck.sample(KEYS), page_count=10**20)
    assert await repo.add_many([good[0], bad, good[1]]) == 2
    assert set(collection.documents) == {good[0].adventure_id, good[1].adventure_id}


def test_zone_condition_keeps_the_query_on_the_zone_shard() -> None:
    """Межа зони — останній кошик включно ($lte), а не $lt наступного кошика:
    маршрутизатор рахує верхню межу складеного ключа включно, тож $lt «0342»
    зачіпав би й перший фрагмент наступної зони (інтеграційний тест
    test_niche_map_reduce на кластері). Множина ключів зони при цьому та сама."""
    from app.infrastructure.persistence import MongoAdventureRepository

    condition = MongoAdventureRepository.zone_condition
    assert condition(None, "0342") == {"$lte": "0341"}
    assert condition("0342", "0683") == {"$gte": "0342", "$lte": "0682"}
    assert condition("0683", None) == {"$gte": "0683"}
    assert condition(None, None) == {}
    all_keys = [f"{bucket:04d}" for bucket in range(1024)]
    for zone in KEYS.zones():
        bounds = condition(zone.lower, zone.upper)
        selected = [k for k in all_keys if k >= bounds.get("$gte", "") and k <= bounds.get("$lte", "\uffff")]
        assert selected == [k for k in all_keys
                            if (zone.lower is None or k >= zone.lower) and (zone.upper is None or k < zone.upper)]
        assert zone.label == f"{selected[0]}–{selected[-1]}"


async def test_pool_saturation_is_not_a_zone_outage() -> None:
    """Під сотнями одночасних запитів процес не дочікується вільного з'єднання
    в пулі: запит відмовляє (503), але розділ не блокується — він працює."""
    from pymongo.errors import ExecutionTimeout, WaitQueueTimeoutError

    repo, collection, health = partitioned(set())
    adventure = _sample_in_every_zone()[0]
    saturated = WaitQueueTimeoutError("Timed out while checking out a connection from connection pool. "
                                      "maxPoolSize: 100, timeout: 3.0")
    budget = ExecutionTimeout("operation would exceed time limit, remaining timeout:-0.05 <= network round trip time",
                              50)
    for error in (saturated, budget):
        assert MongoCrudRepository.is_storage_failure(error) and MongoCrudRepository.is_local_overload(error)
        repo._failed(_zone(adventure.adventure_id), error)
        assert not health.is_blocked(_zone(adventure.adventure_id))
    assert not MongoCrudRepository.is_local_overload(ConnectionFailure("shard2 unreachable"))
    repo._failed("zone2", ConnectionFailure("shard2 unreachable"))
    assert health.is_blocked("zone2")
