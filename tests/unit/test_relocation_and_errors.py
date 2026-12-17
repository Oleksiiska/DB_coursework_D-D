"""Перерозподіл записів недоступної зони між живими шардами (п. 4.4), слова замість
кодів у відповідях про недоступні сховища, зв'язки графа без 500 і вузли, з яких
читає map-reduce (п. 4.12) — без сховищ.

Шардований кластер імітує заглушка колекції: документи за парою (_id, shard_key),
а запит, що зачіпає зону вимкненого шарда, падає зі збоєм з'єднання — як через
маршрутизатор mongos.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from pymongo import UpdateOne
from pymongo.errors import ConnectionFailure

from app.application.commands import ManageDeferredHandler, ReturnRelocatedHandler
from app.application.dto import PrincipalDTO
from app.application.queries import GetAuthorCardHandler, GetMonsterCardHandler
from app.domain.entities import Adventure, Author
from app.domain.errors import (
    AccessDenied,
    EntityNotFound,
    PartialRead,
    PartialWrite,
    ResourceExhausted,
    StorageUnavailable,
)
from app.domain.ports import AdventureRepository, RelocationSwitch
from app.domain.services import ShardKeyService
from app.domain.values import Provenance, Role, SourceOrigin, zone_partition
from app.infrastructure.persistence import MongoAdventureRepository, OdmDocumentMapper, PartitionHealth
from app.infrastructure.persistence.orm import AdventureDocument
from app.presentation.rest.controllers import ErrorTranslator
from tests.unit.fakes import (
    FakeCacheStore,
    FakeGraphRepository,
    FakeMetricsSink,
    FakeQueue,
    InMemoryAdventureRepository,
    InMemoryRepository,
)
from tests.unit.test_repository_routing import apply_update
from workers.ingest_worker import IngestWorker
from workers.storage_check import StorageCheck

KEYS = ShardKeyService(3)
ZONES = KEYS.zones()
ADMIN = PrincipalDTO.of("u-admin", "admin", Role.ADMIN)
USER = PrincipalDTO.of("u-bob", "bob", Role.USER)


# --- ключі тимчасового розміщення (доменна служба) ---


@pytest.mark.parametrize("bucket", [0, 1, 341, 342, 500, 682, 683, 900, 1023])
def test_relocation_keys_keep_the_offset_and_land_in_their_zone(bucket: int) -> None:
    key = f"{bucket:04d}"
    home = KEYS.zone_of_key(key)
    keys = KEYS.relocation_keys(key)
    assert set(keys) == {0, 1, 2} - {home}
    for zone, other in keys.items():
        assert KEYS.zone_of_key(other) == zone
    assert keys == KEYS.relocation_keys(key)  # детерміновано: читання знайде без реєстру


def test_a_dead_zone_is_split_evenly_between_the_live_ones() -> None:
    zone2 = [f"{b:04d}" for b in range(342, 683)]
    targets = [KEYS.relocation_target(key, [0, 2]) for key in zone2]
    assert set(targets) == {0, 2} and abs(targets.count(0) - targets.count(2)) <= 1
    assert KEYS.relocation_target("0400", [0]) == 0
    assert KEYS.relocation_target("0400", [1]) is None  # жива лише сама домашня зона
    assert KEYS.relocation_target("0400", []) is None


# --- заглушка шардованої колекції ---


def _zones_of(condition) -> set[int]:
    if condition is None:
        return {0, 1, 2}
    if isinstance(condition, str):
        return {KEYS.zone_of_key(condition)}
    if "$in" in condition:
        return {KEYS.zone_of_key(key) for key in condition["$in"]}
    low, high = int(condition.get("$gte", "0000")), int(condition.get("$lte", "1023"))
    return {KEYS.zone_of_key(f"{bucket:04d}") for bucket in range(low, high + 1)}


def _value(document: dict, path: str):
    current = document
    for part in path.split("."):
        current = current.get(part) if isinstance(current, dict) else None
    return current


def _matches(document: dict, query: dict) -> bool:
    for path, condition in query.items():
        value = _value(document, path)
        if isinstance(condition, dict) and condition and all(op.startswith("$") for op in condition):
            for op, argument in condition.items():
                ok = {"$in": lambda: value in argument, "$exists": lambda: (value is not None) == argument,
                      "$gte": lambda: value is not None and value >= argument,
                      "$lte": lambda: value is not None and value <= argument}[op]()
                if not ok:
                    return False
        elif value != condition:
            return False
    return True


class _Cursor:
    def __init__(self, documents: list[dict]) -> None:
        self._documents = documents

    def limit(self, count: int) -> "_Cursor":
        return _Cursor(self._documents[:count])

    async def to_list(self) -> list[dict]:
        return [dict(document) for document in self._documents]


class ShardedCollection:
    """Документи за (_id, shard_key); зони `dead` — вимкнений шард."""

    def __init__(self) -> None:
        self.documents: dict[tuple[str, str], dict] = {}
        self.dead: set[int] = set()

    def _check(self, query: dict) -> None:
        if _zones_of(query.get("shard_key")) & self.dead:
            raise ConnectionFailure("shard unreachable")

    def _found(self, query: dict) -> list[dict]:
        self._check(query)
        return [document for document in self.documents.values() if _matches(document, query)]

    async def find_one(self, query: dict, projection=None):
        found = self._found(query)
        return dict(found[0]) if found else None

    def find(self, query: dict, projection=None) -> _Cursor:
        return _Cursor(self._found(query))

    async def bulk_write(self, operations, ordered: bool = True):
        matched = 0
        for operation in operations:
            assert isinstance(operation, UpdateOne)
            query = operation._filter
            self._check(query)
            key = (query["_id"], query["shard_key"])
            matched += key in self.documents
            self.documents[key] = apply_update(self.documents.get(key), query, operation._doc)
        return SimpleNamespace(matched_count=matched, upserted_count=len(operations) - matched)

    async def delete_many(self, query: dict):
        doomed = [key for key, document in self.documents.items() if _matches(document, query)]
        self._check(query)
        for key in doomed:
            del self.documents[key]
        return SimpleNamespace(deleted_count=len(doomed))

    async def delete_one(self, query: dict):
        self._check(query)
        for key, document in list(self.documents.items()):
            if _matches(document, query):
                del self.documents[key]
                return SimpleNamespace(deleted_count=1)
        return SimpleNamespace(deleted_count=0)

    async def aggregate(self, pipeline: list[dict]):
        (match,), group = [stage["$match"] for stage in pipeline if "$match" in stage], pipeline[-1]["$group"]
        field = group["_id"].lstrip("$")
        counts: dict[str, int] = {}
        for document in self._found(match):
            counts[_value(document, field)] = counts.get(_value(document, field), 0) + 1
        return _Cursor([{"_id": key, "n": count} for key, count in counts.items()])


def repository(collection: ShardedCollection, health: PartitionHealth | None = None) -> MongoAdventureRepository:
    return MongoAdventureRepository(
        {"dnd": {"adventures": collection}}, "adventures", OdmDocumentMapper(AdventureDocument),
        shard_key_of=KEYS.key_value, partition_of=lambda i: zone_partition(KEYS.shard_for(i)), health=health,
        shard_keys=KEYS)


def in_zone(zone: int, count: int) -> list[Adventure]:
    found: list[Adventure] = []
    while len(found) < count:
        sample = StorageCheck.sample(KEYS)
        if KEYS.shard_for(sample.adventure_id) == zone:
            found.append(sample)
    return found


def zone2_down(collection: ShardedCollection, health: PartitionHealth) -> None:
    collection.dead = {1}
    health.record_failure("zone2", "shard unreachable")


# --- адаптер документного сховища ---


def test_the_adapter_and_the_fake_satisfy_the_extended_ports() -> None:
    assert isinstance(repository(ShardedCollection()), AdventureRepository)
    assert isinstance(InMemoryAdventureRepository(), AdventureRepository)
    assert isinstance(FakeQueue(), RelocationSwitch)
    from app.infrastructure.messaging import QueueAdapter

    assert isinstance(QueueAdapter(client=None), RelocationSwitch)


async def test_a_dead_zone_is_written_into_live_zones_with_a_marker() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    zone2_down(collection, health)
    batch = in_zone(1, 40)
    outcome = await repo.add_relocated(batch)
    assert outcome.saved == 40 and not outcome.failed_keys
    assert set(outcome.targets.values()) == {"zone1", "zone3"}  # обидві живі зони, не одна
    for adventure in batch:
        [document] = [d for d in collection.documents.values() if d["_id"] == adventure.adventure_id]
        assert KEYS.zone_of_key(document["shard_key"]) == int(outcome.targets[adventure.adventure_id][-1]) - 1
        assert document["relocated"]["zone"] == "zone2"
        assert document["relocated"]["home_key"] == KEYS.key_value(adventure.adventure_id)


async def test_without_a_live_zone_nothing_is_relocated() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    collection.dead = {0, 1, 2}
    for zone in ("zone1", "zone2", "zone3"):
        health.record_failure(zone, "down")
    batch = in_zone(1, 3)
    outcome = await repo.add_relocated(batch)
    assert outcome.saved == 0 and sorted(outcome.failed_keys) == sorted(a.adventure_id for a in batch)
    assert outcome.partitions == ("zone2",) and not collection.documents


async def test_reads_find_relocated_copies_while_the_home_zone_is_down() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    [before] = in_zone(1, 1)              # записана в зону 2 ще до відмови
    [elsewhere] = in_zone(0, 1)
    await repo.add_many([before, elsewhere])
    zone2_down(collection, health)
    during = in_zone(1, 3)                # записані під час відмови — у живі зони
    await repo.add_relocated(during)

    assert await repo.get(during[0].adventure_id) == during[0]
    ids = [elsewhere.adventure_id, *(a.adventure_id for a in during)]
    assert [a.adventure_id for a in await repo.get_many(ids)] == ids
    with pytest.raises(PartialRead) as partial:
        await repo.get_many([before.adventure_id, *ids])
    assert partial.value.missing_keys == [before.adventure_id]
    assert [a.adventure_id for a in partial.value.found] == ids
    with pytest.raises(StorageUnavailable):
        await repo.get(before.adventure_id)  # записане на шард раніше — лише після його повернення


async def test_after_recovery_a_not_yet_returned_copy_is_still_found() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    zone2_down(collection, health)
    [adventure] = in_zone(1, 1)
    await repo.add_relocated([adventure])
    collection.dead = set()
    health.record_success("zone2")
    assert await repo.get(adventure.adventure_id) == adventure  # удома ще немає — знайдено копію
    assert [a.adventure_id for a in await repo.get_many([adventure.adventure_id])] == [adventure.adventure_id]


async def test_relocated_documents_go_home_and_the_copies_disappear() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    zone2_down(collection, health)
    batch = in_zone(1, 7)
    await repo.add_relocated(batch)
    assert await repo.count_relocated([ZONES[0], ZONES[2]]) == {"zone2": 7}

    collection.dead = set()
    health.record_success("zone2")
    assert await repo.return_relocated(ZONES[1], limit=5) == 5
    assert await repo.return_relocated(ZONES[1], limit=5) == 2
    assert await repo.return_relocated(ZONES[1], limit=5) == 0
    for adventure in batch:
        documents = [d for d in collection.documents.values() if d["_id"] == adventure.adventure_id]
        assert len(documents) == 1
        assert documents[0]["shard_key"] == KEYS.key_value(adventure.adventure_id) and "relocated" not in documents[0]
    assert await repo.count_relocated(ZONES) == {}


async def test_a_copy_stays_until_its_home_write_lands() -> None:
    """Збій домашнього запису лишає документ у живій зоні, а не губить його."""
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    zone2_down(collection, health)
    batch = in_zone(1, 3)
    await repo.add_relocated(batch)
    health.record_success("zone2")   # запобіжник уже пропускає, а шард ще лежить
    with pytest.raises(StorageUnavailable):
        await repo.return_relocated(ZONES[1], limit=10)
    assert await repo.count_relocated([ZONES[0], ZONES[2]]) == {"zone2": 3}


async def test_counting_skips_a_dead_zone_and_deleting_removes_the_copy() -> None:
    collection, health = ShardedCollection(), PartitionHealth()
    repo = repository(collection, health)
    zone2_down(collection, health)
    batch = in_zone(1, 6)
    await repo.add_relocated(batch)
    assert await repo.count_relocated(ZONES) == {"zone2": 6}  # зона 2 не відповіла — пропущена
    with pytest.raises(ConnectionFailure):
        await repo.delete(batch[0].adventure_id)  # удома зона лежить: видалення чесно відмовляє (503)
    collection.dead = set()
    health.record_success("zone2")
    assert await repo.delete(batch[0].adventure_id)  # копію в живій зоні видалено разом із домашнім
    assert await repo.count_relocated(ZONES) == {"zone2": 5}
    assert await repo.delete_keys([a.adventure_id for a in batch[1:3]]) == 2
    assert await repo.count_relocated(ZONES) == {"zone2": 3}


# --- сценарій приймання й процес запису ---


async def test_ingest_relocates_instead_of_deferring_when_asked() -> None:
    from tests.unit.test_write_reliability import adventure as raw_adventure
    from tests.unit.test_write_reliability import handler

    from app.domain.values import DocumentKind

    ingest, parts = handler()
    documents = [raw_adventure(n) for n in range(1, 31)]
    zone_of = {d["adventure_id"]: KEYS.shard_for(d["adventure_id"]) for d in documents}
    failed = [key for key, zone in zone_of.items() if zone == 1]
    adventures = parts["repositories"][DocumentKind.ADVENTURE]
    adventures.failing_zones = {1}

    async def partial(entities):
        raise PartialWrite("зона 2 недоступна", saved=len(entities) - len(failed), failed_keys=failed,
                           partitions=("zone2",))

    adventures.add_many = partial
    report = await ingest.handle(documents, "generated:adventure", relocate=True)
    assert report.deferred == [] and report.relocated == len(failed) and report.saved == len(documents)
    counters = parts["metrics"].counters
    assert counters["ingest.zone.relocated.zone2"] == len(failed)
    assert "ingest.zone.deferred.zone2" not in counters
    assert counters["ingest.zone.saved.zone1"] + counters["ingest.zone.saved.zone3"] == len(documents)
    assert {target for _, target in adventures.relocated.values()} <= {"zone1", "zone3"}

    # без живої зони — відкладений запис, як і без перерозподілу
    adventures.failing_zones = {0, 1, 2}
    report = await ingest.handle(documents, "generated:adventure", relocate=True)
    assert report.relocated == 0 and len(report.deferred) == len(failed) and report.deferred_partitions == ("zone2",)


class _Ingest:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def handle(self, batch, source_name, **options):
        self.calls.append(options)
        return SimpleNamespace(deferred=[], deferred_partitions=())


async def test_worker_relocates_backlog_of_dead_zones_only_when_asked() -> None:
    queue, health = FakeQueue(), PartitionHealth()
    health.record_failure("zone2", "down")
    health.record_failure("primary", "down")
    await queue.defer("documents", [{"kind": "adventure"}], ["zone2"], attempt=1, delay_seconds=600, reason="zone2")
    await queue.defer("documents", [{"kind": "author"}], ["primary"], attempt=1, delay_seconds=600, reason="primary")
    ingest = _Ingest()
    worker = IngestWorker(queue, ingest, deferred=queue, health=health, publisher=queue, relocation=queue,
                          zones=["zone1", "zone2", "zone3", "primary"])
    assert await worker.release_ready() == 0          # без перерозподілу частина чекає свого часу
    queue.relocation = True
    worker._relocating = (False, float("-inf"))
    assert await worker.release_ready() == 1          # частину зони 2 — одразу, у живі зони
    assert [e["partitions"] for e in await queue.deferred("documents")] == [["primary"]]  # нешардоване чекає

    async def run_one() -> None:
        await worker._handle(SimpleNamespace(batch_id="1", attempt=0, documents=[{"kind": "adventure"}]))

    await run_one()
    assert ingest.calls[-1] == {"relocate": True}
    queue.relocation = False
    worker._relocating = (False, float("-inf"))
    await run_one()
    assert ingest.calls[-1] == {}                     # старі сценарії без параметра працюють як раніше


async def test_return_relocated_runs_only_for_zones_that_answer() -> None:
    repo, health, metrics = InMemoryAdventureRepository(), PartitionHealth(), FakeMetricsSink()
    repo.relocated = {"a": ("zone2", "zone1"), "b": ("zone2", "zone3"), "c": ("zone3", "zone1")}
    health.record_failure("zone3", "down")
    returned = ReturnRelocatedHandler(repo, health, ZONES, metrics=metrics)
    assert await returned.handle() == 2
    assert repo.relocated == {"c": ("zone3", "zone1")}
    assert metrics.counters == {"ingest.zone.returned.zone2": 2}
    health.record_success("zone3")
    assert await returned.handle() == 1 and not repo.relocated


async def test_admin_switches_relocation_and_sees_the_backlog(tmp_path) -> None:
    from app.infrastructure.messaging import FileDeferredSpool

    queue = FakeQueue()
    repo = InMemoryAdventureRepository()
    repo.relocated = {"a": ("zone2", "zone1")}
    await queue.defer("documents", [{"kind": "adventure"}] * 3, ["zone2"], attempt=1, delay_seconds=60, reason="z")

    class Archive:  # дії вивантаження тут не потрібні — лише стан
        async def discarded_count(self, topic):
            return 0

    manage = ManageDeferredHandler(Archive(), queue, FileDeferredSpool(tmp_path), limit=150, relocation=queue,
                                   adventures=repo, zones=ZONES)
    with pytest.raises(AccessDenied):
        await manage.relocation(True, USER)
    result = await manage.relocation(True, ADMIN)
    assert queue.relocation and result.action == "relocate" and (result.parts, result.documents) == (1, 3)
    assert result.state.relocation and result.state.relocated == {"zone2": 1}
    result = await manage.relocation(False, ADMIN)
    assert not queue.relocation and result.action == "keep" and not result.state.relocation


# --- відповіді словами, а не кодами ---


TRANSLATOR = ErrorTranslator()


def _no_codes(message: str) -> None:
    assert message and not any(code in message for code in ("503", "500", "Error", "Exception", "Unavailable"))


def test_graph_unavailable_is_503_with_words() -> None:
    status, body = TRANSLATOR.to_response(StorageUnavailable("граф: читання: ServiceUnavailable: ...", ("graph",)))
    assert status == 503 and body["message"].startswith("Графове сховище зараз не відповідає")
    _no_codes(body["message"])


def test_a_raw_driver_disconnect_is_503_not_500() -> None:
    from neo4j.exceptions import ServiceUnavailable

    status, body = TRANSLATOR.to_response(ServiceUnavailable("Couldn't connect to neo4j:7687"))
    assert status == 503 and body["message"].startswith("Графове сховище")
    status, body = TRANSLATOR.to_response(ConnectionFailure("mongos unreachable"))
    assert status == 503 and body["message"].startswith("Документне сховище")


def test_zone_and_other_messages_name_what_is_down_without_details() -> None:
    _, body = TRANSLATOR.to_response(StorageUnavailable("adventures: розділ zone2 недоступний: ...", ("zone2",)))
    assert "шард 2 не відповідає" in body["message"]
    _, body = TRANSLATOR.to_response(StorageUnavailable("users: недоступне", ("postgres",)))
    assert body["message"].startswith("Сховище облікових записів")
    status, body = TRANSLATOR.to_response(ResourceExhausted("пам'ять на межі", retry_after_seconds=10))
    assert status == 503 and "повторіть за 10 с" in body["message"]
    status, body = TRANSLATOR.to_response(RuntimeError("KeyError у рядку 42"))
    assert status == 500 and "42" not in body["message"] and body["detail"] == "KeyError у рядку 42"
    status, body = TRANSLATOR.to_response(EntityNotFound("adventure", "x"))
    assert status == 404 and body["message"] == "Такого запису немає."
    for body in (TRANSLATOR.to_response(StorageUnavailable("x", ("zone1", "zone3")))[1],):
        _no_codes(body["message"])


async def test_graph_reads_translate_driver_failures() -> None:
    from neo4j.exceptions import ServiceUnavailable

    from app.infrastructure.persistence import GraphAdapter

    class DeadDriver:
        async def execute_query(self, *args, **kwargs):
            raise ServiceUnavailable("Couldn't connect to neo4j:7687")

    graph = GraphAdapter(DeadDriver())
    with pytest.raises(StorageUnavailable) as raised:
        await graph.similar_adventures("a")
    assert raised.value.partitions == ("graph",)

    async def broken():
        raise ValueError("помилка запиту")

    with pytest.raises(ValueError):  # помилка самого запиту — не «сховище недоступне»
        await graph._guarded("читання", broken)


def _unresolvable(host: str = "neo4j:7687") -> ValueError:
    """Як драйвер neo4j повідомляє про зупинений контейнер: Docker прибрав ім'я з DNS
    мережі, getaddrinfo — socket.gaierror, драйвер загортає її у ValueError."""
    import socket

    try:
        try:
            raise socket.gaierror(-2, "Name or service not known")
        except socket.gaierror as cause:
            raise ValueError(f"Cannot resolve address {host}") from cause
    except ValueError as error:
        return error


async def test_a_stopped_graph_container_is_unavailable_not_a_query_error() -> None:
    from app.infrastructure.persistence import GraphAdapter

    class NoSuchHostDriver:
        async def execute_query(self, *args, **kwargs):
            raise _unresolvable()

        def session(self, **kwargs):
            raise _unresolvable()

    graph = GraphAdapter(NoSuchHostDriver())
    assert GraphAdapter.is_unavailable(_unresolvable())
    assert not GraphAdapter.is_unavailable(ValueError("помилка запиту"))
    with pytest.raises(StorageUnavailable) as raised:
        await graph.similar_adventures("a")
    assert raised.value.partitions == ("graph",)
    with pytest.raises(StorageUnavailable) as raised:  # запис процесу приймання — так само
        await graph._run_write("adventure", lambda tx: None)
    assert raised.value.partitions == ("graph",)
    status, body = TRANSLATOR.to_response(raised.value)
    assert status == 503 and body["message"].startswith("Графове сховище зараз не відповідає")


def test_an_unresolvable_storage_host_is_503_with_the_storage_named() -> None:
    """Запобіжник на рівні API: якщо адаптер не переклав збій, ValueError з причиною
    socket.gaierror, кинутий усередині бібліотеки сховища, — 503 з назвою сховища."""
    namespace = {"__name__": "neo4j._async_compat.network._util", "_unresolvable": _unresolvable}
    exec("def resolve():\n    raise _unresolvable()\n", namespace)
    try:
        namespace["resolve"]()
    except ValueError as error:
        raised = error
    status, body = TRANSLATOR.to_response(raised)
    assert status == 503 and body["message"].startswith("Графове сховище зараз не відповідає")
    _no_codes(body["message"])
    status, body = TRANSLATOR.to_response(ValueError("ціле число очікувалось"))  # помилка коду — далі 500
    assert status == 500


class DeadGraph(FakeGraphRepository):
    async def adventures_with_monster(self, monster_id, limit=20):
        raise StorageUnavailable("граф: недоступний", ("graph",))

    async def co_authors(self, author_id):
        raise StorageUnavailable("граф: недоступний", ("graph",))


async def test_cards_open_without_graph_links_and_are_not_cached() -> None:
    from app.domain.entities import Monster

    monsters = InMemoryRepository("monster_id", [Monster(monster_id="m", name="Goblin", type="humanoid",
                                                         challenge_rating=0.25, provenance=Provenance(SourceOrigin.CSV))])
    cache = FakeCacheStore()
    card = await GetMonsterCardHandler(monsters, DeadGraph(), cache).handle("m")
    assert card.name == "Goblin" and card.links_unavailable and card.appears_in == []
    assert not cache.store  # без зв'язків картку не кешовано: щойно граф повернеться, вони з'являться

    authors = InMemoryRepository("author_id", [Author(author_id="w", name="Writer", provenance=Provenance(SourceOrigin.CSV))])
    author = await GetAuthorCardHandler(authors, InMemoryAdventureRepository(), DeadGraph(), cache).handle("w")
    assert author.name == "Writer" and author.links_unavailable and author.co_authors == [] and not cache.store


# --- map-reduce: з якого вузла читала зона ---


def test_plan_hosts_come_from_both_explain_shapes() -> None:
    plan = {"shards": {"shard1": {"host": "mongo-shard-1b:27018", "stages": []}}}
    assert MongoAdventureRepository._plan_hosts(plan) == {"shard1": "mongo-shard-1b:27018"}
    single = {"queryPlanner": {"winningPlan": {"shards": [
        {"shardName": "shard2", "serverInfo": {"host": "mongo-shard-2c", "port": 27018}}]}}}
    assert MongoAdventureRepository._plan_hosts(single) == {"shard2": "mongo-shard-2c:27018"}
    assert MongoAdventureRepository._plan_hosts({}) == {}


async def test_niche_report_shows_nodes_and_what_was_written_meanwhile() -> None:
    from app.application.dto import NicheQueryDTO
    from app.application.queries import GetNicheAnalyticsHandler
    from app.domain.services import NicheAggregator
    from app.domain.values import ZonePartial

    metrics = FakeMetricsSink()
    metrics.counters["ingest.saved.adventure"] = 100

    class Repo(InMemoryAdventureRepository):
        async def niche_partial(self, zone, dimension, scope, snapshot=None):
            metrics.counters["ingest.saved.adventure"] += 10  # запис триває, поки зона рахує
            partial = await super().niche_partial(zone, dimension, scope, snapshot)
            return ZonePartial(zone=partial.zone, groups=partial.groups, documents=partial.documents,
                               shard=partial.shard, elapsed_ms=partial.elapsed_ms,
                               host=f"mongo-shard-{zone.index + 1}b:27018")

    handler = GetNicheAnalyticsHandler(Repo(), KEYS, NicheAggregator(), FakeCacheStore(), metrics=metrics)
    report = await handler.handle(NicheQueryDTO(dimension="tag", scope="all", order="count", limit=10))
    assert [zone.host for zone in report.zones] == ["mongo-shard-1b:27018", "mongo-shard-2b:27018", "mongo-shard-3b:27018"]
    assert report.written_during == 30


# --- потік змін: вилучення копії перерозподілу — не видалення пригоди ---


async def test_change_feed_ignores_removal_of_a_copy_that_went_home() -> None:
    from app.infrastructure.persistence.change_feed import MongoChangeFeed

    [adventure] = in_zone(1, 1)
    home = KEYS.key_value(adventure.adventure_id)
    copy_key = KEYS.relocation_keys(home)[0]
    collection = ShardedCollection()
    feed = MongoChangeFeed({"adventures": collection}, "adventures", OdmDocumentMapper(AdventureDocument),
                           shard_key_of=KEYS.key_value)

    class Stream:
        resume_token = None

        def __init__(self, changes):
            self._changes = list(changes)

        async def try_next(self):
            return self._changes.pop(0) if self._changes else None

    stamp = SimpleNamespace(time=1, inc=1)
    removal = {"operationType": "delete", "clusterTime": stamp,
               "documentKey": {"_id": adventure.adventure_id, "shard_key": copy_key}}
    batch = await feed._batch(Stream([removal]), 10, 50)
    assert [key for key, _ in batch.deletes] == [adventure.adventure_id]  # удома немає — справжнє видалення
    collection.documents[(adventure.adventure_id, home)] = {"_id": adventure.adventure_id, "shard_key": home}
    batch = await feed._batch(Stream([removal]), 10, 50)
    assert batch.deletes == ()  # пригода вже вдома — надгробка немає


def test_relocation_route_follows_the_role_matrix(tmp_path) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.infrastructure.messaging import FileDeferredSpool
    from app.presentation.rest import RouteRegistry
    from tests.unit.fakes import user_use_cases

    queue = FakeQueue()

    class Archive:
        async def discarded_count(self, topic):
            return 0

    use_cases, _ = user_use_cases()
    use_cases["manage_deferred"] = ManageDeferredHandler(Archive(), queue, FileDeferredSpool(tmp_path), limit=150,
                                                         relocation=queue)
    registry = RouteRegistry()
    registry.bind(SimpleNamespace(**use_cases, **{name: None for name in (
        "search_adventures", "search_monsters", "search_encounters", "adventure_card", "monster_card",
        "character_card", "author_card", "recommendations", "play_statistics", "niche_analytics", "configure_rate",
        "live_stats", "search_logs", "log_levels", "configure_log_level", "tail_logs")}))
    app = FastAPI()
    registry.register(app)
    client = TestClient(app, raise_server_exceptions=False)
    response = client.post("/api/admin/deferred/relocation", json={"enabled": True})
    assert response.status_code == 401 and response.json()["message"] == "Потрібно увійти."
    token = client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).json()["token"]
    body = client.post("/api/admin/deferred/relocation", json={"enabled": True},
                       headers={"Authorization": f"Bearer {token}"}).json()
    assert body["action"] == "relocate" and body["state"]["relocation"] is True and queue.relocation
