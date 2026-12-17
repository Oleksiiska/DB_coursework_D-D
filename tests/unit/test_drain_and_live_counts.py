"""Коректна зупинка процесів (SIGTERM дописує поточну роботу), живі лічильники
шардів під час відмови одного з них, запис за зонами й фільтр тривалості «від»
— без сховищ."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone

import pytest

from app.application.dto import SearchQueryDTO
from app.application.queries import GetLiveStatsHandler, GetSystemStateHandler
from app.domain.entities import Adventure
from app.domain.errors import PartialWrite
from app.domain.services import ShardKeyService
from app.domain.values import AdventureFilters, Page, Provenance, QueuedBatch, SortOrder, SourceOrigin
from tests.unit.fakes import FakeCacheStore, FakeMetricsSink, FakeQueue, InMemoryAdventureRepository
from workers.ingest_worker import IngestWorker
from workers.launcher import until_stopped

KEYS = ShardKeyService(3)


# --- процес запису: дописати поточний пакет і вийти ---


class EndlessQueue(FakeQueue):
    """Черга, що після наявних пакетів чекає нових, як XREADGROUP з BLOCK."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = asyncio.Event()

    async def consume(self, topic: str, batch_size: int = 500):
        for number, batch in enumerate(self.batches):
            yield QueuedBatch(batch_id=str(number), documents=batch)
        self.waiting.set()
        await asyncio.Event().wait()  # нових пакетів немає


async def test_stop_while_waiting_for_the_queue_exits_at_once() -> None:
    queue = EndlessQueue()

    class Ingest:
        async def handle(self, batch, source_name):
            return None

    worker = IngestWorker(queue, Ingest())
    task = asyncio.create_task(worker.run())
    await asyncio.wait_for(queue.waiting.wait(), 1)
    await worker.stop()
    await asyncio.wait_for(task, 1)  # не чекає наступного пакета


async def test_stop_during_a_batch_finishes_and_acknowledges_it() -> None:
    queue = EndlessQueue()
    await queue.publish("documents", [{"n": 1}])
    await queue.publish("documents", [{"n": 2}])
    started, release = asyncio.Event(), asyncio.Event()

    class SlowIngest:
        def __init__(self) -> None:
            self.handled: list[int] = []

        async def handle(self, batch, source_name):
            started.set()
            await release.wait()
            self.handled.append(batch[0]["n"])

    ingest = SlowIngest()
    worker = IngestWorker(queue, ingest)
    task = asyncio.create_task(worker.run())
    await asyncio.wait_for(started.wait(), 1)
    assert worker.current_batch == "0"
    await worker.stop()
    release.set()
    await asyncio.wait_for(task, 1)
    assert ingest.handled == [1] and queue.acknowledged == ["0"]  # другий пакет лишився в черзі


async def test_until_stopped_waits_for_the_drain_or_cancels_after_grace(caplog) -> None:
    class Worker:
        def __init__(self, finish: bool) -> None:
            self.finish = finish
            self.stopped = asyncio.Event()

        async def run(self) -> None:
            await self.stopped.wait()
            if not self.finish:
                await asyncio.Event().wait()  # пакет «завис»

        async def stop(self) -> None:
            self.stopped.set()

    for finish, message in ((True, "поточну роботу дописано"), (False, "не дописав поточну роботу")):
        worker, stopping = Worker(finish), asyncio.Event()
        work = asyncio.create_task(worker.run())
        stopping.set()
        with caplog.at_level(logging.INFO, logger="launcher"):
            assert await until_stopped("ingest", worker, work, stopping, grace_seconds=0.2) is None
        assert work.done() and message in caplog.text

    class Plain:
        async def run(self) -> str:
            await asyncio.Event().wait()

    stopping = asyncio.Event()
    work = asyncio.create_task(Plain().run())
    stopping.set()
    await until_stopped("csv", Plain(), work, stopping, grace_seconds=5)
    assert work.cancelled()


async def test_until_stopped_returns_the_result_of_work_that_ended_itself() -> None:
    class Done:
        async def run(self) -> bool:
            return False

    work = asyncio.create_task(Done().run())
    assert await until_stopped("storage-check", Done(), work, asyncio.Event(), grace_seconds=1) is False


# --- живі шарди під час відмови одного ---


def adventure(number: int) -> Adventure:
    adventure_id = f"00000000-0000-4000-8000-{number:012d}"
    return Adventure(adventure_id=adventure_id, title="t", synopsis="s", provenance=Provenance(SourceOrigin.GENERATED),
                     shard_key=KEYS.key_value(adventure_id))


class ShardDown(InMemoryAdventureRepository):
    """Шард зони 2 вимкнено: $collStats (на всі шарди) відмовляє, запит у зону 2 — теж."""

    def __init__(self, items) -> None:
        super().__init__(items, failing_zones={1})
        self.zone_calls: list[list[int]] = []

    async def count_by_shard(self):
        raise ConnectionError("adventures.count_by_shard: шард недоступний")

    async def count_by_zone(self, zones):
        self.zone_calls.append([zone.index for zone in zones])
        return await super().count_by_zone(zones)


async def test_live_shards_are_counted_by_zone_while_one_shard_is_down() -> None:
    items = [adventure(n) for n in range(60)]
    repository, cache = ShardDown(items), FakeCacheStore()
    handler = GetLiveStatsHandler(FakeMetricsSink(), cache, FakeQueue(), repository, zones=KEYS.zones(),
                                  partitions=["zone1", "zone2", "zone3", "primary"])
    handler._last_shards = {"shard1": 10, "shard2": 11, "shard3": 12}
    await cache.set("health:partition:zone2", json.dumps({"state": "down", "since": "2026-12-17T10:00:00+00:00"}).encode())
    stats = await handler.handle()
    expected = {zone.index: sum(1 for a in items if repository._in_zone(a, zone)) for zone in KEYS.zones()}
    assert stats.shards == {"shard1": expected[0], "shard2": 11, "shard3": expected[2]}
    assert stats.shards_source == "zones" and stats.shards_unavailable == ["shard2"] and stats.shards_stale
    assert repository.zone_calls == [[0, 2]]  # недоступну зону не опитано — без очікування тайм-ауту
    assert stats.adventures_total == expected[0] + 11 + expected[2]
    assert cache.ttl["stats:adventures_by_zone"] == 3
    await handler.handle()
    assert repository.zone_calls == [[0, 2]]  # другий зріз — з кешу на 3 с


async def test_without_any_earlier_count_rows_are_named_by_zone() -> None:
    repository = ShardDown([adventure(n) for n in range(9)])
    handler = GetLiveStatsHandler(FakeMetricsSink(), FakeCacheStore(), FakeQueue(), repository, zones=KEYS.zones())
    stats = await handler.handle()
    assert list(stats.shards) == ["зона 1", "зона 2", "зона 3"] and stats.shards_unavailable == ["зона 2"]


async def test_live_stats_carry_the_deferred_limit() -> None:
    stats = await GetLiveStatsHandler(FakeMetricsSink(), FakeCacheStore(), FakeQueue(), InMemoryAdventureRepository(),
                                      queue_limit=40).handle()
    assert stats.deferred_limit == 120 and stats.shards_source == "collstats" and not stats.shards_stale


def test_system_state_names_the_overflow_and_the_admin_actions() -> None:
    from app.application.dto import SystemStateDTO

    handler = GetSystemStateHandler(None, FakeCacheStore(), None, None, None, KEYS,
                                    settings={"deferred_limit": 150})
    state = SystemStateDTO(taken_at=datetime.now(timezone.utc), status="degraded",
                           queue={"deferred_parts": 151, "deferred_documents": 25000})
    [problem] = [p for p in handler._problems(state) if "відклад" in p]
    assert "переповнена" in problem and "вивантажити на диск" in problem and "очистити" in problem
    state.queue["deferred_parts"] = 20
    [problem] = [p for p in handler._problems(state) if "відклад" in p]
    assert problem == "відкладено документів недоступних зон: 25000"


# --- запис за зонами ---


async def test_ingest_counts_saved_and_deferred_documents_by_zone() -> None:
    from tests.unit.test_write_reliability import adventure as raw_adventure
    from tests.unit.test_write_reliability import handler

    from app.domain.values import DocumentKind

    ingest, parts = handler()
    documents = [raw_adventure(n) for n in range(1, 31)]
    zone_of = {d["adventure_id"]: KEYS.shard_for(d["adventure_id"]) for d in documents}
    failed = [key for key, zone in zone_of.items() if zone == 1]
    adventures = parts["repositories"][DocumentKind.ADVENTURE]

    async def partial(entities):
        raise PartialWrite("зона 2 недоступна", saved=len(entities) - len(failed), failed_keys=failed,
                           partitions=("zone2",))

    adventures.add_many = partial
    await ingest.handle(documents, "generated:adventure")
    counters = parts["metrics"].counters
    for zone in range(3):
        expected = sum(1 for z in zone_of.values() if z == zone)
        key = f"ingest.zone.{'deferred' if zone == 1 else 'saved'}.zone{zone + 1}"
        assert counters.get(key) == expected
    assert "ingest.zone.saved.zone2" not in counters


# --- тривалість «від» і порядок «довші спершу» ---


def test_duration_from_filter_parses_and_matches() -> None:
    query = SearchQueryDTO.from_request({"kind": "adventures", "min_duration_hours": "4", "sort": "duration_desc"})
    assert query.filters.min_duration_hours == 4.0 and query.sort is SortOrder.DURATION_DESC
    short = Adventure(adventure_id="a", title="t", synopsis="s", provenance=Provenance(SourceOrigin.CSV), duration_hours=3)
    long = Adventure(adventure_id="b", title="t", synopsis="s", provenance=Provenance(SourceOrigin.CSV), duration_hours=6)
    unknown = Adventure(adventure_id="c", title="t", synopsis="s", provenance=Provenance(SourceOrigin.CSV))
    spec = AdventureFilters(min_duration_hours=4, max_duration_hours=8)
    assert [a.adventure_id for a in (short, long, unknown) if a.matches(spec)] == ["b"]
    assert AdventureFilters(min_duration_hours=4).cache_fragment() != AdventureFilters(min_duration_hours=8).cache_fragment()


def test_search_body_bounds_duration_both_ways_and_sorts_longest_first() -> None:
    from app.infrastructure.persistence.search_adapter import SearchIndexAdapter

    adapter = SearchIndexAdapter(None, "adventures_idx")
    body = adapter.build_query("", AdventureFilters(min_duration_hours=4, max_duration_hours=8), Page(),
                               SortOrder.DURATION_DESC)
    assert {"range": {"duration_hours": {"gte": 4, "lte": 8}}} in body["query"]["bool"]["filter"]
    assert body["sort"][0] == {"duration_hours": {"order": "desc", "missing": "_last"}}
    encounters = SearchIndexAdapter(None, "encounters_idx").build_query("", None, Page(), SortOrder.DURATION_DESC)
    assert encounters["sort"][0] == {"duration_seconds": {"order": "desc", "missing": "_last"}}


def test_mongo_query_bounds_duration_both_ways() -> None:
    from app.infrastructure.persistence.mongo_repository import MongoAdventureRepository

    query = MongoAdventureRepository._build_query(None, AdventureFilters(min_duration_hours=2, max_duration_hours=4))
    assert query["duration_hours"] == {"$gte": 2, "$lte": 4}
    assert MongoAdventureRepository._build_query(None, AdventureFilters(max_duration_hours=4))["duration_hours"] == \
        {"$lte": 4}
