"""Надійність запису (п. 4.4): версії, відкладений запис документів недоступної
зони, повернення відкладених частин, повтор транзакцій графа, зворотний тиск
і діагностика етапів пакета (п. 4.8) — без сховищ."""

from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest

from app.application.commands import IngestDocumentHandler
from app.domain.errors import PartialWrite
from app.domain.services import DocumentValidator, EnvironmentClassifier, ShardKeyService, VocabularyNormalizer
from app.domain.values import DocumentKind
from app.infrastructure.persistence import PartitionHealth
from tests.unit.fakes import (
    FakeDataQualityLog,
    FakeGraphRepository,
    FakeMetricsSink,
    FakeQueue,
    FakeSearchIndex,
    repository_registry,
)
from workers import BackpressurePublisher, stamp_versions
from workers.ingest_worker import IngestWorker

KEYS = ShardKeyService(3)


def handler():
    parts = {
        "repositories": repository_registry(),
        "indexes": {k: FakeSearchIndex() for k in DocumentKind if k.is_indexed},
        "graph": FakeGraphRepository(),
        "metrics": FakeMetricsSink(),
        "quality_log": FakeDataQualityLog(),
    }
    return IngestDocumentHandler(
        **parts, validator=DocumentValidator(), shard_keys=KEYS, classifier=EnvironmentClassifier(),
        vocabulary=VocabularyNormalizer({}),
    ), parts


def adventure(number: int, version: int = 1) -> dict:
    return {"kind": "adventure", "origin": "generated", "adventure_id": f"00000000-0000-4000-8000-{number:012d}",
            "title": f"Adventure {number}", "synopsis": "A test.", "author_ids": json.dumps([f"author-{number}"]),
            "version": version}


# --- діагностика етапів пакета (п. 4.8) ---


async def test_batch_log_line_and_counters_show_each_store(caplog) -> None:
    ingest, parts = handler()
    with caplog.at_level(logging.INFO, logger="ingest"):
        report = await ingest.handle([adventure(1), adventure(2)], "generated:adventure")
    assert set(report.stage_ms) == {"prepare", "write", "mongo", "es", "neo4j", "other"}
    line = next(r.getMessage() for r in caplog.records if r.getMessage().startswith("пакет від"))
    assert "отримано 2, збережено 2, відхилено 0 за" in line
    assert "(підготовка" in line and "mongo" in line and "es" in line and "neo4j" in line
    counters = parts["metrics"].counters
    assert counters["ingest.batch.count"] == 1 and counters["ingest.batch.docs"] == 2
    assert "ingest.batch.ms.total" in counters or report.duration_ms == 0


async def test_store_timings_are_measured_separately() -> None:
    ingest, parts = handler()
    index = parts["indexes"][DocumentKind.ADVENTURE]
    original = index.index_many

    async def slow(documents):
        await asyncio.sleep(0.05)
        return await original(documents)

    index.index_many = slow
    report = await ingest.handle([adventure(1)], "generated:adventure")
    assert report.stage_ms["es"] >= 45
    assert report.stage_ms["write"] >= report.stage_ms["es"] >= report.stage_ms["mongo"]


# --- версії (п. 4.4) ---


def test_publication_stamps_a_version_once() -> None:
    documents = [{"kind": "adventure"}, {"kind": "adventure", "version": 7}]
    stamp_versions(documents)
    first = documents[0]["version"]
    assert abs(first - time.time_ns() // 1000) < 5_000_000 and documents[1]["version"] == 7
    stamp_versions(documents)
    assert documents[0]["version"] == first  # повторна публікація не змінює версії


async def test_version_reaches_every_store() -> None:
    ingest, parts = handler()
    await ingest.handle([adventure(1, version=123)], "generated:adventure")
    stored = await parts["repositories"][DocumentKind.ADVENTURE].get(adventure(1)["adventure_id"])
    assert stored.provenance.version == 123
    assert parts["indexes"][DocumentKind.ADVENTURE].indexed[0]["_version"] == 123
    assert parts["graph"].merged[0]["version"] == 123


# --- відкладений запис документів недоступної зони ---


async def test_unavailable_zone_documents_are_deferred_not_lost() -> None:
    ingest, parts = handler()
    repository = parts["repositories"][DocumentKind.ADVENTURE]
    batch = [adventure(i) for i in range(1, 7)]
    down = {d["adventure_id"] for d in batch if KEYS.shard_for(d["adventure_id"]) == 1}
    assert down and len(down) < len(batch)
    original = repository.add_many

    async def partial(entities):
        healthy = [e for e in entities if e.adventure_id not in down]
        await original(healthy)
        failed = [e.adventure_id for e in entities if e.adventure_id in down]
        raise PartialWrite("adventures: недоступні розділи zone2", len(healthy), failed, ("zone2",))

    repository.add_many = partial
    report = await ingest.handle(batch, "generated:adventure")
    assert report.saved == len(batch) - len(down)
    assert {d["adventure_id"] for d in report.deferred} == down
    assert all(d["kind"] == "adventure" and d["version"] == 1 for d in report.deferred)  # як із черги
    assert report.deferred_partitions == ("zone2",)
    assert parts["metrics"].counters["ingest.deferred.adventure"] == len(down)


async def test_index_failure_still_fails_the_whole_batch() -> None:
    ingest, parts = handler()

    async def broken(_):
        raise ConnectionError("elasticsearch: 503")

    parts["indexes"][DocumentKind.ADVENTURE].index_many = broken
    with pytest.raises(ConnectionError):
        await ingest.handle([adventure(1)], "generated:adventure")


class _Report:
    def __init__(self, deferred=(), partitions=()):
        self.deferred = list(deferred)
        self.deferred_partitions = tuple(partitions)


async def test_worker_defers_then_acknowledges_and_releases_after_recovery() -> None:
    queue = FakeQueue()
    await queue.publish("documents", [adventure(1), adventure(2)])
    health = PartitionHealth()

    class Ingest:
        async def handle(self, batch, source_name):
            return _Report([batch[1]], ("zone2",))

    worker = IngestWorker(queue, Ingest(), deferred=queue, health=health, publisher=queue)
    await worker.run()
    assert queue.acknowledged == ["0"]  # пакет підтверджено: відкладене збережено окремо
    assert len(queue.parked) == 1
    entry = next(iter(queue.parked.values()))
    assert entry["partitions"] == ["zone2"] and entry["attempt"] == 1 and entry["documents"] == [adventure(2)]

    health.record_failure("zone2", "shard2 unreachable")
    assert await worker.release_ready() == 0  # зона недоступна, час перевірки не настав
    entry["due"] = 0
    assert await worker.release_ready() == 0  # час частини настав, але запобіжник ще закритий
    health._outages["zone2"].retry_at = 0
    assert await worker.release_ready() == 1  # перевірка: одна частина на зону
    assert queue.batches[-1] == [adventure(2)]


async def test_confirmed_zone_releases_parked_parts_at_once() -> None:
    queue = FakeQueue()
    for number in range(3):
        await queue.defer("documents", [adventure(number)], ["zone2"], 1, 60, "test")
    worker = IngestWorker(queue, None, deferred=queue, health=PartitionHealth(), publisher=queue)
    assert await worker.release_ready() == 3


async def test_release_respects_room_in_the_queue() -> None:
    queue = FakeQueue()
    for number in range(5):
        await queue.defer("documents", [adventure(number)], ["zone1"], 1, 0, "test")
    queue.depth = 48
    worker = IngestWorker(queue, None, deferred=queue, health=PartitionHealth(), publisher=queue, queue_limit=50)
    assert await worker.release_ready() == 2


async def test_failed_deferral_keeps_the_batch_unacknowledged() -> None:
    queue = FakeQueue()
    await queue.publish("documents", [adventure(1)])

    class Ingest:
        async def handle(self, batch, source_name):
            return _Report(batch, ("zone1",))

    async def broken(*args, **kwargs):
        raise ConnectionError("redis down")

    queue.defer = broken
    worker = IngestWorker(queue, Ingest(), deferred=queue)
    worker.FAILURE_PAUSE_SECONDS = 0
    await worker.run()
    assert queue.acknowledged == []


def test_partition_health_backs_off_and_reports_changes() -> None:
    now = [100.0]
    changes = []
    health = PartitionHealth(on_change=lambda p, s: changes.append((p, s and s["state"])), clock=lambda: now[0])
    health.record_failure("zone2", "timeout")
    assert health.is_blocked("zone2") and changes == [("zone2", "down")]
    now[0] += 5
    assert not health.is_blocked("zone2")  # час перевірки
    health.record_failure("zone2", "timeout")
    assert health.outage("zone2")["retry_in_seconds"] == 10
    for _ in range(10):
        health.record_failure("zone2", "timeout")
    assert health.outage("zone2")["retry_in_seconds"] == 60
    health.record_success("zone2")
    assert not health.is_blocked("zone2") and changes[-1] == ("zone2", None)


# --- зворотний тиск із відкладеними частинами ---


async def test_backpressure_counts_parked_parts(caplog) -> None:
    queue, metrics = FakeQueue(), FakeMetricsSink()
    for number in range(4):
        await queue.defer("documents", [adventure(number)], ["zone2"], 1, 60, "test")
    publisher = BackpressurePublisher(queue, metrics, limit=1, pause_seconds=0.01, log=logging.getLogger("generator"))

    async def drain():
        await asyncio.sleep(0.05)
        queue.parked.clear()

    with caplog.at_level(logging.WARNING, logger="generator"):
        await asyncio.gather(publisher.publish([adventure(9)]), drain())
    assert metrics.counters["queue.backpressure"] >= 1
    assert any("відкладених частин" in r.getMessage() for r in caplog.records)
    assert queue.published[-1]["version"] > 0


# --- граф: глобальний порядок блокувань і повтор після взаємоблокування ---


class _Result:
    def __init__(self, records):
        self._records = records

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for record in self._records:
            yield record


class _Tx:
    def __init__(self, driver):
        self._driver = driver
        self.closed = False

    async def run(self, query, parameters):
        self._driver.statements.append((" ".join(query.split())[:40], parameters))
        if self._driver.failures:
            self._driver.failures -= 1
            from neo4j.exceptions import Neo4jError

            raise Neo4jError._hydrate_neo4j(code="Neo.TransientError.Transaction.DeadlockDetected", message="deadlock")
        if "RETURN row.id AS id" in query:
            return _Result([{"id": row["id"]} for row in parameters["rows"]])
        return _Result([])

    async def commit(self):
        self._driver.commits += 1

    async def close(self):
        self.closed = True


class _Session:
    def __init__(self, driver):
        self._driver = driver

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def begin_transaction(self):
        return _Tx(self._driver)


class _Driver:
    def __init__(self, failures=0):
        self.failures = failures
        self.statements = []
        self.commits = 0

    def session(self, database=None):
        return _Session(self)


def _rows():
    return [
        {"kind": "adventure", "id": "b", "version": 2, "title": "B", "setting_id": None, "level_min": 1, "level_max": 3,
         "author_ids": ["z-author", "a-author"], "tags": ["undead", "horror"], "monster_ids": [], "prev_adventure_id": None,
         "next_adventure_id": None},
        {"kind": "adventure", "id": "a", "version": 2, "title": "A", "setting_id": "s1", "level_min": 1, "level_max": 3,
         "author_ids": ["m-author"], "tags": ["horror"], "monster_ids": ["m1"], "prev_adventure_id": None,
         "next_adventure_id": "b"},
    ]


async def test_graph_edges_are_written_in_one_global_order() -> None:
    from app.infrastructure.persistence import GraphAdapter

    driver = _Driver()
    edges = await GraphAdapter(driver).merge_nodes_and_edges(_rows())
    names = [text for text, _ in driver.statements]
    assert names[0].startswith("UNWIND $rows AS row MERGE (a:Adventure")
    nodes = driver.statements[0][1]["rows"]
    assert [row["id"] for row in nodes] == ["a", "b"]  # рядки впорядковано за ключем
    tags = next(params["pairs"] for text, params in driver.statements[1:] if ":Tag" in text or "HAS_TAG" in text
                or params.get("pairs", [{}])[0].get("k") == "horror")
    assert [(p["k"], p["a"]) for p in tags] == [("horror", "a"), ("horror", "b"), ("undead", "b")]
    # b: 2 автори, 2 теги, 1 пара співавторів; a: автор, тег, монстр, світ, NEXT
    assert driver.commits == 1 and edges == 5 + 5


async def test_deadlock_is_retried_and_counted(caplog) -> None:
    from app.infrastructure.persistence import GraphAdapter

    driver = _Driver(failures=2)
    metrics = FakeMetricsSink()
    adapter = GraphAdapter(driver, metrics=metrics)
    adapter.RETRY_BASE_SECONDS = 0.001
    with caplog.at_level(logging.WARNING, logger="db.neo4j"):
        await adapter.merge_nodes_and_edges(_rows())
    assert driver.commits == 1 and metrics.counters["graph.retries.deadlock"] == 2
    assert sum("взаємоблокування" in r.getMessage() for r in caplog.records) == 2


async def test_exhausted_retries_become_a_storage_failure() -> None:
    from app.infrastructure.persistence import GraphAdapter

    adapter = GraphAdapter(_Driver(failures=99))
    adapter.RETRY_BASE_SECONDS = 0.001
    with pytest.raises(ConnectionError, match="DeadlockDetected"):
        await adapter.merge_nodes_and_edges(_rows())


# --- пошуковий індекс: зовнішня версія ---


async def test_index_uses_external_versions_and_skips_stale(monkeypatch) -> None:
    import elasticsearch.helpers

    from app.infrastructure.persistence import SearchIndexAdapter

    seen = []

    async def fake_bulk(client, actions, chunk_size, raise_on_error):
        seen.extend(actions)
        stale = [{"index": {"_id": a["_id"], "status": 409, "error": {"type": "version_conflict_engine_exception"}}}
                 for a in actions if a.get("version") == 1]
        return len(actions) - len(stale), stale

    monkeypatch.setattr(elasticsearch.helpers, "async_bulk", fake_bulk)
    adapter = SearchIndexAdapter(None, "adventures_idx")
    count = await adapter.index_many([{"id": "a", "_version": 5, "title": "A"}, {"id": "b", "_version": 1, "title": "B"},
                                      {"id": "c", "title": "C"}])
    assert count == 3  # застаріла версія — не помилка
    assert seen[0]["version"] == 5 and seen[0]["version_type"] == "external_gte"
    assert "version" not in seen[2] and "_version" not in seen[0]["_source"]
