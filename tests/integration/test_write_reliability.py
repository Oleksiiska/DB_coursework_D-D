"""Гарантії запису на справжніх сховищах (п. 4.4): версії, одночасний запис того
самого ключа, зовнішні версії індексу, паралельний запис у граф зі спільними
вузлами, відкладені частини пакетів, спільний журнал процесів і узгоджене
видалення.

    MONGO_URI=mongodb://localhost:27017 SEARCH_URL=http://localhost:9200 GRAPH_URI=bolt://localhost:7687 \\
    CACHE_URL=redis://localhost:6379/15 python -m pytest tests/integration/test_write_reliability.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.domain.services import ShardKeyService
from app.domain.values import DocumentKind, PurgeCriteria
from app.infrastructure.config import Container, Settings
from workers.storage_check import StorageCheck

pytestmark = pytest.mark.integration
KEYS = ShardKeyService()


def _needs(*names: str):
    missing = [n for n in names if n not in os.environ]
    return pytest.mark.skipif(bool(missing), reason=f"потребує {', '.join(missing)}")


@pytest.fixture
async def adventures():
    container = Container(Settings.from_env({**os.environ, "MONGO_DATABASE": "dnd_test"}))
    await container.connect_documents()
    yield container.repository(DocumentKind.ADVENTURE)
    await container.documents_database().client.drop_database("dnd_test")
    await container.shutdown()


def _versioned(version: int, **changes):
    adventure = replace(StorageCheck.sample(KEYS), **changes)
    adventure.provenance = replace(adventure.provenance, version=version)
    return adventure


@_needs("MONGO_URI")
async def test_older_version_is_skipped_and_created_at_kept(adventures) -> None:
    first = _versioned(20, title="v20")
    await adventures.add(first)
    created = (await adventures.get(first.adventure_id)).created_at
    later = datetime.now(timezone.utc) + timedelta(days=1)
    await adventures.add(replace(_versioned(10, title="v10"), adventure_id=first.adventure_id,
                                 shard_key=first.shard_key, created_at=later))
    stored = await adventures.get(first.adventure_id)
    assert stored.title == "v20" and stored.provenance.version == 20
    await adventures.add(replace(_versioned(30, title="v30"), adventure_id=first.adventure_id,
                                 shard_key=first.shard_key, created_at=later))
    stored = await adventures.get(first.adventure_id)
    assert stored.title == "v30" and stored.created_at == created


@_needs("MONGO_URI")
async def test_concurrent_writes_of_one_new_key_keep_the_newest_version(adventures) -> None:
    """Дві вставки того самого нового ключа одночасно: одна програє гонку
    (DuplicateKey), її повтор застосовує правило версій — лишається новіша
    версія, незалежно від того, хто вставив першим."""
    for round_ in range(20):
        key = str(uuid.uuid4())
        older = _versioned(1, adventure_id=key, shard_key=KEYS.key_value(key), title="старіша")
        newer = _versioned(2, adventure_id=key, shard_key=KEYS.key_value(key), title="новіша")
        pair = [adventures.add_many([older]), adventures.add_many([newer])]
        await asyncio.gather(*(pair if round_ % 2 else reversed(pair)))
        assert (await adventures.get(key)).title == "новіша"
    assert await adventures.count() == 20


@_needs("MONGO_URI")
async def test_concurrent_writes_of_different_keys_do_not_interfere(adventures) -> None:
    batches = [[StorageCheck.sample(KEYS) for _ in range(200)] for _ in range(4)]
    saved = await asyncio.gather(*(adventures.add_many(batch) for batch in batches))
    assert saved == [200] * 4 and await adventures.count() == 800


@_needs("SEARCH_URL")
async def test_index_keeps_the_newest_external_version() -> None:
    from elasticsearch import AsyncElasticsearch

    from app.infrastructure.persistence import SearchIndexAdapter

    client = AsyncElasticsearch(os.environ["SEARCH_URL"])
    name = f"adventures_test_{uuid.uuid4().hex[:8]}"
    index = SearchIndexAdapter(client, name, kind="adventures")
    try:
        await index.ensure_index()
        assert await index.index_many([{"id": "a", "_version": 5, "title": "новіша"}]) == 1
        assert await index.index_many([{"id": "a", "_version": 3, "title": "старіша"}]) == 1  # пропуск — не помилка
        assert await index.index_many([{"id": "a", "_version": 5, "title": "новіша"}]) == 1  # повтор тієї самої
        document = await client.get(index=name, id="a")
        assert document["_source"]["title"] == "новіша" and document["_version"] == 5
        assert await index.delete_many(["a", "missing"]) == 1
    finally:
        await client.options(ignore_status=404).indices.delete(index=name)
        await client.close()


@_needs("GRAPH_URI")
async def test_parallel_graph_writes_with_shared_tags_complete() -> None:
    """Чотири паралельні пакети з тими самими тегами й авторами в різному
    порядку: ребра записуються в одному порядку, тож пакети не блокують один
    одного по колу; тимчасова помилка, якщо трапиться, повторюється."""
    from neo4j import AsyncGraphDatabase

    from app.infrastructure.persistence import GraphAdapter
    from tests.unit.fakes import FakeMetricsSink

    driver = AsyncGraphDatabase.driver(os.environ["GRAPH_URI"], auth=None)
    metrics = FakeMetricsSink()
    graph = GraphAdapter(driver, metrics=metrics)
    prefix = uuid.uuid4().hex[:8]
    tags = [f"{prefix}-tag{n}" for n in range(8)]
    authors = [f"{prefix}-author{n}" for n in range(4)]

    def batch(number: int) -> list[dict]:
        rows = []
        for i in range(50):
            order = tags if (number + i) % 2 else list(reversed(tags))
            rows.append({"kind": "adventure", "id": f"{prefix}-adv{number}-{i}", "version": 1, "title": "t",
                         "setting_id": None, "level_min": 1, "level_max": 4, "tags": order[:5],
                         "author_ids": authors[i % 4:] + authors[:i % 4], "monster_ids": [],
                         "prev_adventure_id": None, "next_adventure_id": None})
        return rows

    try:
        await graph.ensure_schema()
        await asyncio.gather(*(graph.merge_nodes_and_edges(batch(n)) for n in range(4)))
        records, _, _ = await driver.execute_query(
            "MATCH (:Adventure)-[r:HAS_TAG]->(t:Tag) WHERE t.name STARTS WITH $p RETURN count(r) AS n", p=prefix)
        assert records[0]["n"] == 4 * 50 * 5
        logging.getLogger("db.neo4j").info("повторів через взаємоблокування: %s",
                                           metrics.counters.get("graph.retries.deadlock", 0))
    finally:
        await driver.execute_query(
            "MATCH (n) WHERE any(k IN ['adventure_id','author_id','name'] WHERE n[k] STARTS WITH $p) DETACH DELETE n",
            p=prefix)
        await driver.close()


@pytest.fixture
async def redis():
    from redis.asyncio import Redis

    client = Redis.from_url(os.environ["CACHE_URL"])
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


@_needs("CACHE_URL")
async def test_deferred_part_returns_to_the_queue_once(redis) -> None:
    from app.infrastructure.messaging import QueueAdapter

    queue = QueueAdapter(redis, "worker-1")
    await queue.defer("documents", [{"kind": "adventure", "title": "A"}], ["zone2"], 1, 0, "zone2 недоступна")
    assert await queue.deferred_depth("documents") == (1, 1)
    entry = (await queue.deferred("documents"))[0]
    assert entry["partitions"] == ["zone2"] and entry["attempt"] == 1 and entry["documents"] == 1
    other = QueueAdapter(redis, "worker-2")
    assert await queue.release("documents", entry["id"]) and not await other.release("documents", entry["id"])
    assert await queue.deferred_depth("documents") == (0, 0) and await queue.queue_depth("documents") == 1
    batch = await queue.consume("documents").__anext__()
    assert batch.attempt == 1 and batch.documents == [{"kind": "adventure", "title": "A"}]


@_needs("CACHE_URL")
async def test_shared_journal_and_levels_on_the_fly(redis) -> None:
    from app.infrastructure.observability import RedisLogHandler, RedisLogJournal

    url = os.environ["CACHE_URL"]
    handler = RedisLogHandler(url, "ingest-worker-test", app_loggers=("db",))
    logger = logging.getLogger("ingest")
    level = logger.level
    logging.getLogger().addHandler(handler)
    try:
        logger.warning("розділ zone2 недоступний")
        handler._flush()
        journal = RedisLogJournal(redis)
        records = await journal.read_backward(None, 10)
        assert records[0].message == "розділ zone2 недоступний" and records[0].process == "ingest-worker-test"
        await journal.set_level("ingest", "DEBUG")
        handler._sync_levels()
        assert logger.level == logging.DEBUG
        assert (await journal.processes())[0]["applied"] == {"ingest": "DEBUG"}
        await journal.set_level("ingest", None)
        handler._sync_levels()
        assert logger.level == level
        tail = await journal.read_forward(records[0].record_id, 10, 100)
        assert tail == []
    finally:
        logging.getLogger().removeHandler(handler)
        logger.setLevel(level)


@_needs("MONGO_URI", "SEARCH_URL", "GRAPH_URI", "CACHE_URL")
async def test_purge_by_tag_removes_the_documents_from_every_store(tmp_path) -> None:
    """Видалення за тегом на тестовій базі й тестових індексах: документ зникає
    з документного сховища, пошукового індексу й графа, а кеш видач очищено."""
    from app.application.dto import PurgeRequestDTO

    suffix = uuid.uuid4().hex[:8]
    settings = Settings.from_env({**os.environ, "MONGO_DATABASE": "dnd_test", "QUALITY_LOG_DIR": str(tmp_path)})
    settings.index_names = {kind: f"{name}_test_{suffix}" for kind, name in settings.index_names.items()}
    container = Container(settings)
    adapters = await container.build_adapters()
    try:
        await container.ensure_storage(adapters)
        tag = f"purge-{suffix}"
        batch = [{"kind": "adventure", "origin": "generated", "adventure_id": str(uuid.uuid4()), "title": f"T{i}",
                  "synopsis": "s", "tags": json.dumps([tag]), "author_ids": json.dumps([f"author-{suffix}"]),
                  "version": 1} for i in range(3)]
        await container.ingest_handler(adapters).handle(batch, "test")
        await adapters.cache.set("search:v1:adventures:test", b"{}", 60)
        handler = container.purge_handler(adapters)
        criteria = PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), tag=tag)
        assert (await handler.handle(PurgeRequestDTO(criteria))).matched == {"adventure": 3}
        report = await handler.handle(PurgeRequestDTO(criteria, execute=True))
        assert report.deleted == {"adventure": 3} and report.remaining == {"adventure": 0}
        assert report.index_deleted == 3 and report.graph_deleted >= 3
        ids = [d["adventure_id"] for d in batch]
        assert await adapters.adventures.get_many(ids) == []
        records, _, _ = await container.graph_driver().execute_query(
            "MATCH (a:Adventure) WHERE a.adventure_id IN $ids RETURN count(a) AS n", ids=ids)
        assert records[0]["n"] == 0
        assert await adapters.cache.get("search:v1:adventures:test") is None
    finally:
        for name in settings.index_names.values():
            await container.search_client().options(ignore_status=404).indices.delete(index=name)
        await container.graph_driver().execute_query(
            "MATCH (n) WHERE n.author_id STARTS WITH $p OR n.name STARTS WITH $t DETACH DELETE n",
            p=f"author-{suffix}", t=f"purge-{suffix}")
        await container.documents_database().client.drop_database("dnd_test")
        await container.shutdown()
