"""Спільний журнал і зміна рівнів на льоту (п. 4.10), зріз сховищ і панель
(п. 4.8), неповна видача (п. 4.4) і видалення даних з консолі — без сховищ."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone

import pytest

from app.application.commands import MonitorStorageHandler, PurgeDocumentsHandler
from app.application.dto import LogQueryDTO, PurgeRequestDTO, SearchQueryDTO
from app.application.queries import GetLiveStatsHandler, SearchAdventuresHandler, TailLogsHandler
from app.domain.entities import Adventure
from app.domain.errors import PartialRead, ValidationError
from app.domain.services import QueryNormalizer, ShardKeyService
from app.domain.values import (
    AdventureFilters,
    DocumentKind,
    LogFilter,
    LogRecord,
    Provenance,
    PurgeCriteria,
    SourceOrigin,
)
from app.infrastructure.observability import RedisLogHandler
from tests.unit.fakes import (
    FakeCacheStore,
    FakeGraphRepository,
    FakeLogJournal,
    FakeMetricsSink,
    FakeQueue,
    FakeSearchIndex,
    FakeStorageInspector,
    InMemoryAdventureRepository,
    repository_registry,
)

KEYS = ShardKeyService(3)


# --- спільний журнал процесів ---


class _Pipe:
    def __init__(self, client):
        self._client = client
        self._ops = []

    def xadd(self, key, fields, maxlen=None, approximate=True):
        self._ops.append(fields)

    def execute(self):
        if self._client.down:
            raise ConnectionError("redis down")
        self._client.stream.extend(self._ops)


class _SyncRedis:
    def __init__(self):
        self.stream: list[dict] = []
        self.levels: dict[bytes, bytes] = {}
        self.processes: dict[str, str] = {}
        self.down = False

    def pipeline(self, transaction=False):
        return _Pipe(self)

    def hgetall(self, key):
        return dict(self.levels)

    def hset(self, key, field, value):
        self.processes[field] = value


@pytest.fixture
def stream_handler():
    client = _SyncRedis()
    handler = RedisLogHandler("redis://test", "ingest-worker-a", app_loggers=("db", "crawler"),
                              client_factory=lambda: client)
    logger = logging.getLogger("ingest")
    db = logging.getLogger("db")
    saved = (logging.getLogger().level, logger.level, db.level, logging.getLogger("db.mongo").level)
    logging.getLogger().addHandler(handler)
    yield handler, client
    logging.getLogger().removeHandler(handler)
    logging.getLogger().setLevel(saved[0])
    logger.setLevel(saved[1])
    db.setLevel(saved[2])
    logging.getLogger("db.mongo").setLevel(saved[3])


def test_records_reach_the_shared_stream(stream_handler) -> None:
    handler, client = stream_handler
    logging.getLogger("ingest").warning("пакет %s відкладено", "1-0")
    handler._flush()
    assert client.stream[-1]["l"] == "WARNING" and client.stream[-1]["g"] == "ingest"
    assert client.stream[-1]["p"] == "ingest-worker-a" and client.stream[-1]["m"] == "пакет 1-0 відкладено"


def test_records_wait_while_redis_is_down_and_losses_are_reported(stream_handler) -> None:
    handler, client = stream_handler
    handler.BUFFER = 3
    handler._buffer = type(handler._buffer)(maxlen=3)
    client.down = True
    for number in range(5):
        logging.getLogger("ingest").warning("запис %d", number)
    with pytest.raises(ConnectionError):
        handler._flush()
    client.down = False
    handler._flush()
    messages = [r["m"] for r in client.stream]
    assert messages[0].startswith("журнал: втрачено 2 записів")
    assert messages[1:] == ["запис 2", "запис 3", "запис 4"]


def test_levels_change_on_the_fly_and_return_to_configuration(stream_handler) -> None:
    handler, client = stream_handler
    logging.getLogger("db").setLevel(logging.INFO)
    client.levels = {b"db": b"DEBUG"}
    handler._sync_levels()
    assert logging.getLogger("db.mongo").getEffectiveLevel() == logging.DEBUG
    assert json.loads(client.processes["ingest-worker-a"])["applied"] == {"db": "DEBUG"}
    client.levels = {b"root": b"ERROR", b"ingest": b"DEBUG"}
    handler._sync_levels()
    assert logging.getLogger().level == logging.ERROR and logging.getLogger("db").level == logging.ERROR
    assert logging.getLogger("ingest").level == logging.DEBUG  # окрема підсистема має перевагу
    client.levels = {}
    handler._sync_levels()
    assert logging.getLogger("db").level == logging.INFO  # рівень із конфігурації


def test_clean_stop_marks_the_process_stopped_once(stream_handler) -> None:
    handler, client = stream_handler
    handler._sync_levels()
    assert "stopped" not in json.loads(client.processes["ingest-worker-a"])
    handler.close()
    handler.close()  # atexit і logging.shutdown закривають обробник двічі
    signal = json.loads(client.processes["ingest-worker-a"])
    assert signal["stopped"] is True and signal["started"] <= signal["seen"]


class _AsyncProcesses:
    def __init__(self, entries: dict[str, dict]) -> None:
        self.entries = {name: json.dumps(info) for name, info in entries.items()}

    async def hgetall(self, key):
        return {name.encode(): value.encode() for name, value in self.entries.items()}

    async def hdel(self, key, name):
        self.entries.pop(name, None)


async def test_replaced_instances_are_hidden_and_silent_ones_stay_visible() -> None:
    """Перестворений контейнер — нове ім'я вузла: старий екземпляр, що змовк до
    старту нового, замінено (не показується); змовклий серед живих, які
    стартували раніше, — збій (червоний); штатно зупинений — сірий."""
    import time as clock

    from app.infrastructure.observability.log_stream import RedisLogJournal

    now = clock.time()
    client = _AsyncProcesses({
        "generator-old": {"host": "old", "started": now - 7200, "seen": now - 3600},          # замінений
        "generator-new": {"host": "new", "started": now - 600, "seen": now - 1},
        "ingest-worker-a": {"host": "a", "started": now - 7200, "seen": now - 2},
        "ingest-worker-b": {"host": "b", "started": now - 7200, "seen": now - 300},           # упав серед живих
        "ingest-worker-c": {"host": "c", "started": now - 7200, "seen": now - 900, "stopped": True},
        "csv-loader": {"host": "x", "started": now - 400, "seen": now - 84, "stopped": True},
    })
    processes = {p["process"]: p for p in await RedisLogJournal(client).processes()}
    assert "generator-old" not in processes and "generator-old" not in client.entries
    assert processes["generator-new"]["alive"] and processes["generator-new"]["role"] == "generator"
    assert not processes["ingest-worker-b"]["alive"] and not processes["ingest-worker-b"]["stopped"]
    assert processes["ingest-worker-c"]["stopped"] and processes["ingest-worker-c"]["role"] == "ingest-worker"
    assert processes["csv-loader"]["stopped"] and processes["csv-loader"]["role"] == "csv-loader"


def test_redis_client_records_do_not_feed_back(stream_handler) -> None:
    handler, client = stream_handler
    logging.getLogger("redis.connection").warning("reconnect")
    handler._flush()
    assert not client.stream


def _record(sequence: int, level: str = "INFO", logger: str = "ingest", message: str = "m") -> LogRecord:
    return LogRecord(f"1764500000{sequence:03d}-0", datetime(2026, 11, 30, tzinfo=timezone.utc), level, logger,
                     "ingest-worker-a", message)


def test_log_filter_rules() -> None:
    record = _record(1, "WARNING", "db.mongo", "Розділ zone2 недоступний")
    assert LogFilter("INFO", logger="db", text="ZONE2").matches(record)
    assert not LogFilter("ERROR").matches(record)
    assert not LogFilter(logger="d").matches(record)  # «d» не підсистема «db»
    assert LogFilter(process="ingest").matches(record)
    with pytest.raises(ValueError):
        LogFilter("TRACE")


async def test_tail_starts_at_the_end_and_filters() -> None:
    journal = FakeLogJournal([_record(1), _record(2)])
    tail = TailLogsHandler(journal)
    query = LogQueryDTO(level="WARNING")
    first = await tail.handle(query, None)
    assert first.items == [] and first.cursor == "1764500000002-0"
    journal.records += [_record(3, "INFO"), _record(4, "ERROR", message="збій")]
    second = await tail.handle(query, first.cursor)
    assert [r.message for r in second.items] == ["збій"] and second.cursor == "1764500000004-0"


async def test_search_history_stops_at_since() -> None:
    from app.application.queries import SearchLogsHandler

    old = LogRecord("1-0", datetime(2026, 11, 1, tzinfo=timezone.utc), "ERROR", "ingest", "p", "старе")
    new = LogRecord("2-0", datetime(2026, 11, 30, tzinfo=timezone.utc), "ERROR", "ingest", "p", "нове")
    page = await SearchLogsHandler(FakeLogJournal([old, new])).handle(
        LogQueryDTO(since=datetime(2026, 11, 15, tzinfo=timezone.utc)))
    assert [r.message for r in page.items] == ["нове"] and page.exhausted and page.next_before is None


# --- зріз сховищ і панель ---


SNAPSHOT = {
    "taken_at": "2026-11-30T12:00:00+00:00",
    "mongo": {"data_size": 3 * 2**30, "storage_size": 2**30, "index_size": 2**28, "objects": 1_000_000, "shards": {}},
    "es": {"size": 2 * 2**30, "docs": 900_000, "segments": 40},
    "neo4j": {"nodes": 1_300_000, "relationships": 4_200_000},
    "redis": {"used_memory": 120 * 2**20, "maxmemory": 256 * 2**20},
    "disk": {"total": 250 * 2**30, "used": 100 * 2**30, "free": 150 * 2**30},
}


async def test_storage_snapshot_is_cached_logged_and_grows(caplog) -> None:
    later = json.loads(json.dumps(SNAPSHOT))
    later["mongo"]["objects"] += 60_000
    inspector = FakeStorageInspector([SNAPSHOT, later])
    cache = FakeCacheStore()
    monitor = MonitorStorageHandler(inspector, cache)
    with caplog.at_level(logging.INFO, logger="db"):
        await monitor.handle()
        monitor._previous = (monitor._previous[0] - 60, monitor._previous[1])
        snapshot = await monitor.handle()
    assert snapshot["growth_per_minute"]["mongo_objects"] == 60_000
    assert json.loads(cache.store["stats:storage"])["mongo"]["objects"] == 1_060_000
    assert cache.ttl["stats:storage"] == 120
    line = caplog.records[-1].getMessage()
    assert line.startswith("сховища: MongoDB 1060000 док., дані 3.00 ГіБ") and "сегментів 40" in line


def test_storage_summary_reports_unavailable_store() -> None:
    summary = MonitorStorageHandler.summary({**SNAPSHOT, "es": {"error": "timeout"}})
    assert "Elasticsearch помилка: timeout" in summary and "MongoDB" in summary


async def test_live_stats_show_pipeline_storage_zones_and_deferred() -> None:
    metrics, cache, queue = FakeMetricsSink(), FakeCacheStore(), FakeQueue()
    await queue.defer("documents", [{"kind": "adventure"}] * 3, ["zone2"], 1, 60, "test")
    await cache.set("stats:storage", json.dumps(SNAPSHOT).encode())
    await cache.set("health:partition:zone2", json.dumps({"state": "down", "since": "2026-11-30T12:00:00+00:00"}).encode())

    async def snapshot():
        return {"counters": {}, "rates": {"ingest.batch.count": 2.0, "ingest.batch.ms.total": 1600.0,
                                          "ingest.batch.ms.mongo": 900.0, "ingest.batch.docs": 1000.0},
                "recent_queries": []}

    metrics.snapshot = snapshot
    stats = await GetLiveStatsHandler(metrics, cache, queue, InMemoryAdventureRepository(), deferred=queue,
                                      partitions=["zone1", "zone2", "zone3", "primary"]).handle()
    assert stats.pipeline["total"] == 800 and stats.pipeline["mongo"] == 450 and stats.pipeline["es"] is None
    assert stats.pipeline["documents_per_batch"] == 500
    assert stats.storage["es"]["segments"] == 40
    assert list(stats.partitions) == ["zone2"] and stats.partitions["zone2"]["state"] == "down"
    assert (stats.deferred_batches, stats.deferred_documents) == (1, 3)


async def test_live_stats_keep_last_shard_counts_when_a_shard_is_down() -> None:
    adventures = InMemoryAdventureRepository()
    handler = GetLiveStatsHandler(FakeMetricsSink(), FakeCacheStore(), FakeQueue(), adventures)
    assert (await handler.handle()).shards == {"shard1": 0}
    handler._cache.store.clear()

    calls = []

    async def down():
        calls.append(1)
        raise ConnectionError("shard2 unreachable")

    adventures.count_by_shard = down
    first = await handler.handle()
    second = await handler.handle()
    assert first.shards == {"shard1": 0} and first.shards_stale and second.shards_stale
    assert len(calls) == 1  # наступна спроба — не раніше ніж за 10 с


# --- неповна видача при недоступній зоні ---


def _adventure(number: int, **changes) -> Adventure:
    values = dict(adventure_id=f"00000000-0000-4000-8000-{number:012d}", title=f"A{number}", synopsis="s",
                  provenance=Provenance(SourceOrigin.GENERATED))
    values.update(changes)
    return Adventure(**values)


async def test_search_shows_available_documents_and_does_not_cache_partial_pages() -> None:
    items = [_adventure(i) for i in range(1, 4)]
    repository = InMemoryAdventureRepository(items)

    async def partial(ids):
        raise PartialRead("adventures: недоступні розділи zone2", [items[0], items[2]], [items[1].adventure_id],
                          ("zone2",))

    repository.get_many = partial
    cache = FakeCacheStore()
    handler = SearchAdventuresHandler(index=FakeSearchIndex([i.adventure_id for i in items]), repository=repository,
                                      cache=cache, metrics=FakeMetricsSink(), normalizer=QueryNormalizer())
    result = await handler.handle(SearchQueryDTO(raw_text="cursed", filters=AdventureFilters()))
    assert [card.adventure_id for card in result.items] == [items[0].adventure_id, items[2].adventure_id]
    assert result.unavailable == 1 and result.unavailable_partitions == ["zone2"]
    assert not [k for k in cache.store if k.startswith("search:")]


# --- видалення даних ---


def purge_handler(items: list[Adventure]):
    repositories = repository_registry()
    adventures = InMemoryAdventureRepository(items)
    repositories[DocumentKind.ADVENTURE] = adventures
    indexes = {k: FakeSearchIndex() for k in DocumentKind if k.is_indexed}
    graph, cache, recounted = FakeGraphRepository(), FakeCacheStore(), []

    async def recount(authors, tags, settings):
        recounted.append((set(authors), set(tags), set(settings)))

    handler = PurgeDocumentsHandler(repositories, indexes, graph, cache, FakeQueue(), KEYS, recount=recount)
    return handler, adventures, indexes, graph, cache, recounted


async def test_purge_plan_deletes_nothing() -> None:
    items = [_adventure(i) for i in range(1, 5)]
    handler, adventures, *_ = purge_handler(items)
    plan = await handler.handle(PurgeRequestDTO(PurgeCriteria(kinds=(DocumentKind.ADVENTURE,))))
    assert plan.matched == {"adventure": 4} and not plan.executed and await adventures.count() == 4


async def test_purge_by_origin_and_date_removes_from_every_store_and_recounts() -> None:
    old = datetime(2026, 11, 1, tzinfo=timezone.utc)
    items = [
        _adventure(1, created_at=old, author_ids=["au-1"], tags=["horror"], setting_id="s1"),
        _adventure(2, created_at=old + timedelta(days=30), author_ids=["au-2"]),
        _adventure(3, created_at=old, provenance=Provenance(SourceOrigin.CRAWLER)),
    ]
    handler, adventures, indexes, graph, cache, recounted = purge_handler(items)
    await cache.set("search:v1:adventures:x", b"{}")
    await cache.set("config:generator_rate", b"100")
    criteria = PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), origins=(SourceOrigin.GENERATED,),
                             created_before=old + timedelta(days=1))
    report = await handler.handle(PurgeRequestDTO(criteria, execute=True))
    gone = items[0].adventure_id
    assert report.deleted == {"adventure": 1} and report.remaining == {"adventure": 0}
    assert await adventures.get(gone) is None and await adventures.count() == 2
    assert indexes[DocumentKind.ADVENTURE].deleted == [gone] and ("adventure", gone) in graph.deleted
    assert graph.pruned == ["au-1"] and recounted == [({"au-1"}, {"horror"}, {"s1"})]
    assert "search:v1:adventures:x" not in cache.store and "config:generator_rate" in cache.store


async def test_purge_by_zone_uses_the_shard_key_range() -> None:
    items = [_adventure(i) for i in range(1, 13)]
    for item in items:
        item.shard_key = KEYS.key_value(item.adventure_id)
    handler, adventures, *_ = purge_handler(items)
    in_zone2 = {i.adventure_id for i in items if KEYS.shard_for(i.adventure_id) == 1}
    report = await handler.handle(PurgeRequestDTO(PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), zone=2), execute=True))
    assert report.deleted["adventure"] == len(in_zone2)
    assert all(KEYS.shard_for(i.adventure_id) != 1 for i in adventures._items.values())


async def test_purge_tags_by_name_in_the_graph() -> None:
    from app.domain.entities import Tag

    handler, *_rest = purge_handler([])
    graph = _rest[2]
    tags = handler._erasers[DocumentKind.TAG]
    await tags.add(Tag(tag_id="t1", name="horror", provenance=Provenance(SourceOrigin.CSV)))
    await handler.handle(PurgeRequestDTO(PurgeCriteria(kinds=(DocumentKind.TAG,)), execute=True))
    assert graph.deleted == [("tag", "horror")]


async def test_purge_everything() -> None:
    handler, adventures, indexes, graph, cache, _ = purge_handler([_adventure(1), _adventure(2)])
    await cache.set("queue:documents:deferred:meta", b"x")
    report = await handler.handle(PurgeRequestDTO(PurgeCriteria(everything=True), execute=True))
    assert report.deleted["adventure"] == 2 and await adventures.count() == 0
    assert graph.deleted == [("*", "*")] and report.deferred_deleted == 1


@pytest.mark.parametrize("criteria, reason", [
    (PurgeCriteria(), "--all або хоча б один --kind"),
    (PurgeCriteria(everything=True, kinds=(DocumentKind.TAG,)), "не поєднується"),
    (PurgeCriteria(kinds=(DocumentKind.MONSTER,), tag="horror"), "лише до --kind adventure"),
    (PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), zone=4), "зона від 1 до 3"),
])
async def test_purge_rejects_unclear_criteria(criteria, reason) -> None:
    handler, *_ = purge_handler([])
    with pytest.raises(ValidationError) as raised:
        await handler.handle(PurgeRequestDTO(criteria))
    assert any(reason in r for r in raised.value.reasons)


async def test_purge_command_line_asks_for_confirmation(monkeypatch, capsys) -> None:
    from tools.purge import __main__ as cli

    handler, adventures, *_ = purge_handler([_adventure(1)])

    class _Container:
        def __init__(self, settings):
            pass

        def configure_logging(self, name):
            return None

        async def build_adapters(self):
            return None

        def purge_handler(self, adapters):
            return handler

        async def shutdown(self):
            pass

    monkeypatch.setattr(cli, "Container", _Container)
    assert await cli.main(["--kind", "adventure"], ask=lambda prompt: "ні") == 3
    assert await adventures.count() == 1
    assert await cli.main(["--kind", "adventure"], ask=lambda prompt: "DELETE") == 0
    assert await adventures.count() == 0
    assert "Видалено за" in capsys.readouterr().out
    assert await cli.main(["--kind", "monster", "--zone", "2"], ask=lambda prompt: "") == 2
