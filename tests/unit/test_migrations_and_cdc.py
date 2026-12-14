"""Міграції даних між СУБД, потік змін у стовпцеве сховище, перебудова проекцій
(етапи 16 і 21) — сценарії над сховищами в пам'яті.

Перевіряється те, що має витримати справжня міграція: продовження з місця
зупинки після збою, ідемпотентний повтор пакета, звірка кількостей і вибірки,
пропуск записів, що порушують зовнішній ключ, без хибної «розбіжності»;
потік змін — початкове завантаження з T0, застосування змін і видалень із
версіями, повне перезавантаження після втрати позиції.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

import pytest

from app.application.commands import MigrateDataHandler, RebuildProjectionsHandler, SyncAnalyticsHandler
from app.application.dto import AnalyticsSyncRequestDTO, MigrationRequestDTO, RebuildRequestDTO
from app.domain.entities import Adventure, Like, User
from app.domain.errors import ValidationError
from app.domain.services import NicheAggregator
from app.domain.values import (
    AnalyticsRow,
    AnalyticsSyncState,
    CatalogDimension,
    CatalogScope,
    ChangeBatch,
    DocumentKind,
    MigrationCheckpoint,
    MigrationDataset,
    MigrationPlan,
    MigrationWrite,
    Provenance,
    SourceOrigin,
    StoreKind,
    cluster_position,
    position_time,
)
from tests.unit.fakes import FakeCacheStore, FakeGraphRepository, FakeMetricsSink, FakeSearchIndex, InMemoryAdventureRepository

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _key(dataset: MigrationDataset, item: Any) -> str:
    if dataset is MigrationDataset.USERS:
        return item.user_id
    if dataset is MigrationDataset.LIKES:
        return item.key
    return item.adventure_id


class MemorySource:
    """Джерело міграції: ключі за зростанням, пакетами; `fail_after` — збій
    після стількох пакетів (як обрив з'єднання посеред перенесення)."""

    def __init__(self, data: dict[MigrationDataset, list[Any]], position: int = 0) -> None:
        self.data = {d: {_key(d, item): item for item in items} for d, items in data.items()}
        self.fail_after: int | None = None
        self.served = 0
        self._position = position

    async def count(self, dataset):
        return len(self.data.get(dataset, {}))

    async def batches(self, dataset, after, size) -> AsyncIterator[list[tuple[str, Any]]]:
        keys = sorted(k for k in self.data.get(dataset, {}) if after is None or k > after)
        for start in range(0, len(keys), size):
            if self.fail_after is not None and self.served >= self.fail_after:
                raise ConnectionError("з'єднання з джерелом обірвано")
            self.served += 1
            yield [(k, self.data[dataset][k]) for k in keys[start:start + size]]

    async def fetch(self, dataset, keys):
        return {k: self.data[dataset][k] for k in keys if k in self.data.get(dataset, {})}

    async def sample_keys(self, dataset, size):
        return sorted(self.data.get(dataset, {}))[:size]

    async def position(self):
        return self._position


class MemoryAccountsTarget:
    """Ціль облікових даних: запис за ключем; лайк неіснуючого користувача
    відхиляється, як зовнішній ключ PostgreSQL."""

    def __init__(self) -> None:
        self.data: dict[MigrationDataset, dict[str, Any]] = {d: {} for d in MigrationDataset}
        self.writes = 0

    async def write(self, dataset, items):
        self.writes += 1
        written, skipped = 0, []
        for item in items:
            if dataset is MigrationDataset.LIKES and item.user_id not in self.data[MigrationDataset.USERS]:
                skipped.append(item.key)
                continue
            self.data[dataset][_key(dataset, item)] = item
            written += 1
        reasons = ("лайк користувача, якого немає (зовнішній ключ)",) if skipped else ()
        return MigrationWrite(written=written, skipped=len(skipped), reasons=reasons, skipped_keys=tuple(skipped))

    async def count(self, dataset):
        return len(self.data[dataset])

    async def fetch(self, dataset, keys):
        return {k: self.data[dataset][k] for k in keys if k in self.data[dataset]}

    async def clear(self, dataset):
        cleared = len(self.data[dataset])
        self.data[dataset].clear()
        return cleared


class MemoryLedger:
    def __init__(self) -> None:
        self.points: dict[tuple[MigrationPlan, MigrationDataset], MigrationCheckpoint] = {}
        self.records: list[dict] = []

    async def load(self, plan, dataset):
        point = self.points.get((plan, dataset))
        return None if point is None else replace(point, skipped_keys=list(point.skipped_keys))

    async def save(self, checkpoint):
        self.points[(checkpoint.plan, checkpoint.dataset)] = replace(checkpoint,
                                                                     skipped_keys=list(checkpoint.skipped_keys))

    async def reset(self, plan):
        for key in [k for k in self.points if k[0] is plan]:
            del self.points[key]

    async def record(self, report):
        self.records.insert(0, dict(report))

    async def history(self, limit=20):
        return self.records[:limit]


class MemoryColumnStore:
    """Стовпцеве сховище в пам'яті з правилом ReplacingMergeTree(_version, _deleted):
    з кількох рядків пригоди лишається рядок з більшою версією; надгробок ховає пригоду."""

    def __init__(self) -> None:
        self.rows: dict[str, AnalyticsRow] = {}
        self.state: AnalyticsSyncState | None = None
        self.truncated = 0

    def _put(self, row: AnalyticsRow) -> None:
        current = self.rows.get(row.adventure_id)
        if current is None or row.version >= current.version:
            self.rows[row.adventure_id] = row

    def live(self) -> dict[str, AnalyticsRow]:
        return {k: r for k, r in self.rows.items() if not r.deleted}

    async def write_rows(self, rows):
        for row in rows:
            self._put(row)
        return len(rows)

    async def size(self):
        return len(self.live())

    async def niche(self, dimension, scope):
        raise NotImplementedError

    async def load_state(self):
        return self.state

    async def save_state(self, state):
        self.state = state

    async def truncate(self):
        self.truncated += 1
        self.rows.clear()

    # --- ціль міграції adventures-to-clickhouse ---

    async def write(self, dataset, items):
        await self.write_rows(items)
        return MigrationWrite(written=len(items))

    async def count(self, dataset):
        return await self.size()

    async def fetch(self, dataset, keys):
        live = self.live()
        return {k: live[k] for k in keys if k in live}

    async def clear(self, dataset):
        before = len(self.rows)
        await self.truncate()
        return before


def users(count: int) -> list[User]:
    return [User(user_id=f"u{i:03d}", login=f"player{i}", password_hash="h", created_at=NOW) for i in range(count)]


def likes(count: int, orphan: bool = False) -> list[Like]:
    items = [Like(user_id=f"u{i % 5:03d}", adventure_id=f"a{i:04d}", created_at=NOW) for i in range(count)]
    if orphan:
        items.append(Like(user_id="ghost", adventure_id="a9999", created_at=NOW))
    return items


def accounts_handler(source: MemorySource, target: MemoryAccountsTarget, ledger: MemoryLedger) -> MigrateDataHandler:
    return MigrateDataHandler({StoreKind.MONGO: source}, {StoreKind.POSTGRES: target}, ledger, NicheAggregator(),
                              FakeMetricsSink())


async def test_accounts_migration_copies_every_dataset_and_verifies_counts_and_sample() -> None:
    source = MemorySource({MigrationDataset.USERS: users(12), MigrationDataset.LIKES: likes(40),
                           MigrationDataset.ACTIVITY: []})
    target, ledger = MemoryAccountsTarget(), MemoryLedger()
    report = await accounts_handler(source, target, ledger).handle(
        MigrationRequestDTO(plan="accounts-to-postgres", batch_size=5, sample_size=50))
    assert report.ok, report
    by_dataset = {step.dataset: step for step in report.steps}
    assert by_dataset["users"].copied == 12 and by_dataset["users"].batches == 3
    assert by_dataset["likes"].copied == 40 and by_dataset["likes"].target_count == 40
    assert all(step.verified for step in report.steps)
    assert ledger.records and ledger.records[0]["ok"] is True


async def test_orphan_like_is_skipped_with_a_reason_and_not_counted_as_a_mismatch() -> None:
    """Лайк користувача, якого немає, PostgreSQL не прийме (зовнішній ключ):
    перенесення триває, лайк — серед пропущених з причиною, звірка враховує
    пропуск (джерело = ціль + пропущені), тож звіт чесно зелений."""
    source = MemorySource({MigrationDataset.USERS: users(5), MigrationDataset.LIKES: likes(10, orphan=True),
                           MigrationDataset.ACTIVITY: []})
    report = await accounts_handler(source, MemoryAccountsTarget(), MemoryLedger()).handle(
        MigrationRequestDTO(plan="accounts-to-postgres", sample_size=100))
    step = next(s for s in report.steps if s.dataset == "likes")
    assert (step.copied, step.skipped, step.skipped_keys) == (10, 1, ["ghost:a9999"])
    assert step.source_count == 11 and step.target_count == 10
    assert step.verified and not step.mismatched and report.ok
    assert any("зовнішній ключ" in reason for reason in step.reasons)


async def test_interrupted_migration_resumes_after_the_last_saved_key_without_repeating_finished_sets() -> None:
    source = MemorySource({MigrationDataset.USERS: users(10), MigrationDataset.LIKES: likes(30),
                           MigrationDataset.ACTIVITY: []})
    target, ledger = MemoryAccountsTarget(), MemoryLedger()
    handler = accounts_handler(source, target, ledger)
    source.fail_after = 4  # users: 2 пакети по 5, likes: 2 пакети — і обрив
    with pytest.raises(ConnectionError):
        await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", batch_size=5))
    point = await ledger.load(MigrationPlan.ACCOUNTS_TO_POSTGRES, MigrationDataset.LIKES)
    assert point is not None and not point.finished and point.copied == 10
    assert ledger.records[0]["ok"] is False and "обірвано" in ledger.records[0]["error"]

    source.fail_after, source.served = None, 0
    writes_before = target.writes
    report = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", batch_size=5))
    assert report.ok
    steps = {step.dataset: step for step in report.steps}
    assert steps["users"].copied == 0, "перенесений до перерви набір не повторюється"
    assert steps["likes"].resumed_from == point.last_key and steps["likes"].copied == 20
    assert target.writes - writes_before == 4 and len(target.data[MigrationDataset.LIKES]) == 30


async def test_restart_clears_the_target_and_a_finished_run_starts_a_new_full_pass() -> None:
    source = MemorySource({MigrationDataset.USERS: users(6), MigrationDataset.LIKES: [], MigrationDataset.ACTIVITY: []})
    target, ledger = MemoryAccountsTarget(), MemoryLedger()
    handler = accounts_handler(source, target, ledger)
    await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres"))
    target.data[MigrationDataset.USERS]["stale"] = User(user_id="stale", login="stale", password_hash="h")
    again = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres"))
    assert again.steps[0].copied == 6, "завершений запуск не «продовжується», а повторюється повністю"
    assert not again.steps[0].verified, "зайвий запис у цілі звірка помічає"
    fresh = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", restart=True))
    assert fresh.ok and "stale" not in target.data[MigrationDataset.USERS]


async def test_sample_comparison_finds_a_record_that_differs_field_by_field() -> None:
    source = MemorySource({MigrationDataset.USERS: users(4), MigrationDataset.LIKES: [], MigrationDataset.ACTIVITY: []})
    target, ledger = MemoryAccountsTarget(), MemoryLedger()
    handler = accounts_handler(source, target, ledger)
    await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres"))
    target.data[MigrationDataset.USERS]["u002"] = replace(target.data[MigrationDataset.USERS]["u002"], login="changed")
    report = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", copy=False))
    users_step = report.steps[0]
    assert users_step.mismatched == ["u002"] and not report.ok


def test_migration_request_is_validated() -> None:
    with pytest.raises(ValidationError):
        MigrationRequestDTO(plan="mongo-to-oracle").validate()
    with pytest.raises(ValidationError):
        MigrationRequestDTO(plan="accounts-to-postgres", batch_size=0).validate()


async def test_unconfigured_store_is_reported_instead_of_silently_doing_nothing() -> None:
    handler = MigrateDataHandler({StoreKind.MONGO: MemorySource({})}, {}, MemoryLedger(), NicheAggregator())
    with pytest.raises(RuntimeError, match="postgres"):
        await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres"))


# --------------------------------------------------------------------------
# Потік змін у стовпцеве сховище
# --------------------------------------------------------------------------


def adventure(number: int, tags: tuple[str, ...] = ("horror",), rating: float | None = 4.0) -> Adventure:
    return Adventure(adventure_id=f"adv-{number:04d}", title=f"A{number}", synopsis="s", tags=tags,
                     rating_avg=rating, ratings_count=1 if rating else 0,
                     provenance=Provenance(SourceOrigin.GENERATED), created_at=NOW)


class ScriptedFeed:
    """Потік змін за сценарієм: позиція кластера й заздалегідь задані пакети."""

    def __init__(self, position: int, batches: list[ChangeBatch]) -> None:
        self._position = position
        self.batches = list(batches)
        self.calls: list[tuple[str | None, int | None]] = []

    async def position(self):
        return self._position

    async def changes(self, token, start_at, batch_size, max_wait_ms) -> AsyncIterator[ChangeBatch]:
        self.calls.append((token, start_at))
        for batch in self.batches:
            yield batch


def sync_handler(catalog: list[Adventure], feed: ScriptedFeed, store: MemoryColumnStore,
                 cache: FakeCacheStore | None = None) -> SyncAnalyticsHandler:
    source = MemorySource({MigrationDataset.ADVENTURES: catalog}, position=feed._position)
    migrate = MigrateDataHandler({StoreKind.MONGO: source}, {StoreKind.CLICKHOUSE: store}, MemoryLedger(),
                                 NicheAggregator(), FakeMetricsSink())
    return SyncAnalyticsHandler(feed, store, migrate, NicheAggregator(), FakeMetricsSink(), cache or FakeCacheStore())


async def test_backfill_loads_the_catalog_with_version_t0_then_streams_changes_and_deletes() -> None:
    t0 = cluster_position(1_765_000_000, 1)
    catalog = [adventure(i) for i in range(1, 6)]
    changed = replace(catalog[0], tags=("dungeon",))
    later = cluster_position(1_765_000_010, 1)
    feed = ScriptedFeed(t0, [
        ChangeBatch(upserts=((changed, later), (adventure(9), later)), deletes=(("adv-0002", later),),
                    token="tok-1", position=later),
        ChangeBatch(token="tok-1", position=later),  # порожній: змін немає — «наздогнав»
    ])
    store, cache = MemoryColumnStore(), FakeCacheStore()
    report = await sync_handler(catalog, feed, store, cache).handle(AnalyticsSyncRequestDTO(max_batches=2))

    assert report.backfilled == 5 and report.events == 3 and report.batches == 2
    assert feed.calls == [(None, t0)], "потік починається від T0, зафіксованої до завантаження"
    live = store.live()
    assert sorted(live) == ["adv-0001", "adv-0003", "adv-0004", "adv-0005", "adv-0009"]
    assert live["adv-0001"].tag_keys == ("dungeon",) and live["adv-0001"].version == later
    assert live["adv-0003"].version == t0
    assert store.state.phase == "stream" and store.state.token == "tok-1" and store.state.events == 3
    status = __import__("json").loads(await cache.get("analytics:sync"))
    assert status["phase"] == "stream" and status["caught_up"] is True and status["lag_seconds"] == 0


async def test_restarted_process_resumes_from_the_saved_token_without_reloading() -> None:
    t0 = cluster_position(1_765_000_000, 1)
    store = MemoryColumnStore()
    store.state = AnalyticsSyncState(phase="stream", token="tok-7", position=t0)
    store.rows["adv-0001"] = NicheAggregator.analytics_row(adventure(1), t0)
    feed = ScriptedFeed(t0, [ChangeBatch(upserts=((adventure(2), t0 + 5),), token="tok-8", position=t0 + 5)])
    report = await sync_handler([adventure(1)], feed, store).handle(AnalyticsSyncRequestDTO(max_batches=1))
    assert report.backfilled == 0 and store.truncated == 0
    assert feed.calls == [("tok-7", None)]
    assert sorted(store.live()) == ["adv-0001", "adv-0002"] and store.state.token == "tok-8"


async def test_older_change_never_overwrites_a_newer_row_so_redelivery_is_harmless() -> None:
    """Доставка щонайменше раз: після перезапуску з токена пакет може прийти
    вдруге, а зміна з потоку може бути старшою за рядок завантаження."""
    t0 = cluster_position(1_765_000_000, 1)
    store = MemoryColumnStore()
    store.state = AnalyticsSyncState(phase="stream", token="tok", position=t0)
    newer = replace(adventure(1), tags=("newer",))
    older = replace(adventure(1), tags=("older",))
    feed = ScriptedFeed(t0, [ChangeBatch(upserts=((newer, t0 + 10),), token="a", position=t0 + 10),
                             ChangeBatch(upserts=((older, t0 + 3),), token="b", position=t0 + 10),
                             ChangeBatch(upserts=((newer, t0 + 10),), token="b", position=t0 + 10)])
    await sync_handler([], feed, store).handle(AnalyticsSyncRequestDTO(max_batches=3))
    assert store.live()["adv-0001"].tag_keys == ("newer",)


async def test_lost_history_switches_back_to_a_full_reload() -> None:
    t0 = cluster_position(1_765_000_000, 1)
    store = MemoryColumnStore()
    store.state = AnalyticsSyncState(phase="stream", token="expired", position=t0)
    feed = ScriptedFeed(t0, [ChangeBatch(history_lost=True)])
    report = await sync_handler([adventure(1)], feed, store).handle(AnalyticsSyncRequestDTO())
    assert report.history_lost and store.state.phase == "backfill" and store.state.position == 0

    # пригоду видалили, поки потоку змін не було: після перезавантаження її не лишається
    store.rows["adv-0007"] = NicheAggregator.analytics_row(adventure(7), t0)
    feed.batches = []
    reloaded = await sync_handler([adventure(1), adventure(2)], feed, store).handle(AnalyticsSyncRequestDTO())
    assert reloaded.backfilled == 2 and store.truncated >= 1 and sorted(store.live()) == ["adv-0001", "adv-0002"]


def test_columnar_rows_give_the_same_niches_as_the_document_reference() -> None:
    """Рядок стовпцевого сховища несе вже обчислені групи й внесок пригоди,
    тож групування рядків дає той самий агрегат, що й еталон map на документах."""
    aggregator = NicheAggregator()
    catalog = [adventure(1, ("horror", "dungeon"), 4.5), adventure(2, ("horror",), None), adventure(3, (), 2.0)]
    rows = [aggregator.analytics_row(a, 1) for a in catalog] + [AnalyticsRow(adventure_id="gone", version=2, deleted=True)]
    for dimension in CatalogDimension:
        expected = aggregator.map(catalog, dimension, CatalogScope.ALL)
        actual = aggregator.map_rows(rows, dimension, CatalogScope.ALL)
        assert actual == expected, dimension


def test_cluster_position_orders_like_the_oplog_and_converts_back_to_time() -> None:
    first, second = cluster_position(1_765_000_000, 7), cluster_position(1_765_000_001, 1)
    assert first < second < cluster_position(1_765_000_001, 2)
    assert position_time(second) == datetime.fromtimestamp(1_765_000_001, timezone.utc)
    assert position_time(0) is None


# --------------------------------------------------------------------------
# Перебудова проекцій
# --------------------------------------------------------------------------


async def test_rebuild_reprojects_every_stored_document_into_the_index_and_the_graph() -> None:
    catalog = [adventure(i) for i in range(1, 8)]
    repository = InMemoryAdventureRepository(catalog)
    index, graph = FakeSearchIndex(), FakeGraphRepository()
    handler = RebuildProjectionsHandler({DocumentKind.ADVENTURE: repository}, {DocumentKind.ADVENTURE: repository},
                                        {DocumentKind.ADVENTURE: index}, graph)
    report = await handler.handle(RebuildRequestDTO(batch_size=3))
    assert report.ok and [s.kind for s in report.steps] == ["adventure"]
    step = report.steps[0]
    assert step.documents == 7 and step.indexed == 7 and step.graph_items == 7
    assert sorted(d["id"] for d in index.indexed) == sorted(a.adventure_id for a in catalog)

    again = await handler.handle(RebuildRequestDTO(targets=["index"]))
    assert again.steps[0].indexed == 7 and again.steps[0].graph_items == 0, "лише обрана ціль"


async def test_rebuild_reports_a_failed_kind_and_continues_with_the_rest() -> None:
    repository = InMemoryAdventureRepository([adventure(1)])

    class BrokenIndex(FakeSearchIndex):
        async def index_many(self, documents: Sequence[dict]) -> int:
            raise ConnectionError("elasticsearch недоступний")

    handler = RebuildProjectionsHandler({DocumentKind.ADVENTURE: repository}, {DocumentKind.ADVENTURE: repository},
                                        {DocumentKind.ADVENTURE: BrokenIndex()}, FakeGraphRepository())
    report = await handler.handle(RebuildRequestDTO())
    assert not report.ok and "недоступний" in report.steps[0].error


def test_rebuild_request_is_validated() -> None:
    with pytest.raises(ValidationError):
        RebuildRequestDTO(targets=["clickhouse"]).validate()
    with pytest.raises(ValidationError):
        RebuildRequestDTO(kinds=["spaceship"]).validate()


# --------------------------------------------------------------------------
# Процес migrate: що є умовою запуску системи
# --------------------------------------------------------------------------


class ScriptedSchema:
    def __init__(self, errors: dict[str, str]) -> None:
        self.errors = errors

    async def handle(self):
        from app.application.dto import SchemaStatusDTO, SchemaStoreDTO

        return SchemaStatusDTO(stores=[SchemaStoreDTO(store=name, error=self.errors.get(name))
                                       for name in ("mongo", "postgres", "clickhouse")])

    async def status(self):
        return await self.handle()


async def test_only_the_document_store_schema_is_a_condition_of_system_start() -> None:
    from workers.migrate_worker import MigrateWorker

    source = MemorySource({MigrationDataset.USERS: users(3), MigrationDataset.LIKES: [], MigrationDataset.ACTIVITY: []})
    target = MemoryAccountsTarget()
    data = accounts_handler(source, target, MemoryLedger())
    assert not await MigrateWorker(ScriptedSchema({"mongo": "недоступний"}), data, True, source, target).run()
    assert await MigrateWorker(ScriptedSchema({"postgres": "недоступний", "clickhouse": "недоступний"}), data, True,
                               source, target).run(), "без PostgreSQL і ClickHouse система запускається"
    assert target.writes == 0, "облікові дані не переносяться в недоступне сховище"
    assert await MigrateWorker(ScriptedSchema({"clickhouse": "недоступний"}), data, True, source, target).run()
    assert len(target.data[MigrationDataset.USERS]) == 3, "перша міграція облікових даних"
    writes = target.writes
    assert await MigrateWorker(ScriptedSchema({}), data, True, source, target).run()
    assert target.writes == writes, "повторний запуск нічого не переносить: користувачі вже в PostgreSQL"
