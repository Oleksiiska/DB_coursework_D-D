"""Реляційне й стовпцеве сховища на справжніх серверах (етапи 16 і 21):
міграції схем, обмеження PostgreSQL під одночасними запитами, транзакційні
відгуки, перенесення облікових даних з MongoDB зі звіркою й продовженням,
запит аналітики ніш у ClickHouse проти еталона домену.

Тести працюють лише з окремими базами: PostgreSQL — база з POSTGRES_URL, назва
якої має закінчуватися на _test (dnd_test у контейнері tests), ClickHouse —
CLICKHOUSE_DATABASE=analytics_test, MongoDB — dnd_test_migrate.

    POSTGRES_URL=postgresql://dnd:dnd@localhost:5432/dnd_test \\
    CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_DATABASE=analytics_test \\
    MONGO_URI=mongodb://localhost:27017 CACHE_URL=redis://localhost:6379/15 \\
    python -m pytest tests/integration/test_postgres_clickhouse.py
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

from app.domain.entities import Adventure, Like, User, UserReview
from app.domain.services import NicheAggregator
from app.domain.values import (
    ActivityDelta,
    AnalyticsRow,
    AnalyticsSyncState,
    CatalogDimension,
    CatalogScope,
    LevelRange,
    Provenance,
    SourceOrigin,
)

pytestmark = pytest.mark.integration
MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"
NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _needs(*names: str):
    missing = [n for n in names if not os.environ.get(n)]
    return pytest.mark.skipif(bool(missing), reason=f"потребує {', '.join(missing)}")


async def _connect(url: str, database: str):
    import asyncpg

    from app.infrastructure.persistence.postgres_repositories import parse_postgres_url

    parsed = parse_postgres_url(url)
    hosts = [h.rsplit(":", 1) for h in parsed["hosts"]]
    return await asyncpg.connect(host=[h for h, _ in hosts], port=[int(p) for _, p in hosts], user=parsed["user"],
                                 password=parsed["password"] or None, database=database,
                                 target_session_attrs="read-write", timeout=10)


@pytest.fixture
async def pg_url():
    """Порожня тестова база PostgreSQL: створюється, якщо її немає, і очищується
    перед кожним тестом. Базу системи (без суфікса _test) тест не чіпає."""
    from app.infrastructure.persistence.postgres_repositories import parse_postgres_url

    url = os.environ["POSTGRES_URL"]
    database = parse_postgres_url(url)["database"]
    assert database.endswith("_test"), f"тести PostgreSQL працюють лише з базою *_test, а не {database!r}"
    admin = await _connect(url, "postgres")
    try:
        if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", database):
            await admin.execute(f'CREATE DATABASE "{database}"')
    finally:
        await admin.close()
    connection = await _connect(url, database)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()
    yield url


@pytest.fixture
async def accounts(pg_url):
    from app.infrastructure.persistence import (
        PostgresActivityRepository,
        PostgresEngines,
        PostgresLikeRepository,
        PostgresSchemaMigrator,
        PostgresUserRepository,
    )

    await PostgresSchemaMigrator(pg_url, MIGRATIONS / "postgres").apply()
    engines = PostgresEngines(pg_url)
    yield SimpleRepos(PostgresUserRepository(engines), PostgresLikeRepository(engines),
                      PostgresActivityRepository(engines, shard_key_of=lambda key: key[:4]), engines)
    await engines.dispose()


class SimpleRepos:
    def __init__(self, users, likes, activity, engines) -> None:
        self.users, self.likes, self.activity, self.engines = users, likes, activity, engines


# --------------------------------------------------------------------------
# PostgreSQL
# --------------------------------------------------------------------------


@_needs("POSTGRES_URL")
async def test_schema_migrations_apply_once_record_checksums_and_refuse_edited_files(pg_url, tmp_path) -> None:
    from app.infrastructure.persistence import PostgresSchemaMigrator
    from app.infrastructure.persistence.schema_migrations import SchemaMigrationError

    migrator = PostgresSchemaMigrator(pg_url, MIGRATIONS / "postgres")
    assert [v.version for v in await migrator.pending()] == [1]
    applied = await migrator.apply()
    assert [(v.version, v.name) for v in applied] == [(1, "accounts")]
    assert await migrator.apply() == [] and await migrator.pending() == []
    assert [v.checksum for v in await migrator.applied()] == [applied[0].checksum]

    edited = tmp_path / "postgres"
    edited.mkdir()
    text = (MIGRATIONS / "postgres" / "0001_accounts.sql").read_text(encoding="utf-8")
    (edited / "0001_accounts.sql").write_text(text + "\n-- змінено після застосування\nSELECT 1;\n", encoding="utf-8")
    with pytest.raises(SchemaMigrationError):
        await PostgresSchemaMigrator(pg_url, edited).apply()


@_needs("POSTGRES_URL")
async def test_concurrent_registration_of_one_login_creates_one_user(accounts) -> None:
    attempts = [User(user_id=str(uuid.uuid4()), login="race", password_hash="h") for _ in range(10)]
    results = await asyncio.gather(*(accounts.users.add(u) for u in attempts))
    assert sum(results) == 1 and await accounts.users.count_users() == 1


@_needs("POSTGRES_URL")
async def test_like_is_unique_and_requires_an_existing_user(accounts) -> None:
    await accounts.users.add(User(user_id="u1", login="dana", password_hash="h"))
    results = await asyncio.gather(*(accounts.likes.add(Like("u1", "a1", NOW)) for _ in range(20)))
    assert sum(results) == 1 and await accounts.likes.count_for(["a1"]) == {"a1": 1}
    written, skipped = await accounts.likes.upsert_many([Like("u1", "a2", NOW), Like("ghost", "a3", NOW)])
    assert written == 1 and skipped == ["ghost:a3"], "зовнішній ключ не пропускає лайк неіснуючого користувача"


@_needs("POSTGRES_URL")
async def test_reviews_keep_the_rating_sum_consistent_under_concurrent_writers(accounts) -> None:
    for i in range(12):
        await accounts.users.add(User(user_id=f"u{i}", login=f"player{i}", password_hash="h"))
    reviews = [UserReview(user_id=f"u{i}", login=f"player{i}", rating=1 + i % 5, text="t", created_at=NOW)
               for i in range(12)]
    added = await asyncio.gather(*(accounts.activity.add_review("adv-1", r) for r in reviews))
    assert all(added)
    again = await accounts.activity.add_review("adv-1", reviews[0])
    assert not again, "другий відгук того самого користувача — ні"
    state = await accounts.activity.get("adv-1")
    assert state.reviews_count == 12 and state.rating_sum == sum(r.rating for r in reviews)


@_needs("POSTGRES_URL")
async def test_standby_read_path_answers_even_when_only_the_primary_is_configured(accounts) -> None:
    """prefer-standby: без репліки читання йде на primary — тест у контейнері
    tests перевіряє обидва вузли, локальний запуск — один."""
    await accounts.users.add(User(user_id="u1", login="dana", password_hash="h"))
    assert await accounts.users.count_users() == 1
    assert await accounts.activity.get("nothing", fresh=False) is None
    await accounts.activity.add_counts({"adv-7": ActivityDelta(likes=2, downloads=3)})
    await accounts.activity.add_counts({"adv-7": ActivityDelta(likes=-1, downloads=1)})
    stale_ok = await accounts.activity.get("adv-7", fresh=False)
    assert (stale_ok.likes_count, stale_ok.downloads_count) == (1, 4)


@_needs("POSTGRES_URL", "MONGO_URI", "CACHE_URL")
async def test_accounts_migrate_from_mongo_with_verification_and_resume(pg_url) -> None:
    from app.application.dto import MigrationRequestDTO
    from app.infrastructure.config import Container, Settings
    from app.infrastructure.persistence import MongoLikeRepository, MongoUserRepository, PostgresSchemaMigrator
    from app.infrastructure.persistence.orm import bind_document_models

    await PostgresSchemaMigrator(pg_url, MIGRATIONS / "postgres").apply()
    env = {**os.environ, "MONGO_DATABASE": "dnd_test_migrate", "POSTGRES_URL": pg_url, "ACCOUNTS_STORE": "mongo"}
    container = Container(Settings.from_env(env))
    await container.connect_documents()
    database = container.documents_database()
    try:
        await bind_document_models(database, create_indexes=True)
        users, likes = MongoUserRepository(), MongoLikeRepository()
        for i in range(30):
            await users.add(User(user_id=f"u{i:03d}", login=f"player{i}", password_hash="h", created_at=NOW))
        for i in range(90):
            await likes.add(Like(f"u{i % 30:03d}", f"a{i:04d}", NOW))
        await likes.add(Like("ghost", "a9999", NOW))
        handler = container.migrate_data_handler()
        await container.redis(container._settings.cache_url).delete(  # noqa: SLF001 — чистий журнал міграцій
            *[f"migration:checkpoint:accounts-to-postgres:{d}" for d in ("users", "likes", "activity")])
        report = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", batch_size=7, restart=True))
        steps = {s.dataset: s for s in report.steps}
        assert report.ok, report
        assert (steps["users"].copied, steps["users"].target_count) == (30, 30)
        assert (steps["likes"].copied, steps["likes"].skipped, steps["likes"].target_count) == (90, 1, 90)
        check = await handler.handle(MigrationRequestDTO(plan="accounts-to-postgres", copy=False))
        assert check.ok and all(s.verified for s in check.steps)
    finally:
        await database.client.drop_database("dnd_test_migrate")
        await container.shutdown()


# --------------------------------------------------------------------------
# ClickHouse
# --------------------------------------------------------------------------


@pytest.fixture
async def column_store():
    from app.infrastructure.persistence import ClickHouseAnalyticsStore, ClickHouseHttp, ClickHouseSchemaMigrator

    database = os.environ.get("CLICKHOUSE_DATABASE", "analytics_test")
    assert database.endswith("_test"), f"тести ClickHouse працюють лише з базою *_test, а не {database!r}"
    client = ClickHouseHttp(os.environ["CLICKHOUSE_URL"], database, user=os.environ.get("CLICKHOUSE_USER", "default"),
                            password=os.environ.get("CLICKHOUSE_PASSWORD", ""))
    await client.execute(f"DROP DATABASE IF EXISTS {database}", database=False)
    await ClickHouseSchemaMigrator(client, MIGRATIONS / "clickhouse").apply()
    yield ClickHouseAnalyticsStore(client)
    await client.execute(f"DROP DATABASE IF EXISTS {database}", database=False)
    await client.close()


def _adventure(number: int, tags, rating, origin=SourceOrigin.GENERATED) -> Adventure:
    return Adventure(adventure_id=f"adv-{number:04d}", title=f"A{number}", synopsis="s", tags=tuple(tags),
                     rating_avg=rating, ratings_count=1 if rating else 0,
                     levels=LevelRange(1 + number % 17, 3 + number % 17),
                     published_year=2015 + number % 10, provenance=Provenance(origin), created_at=NOW)


@_needs("CLICKHOUSE_URL")
async def test_columnar_niches_match_the_domain_reference_after_updates_and_deletes(column_store) -> None:
    aggregator = NicheAggregator()
    catalog = [_adventure(i, ("horror", "dungeon")[: 1 + i % 2], (None, 2.5, 4.0, 5.0)[i % 4],
                          SourceOrigin.CRAWLER if i % 5 == 0 else SourceOrigin.GENERATED) for i in range(1, 121)]
    await column_store.write_rows([aggregator.analytics_row(a, 10) for a in catalog])
    # нова версія пригоди 1, стара версія пригоди 2 (не перемагає), видалення пригоди 3
    changed = _adventure(1, ("urban",), 1.0)
    await column_store.write_rows([aggregator.analytics_row(changed, 20),
                                   aggregator.analytics_row(_adventure(2, ("stale",), 1.0), 5),
                                   AnalyticsRow(adventure_id="adv-0003", version=30, deleted=True)])
    expected_catalog = [changed] + [a for a in catalog if a.adventure_id not in ("adv-0001", "adv-0003")]
    assert await column_store.size() == 119
    for dimension in CatalogDimension:
        for scope in CatalogScope:
            merged = await column_store.niche(dimension, scope)
            groups, documents = aggregator.map(expected_catalog, dimension, scope)
            assert merged.documents == documents, (dimension, scope)
            assert merged.groups == groups, (dimension, scope)


@_needs("CLICKHOUSE_URL")
async def test_sync_state_round_trips_and_truncate_empties_the_table(column_store) -> None:
    state = AnalyticsSyncState(phase="stream", token='{"_data": "8263"}', position=(1_765_000_000 << 32) | 7,
                               applied_at=NOW, events=42, started_at=NOW)
    await column_store.save_state(state)
    loaded = await column_store.load_state()
    assert (loaded.phase, loaded.token, loaded.position, loaded.events) == ("stream", state.token, state.position, 42)
    await column_store.write_rows([NicheAggregator.analytics_row(_adventure(1, ("x",), 4.0), 1)])
    await column_store.truncate()
    assert await column_store.size() == 0
