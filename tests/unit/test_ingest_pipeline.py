"""Шлях запису на заглушках: валідація, трансформації, три сховища,
лічильники таблиці 4.14 і журнали якості даних."""

from __future__ import annotations

import asyncio
import json

from app.application.commands import IngestDocumentHandler
from app.domain.services import DocumentValidator, EnvironmentClassifier, ShardKeyService, VocabularyNormalizer
from app.domain.values import DocumentKind
from tests.unit.fakes import (
    FakeDataQualityLog,
    FakeGraphRepository,
    FakeMetricsSink,
    FakeSearchIndex,
    repository_registry,
)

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
        vocabulary=VocabularyNormalizer({"dungeons-and-dragons": "dnd", "dnd": "dnd"}),
    ), parts


CRAWLED = {
    "kind": "adventure", "origin": "csv", "itch_id": "games/945604", "title": "The Drowned Chapel",
    "synopsis": "A gothic one-shot.", "tags": json.dumps(["Dungeons and Dragons", "horror"]),
    "level_min": "3", "level_max": "5", "price": "", "rating_avg": "4.5", "ratings_count": "12",
    "author_ids": json.dumps(["author-1"]), "derived_fields": json.dumps(["level_min", "level_max"]),
    "reviews": json.dumps([{"review_id": "1", "author_name": "Mira", "text": "Ran it twice!"}]),
}


async def test_adventure_reaches_three_stores_with_shard_key() -> None:
    ingest, parts = handler()
    report = await ingest.handle([CRAWLED], "csv:adventure")
    assert (report.saved, report.indexed, report.rejected) == (1, 1, 0)
    adventure_id = DocumentKind.ADVENTURE.natural_id("games/945604")
    saved = await parts["repositories"][DocumentKind.ADVENTURE].get(adventure_id)
    assert saved.shard_key == KEYS.key_value(adventure_id) and saved.levels.minimum == 3
    assert saved.tags == ["dnd", "horror"] and saved.is_free and saved.slug.startswith("the-drowned-chapel-")
    indexed = parts["indexes"][DocumentKind.ADVENTURE].indexed[0]
    assert indexed["reviews"] == [{"text": "Ran it twice!"}] and indexed["is_free"] and indexed["reviews_count"] == 1
    assert parts["graph"].merged[0]["tags"] == ["dnd", "horror"]
    counters = parts["metrics"].counters
    assert counters["ingest.saved.adventure"] == 1
    assert counters["ingest.filled.adventures.csv"] == 1 and counters["ingest.filled.level_min.csv"] == 1
    assert "ingest.filled.price.csv" not in counters


async def test_invalid_documents_go_to_the_rejection_log() -> None:
    """Негативний сценарій: документ без обов'язкових полів не зберігається."""
    ingest, parts = handler()
    broken = [
        {"kind": "adventure", "origin": "generated", "title": "No synopsis"},
        {"kind": "monster", "origin": "csv", "name": "Goblin"},
        {"kind": "spaceship", "origin": "csv"},
        {**CRAWLED, "level_min": "three"},
    ]
    report = await ingest.handle(broken, "test")
    assert report.saved == 0 and report.rejected == 4
    assert len(parts["quality_log"].rejected_documents) == 4
    assert parts["metrics"].counters["ingest.rejected.adventure"] == 2
    assert parts["metrics"].counters["ingest.rejected.unknown"] == 1
    assert await parts["repositories"][DocumentKind.ADVENTURE].count() == 0


async def test_monster_environment_and_encounter_outlier_are_computed() -> None:
    ingest, parts = handler()
    await ingest.handle([
        {"kind": "monster", "origin": "csv", "slug": "zombie", "name": "Zombie", "type": "undead",
         "challenge_rating": "0.25", "statblock": json.dumps({"speed": {"walk": 20}})},
        {"kind": "encounter", "origin": "csv", "encounter_id": "1650000000-abc", "started_at": "1650000000",
         "ended_at": "1650040000", "commands": "init attack|cast"},
    ], "csv")
    monster = await parts["repositories"][DocumentKind.MONSTER].get(DocumentKind.MONSTER.natural_id("zombie"))
    assert monster.environment == ["graveyard", "underdark"] and "environment" in monster.provenance.derived_fields
    encounter = await parts["repositories"][DocumentKind.ENCOUNTER].get("1650000000-abc")
    assert encounter.duration_seconds == 40000 and encounter.is_abandoned


async def test_vocabularies_and_unknown_terms() -> None:
    ingest, parts = handler()
    report = await ingest.handle([
        {"kind": "character", "origin": "csv", "name": "Aria", "char_class": "Bloodhunter", "controller_hash": "c1"},
        {"kind": "character", "origin": "csv", "name": "Bo", "char_class": "Gunslinger", "controller_hash": "c2"},
        {**CRAWLED, "tags": json.dumps(["mystery"])},
    ], "csv")
    aria = await parts["repositories"][DocumentKind.CHARACTER].get(DocumentKind.CHARACTER.natural_id("Aria:c1"))
    assert aria.char_class == "Blood Hunter"
    assert ("class", "Gunslinger") in parts["quality_log"].unknown_terms
    assert ("tag", "mystery") in parts["quality_log"].unknown_terms and "class:Gunslinger" in report.unknown_terms


async def test_derived_author_counters_are_recomputed() -> None:
    ingest, parts = handler()
    await ingest.handle([{"kind": "author", "origin": "csv", "author_id": "author-1", "name": "Mira"}], "csv")
    await ingest.settle_derived()
    ingest._next_refresh_at = 0.0
    await ingest.handle([CRAWLED, {**CRAWLED, "itch_id": "games/2", "rating_avg": "3.5"}], "csv")
    await ingest.settle_derived()
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 2 and author.avg_rating == 4.0


async def test_derived_counters_catch_up_without_new_batches() -> None:
    """Похідні лічильники перераховуються за таймером і тоді, коли черга
    спорожніла: відставання тимчасове (таблиця 4.2)."""
    ingest, parts = handler()
    ingest.DERIVED_REFRESH_SECONDS = 0.05
    await ingest.handle([{"kind": "author", "origin": "csv", "author_id": "author-1", "name": "Mira"}], "csv")
    await ingest.settle_derived()
    await ingest.handle([CRAWLED], "csv")
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 0  # наступний перерахунок ще не на часі
    await asyncio.sleep(0.15)
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 1


async def test_batch_does_not_wait_for_the_derived_refresh() -> None:
    """Перерахунок за мільйони пригод триває десятки секунд: пакет повертається
    одразу, а лічильники наздоганяють окремою задачею."""
    ingest, parts = handler()
    release = asyncio.Event()
    adventures = parts["repositories"][DocumentKind.ADVENTURE]
    original = adventures.author_stats

    async def slow_stats(author_ids):
        await release.wait()
        return await original(author_ids)

    adventures.author_stats = slow_stats
    ingest.DERIVED_REFRESH_SECONDS = 0.01
    await ingest.handle([{"kind": "author", "origin": "csv", "author_id": "author-1", "name": "Mira"}], "csv")
    report = await asyncio.wait_for(ingest.handle([CRAWLED], "csv"), timeout=1)
    assert report.saved == 1  # пакет не чекає на перерахунок
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 0
    release.set()
    await ingest.settle_derived(timeout=1)
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 1


async def test_pause_between_refreshes_grows_with_their_duration() -> None:
    """Перерахунок не займає сховище довше за 1/(1 + K) часу: пауза до наступного
    проходу — не менше K тривалостей попереднього й не менше інтервалу."""
    ingest, parts = handler()
    now = [1000.0]
    ingest._clock = lambda: now[0]
    adventures = parts["repositories"][DocumentKind.ADVENTURE]
    original = adventures.author_stats

    async def slow_stats(author_ids):
        now[0] += 40.0  # прохід «триває» 40 с
        return await original(author_ids)

    adventures.author_stats = slow_stats
    await ingest.handle([{"kind": "author", "origin": "csv", "author_id": "author-1", "name": "Mira"}], "csv")
    await ingest.settle_derived()
    assert ingest._last_refresh == 1000.0
    assert ingest._next_refresh_at == 1040.0 + 40.0 * ingest.DERIVED_REFRESH_PAUSE_FACTOR

    # Швидкий прохід не скорочує паузу нижче інтервалу між початками
    now[0] = ingest._next_refresh_at
    adventures.author_stats = original
    await ingest.handle([CRAWLED], "csv")
    await ingest.settle_derived()
    assert ingest._next_refresh_at == ingest._last_refresh + ingest.DERIVED_REFRESH_SECONDS


async def test_derived_counts_are_limited_in_parallel() -> None:
    """Підрахунки за тегами й світами йдуть до сховища обмеженою кількістю
    одночасних запитів: п'ятсот разом займали пул з'єднань, і запис пакетів
    чекав за ними в черзі."""
    ingest, parts = handler()
    adventures = parts["repositories"][DocumentKind.ADVENTURE]
    original = adventures.count
    running = peak = calls = 0

    async def counted(spec=None):
        nonlocal running, peak, calls
        running += 1
        calls += 1
        peak = max(peak, running)
        try:
            await asyncio.sleep(0.01)
            return await original(spec)
        finally:
            running -= 1

    adventures.count = counted
    tags = [f"tag-{number}" for number in range(3 * ingest.DERIVED_COUNT_CONCURRENCY)]
    await ingest.handle([{**CRAWLED, "tags": json.dumps(tags)}], "csv")
    await ingest.settle_derived(timeout=5)
    assert calls >= len(tags)
    assert 1 < peak <= ingest.DERIVED_COUNT_CONCURRENCY


async def test_a_pass_takes_a_limited_portion_of_the_queue() -> None:
    """Прохід перераховує не більше `DERIVED_REFRESH_LIMIT` об'єктів кожного виду;
    решта лишається в черзі для наступних проходів і не губиться."""
    ingest, _ = handler()
    ingest.DERIVED_REFRESH_SECONDS = 0.01
    ingest.DERIVED_REFRESH_LIMIT = 2
    sizes: list[int] = []
    original = ingest._refresh_derived

    async def spy(batch):
        sizes.append(len(batch[DocumentKind.TAG]))
        await original(batch)

    ingest._refresh_derived = spy
    tags = [f"tag-{number}" for number in range(5)]
    await ingest.handle([{**CRAWLED, "tags": json.dumps(tags)}], "csv")
    await ingest.settle_derived(timeout=5)
    assert max(sizes) <= 2 and len(sizes) >= 3 and sum(sizes) == len(tags)


async def test_failed_refresh_returns_objects_to_the_queue() -> None:
    ingest, parts = handler()
    adventures = parts["repositories"][DocumentKind.ADVENTURE]
    original = adventures.author_stats
    calls = []

    async def failing_once(author_ids):
        calls.append(list(author_ids))
        if len(calls) == 1:
            raise ConnectionError("shard unavailable")
        return await original(author_ids)

    adventures.author_stats = failing_once
    ingest.DERIVED_REFRESH_SECONDS = 0.01
    await ingest.handle([{"kind": "author", "origin": "csv", "author_id": "author-1", "name": "Mira"}], "csv")
    await ingest.handle([CRAWLED], "csv")
    await ingest.settle_derived(timeout=2)
    assert len(calls) >= 2
    author = await parts["repositories"][DocumentKind.AUTHOR].get("author-1")
    assert author.adventures_count == 1


async def test_storage_failure_is_raised_so_the_batch_stays_unacknowledged() -> None:
    ingest, parts = handler()

    async def broken(_):
        raise ConnectionError("shard unavailable")

    parts["indexes"][DocumentKind.ADVENTURE].index_many = broken
    try:
        await ingest.handle([CRAWLED], "csv")
    except ConnectionError:
        pass
    else:
        raise AssertionError("збій сховища проковтнуто")


async def test_number_the_stores_cannot_hold_rejects_only_its_document() -> None:
    """Ціле понад 64 біти (жартівливе «999…9» ведучого в FIREBALL) драйвер
    MongoDB не кодує. Без перевірки такий документ зупиняв пакет, і той
    надходив повторно без кінця; тепер документ іде в журнал браку, а решта
    пакета записується."""
    ingest, parts = handler()
    participation = {"kind": "participation", "origin": "csv", "encounter_id": "1650000000-a",
                     "monster_name_raw": "Lich", "hp_current": "12", "hp_max": "12"}
    batch = [
        {**participation, "instance_label": "L1", "hp_current": "99999999999999999999",
         "hp_max": "99999999999999999999"},
        {**participation, "instance_label": "L2"},
        {**CRAWLED, "price": "inf"},
    ]
    report = await ingest.handle(batch, "csv:participation")
    assert (report.saved, report.rejected) == (1, 2)
    reasons = [reason for _, problem in parts["quality_log"].rejected_documents for reason in problem]
    assert any("поза межами 64-бітного цілого" in reason for reason in reasons)
    assert any("price" in reason and "нескінченне" in reason for reason in reasons)
