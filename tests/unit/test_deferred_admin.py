"""Відкладені частини, коли їх забагато (п. 4.4): вивантаження на диск, повернення
з диска, очищення й прибирання проекцій очищених пригод.

Черга — справжній адаптер над Redis у пам'яті (fakeredis зі скриптами Lua),
файли — справжній адаптер над тимчасовою текою; сценарії й маршрути — без сховищ.
"""

from __future__ import annotations

import json

import pytest

from app.application.commands import CleanDiscardedHandler, ManageDeferredHandler
from app.application.commands.deferred import adventure_keys
from app.application.dto import PrincipalDTO
from app.domain.entities import Adventure
from app.domain.errors import (
    AccessDenied,
    AuthenticationRequired,
    Conflict,
    EntityNotFound,
    PartialRead,
    StorageUnavailable,
)
from app.domain.ports import DeferredArchive, DeferredQueue, DeferredSpool
from app.domain.values import DeferredPart, DocumentKind, Provenance, Role, SourceOrigin
from app.infrastructure.messaging import FileDeferredSpool, QueueAdapter
from tests.unit.fakes import FakeGraphRepository, FakeSearchIndex, InMemoryAdventureRepository

ADMIN = PrincipalDTO.of("u-admin", "admin", Role.ADMIN)
USER = PrincipalDTO.of("u-bob", "bob", Role.USER)
TOPIC = "documents"


def queue() -> QueueAdapter:
    import fakeredis

    return QueueAdapter(fakeredis.FakeAsyncRedis(), consumer_name="test")


def adventure_doc(number: int, **extra) -> dict:
    return {"kind": "adventure", "origin": "generated", "adventure_id": f"00000000-0000-4000-8000-{number:012d}",
            "title": f"Adventure {number}", "synopsis": "Ціль — «Зала слави».\nДругий рядок.", "version": 7, **extra}


async def defer_parts(q: QueueAdapter, count: int, per_part: int = 2, partition: str = "zone2") -> list[str]:
    for part in range(count):
        documents = [adventure_doc(part * per_part + i) for i in range(per_part)]
        await q.defer(TOPIC, documents, [partition], attempt=1, delay_seconds=0, reason=f"{partition} недоступна")
    return [entry["id"] for entry in await q.deferred(TOPIC, limit=1000)]


async def collect(iterator) -> list[DeferredPart]:
    return [part async for chunk in iterator for part in chunk]


# --- адаптер черги (порт DeferredArchive) ---


def test_queue_adapter_implements_the_archive_port_and_spool_its_port(tmp_path) -> None:
    adapter = QueueAdapter(client=None)
    assert isinstance(adapter, DeferredArchive) and isinstance(adapter, DeferredQueue)
    assert isinstance(FileDeferredSpool(tmp_path), DeferredSpool)


async def test_parts_are_read_in_chunks_with_their_exact_payload() -> None:
    q = queue()
    await defer_parts(q, 5)
    chunks = [chunk async for chunk in q.deferred_parts(TOPIC, chunk=2)]
    assert [len(chunk) for chunk in chunks] == [2, 2, 1]
    parts = [part for chunk in chunks for part in chunk]
    assert all(part.partitions == ("zone2",) and part.documents == 2 and part.attempt == 1 for part in parts)
    assert json.loads(parts[0].payload)[0]["synopsis"].endswith("Другий рядок.")


async def test_removal_takes_only_parts_still_waiting() -> None:
    """Частину, яку процес запису тим часом повернув у чергу, вилучення не чіпає."""
    q = queue()
    ids = await defer_parts(q, 3)
    assert await q.release(TOPIC, ids[0])
    removed = await q.remove_deferred(TOPIC, ids)
    assert sorted(removed) == sorted(ids[1:])
    assert await q.deferred_depth(TOPIC) == (0, 0)
    assert await q.queue_depth(TOPIC) == 1  # повернена частина — у черзі, а не втрачена


async def test_restore_brings_parts_back_once_and_ready_now() -> None:
    q = queue()
    await defer_parts(q, 2)
    parts = await collect(q.deferred_parts(TOPIC))
    await q.remove_deferred(TOPIC, [p.entry_id for p in parts])
    assert await q.restore_deferred(TOPIC, parts) == 2
    assert await q.restore_deferred(TOPIC, parts) == 0  # повторне повернення не дублює
    again = await collect(q.deferred_parts(TOPIC))
    assert [p.payload for p in again] == [p.payload for p in parts]
    assert await q.deferred_depth(TOPIC) == (2, 4)


async def test_discarded_keys_wait_for_cleanup() -> None:
    q = queue()
    assert await q.discard_keys(TOPIC, ["a", "b", "a"]) == 2
    assert sorted(await q.discarded_keys(TOPIC, 10)) == ["a", "b"]
    assert await q.forget_discarded(TOPIC, ["a"]) == 1
    assert await q.discarded_count(TOPIC) == 1


# --- файли на диску ---


async def test_spool_round_trip_keeps_payload_byte_for_byte(tmp_path) -> None:
    q = queue()
    await defer_parts(q, 3)
    parts = await collect(q.deferred_parts(TOPIC))
    spool = FileDeferredSpool(tmp_path)

    async def chunks():
        yield parts[:2]
        yield parts[2:]

    saved = await spool.save(chunks())
    assert saved is not None and saved.parts == 3 and saved.documents == 6 and saved.partitions == ("zone2",)
    assert (tmp_path / saved.name).read_text(encoding="utf-8").count("\n") == 3
    assert not list(tmp_path.glob("*.part"))
    loaded = await collect(spool.load(saved.name, chunk=2))
    assert [(p.entry_id, p.payload, p.partitions, p.documents) for p in loaded] == \
        [(p.entry_id, p.payload, p.partitions, p.documents) for p in parts]
    assert [f.name for f in await spool.files()] == [saved.name]

    smaller = await spool.drop_parts(saved.name, [parts[1].entry_id])
    assert smaller.parts == 2 and smaller.documents == 4
    assert [p.entry_id for p in await collect(spool.load(saved.name))] == [parts[0].entry_id, parts[2].entry_id]

    await spool.archive(saved.name)
    assert await spool.files() == []
    assert (tmp_path / f"{saved.name}.restored").exists()


async def test_spool_without_parts_writes_no_file_and_failure_leaves_no_temp(tmp_path) -> None:
    spool = FileDeferredSpool(tmp_path)

    async def nothing():
        return
        yield  # pragma: no cover

    assert await spool.save(nothing()) is None
    assert list(tmp_path.iterdir()) == []

    async def broken():
        yield [DeferredPart("x", ("zone1",), 1, 1, "[]")]
        raise OSError("немає місця на диску")

    with pytest.raises(OSError):
        await spool.save(broken())
    assert list(tmp_path.iterdir()) == []


async def test_spool_refuses_paths_outside_its_folder(tmp_path) -> None:
    spool = FileDeferredSpool(tmp_path / "spool")
    for name in ("../secret.jsonl", "/etc/passwd", "deferred-x.jsonl", "notes.txt"):
        with pytest.raises(ValueError):
            await collect(spool.load(name))


async def test_spool_lists_a_file_without_summary_by_reading_part_headers(tmp_path) -> None:
    """Файл, покладений вручну (без .meta.json), теж пропонується до повернення."""
    spool = FileDeferredSpool(tmp_path)
    q = queue()
    await defer_parts(q, 2)
    parts = await collect(q.deferred_parts(TOPIC))

    async def chunks():
        yield parts

    saved = await spool.save(chunks())
    (tmp_path / f"{saved.name}.meta.json").unlink()
    [listed] = await spool.files()
    assert (listed.parts, listed.documents, listed.partitions) == (2, 4, ("zone2",))


# --- сценарій адміністратора ---


def manage(q: QueueAdapter, tmp_path, limit: int = 3) -> ManageDeferredHandler:
    return ManageDeferredHandler(q, q, FileDeferredSpool(tmp_path), limit=limit)


async def test_guest_gets_401_user_403_and_clear_needs_delete_rights(tmp_path) -> None:
    use_case = manage(queue(), tmp_path)
    calls = (use_case.state, use_case.dump, use_case.clear, lambda actor: use_case.restore("deferred-x.jsonl", actor))
    for call in calls:
        with pytest.raises(AuthenticationRequired):
            await call(None)
        with pytest.raises(AccessDenied):
            await call(USER)
    configure_only = PrincipalDTO(user_id="u-op", login="op", role="admin", permissions=["configure"])
    with pytest.raises(AccessDenied):
        await use_case.clear(configure_only)


async def test_state_reports_overflow_by_partition(tmp_path) -> None:
    q = queue()
    await defer_parts(q, 4)
    state = await manage(q, tmp_path, limit=3).state(ADMIN)
    assert (state.parts, state.documents, state.limit, state.overflow) == (4, 8, 3, True)
    [zone] = state.partitions
    assert zone["partition"] == "zone2" and zone["parts"] == 4 and zone["documents"] == 8 and zone["oldest"]
    assert state.files == [] and state.spool == str(tmp_path)


async def test_dump_moves_parts_to_disk_and_restore_brings_them_back(tmp_path, caplog) -> None:
    q = queue()
    await defer_parts(q, 4)
    before = await collect(q.deferred_parts(TOPIC))
    use_case = manage(q, tmp_path)

    dumped = await use_case.dump(ADMIN)
    assert (dumped.parts, dumped.documents, dumped.skipped) == (4, 8, 0)
    assert await q.deferred_depth(TOPIC) == (0, 0)  # Redis звільнено — зворотний тиск спадає
    assert dumped.state.overflow is False and [f.name for f in dumped.state.files] == [dumped.file]
    assert "вивантажено на диск адміністратором admin" in caplog.text

    restored = await use_case.restore(dumped.file, ADMIN)
    assert (restored.parts, restored.documents, restored.skipped) == (4, 8, 0)
    after = await collect(q.deferred_parts(TOPIC))
    assert sorted(p.payload for p in after) == sorted(p.payload for p in before)
    assert restored.state.files == []  # повернений файл більше не пропонується
    with pytest.raises(EntityNotFound):
        await use_case.restore(dumped.file, ADMIN)


async def test_dump_drops_parts_the_worker_released_meanwhile(tmp_path) -> None:
    """Частина, яку процес запису повернув у чергу між знімком і вилученням,
    уже записується: у файлі її не лишається, тож повернення її не повторить."""
    q = queue()
    ids = await defer_parts(q, 3)

    class Racing:
        def __init__(self, inner: QueueAdapter) -> None:
            self.inner = inner

        def __getattr__(self, name):
            return getattr(self.inner, name)

        async def remove_deferred(self, topic, entry_ids):
            await self.inner.release(topic, ids[1])
            return await self.inner.remove_deferred(topic, entry_ids)

    use_case = ManageDeferredHandler(Racing(q), q, FileDeferredSpool(tmp_path), limit=3)
    dumped = await use_case.dump(ADMIN)
    assert (dumped.parts, dumped.skipped) == (2, 1)
    in_file = await collect(FileDeferredSpool(tmp_path).load(dumped.file))
    assert ids[1] not in {p.entry_id for p in in_file}


async def test_nothing_to_dump_or_clear_is_a_conflict(tmp_path) -> None:
    use_case = manage(queue(), tmp_path)
    with pytest.raises(Conflict):
        await use_case.dump(ADMIN)
    with pytest.raises(Conflict):
        await use_case.clear(ADMIN)
    assert list(tmp_path.iterdir()) == []


async def test_disk_failure_is_reported_as_unavailable_storage(tmp_path) -> None:
    q = queue()
    await defer_parts(q, 1)
    blocker = tmp_path / "spool"
    blocker.write_text("файл на місці теки", encoding="utf-8")
    use_case = ManageDeferredHandler(q, q, FileDeferredSpool(blocker), limit=3)
    with pytest.raises(StorageUnavailable):
        await use_case.dump(ADMIN)
    assert await q.deferred_depth(TOPIC) == (1, 2)  # нічого не вилучено — нічого не втрачено


async def test_clear_removes_parts_and_remembers_adventure_keys(tmp_path, caplog) -> None:
    q = queue()
    await defer_parts(q, 2)
    crawled = {"kind": "adventure", "origin": "crawler", "itch_id": "games/42", "title": "Crawled"}
    await q.defer(TOPIC, [crawled, {"kind": "monster", "slug": "goblin"}], ["zone3"], 1, 0, "zone3 недоступна")
    cleared = await manage(q, tmp_path).clear(ADMIN)
    assert (cleared.parts, cleared.documents, cleared.skipped) == (3, 6, 0)
    assert await q.deferred_depth(TOPIC) == (0, 0)
    keys = set(await q.discarded_keys(TOPIC, 100))
    assert DocumentKind.ADVENTURE.natural_id("games/42") in keys  # ключ, який дав би йому шлях запису
    assert len(keys) == cleared.discarded_keys == 5  # чотири згенеровані пригоди й одна з краулера, без монстра
    assert cleared.state.discarded_pending == 5
    assert "очищено адміністратором admin" in caplog.text


def test_adventure_keys_ignore_other_kinds_and_broken_payloads() -> None:
    assert adventure_keys("не json") == []
    assert adventure_keys(json.dumps([{"kind": "monster", "monster_id": "m"}, "рядок"])) == []
    assert adventure_keys(json.dumps([adventure_doc(1)])) == ["00000000-0000-4000-8000-000000000001"]


# --- прибирання проекцій очищених пригод ---


def stored(adventure_id: str) -> Adventure:
    return Adventure(adventure_id=adventure_id, title="t", synopsis="s", provenance=Provenance(SourceOrigin.GENERATED))


async def test_cleanup_removes_projections_only_of_adventures_missing_in_the_source() -> None:
    q = queue()
    await q.discard_keys(TOPIC, ["kept", "gone-1", "gone-2"])
    index, graph = FakeSearchIndex(), FakeGraphRepository()
    cleanup = CleanDiscardedHandler(q, InMemoryAdventureRepository([stored("kept")]), index, graph)
    assert await cleanup.handle() == 3
    assert sorted(index.deleted) == ["gone-1", "gone-2"]
    assert sorted(graph.deleted) == [("adventure", "gone-1"), ("adventure", "gone-2")]
    assert await q.discarded_count(TOPIC) == 0
    assert await cleanup.handle() == 0


async def test_cleanup_waits_for_keys_of_unavailable_zones() -> None:
    q = queue()
    await q.discard_keys(TOPIC, ["down", "gone"])

    class HalfDown(InMemoryAdventureRepository):
        async def get_many(self, entity_ids):
            raise PartialRead("зона 2 недоступна", found=[], missing_keys=["down"], partitions=("zone2",))

    index, graph = FakeSearchIndex(), FakeGraphRepository()
    assert await CleanDiscardedHandler(q, HalfDown(), index, graph).handle() == 1
    assert index.deleted == ["gone"]
    assert await q.discarded_keys(TOPIC, 10) == ["down"]  # чекає наступного такту


# --- маршрути ---


def test_routes_translate_permissions_and_conflicts(tmp_path) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.presentation.rest import RouteRegistry
    from tests.unit.fakes import user_use_cases

    use_cases, state = user_use_cases()
    use_cases["manage_deferred"] = manage(queue(), tmp_path)
    registry = RouteRegistry()
    from types import SimpleNamespace

    registry.bind(SimpleNamespace(**use_cases, **{name: None for name in (
        "search_adventures", "search_monsters", "search_encounters", "adventure_card", "monster_card",
        "character_card", "author_card", "recommendations", "play_statistics", "niche_analytics", "configure_rate",
        "live_stats", "search_logs", "log_levels", "configure_log_level", "tail_logs")}))
    app = FastAPI()
    registry.register(app)
    client = TestClient(app, raise_server_exceptions=False)
    assert client.get("/api/admin/deferred").status_code == 401
    token = client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).json()["token"]
    headers = {"Authorization": f"Bearer {token}"}
    body = client.get("/api/admin/deferred", headers=headers).json()
    assert body["parts"] == 0 and body["overflow"] is False and body["files"] == []
    assert client.post("/api/admin/deferred/dump", headers=headers).status_code == 409
    assert client.post("/api/admin/deferred/restore", headers=headers, json={"file": "deferred-20260101-000000.jsonl"}
                       ).status_code == 404
    assert client.post("/api/admin/deferred/restore", headers=headers, json={"file": "../x"}).status_code == 404
