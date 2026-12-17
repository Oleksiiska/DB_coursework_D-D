"""Користувачі, ролі й дії користувачів (блок K) — без сховищ.

Сценарії перевіряються на фейках портів; адаптери ODM — на базі mongomock
(справжні запити Beanie: фільтри, $inc, $push, $pull, позиційний $, upsert,
унікальні ключі), сеанси й буфер — на fakeredis; маршрути — через TestClient.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from app.application.dto import CredentialsDTO, PrincipalDTO, PurgeRequestDTO, ReviewRequestDTO
from app.domain.entities import Like, User, UserReview
from app.domain.errors import AccessDenied, AuthenticationRequired, Conflict, EntityNotFound, TooManyAttempts, ValidationError
from app.domain.services import ShardKeyService
from app.domain.values import ActivityDelta, DocumentKind, Permission, PurgeCriteria, Role, Session, permissions_of
from tests.unit.fakes import FakeSessionStore, InMemoryAdventureRepository, user_use_cases
from workers.storage_check import StorageCheck


def adventure_store(count: int = 2) -> tuple[InMemoryAdventureRepository, list[str]]:
    keys = ShardKeyService()
    items = [StorageCheck.sample(keys) for _ in range(count)]
    return InMemoryAdventureRepository(items), [a.adventure_id for a in items]


def principal(login: str = "bob", role: Role = Role.USER, user_id: str | None = None) -> PrincipalDTO:
    return PrincipalDTO.of(user_id or f"u-{login}", login, role)


# --- матриця «дія × роль» ---


def test_role_matrix() -> None:
    assert permissions_of(None) == frozenset()  # гість лише читає й шукає
    assert permissions_of(Role.USER) == {Permission.LIKE, Permission.REVIEW, Permission.DOWNLOAD}
    assert permissions_of(Role.ADMIN) == frozenset(Permission)
    assert Session("u", "a", Role.ADMIN).can(Permission.DELETE_DATA)
    assert not Session("u", "b", Role.USER).can(Permission.DELETE_DATA)
    blocked = User(user_id="u", login="x", password_hash="h", role=Role.ADMIN, is_active=False)
    assert not blocked.can(Permission.LIKE)


def test_credential_rules() -> None:
    assert User.normalize_login("  Bob ") == "bob"
    assert User.credential_problems("bob", "password123") == []
    assert len(User.credential_problems("b", "short")) == 2
    assert User.credential_problems("bad login!", "password123")


# --- реєстрація, вхід, вихід ---


async def test_registration_is_open_and_gives_the_user_role() -> None:
    cases, state = user_use_cases()
    created = await cases["register"].handle(CredentialsDTO(" Carol ", "secret-pass"))
    assert (created.login, created.role) == ("carol", "user")
    assert "delete_data" not in created.permissions and "like" in created.permissions
    stored = await state.users.find_by_login("carol")
    assert stored.password_hash == "plain$secret-pass" and stored.role is Role.USER
    with pytest.raises(Conflict):
        await cases["register"].handle(CredentialsDTO("CAROL", "another-pass"))
    with pytest.raises(ValidationError):
        await cases["register"].handle(CredentialsDTO("x", "1"))


async def test_login_logout_and_session() -> None:
    cases, state = user_use_cases()
    session = await cases["login"].handle(CredentialsDTO("Admin", "password123"))
    assert session.user.role == "admin" and session.expires_in == 24 * 3600
    assert session.token not in repr(session)  # токен не потрапляє в журнали
    who = await cases["authenticate"].handle(session.token)
    assert who.login == "admin" and who.can(Permission.DELETE_DATA)
    await cases["logout"].handle(session.token)
    assert await cases["authenticate"].handle(session.token) is None


async def test_failed_logins_are_limited() -> None:
    cases, state = user_use_cases()
    for _ in range(5):
        with pytest.raises(AuthenticationRequired):
            await cases["login"].handle(CredentialsDTO("bob", "wrong-password"))
    with pytest.raises(TooManyAttempts):  # навіть правильний пароль — після вікна
        await cases["login"].handle(CredentialsDTO("bob", "password123"))
    state.sessions.failed.clear()
    assert (await cases["login"].handle(CredentialsDTO("bob", "password123"))).user.login == "bob"
    with pytest.raises(AuthenticationRequired):  # неіснуючий користувач — та сама відповідь
        await cases["login"].handle(CredentialsDTO("nobody", "password123"))


async def test_registration_clears_failed_logins_of_a_new_login() -> None:
    """Спроби входу за логіном, якого ще не було, не блокують щойно
    зареєстрованого користувача (спершу вхід admin, потім реєстрація)."""
    cases, state = user_use_cases()
    for _ in range(5):
        with pytest.raises(AuthenticationRequired):
            await cases["login"].handle(CredentialsDTO("dave", "password123"))
    await cases["register"].handle(CredentialsDTO("dave", "password123"))
    assert (await cases["login"].handle(CredentialsDTO("dave", "password123"))).user.login == "dave"


async def test_require_distinguishes_guest_and_missing_right() -> None:
    cases, _ = user_use_cases()
    with pytest.raises(AuthenticationRequired):
        await cases["authenticate"].require(None, "configure")
    session = await cases["login"].handle(CredentialsDTO("bob", "password123"))
    with pytest.raises(AccessDenied):
        await cases["authenticate"].require(session.token, "configure")
    assert (await cases["authenticate"].require(session.token, "like")).login == "bob"


# --- лайки ---


async def test_like_once_per_user_and_unlike() -> None:
    adventures, (a1, _) = adventure_store()
    cases, state = user_use_cases(adventures)
    bob, ann = principal("bob"), principal("ann")
    with pytest.raises(AuthenticationRequired):
        await cases["like"].like(a1, None)
    first = await cases["like"].like(a1, bob)
    again = await cases["like"].like(a1, bob)
    assert (first.likes_count, first.liked, again.likes_count) == (1, True, 1)
    results = await asyncio.gather(*(cases["like"].like(a1, ann) for _ in range(5)))
    assert results[-1].likes_count == 2
    assert (await cases["like"].unlike(a1, bob)).likes_count == 1
    assert (await cases["adventure_activity"].handle(a1, bob)).liked is False
    assert a1 in state.buffer.changed
    with pytest.raises(EntityNotFound):
        await cases["like"].like("missing", bob)


# --- відгуки ---


async def test_one_review_per_user_edit_and_average() -> None:
    adventures, (a1, _) = adventure_store()
    cases, _ = user_use_cases(adventures)
    bob, ann = principal("bob"), principal("ann")
    await cases["review"].create(a1, ReviewRequestDTO(4, " Добре "), bob)
    view = await cases["review"].create(a1, ReviewRequestDTO(2, "Так собі"), ann)
    assert (view.reviews_count, view.rating_avg) == (2, 3.0)
    assert view.my_review.login == "ann" and view.reviews[0].login == "ann"  # новіші першими
    with pytest.raises(Conflict):
        await cases["review"].create(a1, ReviewRequestDTO(5, "ще раз"), bob)
    edited = await cases["review"].edit(a1, ReviewRequestDTO(5, "Чудово"), bob)
    assert edited.rating_avg == 3.5 and edited.my_review.text == "Чудово"
    with pytest.raises(ValidationError):
        await cases["review"].create(a1, ReviewRequestDTO(6, ""), principal("carl"))
    with pytest.raises(ValidationError):
        await cases["review"].create(a1, ReviewRequestDTO(3, "x" * 2001), principal("carl"))
    with pytest.raises(EntityNotFound):
        await cases["review"].edit(a1, ReviewRequestDTO(3, "немає"), principal("carl"))


async def test_review_removal_own_and_by_moderator() -> None:
    adventures, (a1, _) = adventure_store()
    cases, _ = user_use_cases(adventures)
    bob, ann, admin = principal("bob"), principal("ann"), principal("admin", Role.ADMIN)
    await cases["review"].create(a1, ReviewRequestDTO(4, ""), bob)
    await cases["review"].create(a1, ReviewRequestDTO(2, ""), ann)
    with pytest.raises(AccessDenied):  # чужий відгук звичайний користувач не видаляє
        await cases["review"].remove(a1, ann.user_id, bob)
    assert (await cases["review"].remove(a1, None, bob)).reviews_count == 1
    view = await cases["review"].remove(a1, ann.user_id, admin)
    assert (view.reviews_count, view.rating_avg) == (0, None)
    with pytest.raises(EntityNotFound):
        await cases["review"].remove(a1, None, bob)


# --- завантаження й синхронізація ---


async def test_direct_downloads() -> None:
    adventures, (a1, _) = adventure_store()
    cases, state = user_use_cases(adventures)
    with pytest.raises(AuthenticationRequired):
        await cases["download"].handle(a1, None)
    results = await asyncio.gather(*(cases["download"].handle(a1, principal("bob")) for _ in range(3)))
    assert max(r.downloads_count for r in results) == 3 and state.activity.items[a1].downloads_count == 3


async def test_buffered_downloads_are_flushed_by_sync() -> None:
    adventures, (a1, a2) = adventure_store()
    cases, state = user_use_cases(adventures, buffered=True)
    for _ in range(3):
        result = await cases["download"].handle(a1, principal("bob"))
    assert result.downloads_count == 3 and a1 not in state.activity.items  # ще в буфері Redis
    assert (await cases["adventure_activity"].handle(a1, None)).downloads_count == 3
    report = await cases["sync_activity"].handle()
    assert (report.downloads_flushed, state.activity.items[a1].downloads_count) == (3, 3)
    assert state.popularity.rows[a1]["downloads_count"] == 3 and not state.buffer.pending
    await cases["download"].handle(a2, principal("bob"))
    state.activity.fail = True
    with pytest.raises(ConnectionError):
        await cases["sync_activity"].handle()
    assert state.buffer.pending == {a2: 1}  # приріст повернувся в буфер


async def test_sync_recounts_likes_and_updates_popularity() -> None:
    adventures, (a1, _) = adventure_store()
    cases, state = user_use_cases(adventures)
    await cases["like"].like(a1, principal("bob"))
    await cases["review"].create(a1, ReviewRequestDTO(5, ""), principal("bob"))
    state.activity.items[a1].likes_count = 7  # лічильник розійшовся (збій між вставкою лайка й $inc)
    report = await cases["sync_activity"].handle()
    assert report.adventures_synced == 1 and state.activity.items[a1].likes_count == 1
    assert state.popularity.rows[a1] == {"id": a1, "likes_count": 1, "downloads_count": 0,
                                         "user_rating_avg": 5.0, "user_reviews_count": 1}
    await state.buffer.mark_changed([a1])
    state.popularity.fail = True
    with pytest.raises(ConnectionError):
        await cases["sync_activity"].handle()
    assert a1 in state.buffer.changed  # синхронізація повториться


async def test_sync_repeats_at_once_while_changes_exceed_a_batch() -> None:
    adventures, (a1, a2) = adventure_store()
    cases, state = user_use_cases(adventures)
    sync = cases["sync_activity"]
    sync.BATCH = 1
    await state.buffer.mark_changed([a1, a2])
    first = await sync.handle()
    second = await sync.handle()
    assert (first.adventures_synced, first.more) == (1, True) and second.more  # другий пакет теж повний
    assert not (await sync.handle()).more  # змін не лишилося — пауза до наступного кроку


async def test_redelivered_adventure_keeps_its_activity() -> None:
    """Регресія на заміну документа (п. 4.4): повторна доставка пригоди
    з черги не зачіпає лайків і відгуків, а пригода з активністю стає в
    чергу синхронізації — поля популярності повертаються в індекс."""
    from tests.unit.fakes import (
        FakeDataQualityLog, FakeGraphRepository, FakeMetricsSink, FakeSearchIndex, repository_registry,
    )
    from app.application.commands import IngestDocumentHandler
    from app.domain.services import DocumentValidator, EnvironmentClassifier, VocabularyNormalizer

    repositories = repository_registry()
    cases, state = user_use_cases(repositories[DocumentKind.ADVENTURE])
    handler = IngestDocumentHandler(
        repositories=repositories, indexes={k: FakeSearchIndex() for k in DocumentKind if k.is_indexed},
        graph=FakeGraphRepository(), metrics=FakeMetricsSink(), quality_log=FakeDataQualityLog(),
        validator=DocumentValidator(), shard_keys=ShardKeyService(), classifier=EnvironmentClassifier(),
        vocabulary=VocabularyNormalizer({}), activity_changes=state.buffer,
    )
    document = {"kind": "adventure", "origin": "generated", "adventure_id": "adv-1", "title": "Mirefen",
                "synopsis": "Swamp.", "version": 1}
    await handler.handle([dict(document)], "generated")
    await cases["like"].like("adv-1", principal("bob"))
    await cases["review"].create("adv-1", ReviewRequestDTO(4, "Добре"), principal("bob"))
    state.buffer.changed.clear()
    await handler.handle([{**document, "title": "Mirefen II", "version": 2}], "generated")
    activity = await cases["adventure_activity"].handle("adv-1", None)
    assert (activity.likes_count, activity.reviews_count) == (1, 1)
    assert "adv-1" in state.buffer.changed


# --- видалення адміністратором ---


async def test_delete_data_is_admin_only_and_never_everything() -> None:
    cases, state = user_use_cases()
    request = PurgeRequestDTO(PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), tag="horror"))
    with pytest.raises(AccessDenied):
        await cases["delete_data"].plan(request, principal("bob"))
    admin = principal("admin", Role.ADMIN)
    plan = await cases["delete_data"].plan(request, admin)
    assert plan.executed is False and state.purge.requests[-1].execute is False
    assert (await cases["delete_data"].execute(request, admin)).executed is True
    with pytest.raises(ValidationError):
        await cases["delete_data"].execute(PurgeRequestDTO(PurgeCriteria(everything=True)), admin)
    report = await cases["delete_data"].delete_adventure("adv-9", admin)
    assert report.executed and state.purge.requests[-1].criteria.ids == ("adv-9",)
    state.purge.matched = 0
    with pytest.raises(EntityNotFound):
        await cases["delete_data"].delete_adventure("adv-10", admin)


async def test_purge_cascades_to_activity_and_likes() -> None:
    from tests.unit.fakes import FakeCacheStore, FakeGraphRepository, FakeLikeRepository, FakeQueue, FakeActivityRepository
    from app.application.commands import PurgeDocumentsHandler

    from tests.unit.fakes import FakeSearchIndex, repository_registry

    repositories = repository_registry()
    keys = ShardKeyService()
    adventures = [StorageCheck.sample(keys) for _ in range(3)]
    await repositories[DocumentKind.ADVENTURE].add_many(adventures)
    activity, likes = FakeActivityRepository(), FakeLikeRepository()
    for adventure in adventures:
        await activity.add_counts({adventure.adventure_id: ActivityDelta(likes=1)})
        await likes.add(Like("u1", adventure.adventure_id))
    handler = PurgeDocumentsHandler(
        erasers=repositories, indexes={k: FakeSearchIndex() for k in DocumentKind if k.is_indexed},
        graph=FakeGraphRepository(), cache=FakeCacheStore(), publisher=FakeQueue(), shard_keys=keys,
        activity=activity, likes=likes)
    target = adventures[0].adventure_id
    report = await handler.handle(PurgeRequestDTO(
        PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), ids=(target,)), execute=True))
    assert report.deleted["adventure"] == 1 and (report.activity_deleted, report.likes_deleted) == (1, 1)
    assert target not in activity.items and len(likes.likes) == 2
    report = await handler.handle(PurgeRequestDTO(PurgeCriteria(everything=True), execute=True))
    assert (report.activity_deleted, report.likes_deleted) == (2, 2)


def test_purge_conditions_from_a_request() -> None:
    from app.application.dto import purge_criteria_from_request

    criteria = purge_criteria_from_request({"kinds": ["adventure"], "origins": ["generated"],
                                            "older_than": "2026-11-28", "zone": "2", "tag": "horror"})
    assert criteria.kinds == (DocumentKind.ADVENTURE,) and criteria.zone == 2
    assert criteria.created_before == datetime(2026, 11, 28, tzinfo=timezone.utc)
    for bad in ({"kinds": ["planet"]}, {"older_than": "вчора"}, {"zone": "x"}, {"all": True}):
        with pytest.raises(ValidationError):
            purge_criteria_from_request(bad)
    assert "ключі a1" in PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), ids=("a1",)).describe()
    assert PurgeCriteria(kinds=(DocumentKind.ADVENTURE, DocumentKind.MONSTER), ids=("a1",)).validate(3)


# --- адаптери: ODM на базі в пам'яті, сеанси й буфер на fakeredis ---


@pytest.fixture
async def odm_database():
    from tests.mongo_fake import bound_database

    database = await bound_database()
    yield database
    from tests.conftest import OfflineDatabase
    from app.infrastructure.persistence.orm import bind_document_models

    await bind_document_models(OfflineDatabase(), create_indexes=False)


async def test_user_and_like_repositories_on_the_odm(odm_database) -> None:
    from app.infrastructure.persistence import MongoLikeRepository, MongoUserRepository

    users = MongoUserRepository()
    assert await users.add(User(user_id="u1", login="bob", password_hash="h"))
    assert not await users.add(User(user_id="u2", login="bob", password_hash="h"))  # унікальний логін
    assert (await users.find_by_login("bob")).user_id == "u1" and await users.get("nobody") is None
    assert await users.set_role("bob", Role.ADMIN) and (await users.get("u1")).role is Role.ADMIN
    assert await users.count_users() == 1 and [u.login for u in await users.list_users()] == ["bob"]
    likes = MongoLikeRepository()
    assert await likes.add(Like("u1", "a1")) and not await likes.add(Like("u1", "a1"))
    assert await likes.add(Like("u2", "a1")) and await likes.liked("u1", ["a1", "a2"]) == {"a1"}
    assert await likes.count_for(["a1", "a2"]) == {"a1": 2}
    assert await likes.remove("u1", "a1") and not await likes.remove("u1", "a1")
    assert await likes.delete_for(["a1"]) == 1 and await likes.count_for(["a1"]) == {}


async def test_activity_repository_on_the_odm(odm_database) -> None:
    from app.infrastructure.persistence import MongoActivityRepository

    keys = ShardKeyService()
    activity = MongoActivityRepository(shard_key_of=keys.key_value)
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    assert await activity.add_review("a1", UserReview("u1", "bob", 4, "ok", created_at=now))
    assert not await activity.add_review("a1", UserReview("u1", "bob", 5, "ще раз", created_at=now))
    assert await activity.add_review("a1", UserReview("u2", "ann", 2, "meh", created_at=now))
    current = await activity.get("a1")
    assert (current.reviews_count, current.rating_sum, current.shard_key) == (2, 6, keys.key_value("a1"))
    assert [r.login for r in (await activity.get("a1", reviews_limit=1)).reviews] == ["ann"]
    assert (await activity.get("a1", reviews_limit=0)).reviews == []
    assert (await activity.review_of("a1", "u2")).text == "meh"
    assert await activity.edit_review("a1", "u2", 5, "better", now)
    assert (await activity.get("a1")).rating_avg == 4.5
    assert (await activity.remove_review("a1", "u1")).rating == 4 and await activity.remove_review("a1", "u1") is None
    assert ((await activity.get("a1")).reviews_count, (await activity.get("a1")).rating_sum) == (1, 5)
    assert not await activity.edit_review("a1", "u9", 3, "", now)
    await activity.add_counts({"a1": ActivityDelta(likes=1, downloads=2), "a2": ActivityDelta(downloads=1)})
    await activity.add_counts({"a1": ActivityDelta(downloads=1)})
    counters = {a.adventure_id: (a.likes_count, a.downloads_count) for a in await activity.get_many(["a1", "a2"])}
    assert counters == {"a1": (1, 3), "a2": (0, 1)}
    await activity.set_likes({"a1": 5, "a3": 0})
    assert [a.likes_count for a in await activity.get_many(["a1", "a3"])] == [5]  # для a3 документ не створено
    assert await activity.delete_for(["a2"]) == 1 and await activity.delete_all() == 1


async def test_session_store_and_activity_buffer_on_redis() -> None:
    import fakeredis

    from app.infrastructure.auth import RedisSessionStore
    from app.infrastructure.persistence import RedisActivityBuffer

    server = fakeredis.FakeServer()
    raw = fakeredis.FakeAsyncRedis(server=server)
    store = RedisSessionStore(fakeredis.FakeAsyncRedis(server=server, decode_responses=True))
    token = await store.issue(Session("u1", "bob", Role.ADMIN, 1.5), 60)
    key = f"auth:session:{store.key_of(token)}"
    assert await raw.ttl(key) == 60 and token not in key  # у Redis лише хеш токена
    assert await store.resolve(token) == Session("u1", "bob", Role.ADMIN, 1.5)
    await store.revoke(token)
    assert await store.resolve(token) is None and await store.resolve("") is None
    old = await store.issue(Session("u1", "bob", Role.ADMIN, time.time() - 5), 60)
    await store.revoke_user("u1")  # зміна ролі чи пароля закриває всі видані сеанси
    assert await store.resolve(old) is None and await raw.ttl("auth:revoked:u1") == -1  # не витісняється
    fresh = await store.issue(Session("u1", "bob", Role.USER, time.time() + 1), 60)
    assert (await store.resolve(fresh)).role is Role.USER
    assert [await store.register_failure("bob", 900) for _ in range(2)] == [1, 2]
    assert await raw.ttl("auth:failures:bob") == 900
    await store.reset_failures("bob")
    assert await store.failures("bob") == 0

    buffer = RedisActivityBuffer(raw)
    await buffer.add_downloads("a1")
    await buffer.add_downloads("a1", 2)
    await buffer.add_downloads("a2")
    assert await buffer.pending_downloads(["a1", "a2", "a3"]) == {"a1": 3, "a2": 1}
    first = await buffer.drain_downloads(1)
    rest = await buffer.drain_downloads(10)
    assert {**first, **rest} == {"a1": 3, "a2": 1} and len(first) == 1
    await buffer.restore_downloads({"a1": 3})
    assert await buffer.pending_downloads(["a1"]) == {"a1": 3}
    assert await buffer.take_changed(10) == ["a1", "a2"] and await buffer.take_changed(10) == []
    await buffer.mark_changed(["a5"])
    assert await buffer.with_activity(["a1", "a5", "a9"]) == ["a1", "a5"]


async def test_console_role_and_password_changes_close_sessions(odm_database) -> None:
    from app.infrastructure.persistence import MongoUserRepository
    from tools.users.__main__ import parse_args, run

    class Container:
        accounts_in_postgres = False

        async def connect_documents(self) -> None:
            return None

    users = MongoUserRepository()
    await users.add(User(user_id="u1", login="bob", password_hash="h"))
    sessions = FakeSessionStore()
    token = await sessions.issue(Session("u1", "bob", Role.USER, 1.0), 60)
    assert await run(parse_args(["role", "--login", "Bob", "--role", "admin"]), Container(), sessions=sessions) == 0
    assert await sessions.resolve(token) is None and (await users.get("u1")).role is Role.ADMIN
    assert await run(parse_args(["role", "--login", "nobody", "--role", "admin"]), Container(), sessions=sessions) == 2
    token = await sessions.issue(Session("u1", "bob", Role.ADMIN, 2.0), 60)
    answers = iter(["new-password-1"] * 2)
    code = await run(parse_args(["password", "--login", "bob"]), Container(), ask=lambda _: next(answers),
                     sessions=sessions)
    assert code == 0 and await sessions.resolve(token) is None and (await users.get("u1")).password_hash != "h"


async def test_console_creates_admin_in_the_store_the_app_reads() -> None:
    """ACCOUNTS_STORE=postgres (кластер): засіб пише в те саме сховище, що й вхід
    застосунку, а не в колекцію users документного сховища."""
    from tests.unit.fakes import FakeUserRepository
    from tools.users.__main__ import parse_args, run

    accounts = FakeUserRepository()

    class Container:
        accounts_in_postgres = True

        def account_repositories(self):
            return accounts, None

        async def connect_documents(self) -> None:
            raise AssertionError("облікові записи в PostgreSQL: документне сховище не потрібне")

    answers = iter(["admin-password-1"] * 2)
    code = await run(parse_args(["create", "--login", "Admin", "--role", "admin"]), Container(),
                     ask=lambda _: next(answers), sessions=FakeSessionStore())
    created = await accounts.find_by_login("admin")
    assert code == 0 and created is not None and created.role is Role.ADMIN


async def test_scrypt_hashes_are_salted_and_verified() -> None:
    from app.application.commands.users import LoginHandler
    from app.infrastructure.auth import ScryptPasswordHasher

    hasher = ScryptPasswordHasher()
    first, second = await hasher.hash("password123"), await hasher.hash("password123")
    assert first != second and first.startswith("scrypt$16384$8$1$")  # сіль різна
    assert await hasher.verify("password123", first) and not await hasher.verify("password124", first)
    assert not await hasher.verify("password123", "garbage")
    assert not await hasher.verify("password123", LoginHandler.DUMMY_HASH)


# --- маршрути ---


@pytest.fixture
def api():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.presentation.rest import RouteRegistry

    adventures, ids = adventure_store()
    cases, state = user_use_cases(adventures)

    class Rate:
        async def handle(self, setting):
            return setting

        async def current(self, source_name="generator"):
            from app.application.dto import RateSettingDTO

            return RateSettingDTO(100)

    registry = RouteRegistry()
    stub = SimpleNamespace(handle=None)
    registry.bind(SimpleNamespace(
        search_adventures=stub, search_monsters=stub, search_encounters=stub, adventure_card=stub,
        monster_card=stub, character_card=stub, author_card=stub, recommendations=stub, play_statistics=stub,
        niche_analytics=stub, live_stats=stub, configure_rate=Rate(), search_logs=stub, tail_logs=stub,
        log_levels=stub, configure_log_level=stub, **cases,
    ))
    app = FastAPI()
    registry.register(app)
    return TestClient(app, raise_server_exceptions=False), ids, state


def test_auth_flow_and_role_guards(api) -> None:
    client, (a1, _), state = api
    assert client.get("/api/auth/me").json() == {"user": None}
    assert client.post(f"/api/adventures/{a1}/like").status_code == 401
    assert client.post("/api/rate", json={"documents_per_second": 500}).status_code == 401
    assert client.get("/api/logs").status_code == 401
    assert client.post("/api/auth/register", json={"login": "Dana", "password": "dana-password"}).status_code == 201
    assert client.post("/api/auth/register", json={"login": "dana", "password": "dana-password"}).status_code == 409
    assert client.post("/api/auth/register", json={"login": "d", "password": "1"}).status_code == 422
    login = client.post("/api/auth/login", json={"login": "dana", "password": "dana-password"})
    cookie = login.headers["set-cookie"].lower()
    assert login.status_code == 200 and "httponly" in cookie and "samesite=strict" in cookie
    assert client.get("/api/auth/me").json()["user"]["role"] == "user"
    assert client.post("/api/rate", json={"documents_per_second": 500}).status_code == 403
    assert client.post(f"/api/adventures/{a1}/like").json()["likes_count"] == 1
    assert client.post(f"/api/adventures/{a1}/reviews", json={"rating": 5, "text": "Клас"}).status_code == 201
    assert client.post(f"/api/adventures/{a1}/reviews", json={"rating": 5}).status_code == 409
    assert client.patch(f"/api/adventures/{a1}/reviews/me", json={"rating": 4}).json()["rating_avg"] == 4.0
    assert client.post(f"/api/adventures/{a1}/download").json()["downloads_count"] == 1
    assert client.delete(f"/api/adventures/{a1}").status_code == 403
    assert client.post("/api/admin/purge/plan", json={"kinds": ["adventure"], "tag": "horror"}).status_code == 403
    activity = client.get(f"/api/adventures/{a1}/activity").json()
    assert activity["liked"] and activity["my_review"]["rating"] == 4
    assert client.delete(f"/api/adventures/{a1}/like").json()["likes_count"] == 0
    assert client.post("/api/auth/logout").status_code == 200
    assert client.get("/api/auth/me").json() == {"user": None}


def test_bearer_token_admin_and_throttling(api) -> None:
    client, (a1, _), state = api
    token = client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).json()["token"]
    client.cookies.clear()
    headers = {"Authorization": f"Bearer {token}"}
    assert client.post("/api/rate", json={"documents_per_second": 500}, headers=headers).status_code == 200
    assert client.post("/api/admin/purge/plan", json={"kinds": ["adventure"], "tag": "horror"},
                       headers=headers).json()["executed"] is False
    assert client.delete(f"/api/adventures/{a1}", headers=headers).json()["executed"] is True
    for _ in range(5):
        assert client.post("/api/auth/login", json={"login": "bob", "password": "wrong-pass"}).status_code == 401
    blocked = client.post("/api/auth/login", json={"login": "bob", "password": "password123"})
    assert blocked.status_code == 429 and blocked.json()["retry_after"] == 900


def test_shard_routes_follow_the_role_matrix(api) -> None:
    """Панель «Шарди» в «Кузні»: гість — 401, користувач — 403, адміністратор
    читає розміщення й змінює кількість шардів; 1–3, інакше 422; без шардування — 409."""
    client, _, state = api
    assert client.get("/api/admin/shards").status_code == 401
    assert client.post("/api/admin/shards", json={"shards": 1}).status_code == 401
    assert client.post("/api/auth/login", json={"login": "bob", "password": "password123"}).status_code == 200
    assert client.get("/api/admin/shards").status_code == 403
    assert client.post("/api/admin/shards", json={"shards": 1}).status_code == 403
    assert state.shards.calls == []
    client.post("/api/auth/logout")
    assert client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).status_code == 200

    current = client.get("/api/admin/shards").json()
    assert current["in_use"] == 3 and current["settled"] is True and current["zones"]["zone3"] == ["shard3"]
    moved = client.post("/api/admin/shards", json={"shards": 1})
    assert moved.status_code == 200 and state.shards.calls == [1]
    assert moved.json()["in_use"] == 1 and moved.json()["settled"] is False and moved.json()["draining"] == 8
    assert client.post("/api/admin/shards", json={"shards": 4}).status_code == 422
    assert client.post("/api/admin/shards", json={"shards": "two"}).status_code == 422
    assert client.post("/api/admin/shards", json={}).status_code == 422
    assert state.shards.calls == [1]
    state.shards.available = False
    assert client.get("/api/admin/shards").json()["available"] is False
    assert client.post("/api/admin/shards", json={"shards": 2}).status_code == 409
