"""Користувачі й дії користувачів (блок K) на справжніх сховищах: моделі ODM,
унікальність логіна й лайка під одночасними запитами, атомарні відгуки й
лічильники на гарячому документі, сеанси Redis OM, повторна доставка пригоди.

    MONGO_URI=mongodb://localhost:27017 CACHE_URL=redis://localhost:6379/15 \\
    python -m pytest tests/integration/test_users_activity.py
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from datetime import datetime, timezone

import pytest

from app.domain.entities import Like, User, UserReview
from app.domain.services import ShardKeyService
from app.domain.values import ActivityDelta, DocumentKind, Role, Session
from app.infrastructure.config import Container, Settings
from workers.storage_check import StorageCheck

pytestmark = pytest.mark.integration
KEYS = ShardKeyService()


def _needs(*names: str):
    missing = [n for n in names if n not in os.environ]
    return pytest.mark.skipif(bool(missing), reason=f"потребує {', '.join(missing)}")


@pytest.fixture
async def container():
    container = Container(Settings.from_env({**os.environ, "MONGO_DATABASE": "dnd_test_users"}))
    await container.connect_documents()
    from app.infrastructure.persistence.orm import bind_document_models

    await bind_document_models(container.documents_database(), create_indexes=True)
    yield container
    await container.documents_database().client.drop_database("dnd_test_users")
    await container.shutdown()


@_needs("MONGO_URI")
async def test_concurrent_registration_of_one_login_creates_one_user(container) -> None:
    from app.infrastructure.persistence import MongoUserRepository

    users = MongoUserRepository()
    attempts = [User(user_id=str(uuid.uuid4()), login="race", password_hash="h") for _ in range(10)]
    results = await asyncio.gather(*(users.add(u) for u in attempts))
    assert sum(results) == 1 and await users.count_users() == 1


@_needs("MONGO_URI")
async def test_concurrent_likes_of_one_user_give_one_like(container) -> None:
    from app.infrastructure.persistence import MongoLikeRepository

    likes = MongoLikeRepository()
    results = await asyncio.gather(*(likes.add(Like("u1", "a1")) for _ in range(20)))
    assert sum(results) == 1 and await likes.count_for(["a1"]) == {"a1": 1}


@_needs("MONGO_URI")
async def test_hot_document_counters_and_reviews(container) -> None:
    """Гарячий документ: 200 одночасних $inc не губляться; одночасні відгуки
    різних користувачів — усі в масиві з правильною сумою оцінок, а повторний
    відгук того самого користувача — лише один."""
    activity = container.activity_repository()
    adventure_id = str(uuid.uuid4())
    await asyncio.gather(*(activity.add_counts({adventure_id: ActivityDelta(downloads=1)}) for _ in range(200)))
    assert (await activity.get(adventure_id)).downloads_count == 200
    now = datetime.now(timezone.utc)
    reviews = [UserReview(f"u{i}", f"user{i}", 1 + i % 5, "текст", created_at=now) for i in range(30)]
    assert all(await asyncio.gather(*(activity.add_review(adventure_id, r) for r in reviews)))
    same = await asyncio.gather(*(activity.add_review(adventure_id, UserReview("dup", "dup", 5, "", created_at=now))
                                  for _ in range(10)))
    assert sum(same) == 1
    current = await activity.get(adventure_id)
    assert current.reviews_count == 31 and current.rating_sum == sum(r.rating for r in reviews) + 5
    assert current.shard_key == KEYS.key_value(adventure_id)
    edits = await asyncio.gather(*(activity.edit_review(adventure_id, "u0", rating, "змінено", now) for rating in (2, 3, 4)))
    assert any(edits)
    current = await activity.get(adventure_id)
    assert current.rating_sum == sum(r.rating for r in current.reviews)  # сума завжди відповідає масиву


@_needs("MONGO_URI")
async def test_redelivered_adventure_does_not_touch_activity(container) -> None:
    """Активність лежить окремо від пригоди: заміна документа пригоди новою
    версією з черги не змінює лайків і відгуків."""
    adventures = container.repository(DocumentKind.ADVENTURE)
    activity = container.activity_repository()
    adventure = StorageCheck.sample(KEYS)
    await adventures.add(adventure)
    await activity.add_counts({adventure.adventure_id: ActivityDelta(likes=3)})
    adventure.title, adventure.provenance.version = "Нова версія", adventure.provenance.version + 1
    await adventures.add(adventure)
    assert (await adventures.get(adventure.adventure_id)).title == "Нова версія"
    assert (await activity.get(adventure.adventure_id)).likes_count == 3


@_needs("CACHE_URL")
async def test_sessions_expire_and_are_revoked() -> None:
    from app.infrastructure.auth import RedisSessionStore

    container = Container(Settings.from_env())
    store = RedisSessionStore(container.redis_text())
    user_id = f"it-{uuid.uuid4()}"  # позначка закриття сеансів живе довше за тест — свій користувач на запуск
    token = await store.issue(Session(user_id, "admin", Role.ADMIN, time.time()), 2)
    assert (await store.resolve(token)).role is Role.ADMIN
    await asyncio.sleep(2.5)
    assert await store.resolve(token) is None  # термін сеансу — час життя ключа Redis
    token = await store.issue(Session(user_id, "admin", Role.ADMIN, time.time()), 60)
    await store.revoke(token)
    assert await store.resolve(token) is None
    first, second = [await store.issue(Session(user_id, "admin", Role.ADMIN, time.time()), 60) for _ in range(2)]
    await asyncio.sleep(0.01)
    await store.revoke_user(user_id)  # зміна ролі: усі сеанси користувача закрито
    assert await store.resolve(first) is None and await store.resolve(second) is None
    await asyncio.sleep(0.01)
    fresh = await store.issue(Session(user_id, "admin", Role.USER, time.time()), 60)
    assert (await store.resolve(fresh)).role is Role.USER
    await container.redis_text().delete(f"auth:revoked:{user_id}")
    await container.shutdown()
