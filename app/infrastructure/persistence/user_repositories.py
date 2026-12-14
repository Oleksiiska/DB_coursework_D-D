"""Репозиторії користувачів, лайків і активності пригод (блок K) на ODM Beanie.

Прості операції — вставка, пошук за ключем чи полем, видалення — виконують
моделі Beanie. Атомарні зміни одного документа (відгук разом із сумою оцінок,
лічильники) — одна операція оновлення з умовою у фільтрі: між перевіркою й
записом ніхто не вклинюється, і блокування документа сховище тримає лише
на час цієї операції (п. 4.4).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Mapping, Sequence, TypeVar

from beanie import BulkWriter
from pymongo.errors import DuplicateKeyError

from app.domain.entities import AdventureActivity, Like, User, UserReview
from app.domain.errors import StorageUnavailable
from app.domain.values import PRIMARY_PARTITION, ActivityDelta, Role
from app.infrastructure.persistence.mongo_repository import MongoCrudRepository, _deadline
from app.infrastructure.persistence.orm import (
    ActivityDocument,
    LikeDocument,
    OdmDocumentMapper,
    UserDocument,
)

log = logging.getLogger("db.mongo")

R = TypeVar("R")

#: Скільки чекати на сховище в одній дії користувача, перш ніж відповісти 503
TIMEOUT_SECONDS = 5.0


async def _guarded(what: str, partition: str, operation: Callable[[], Awaitable[R]]) -> R:
    """Дія з межею часу; збій сховища — StorageUnavailable (відповідь 503), а
    не помилка 500: це стан середовища, а не помилка запиту (п. 4.4)."""
    try:
        with _deadline(TIMEOUT_SECONDS):
            return await operation()
    except StorageUnavailable:
        raise
    except Exception as error:  # noqa: BLE001 — переклад лише збоїв сховища
        if MongoCrudRepository.is_storage_failure(error):
            raise StorageUnavailable(f"{what}: сховище недоступне ({type(error).__name__})", (partition,)) from error
        raise


def _now() -> datetime:
    return datetime.now(timezone.utc)


class MongoUserRepository:
    """Реалізує порт `UserRepository`. Логін унікальний — унікальний індекс
    колекції users (модель UserDocument), тож дві одночасні реєстрації того
    самого логіна не створять двох користувачів."""

    def __init__(self) -> None:
        self._mapper = OdmDocumentMapper(UserDocument)

    async def get(self, user_id: str) -> User | None:
        document = await _guarded("users", PRIMARY_PARTITION, lambda: UserDocument.get(user_id))
        return self._mapper.from_model(document) if document is not None else None

    async def find_by_login(self, login: str) -> User | None:
        document = await _guarded("users", PRIMARY_PARTITION,
                                  lambda: UserDocument.find_one(UserDocument.login == login))
        return self._mapper.from_model(document) if document is not None else None

    async def add(self, user: User) -> bool:
        """False — логін (або ключ) уже зайнятий."""
        model = self._mapper.to_model(user)
        try:
            await _guarded("users", PRIMARY_PARTITION, model.insert)
        except DuplicateKeyError:
            return False
        return True

    async def set_role(self, login: str, role: Role) -> bool:
        result = await _guarded("users", PRIMARY_PARTITION, lambda: UserDocument.find_one(
            UserDocument.login == login).update({"$set": {"role": role.value}}))
        return bool(result is not None and result.matched_count)

    async def set_password_hash(self, login: str, password_hash: str) -> bool:
        result = await _guarded("users", PRIMARY_PARTITION, lambda: UserDocument.find_one(
            UserDocument.login == login).update({"$set": {"password_hash": password_hash}}))
        return bool(result is not None and result.matched_count)

    async def list_users(self, limit: int = 100) -> list[User]:
        documents = await _guarded("users", PRIMARY_PARTITION,
                                   lambda: UserDocument.find_all().sort("+login").limit(limit).to_list())
        return [self._mapper.from_model(document) for document in documents]

    async def count_users(self) -> int:
        return await _guarded("users", PRIMARY_PARTITION, UserDocument.find_all().count)


class MongoLikeRepository:
    """Реалізує порт `LikeRepository`. Ключ документа — «користувач:пригода»,
    тож другий лайк того самого користувача не вставити: одночасні запити
    дають один лайк, а не два (відмова вставки DuplicateKey — «уже є»)."""

    def __init__(self) -> None:
        self._mapper = OdmDocumentMapper(LikeDocument)

    async def add(self, like: Like) -> bool:
        if like.created_at is None:
            like.created_at = _now()
        model = self._mapper.to_model(like)
        try:
            await _guarded("likes", PRIMARY_PARTITION, model.insert)
        except DuplicateKeyError:
            return False
        return True

    async def remove(self, user_id: str, adventure_id: str) -> bool:
        key = Like(user_id=user_id, adventure_id=adventure_id).key
        result = await _guarded("likes", PRIMARY_PARTITION, lambda: LikeDocument.find_one({"_id": key}).delete())
        return bool(result is not None and result.deleted_count)

    async def liked(self, user_id: str, adventure_ids: Sequence[str]) -> set[str]:
        keys = [Like(user_id=user_id, adventure_id=a).key for a in adventure_ids]
        if not keys:
            return set()
        documents = await _guarded("likes", PRIMARY_PARTITION,
                                   lambda: LikeDocument.find({"_id": {"$in": keys}}).to_list())
        return {document.adventure_id for document in documents}

    async def count_for(self, adventure_ids: Sequence[str]) -> dict[str, int]:
        """Кількість лайків кожної пригоди — за індексом adventure_id; основа
        звіряння лічильника likes_count."""
        if not adventure_ids:
            return {}
        rows = await _guarded("likes", PRIMARY_PARTITION, lambda: LikeDocument.find(
            {"adventure_id": {"$in": list(adventure_ids)}}).aggregate(
            [{"$group": {"_id": "$adventure_id", "n": {"$sum": 1}}}]).to_list())
        return {row["_id"]: int(row["n"]) for row in rows}

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        if not adventure_ids:
            return 0
        result = await _guarded("likes", PRIMARY_PARTITION, lambda: LikeDocument.find(
            {"adventure_id": {"$in": list(adventure_ids)}}).delete())
        return int(result.deleted_count) if result is not None else 0

    async def delete_all(self) -> int:
        result = await _guarded("likes", PRIMARY_PARTITION, lambda: LikeDocument.find_all().delete())
        return int(result.deleted_count) if result is not None else 0


class MongoActivityRepository:
    """Реалізує порт `ActivityRepository`.

    Колекція adventure_activity шардована тим самим ключем, що й пригоди:
    кожен запит містить і _id, і shard_key, тож маршрутизатор надсилає його
    на один шард (зону пригоди). Відгук додається, змінюється й видаляється
    однією операцією разом із сумою оцінок і кількістю відгуків:

    * додати — фільтр «у документі ще немає відгуку цього користувача»; якщо
      документ є, а умова не виконується, вставка з upsert отримує DuplicateKey —
      це і є «відгук уже залишено»; два одночасні відгуки різних користувачів
      обидва потрапляють у масив;
    * змінити й видалити — фільтр з попередньою оцінкою відгуку (оптимістична
      перевірка): якщо між читанням і записом відгук змінився, операція нічого
      не знаходить і повторюється з новим читанням.
    """

    #: Скільки разів повторювати оптимістичну зміну відгуку
    EDIT_ATTEMPTS = 3
    #: Поля документа активності, крім масиву відгуків
    COUNTER_FIELDS = ("adventure_id", "shard_key", "likes_count", "downloads_count", "reviews_count", "rating_sum",
                      "updated_at")

    def __init__(self, shard_key_of: Callable[[str], str] | None = None,
                 partition_of: Callable[[str], str] | None = None) -> None:
        self._mapper = OdmDocumentMapper(ActivityDocument)
        self._shard_key_of = shard_key_of
        self._partition_of = partition_of

    def _partition(self, adventure_id: str) -> str:
        return self._partition_of(adventure_id) if self._partition_of is not None else PRIMARY_PARTITION

    def _by_id(self, adventure_id: str) -> dict[str, Any]:
        query: dict[str, Any] = {"_id": adventure_id}
        if self._shard_key_of is not None:
            query["shard_key"] = self._shard_key_of(adventure_id)
        return query

    def _by_ids(self, adventure_ids: Sequence[str]) -> dict[str, Any]:
        query: dict[str, Any] = {"_id": {"$in": list(adventure_ids)}}
        if self._shard_key_of is not None:
            query["shard_key"] = {"$in": sorted({self._shard_key_of(a) for a in adventure_ids})}
        return query

    def _on_insert(self, adventure_id: str) -> dict[str, Any]:
        """Поля нового документа активності, крім тих, що змінює сама операція."""
        return {"adventure_id": adventure_id}

    async def get(self, adventure_id: str, reviews_limit: int | None = None,
                  fresh: bool = True) -> AdventureActivity | None:
        """Документ активності; з reviews_limit — лише останні N відгуків
        (проєкція $slice): гаряча пригода не передає тисячі відгуків щоразу.
        fresh=False — читання з вторинного вузла шарда, якщо він є
        (secondaryPreferred; без реплік — з первинного)."""
        collection = ActivityDocument.get_pymongo_collection()
        if not fresh:
            from pymongo import ReadPreference

            collection = collection.with_options(read_preference=ReadPreference.SECONDARY_PREFERRED)
        projection = None
        if reviews_limit is not None:
            # усі поля явно + зріз масиву: однаково в MongoDB і в базі тестів у пам'яті
            projection = {name: 1 for name in self.COUNTER_FIELDS}
            projection["reviews"] = {"$slice": -reviews_limit if reviews_limit else 0}
        document = await _guarded("adventure_activity", self._partition(adventure_id),
                                  lambda: collection.find_one(self._by_id(adventure_id), projection))
        return self._mapper.to_entity(document) if document is not None else None

    async def get_many(self, adventure_ids: Sequence[str]) -> list[AdventureActivity]:
        if not adventure_ids:
            return []
        collection = ActivityDocument.get_pymongo_collection()

        async def read() -> list[dict]:
            projection = {name: 1 for name in self.COUNTER_FIELDS}
            return await collection.find(self._by_ids(adventure_ids), projection).to_list(None)

        documents = await _guarded("adventure_activity", PRIMARY_PARTITION, read)
        return [self._mapper.to_entity(document) for document in documents]

    async def review_of(self, adventure_id: str, user_id: str) -> UserReview | None:
        """Відгук користувача — проєкцією $elemMatch, без решти масиву."""
        collection = ActivityDocument.get_pymongo_collection()
        document = await _guarded("adventure_activity", self._partition(adventure_id), lambda: collection.find_one(
            {**self._by_id(adventure_id), "reviews.user_id": user_id},
            {"reviews": {"$elemMatch": {"user_id": user_id}}, "adventure_id": 1}))
        if not document or not document.get("reviews"):
            return None
        return self._mapper.to_entity({"_id": adventure_id, **document}).reviews[0]

    # --- відгуки ---

    async def add_review(self, adventure_id: str, review: UserReview) -> bool:
        """False — цей користувач уже залишив відгук на пригоду."""
        query = {**self._by_id(adventure_id), "reviews.user_id": {"$ne": review.user_id}}
        review_document = self._review_document(review)
        update = {
            "$push": {"reviews": review_document},
            "$inc": {"reviews_count": 1, "rating_sum": review.rating},
            "$set": {"updated_at": review.created_at or _now()},
            "$setOnInsert": self._on_insert(adventure_id),
        }
        try:
            await _guarded("adventure_activity", self._partition(adventure_id),
                           lambda: ActivityDocument.find_one(query).update(update, upsert=True))
        except DuplicateKeyError:
            return False
        return True

    async def edit_review(self, adventure_id: str, user_id: str, rating: int, text: str,
                          edited_at: datetime) -> bool:
        """False — відгуку цього користувача немає."""
        for _ in range(self.EDIT_ATTEMPTS):
            previous = await self.review_of(adventure_id, user_id)
            if previous is None:
                return False
            query = {**self._by_id(adventure_id),
                     "reviews": {"$elemMatch": {"user_id": user_id, "rating": previous.rating}}}
            update = {
                "$set": {"reviews.$.rating": rating, "reviews.$.text": text, "reviews.$.edited_at": edited_at,
                         "updated_at": edited_at},
                "$inc": {"rating_sum": rating - previous.rating},
            }
            result = await _guarded("adventure_activity", self._partition(adventure_id),
                                    lambda: ActivityDocument.find_one(query).update(update))
            if result is not None and result.matched_count:
                return True
        log.warning("активність %s: відгук %s змінювався одночасно %d разів поспіль", adventure_id, user_id,
                    self.EDIT_ATTEMPTS)
        return False

    async def remove_review(self, adventure_id: str, user_id: str) -> UserReview | None:
        """Видалений відгук; None — відгуку немає."""
        for _ in range(self.EDIT_ATTEMPTS):
            previous = await self.review_of(adventure_id, user_id)
            if previous is None:
                return None
            query = {**self._by_id(adventure_id),
                     "reviews": {"$elemMatch": {"user_id": user_id, "rating": previous.rating}}}
            update = {
                "$pull": {"reviews": {"user_id": user_id}},
                "$inc": {"reviews_count": -1, "rating_sum": -previous.rating},
                "$set": {"updated_at": _now()},
            }
            result = await _guarded("adventure_activity", self._partition(adventure_id),
                                    lambda: ActivityDocument.find_one(query).update(update))
            if result is not None and result.matched_count:
                return previous
        return None

    @staticmethod
    def _review_document(review: UserReview) -> dict[str, Any]:
        return {"user_id": review.user_id, "login": review.login, "rating": review.rating, "text": review.text,
                "created_at": review.created_at, "edited_at": review.edited_at}

    # --- лічильники ---

    async def add_counts(self, changes: Mapping[str, ActivityDelta]) -> int:
        """Приріст лайків і завантажень пакетом (невпорядкований bulkWrite через
        BulkWriter моделі): кожна пригода — одна атомарна операція $inc з
        вставкою, тож одночасні прирости одного документа не губляться."""
        changes = {key: delta for key, delta in changes.items() if not delta.is_zero}
        if not changes:
            return 0
        now = _now()

        async def write() -> None:
            async with BulkWriter(ordered=False) as writer:
                for adventure_id, delta in sorted(changes.items()):
                    await ActivityDocument.find_one(self._by_id(adventure_id)).update(
                        {"$inc": {"likes_count": delta.likes, "downloads_count": delta.downloads},
                         "$set": {"updated_at": now}, "$setOnInsert": self._on_insert(adventure_id)},
                        upsert=True, bulk_writer=writer)

        partitions = sorted({self._partition(adventure_id) for adventure_id in changes})
        await _guarded("adventure_activity", partitions[0] if len(partitions) == 1 else PRIMARY_PARTITION, write)
        return len(changes)

    async def set_likes(self, counts: Mapping[str, int]) -> int:
        """Звіряння: лічильник лайків = кількість документів у likes. Документ
        активності не створюється, якщо його ще немає й лайків нуль."""
        if not counts:
            return 0

        async def write() -> None:
            async with BulkWriter(ordered=False) as writer:
                for adventure_id, count in sorted(counts.items()):
                    await ActivityDocument.find_one(self._by_id(adventure_id)).update(
                        {"$set": {"likes_count": int(count)}, "$setOnInsert": self._on_insert(adventure_id)},
                        upsert=count > 0, bulk_writer=writer)

        await _guarded("adventure_activity", PRIMARY_PARTITION, write)
        return len(counts)

    # --- видалення (каскад видалення пригод) ---

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        if not adventure_ids:
            return 0
        result = await _guarded("adventure_activity", PRIMARY_PARTITION,
                                lambda: ActivityDocument.find(self._by_ids(adventure_ids)).delete())
        return int(result.deleted_count) if result is not None else 0

    async def delete_all(self) -> int:
        result = await _guarded("adventure_activity", PRIMARY_PARTITION, lambda: ActivityDocument.find_all().delete())
        return int(result.deleted_count) if result is not None else 0
