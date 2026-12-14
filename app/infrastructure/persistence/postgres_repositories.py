"""Користувачі, лайки й активність пригод у PostgreSQL (етапи 16, 17).

Ті самі вихідні порти, що й у реалізації на MongoDB (`UserRepository`,
`LikeRepository`, `ActivityRepository`): композиційний корінь обирає
реалізацію змінною ACCOUNTS_STORE, а сценарії використання не змінюються.

Чим реляційна реалізація відрізняється:

* відгук разом із кількістю відгуків і сумою оцінок змінюється однією
  транзакцією двох таблиць; зміна й видалення беруть рядок відгуку під
  блокування (SELECT … FOR UPDATE) замість оптимістичного повтору;
* один лайк і один відгук на користувача тримає первинний ключ, цілісність
  посилань на користувача — зовнішні ключі;
* два пули з'єднань: запис і читання після власного запису — на primary
  (target_session_attrs=read-write серед усіх вузлів, тож після підвищення
  репліки з'єднання самі знаходять новий primary), а читання, якому досить
  трохи застарілих даних (гість на картці, перелік користувачів), — на
  standby, якщо він є (prefer-standby).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Mapping, Sequence, TypeVar
from urllib.parse import unquote, urlsplit

from app.domain.entities import AdventureActivity, Like, User, UserReview
from app.domain.errors import StorageUnavailable
from app.domain.values import ActivityDelta, Role
from app.infrastructure.persistence.orm.relational import ActivityRow, LikeRow, UserReviewRow, UserRow

log = logging.getLogger("db.postgres")

R = TypeVar("R")

#: Розділ у відповіді 503: реляційне сховище користувачів і активності
PARTITION = "postgres"
#: Скільки чекати на сховище в одній дії користувача, перш ніж відповісти 503
TIMEOUT_SECONDS = 5.0


def _now() -> datetime:
    return datetime.now(timezone.utc)


def parse_postgres_url(url: str) -> dict[str, Any]:
    """Адреса у формі libpq — `postgresql://user:password@host1:5432,host2:5432/db`
    (кілька вузлів через кому) — у складові: користувач, пароль, база, вузли."""
    parts = urlsplit(url)
    if parts.scheme not in ("postgresql", "postgres"):
        raise ValueError(f"POSTGRES_URL: очікується postgresql://…, отримано {url!r}")
    userinfo, _, hostlist = parts.netloc.rpartition("@")
    user, _, password = userinfo.partition(":")
    hosts = []
    for item in hostlist.split(","):
        host, _, port = item.strip().partition(":")
        if host:
            hosts.append(f"{host}:{int(port or 5432)}")
    if not hosts:
        raise ValueError(f"POSTGRES_URL: немає вузлів у {url!r}")
    return {"user": unquote(user) or "postgres", "password": unquote(password), "database": parts.path.lstrip("/") or "postgres",
            "hosts": hosts}


def redacted_postgres_url(url: str) -> str:
    """Адреса без пароля — для журналу."""
    try:
        parsed = parse_postgres_url(url)
    except ValueError:
        return "postgresql://…"
    return f"postgresql://{parsed['user']}:***@{','.join(parsed['hosts'])}/{parsed['database']}"


class PostgresEngines:
    """Пули з'єднань реляційного сховища: запис (primary) і читання (standby, якщо є).

    Обидва пули знають усі вузли; вузол обирає драйвер за атрибутом сеансу:
    read-write — лише той, що приймає запис, prefer-standby — репліка, а за її
    відсутності — primary. Перевірка з'єднання перед видачею з пулу (pre-ping)
    відкидає з'єднання з вузлом, що впав або перестав бути primary.
    """

    def __init__(self, url: str, pool_size: int = 5, timeout_seconds: float = 3.0) -> None:
        from sqlalchemy import URL
        from sqlalchemy.ext.asyncio import create_async_engine

        parsed = parse_postgres_url(url)
        self.hosts: list[str] = parsed["hosts"]
        self.url = url

        def engine(attrs: str):
            address = URL.create(
                "postgresql+asyncpg", username=parsed["user"], password=parsed["password"] or None,
                database=parsed["database"],
                query={"host": self.hosts if len(self.hosts) > 1 else self.hosts[0],
                       "target_session_attrs": attrs},
            )
            return create_async_engine(
                address, pool_size=pool_size, max_overflow=pool_size, pool_pre_ping=True, pool_recycle=300,
                connect_args={"timeout": timeout_seconds, "command_timeout": TIMEOUT_SECONDS,
                              "server_settings": {"application_name": "dnd-accounts"}},
            )

        self.write = engine("read-write")
        self.read = engine("prefer-standby")

    async def dispose(self) -> None:
        await self.write.dispose()
        await self.read.dispose()


def is_storage_failure(error: BaseException) -> bool:
    """Збій сховища (вузол недоступний, тайм-аут, вузол став репілкою), а не помилка запиту."""
    import asyncpg
    from sqlalchemy import exc

    if isinstance(error, (ConnectionError, OSError, asyncio.TimeoutError, TimeoutError)):
        return True
    if isinstance(error, exc.DBAPIError) and error.connection_invalidated:
        return True
    original = getattr(error, "orig", None)
    cause = getattr(original, "__cause__", None) if original is not None else None
    for candidate in (error, original, cause):
        if candidate is None:
            continue
        if isinstance(candidate, (asyncpg.exceptions.PostgresConnectionError, asyncpg.exceptions.CannotConnectNowError,
                                  asyncpg.exceptions.ReadOnlySQLTransactionError,
                                  asyncpg.exceptions.AdminShutdownError, asyncpg.exceptions.InterfaceError,
                                  asyncpg.exceptions.TargetServerAttributeNotMatched, ConnectionError, OSError,
                                  TimeoutError, asyncio.TimeoutError)):
            return True
    return isinstance(error, (exc.InterfaceError, exc.OperationalError))


async def _guarded(what: str, operation: Callable[[], Awaitable[R]]) -> R:
    """Дія з межею часу; збій сховища — StorageUnavailable (відповідь 503)."""
    try:
        return await asyncio.wait_for(operation(), TIMEOUT_SECONDS)
    except StorageUnavailable:
        raise
    except Exception as error:  # noqa: BLE001 — переклад лише збоїв сховища
        if is_storage_failure(error):
            raise StorageUnavailable(f"{what}: реляційне сховище недоступне ({type(error).__name__})",
                                     (PARTITION,)) from error
        raise


def _session(engine: Any) -> Any:
    from sqlalchemy.ext.asyncio import AsyncSession

    return AsyncSession(engine, expire_on_commit=False)


class PostgresUserRepository:
    """Реалізує порт `UserRepository`. Логін унікальний — обмеження таблиці,
    тож дві одночасні реєстрації того самого логіна не створять двох
    користувачів: друга вставка нічого не змінює (ON CONFLICT DO NOTHING)."""

    def __init__(self, engines: PostgresEngines) -> None:
        self._engines = engines

    async def get(self, user_id: str) -> User | None:
        async def read() -> User | None:
            async with _session(self._engines.write) as session:
                row = await session.get(UserRow, user_id)
                return row.to_entity() if row is not None else None

        return await _guarded("users", read)

    async def find_by_login(self, login: str) -> User | None:
        from sqlalchemy import select

        async def read() -> User | None:
            async with _session(self._engines.write) as session:
                row = await session.scalar(select(UserRow).where(UserRow.login == login))
                return row.to_entity() if row is not None else None

        return await _guarded("users", read)

    async def add(self, user: User) -> bool:
        """False — логін (або ключ) уже зайнятий."""
        from sqlalchemy.dialects.postgresql import insert

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                result = await connection.execute(insert(UserRow).values(**UserRow.values_of(user))
                                                  .on_conflict_do_nothing())
                return result.rowcount == 1

        return await _guarded("users", write)

    async def _update(self, login: str, **values: Any) -> bool:
        from sqlalchemy import update

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                result = await connection.execute(update(UserRow).where(UserRow.login == login).values(**values))
                return result.rowcount > 0

        return await _guarded("users", write)

    async def set_role(self, login: str, role: Role) -> bool:
        return await self._update(login, role=role.value)

    async def set_password_hash(self, login: str, password_hash: str) -> bool:
        return await self._update(login, password_hash=password_hash)

    async def list_users(self, limit: int = 100) -> list[User]:
        """Перелік для адміністратора — з репліки: кілька секунд відставання тут не важать."""
        from sqlalchemy import select

        async def read() -> list[User]:
            async with _session(self._engines.read) as session:
                rows = await session.scalars(select(UserRow).order_by(UserRow.login).limit(limit))
                return [row.to_entity() for row in rows]

        return await _guarded("users", read)

    async def count_users(self) -> int:
        from sqlalchemy import func, select

        async def read() -> int:
            async with _session(self._engines.read) as session:
                return int(await session.scalar(select(func.count()).select_from(UserRow)) or 0)

        return await _guarded("users", read)

    # --- перенесення між сховищами (етап 16) ---

    async def count_users_exact(self) -> int:
        """Кількість з primary — для звірки міграції, де відставання репліки дало б хибну розбіжність."""
        from sqlalchemy import func, select

        async def read() -> int:
            async with _session(self._engines.write) as session:
                return int(await session.scalar(select(func.count()).select_from(UserRow)) or 0)

        return await _guarded("users", read)

    async def upsert_many(self, users: Sequence[User]) -> int:
        """Запис за ключем для міграції: наявний користувач оновлюється. Логін,
        зайнятий іншим ключем, — порушення унікальності, пакет відхиляється."""
        from sqlalchemy.dialects.postgresql import insert

        if not users:
            return 0

        async def write() -> int:
            statement = insert(UserRow).values([UserRow.values_of(u) for u in users])
            statement = statement.on_conflict_do_update(
                index_elements=[UserRow.user_id],
                set_={name: statement.excluded[name] for name in ("login", "password_hash", "role", "created_at",
                                                                  "is_active")})
            async with self._engines.write.begin() as connection:
                return (await connection.execute(statement)).rowcount

        return await _guarded("users", write)

    async def keys_after(self, after: str | None, size: int) -> list[User]:
        from sqlalchemy import select

        async def read() -> list[User]:
            query = select(UserRow).order_by(UserRow.user_id).limit(size)
            if after is not None:
                query = query.where(UserRow.user_id > after)
            async with _session(self._engines.write) as session:
                return [row.to_entity() for row in await session.scalars(query)]

        return await _guarded("users", read)

    async def get_many(self, user_ids: Sequence[str]) -> list[User]:
        from sqlalchemy import select

        async def read() -> list[User]:
            async with _session(self._engines.write) as session:
                rows = await session.scalars(select(UserRow).where(UserRow.user_id.in_(list(user_ids))))
                return [row.to_entity() for row in rows]

        return await _guarded("users", read) if user_ids else []

    async def delete_all(self) -> int:
        from sqlalchemy import delete

        async def write() -> int:
            async with self._engines.write.begin() as connection:
                return (await connection.execute(delete(UserRow))).rowcount

        return await _guarded("users", write)


class PostgresLikeRepository:
    """Реалізує порт `LikeRepository`: первинний ключ (user_id, adventure_id)
    дає не більше одного лайка; одночасні лайки того самого користувача —
    одна вставка, друга нічого не змінює."""

    def __init__(self, engines: PostgresEngines) -> None:
        self._engines = engines

    async def add(self, like: Like) -> bool:
        from sqlalchemy.dialects.postgresql import insert

        if like.created_at is None:
            like.created_at = _now()

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                result = await connection.execute(insert(LikeRow).values(**LikeRow.values_of(like))
                                                  .on_conflict_do_nothing())
                return result.rowcount == 1

        return await _guarded("likes", write)

    async def remove(self, user_id: str, adventure_id: str) -> bool:
        from sqlalchemy import delete

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                result = await connection.execute(delete(LikeRow).where(
                    LikeRow.user_id == user_id, LikeRow.adventure_id == adventure_id))
                return result.rowcount > 0

        return await _guarded("likes", write)

    async def liked(self, user_id: str, adventure_ids: Sequence[str]) -> set[str]:
        from sqlalchemy import select

        if not adventure_ids:
            return set()

        async def read() -> set[str]:
            async with _session(self._engines.write) as session:
                rows = await session.scalars(select(LikeRow.adventure_id).where(
                    LikeRow.user_id == user_id, LikeRow.adventure_id.in_(list(adventure_ids))))
                return set(rows)

        return await _guarded("likes", read)

    async def count_for(self, adventure_ids: Sequence[str]) -> dict[str, int]:
        """Точна кількість лайків — з primary: на ній звіряється лічильник."""
        from sqlalchemy import func, select

        if not adventure_ids:
            return {}

        async def read() -> dict[str, int]:
            async with _session(self._engines.write) as session:
                rows = await session.execute(select(LikeRow.adventure_id, func.count()).where(
                    LikeRow.adventure_id.in_(list(adventure_ids))).group_by(LikeRow.adventure_id))
                return {adventure_id: int(count) for adventure_id, count in rows}

        return await _guarded("likes", read)

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        from sqlalchemy import delete

        if not adventure_ids:
            return 0

        async def write() -> int:
            async with self._engines.write.begin() as connection:
                return (await connection.execute(delete(LikeRow).where(
                    LikeRow.adventure_id.in_(list(adventure_ids))))).rowcount

        return await _guarded("likes", write)

    async def delete_all(self) -> int:
        from sqlalchemy import delete

        async def write() -> int:
            async with self._engines.write.begin() as connection:
                return (await connection.execute(delete(LikeRow))).rowcount

        return await _guarded("likes", write)

    # --- перенесення між сховищами (етап 16) ---

    async def upsert_many(self, likes: Sequence[Like]) -> tuple[int, list[str]]:
        """Лайки пакетом за ключем; лайк користувача, якого немає в таблиці
        users, не вставляється (зовнішній ключ) — повертає (записано, ключі пропущених)."""
        from sqlalchemy import select
        from sqlalchemy.dialects.postgresql import insert

        if not likes:
            return 0, []

        async def write() -> tuple[int, list[str]]:
            async with self._engines.write.begin() as connection:
                users = set(await connection.scalars(select(UserRow.user_id).where(
                    UserRow.user_id.in_(sorted({like.user_id for like in likes})))))
                rows = [LikeRow.values_of(like) for like in likes if like.user_id in users]
                if rows:
                    statement = insert(LikeRow).values(rows)
                    statement = statement.on_conflict_do_update(
                        index_elements=[LikeRow.user_id, LikeRow.adventure_id],
                        set_={"created_at": statement.excluded.created_at})
                    await connection.execute(statement)
                return len(rows), [like.key for like in likes if like.user_id not in users]

        return await _guarded("likes", write)

    async def keys_after(self, after: str | None, size: int) -> list[Like]:
        """Лайки за зростанням ключа «користувач:пригода» (як ключ документа в MongoDB)."""
        from sqlalchemy import select, tuple_

        async def read() -> list[Like]:
            query = select(LikeRow).order_by(LikeRow.user_id, LikeRow.adventure_id).limit(size)
            if after is not None:
                user_id, _, adventure_id = after.partition(":")
                query = query.where(tuple_(LikeRow.user_id, LikeRow.adventure_id) > tuple_(user_id, adventure_id))
            async with _session(self._engines.write) as session:
                return [row.to_entity() for row in await session.scalars(query)]

        return await _guarded("likes", read)

    async def get_many(self, keys: Sequence[str]) -> list[Like]:
        from sqlalchemy import select, tuple_

        pairs = [tuple(key.split(":", 1)) for key in keys if ":" in key]
        if not pairs:
            return []

        async def read() -> list[Like]:
            async with _session(self._engines.write) as session:
                rows = await session.scalars(select(LikeRow).where(
                    tuple_(LikeRow.user_id, LikeRow.adventure_id).in_(pairs)))
                return [row.to_entity() for row in rows]

        return await _guarded("likes", read)

    async def count_all(self) -> int:
        from sqlalchemy import func, select

        async def read() -> int:
            async with _session(self._engines.write) as session:
                return int(await session.scalar(select(func.count()).select_from(LikeRow)) or 0)

        return await _guarded("likes", read)


class PostgresActivityRepository:
    """Реалізує порт `ActivityRepository`.

    Лічильники — рядок adventure_activity, відгуки — рядки user_reviews;
    кількість відгуків і сума оцінок змінюються в тій самій транзакції, що й
    відгук, тож середня оцінка рахується без перегляду відгуків і завжди
    збігається з ними. Приріст лічильників — вставка з ON CONFLICT DO UPDATE
    (атомарний приріст рядка), пакетом у порядку ключів: два одночасні пакети
    беруть блокування рядків в одному порядку, і взаємоблокування між ними
    не виникає.
    """

    def __init__(self, engines: PostgresEngines, shard_key_of: Callable[[str], str] | None = None) -> None:
        self._engines = engines
        self._shard_key_of = shard_key_of

    def _shard_key(self, adventure_id: str) -> str | None:
        return self._shard_key_of(adventure_id) if self._shard_key_of is not None else None

    async def get(self, adventure_id: str, reviews_limit: int | None = None,
                  fresh: bool = True) -> AdventureActivity | None:
        """Активність пригоди; з reviews_limit — лише останні N відгуків. fresh=False —
        читання з репліки (гість: його власних змін бути не може)."""
        from sqlalchemy import select

        engine = self._engines.write if fresh else self._engines.read

        async def read() -> AdventureActivity | None:
            async with _session(engine) as session:
                row = await session.get(ActivityRow, adventure_id)
                if row is None:
                    return None
                reviews: list[UserReview] = []
                if reviews_limit is None or reviews_limit > 0:
                    query = (select(UserReviewRow).where(UserReviewRow.adventure_id == adventure_id)
                             .order_by(UserReviewRow.created_at.desc(), UserReviewRow.user_id.desc()))
                    if reviews_limit is not None:
                        query = query.limit(reviews_limit)
                    reviews = [r.to_entity() for r in await session.scalars(query)]
                    reviews.reverse()
                return row.to_entity(reviews)

        return await _guarded("adventure_activity", read)

    async def get_many(self, adventure_ids: Sequence[str]) -> list[AdventureActivity]:
        from sqlalchemy import select

        if not adventure_ids:
            return []

        async def read() -> list[AdventureActivity]:
            async with _session(self._engines.write) as session:
                rows = await session.scalars(select(ActivityRow).where(
                    ActivityRow.adventure_id.in_(list(adventure_ids))))
                return [row.to_entity() for row in rows]

        return await _guarded("adventure_activity", read)

    async def review_of(self, adventure_id: str, user_id: str) -> UserReview | None:
        async def read() -> UserReview | None:
            async with _session(self._engines.write) as session:
                row = await session.get(UserReviewRow, (adventure_id, user_id))
                return row.to_entity() if row is not None else None

        return await _guarded("adventure_activity", read)

    # --- відгуки: одна транзакція на відгук і лічильники ---

    def _ensure_row(self, adventure_id: str, updated_at: datetime) -> Any:
        from sqlalchemy.dialects.postgresql import insert

        return insert(ActivityRow).values(adventure_id=adventure_id, shard_key=self._shard_key(adventure_id),
                                          updated_at=updated_at).on_conflict_do_nothing()

    async def add_review(self, adventure_id: str, review: UserReview) -> bool:
        """False — цей користувач уже залишив відгук на пригоду."""
        from sqlalchemy import update
        from sqlalchemy.dialects.postgresql import insert

        when = review.created_at or _now()

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                await connection.execute(self._ensure_row(adventure_id, when))
                inserted = await connection.execute(
                    insert(UserReviewRow).values(**UserReviewRow.values_of(adventure_id, review))
                    .on_conflict_do_nothing())
                if inserted.rowcount != 1:
                    return False
                await connection.execute(update(ActivityRow).where(ActivityRow.adventure_id == adventure_id).values(
                    reviews_count=ActivityRow.reviews_count + 1, rating_sum=ActivityRow.rating_sum + review.rating,
                    updated_at=when))
                return True

        return await _guarded("adventure_activity", write)

    async def edit_review(self, adventure_id: str, user_id: str, rating: int, text: str,
                          edited_at: datetime) -> bool:
        """False — відгуку цього користувача немає. Рядок відгуку блокується до
        кінця транзакції: одночасна зміна того самого відгуку чекає, а не
        перезаписує суму оцінок застарілим значенням."""
        from sqlalchemy import select, update

        async def write() -> bool:
            async with self._engines.write.begin() as connection:
                previous = await connection.scalar(select(UserReviewRow.rating).where(
                    UserReviewRow.adventure_id == adventure_id, UserReviewRow.user_id == user_id).with_for_update())
                if previous is None:
                    return False
                await connection.execute(update(UserReviewRow).where(
                    UserReviewRow.adventure_id == adventure_id, UserReviewRow.user_id == user_id).values(
                    rating=rating, text=text, edited_at=edited_at))
                await connection.execute(update(ActivityRow).where(ActivityRow.adventure_id == adventure_id).values(
                    rating_sum=ActivityRow.rating_sum + (rating - int(previous)), updated_at=edited_at))
                return True

        return await _guarded("adventure_activity", write)

    async def remove_review(self, adventure_id: str, user_id: str) -> UserReview | None:
        """Видалений відгук; None — відгуку немає."""
        from sqlalchemy import delete, update

        async def write() -> UserReview | None:
            async with self._engines.write.begin() as connection:
                removed = (await connection.execute(delete(UserReviewRow).where(
                    UserReviewRow.adventure_id == adventure_id, UserReviewRow.user_id == user_id)
                    .returning(*UserReviewRow.__table__.columns))).mappings().first()
                if removed is None:
                    return None
                await connection.execute(update(ActivityRow).where(ActivityRow.adventure_id == adventure_id).values(
                    reviews_count=ActivityRow.reviews_count - 1, rating_sum=ActivityRow.rating_sum - removed["rating"],
                    updated_at=_now()))
                return UserReview(user_id=removed["user_id"], login=removed["login"], rating=removed["rating"],
                                  text=removed["text"], created_at=removed["created_at"],
                                  edited_at=removed["edited_at"])

        return await _guarded("adventure_activity", write)

    # --- лічильники ---

    async def add_counts(self, changes: Mapping[str, ActivityDelta]) -> int:
        """Приріст лайків і завантажень пакетом: кожна пригода — атомарний
        приріст рядка (вставка з ON CONFLICT DO UPDATE), рядки — у порядку ключів."""
        from sqlalchemy.dialects.postgresql import insert

        changes = {key: delta for key, delta in changes.items() if not delta.is_zero}
        if not changes:
            return 0
        now = _now()

        async def write() -> None:
            statement = insert(ActivityRow).values([
                {"adventure_id": adventure_id, "shard_key": self._shard_key(adventure_id), "likes_count": delta.likes,
                 "downloads_count": delta.downloads, "updated_at": now}
                for adventure_id, delta in sorted(changes.items())])
            statement = statement.on_conflict_do_update(index_elements=[ActivityRow.adventure_id], set_={
                "likes_count": ActivityRow.likes_count + statement.excluded.likes_count,
                "downloads_count": ActivityRow.downloads_count + statement.excluded.downloads_count,
                "updated_at": statement.excluded.updated_at,
            })
            async with self._engines.write.begin() as connection:
                await connection.execute(statement)

        await _guarded("adventure_activity", write)
        return len(changes)

    async def set_likes(self, counts: Mapping[str, int]) -> int:
        """Звіряння: лічильник лайків = кількість рядків у likes. Рядок активності
        не створюється, якщо його ще немає й лайків нуль."""
        from sqlalchemy import update
        from sqlalchemy.dialects.postgresql import insert

        if not counts:
            return 0
        positive = {key: int(value) for key, value in counts.items() if value > 0}
        zero = sorted(key for key, value in counts.items() if value <= 0)

        async def write() -> None:
            async with self._engines.write.begin() as connection:
                if positive:
                    statement = insert(ActivityRow).values([
                        {"adventure_id": key, "shard_key": self._shard_key(key), "likes_count": value}
                        for key, value in sorted(positive.items())])
                    await connection.execute(statement.on_conflict_do_update(
                        index_elements=[ActivityRow.adventure_id],
                        set_={"likes_count": statement.excluded.likes_count}))
                if zero:
                    await connection.execute(update(ActivityRow).where(ActivityRow.adventure_id.in_(zero))
                                             .values(likes_count=0))

        await _guarded("adventure_activity", write)
        return len(counts)

    # --- видалення (каскад видалення пригод) ---

    async def delete_for(self, adventure_ids: Sequence[str]) -> int:
        """Рядки активності пригод; їхні відгуки видаляє каскад зовнішнього ключа."""
        from sqlalchemy import delete

        if not adventure_ids:
            return 0

        async def write() -> int:
            async with self._engines.write.begin() as connection:
                return (await connection.execute(delete(ActivityRow).where(
                    ActivityRow.adventure_id.in_(list(adventure_ids))))).rowcount

        return await _guarded("adventure_activity", write)

    async def delete_all(self) -> int:
        from sqlalchemy import delete

        async def write() -> int:
            async with self._engines.write.begin() as connection:
                return (await connection.execute(delete(ActivityRow))).rowcount

        return await _guarded("adventure_activity", write)

    # --- перенесення між сховищами (етап 16) ---

    async def upsert_many(self, activities: Sequence[AdventureActivity]) -> tuple[int, int]:
        """Активність пакетом за ключем: рядок лічильників замінюється, відгуки
        пригоди — теж (видалення й вставка в одній транзакції). Відгук
        користувача, якого немає в users, не вставляється (зовнішній ключ) —
        повертає (записано пригод, пропущено відгуків)."""
        from sqlalchemy import delete, select
        from sqlalchemy.dialects.postgresql import insert

        if not activities:
            return 0, 0

        async def write() -> tuple[int, int]:
            ids = [activity.adventure_id for activity in activities]
            reviewers = sorted({review.user_id for activity in activities for review in activity.reviews})
            async with self._engines.write.begin() as connection:
                users = set(await connection.scalars(select(UserRow.user_id).where(UserRow.user_id.in_(reviewers)))) \
                    if reviewers else set()
                statement = insert(ActivityRow).values([ActivityRow.values_of(a) for a in activities])
                statement = statement.on_conflict_do_update(
                    index_elements=[ActivityRow.adventure_id],
                    set_={name: statement.excluded[name] for name in ("shard_key", "likes_count", "downloads_count",
                                                                      "reviews_count", "rating_sum", "updated_at")})
                await connection.execute(statement)
                await connection.execute(delete(UserReviewRow).where(UserReviewRow.adventure_id.in_(ids)))
                rows = [UserReviewRow.values_of(a.adventure_id, r) for a in activities for r in a.reviews
                        if r.user_id in users]
                if rows:
                    await connection.execute(insert(UserReviewRow).values(rows))
                skipped = sum(len(a.reviews) for a in activities) - len(rows)
                return len(activities), skipped

        return await _guarded("adventure_activity", write)

    async def keys_after(self, after: str | None, size: int) -> list[AdventureActivity]:
        """Активність за зростанням ключа разом з усіма відгуками."""
        from sqlalchemy import select

        async def read() -> list[AdventureActivity]:
            query = select(ActivityRow).order_by(ActivityRow.adventure_id).limit(size)
            if after is not None:
                query = query.where(ActivityRow.adventure_id > after)
            async with _session(self._engines.write) as session:
                rows = list(await session.scalars(query))
                return await self._with_reviews(session, rows)

        return await _guarded("adventure_activity", read)

    async def fetch_many(self, adventure_ids: Sequence[str]) -> list[AdventureActivity]:
        from sqlalchemy import select

        if not adventure_ids:
            return []

        async def read() -> list[AdventureActivity]:
            async with _session(self._engines.write) as session:
                rows = list(await session.scalars(select(ActivityRow).where(
                    ActivityRow.adventure_id.in_(list(adventure_ids)))))
                return await self._with_reviews(session, rows)

        return await _guarded("adventure_activity", read)

    @staticmethod
    async def _with_reviews(session: Any, rows: list[ActivityRow]) -> list[AdventureActivity]:
        from sqlalchemy import select

        if not rows:
            return []
        reviews: dict[str, list[UserReview]] = {}
        query = (select(UserReviewRow).where(UserReviewRow.adventure_id.in_([r.adventure_id for r in rows]))
                 .order_by(UserReviewRow.adventure_id, UserReviewRow.created_at, UserReviewRow.user_id))
        for review in await session.scalars(query):
            reviews.setdefault(review.adventure_id, []).append(review.to_entity())
        return [row.to_entity(reviews.get(row.adventure_id, [])) for row in rows]

    async def count_all(self) -> int:
        from sqlalchemy import func, select

        async def read() -> int:
            async with _session(self._engines.write) as session:
                return int(await session.scalar(select(func.count()).select_from(ActivityRow)) or 0)

        return await _guarded("adventure_activity", read)
