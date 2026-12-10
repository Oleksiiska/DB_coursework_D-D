"""Сеанси користувачів у Redis на моделі Redis OM (блок K, етап 17)."""

from __future__ import annotations

import hashlib
import logging
import secrets
import time
from typing import Any

from aredis_om import NotFoundError

from app.domain.values import Role, Session
from app.infrastructure.persistence.orm.sessions import SessionRecord

log = logging.getLogger("auth")


class RedisSessionStore:
    """Реалізує порт `SessionStore`.

    Токен — 32 випадкові байти (secrets.token_urlsafe); у Redis лежить лише
    його SHA-256 як ключ моделі SessionRecord, тож вміст Redis не дає
    готового токена. Сеанс і його час життя записуються однією транзакцією
    (HSET + EXPIRE): сеансу без терміну дії не буває. Вихід — видалення ключа,
    тож вийти можна одразу, а не чекати закінчення терміну.

    Закрити всі сеанси користувача (зміна ролі чи пароля) — позначка
    auth:revoked:<user_id> з часом закриття: сеанс, виданий не пізніше,
    недійсний. Перелічувати сеанси користувача для цього не треба (у Redis
    без модуля пошуку їх не знайти за полем). Позначка — без терміну дії:
    Redis витісняє під тиском пам'яті лише ключі з терміном
    (volatile-lru), і позначка не може зникнути раніше за закриті нею
    сеанси; ключ на користувача, що змінював роль чи пароль, — дрібниця.
    Сам сеанс (з терміном) під тиском пам'яті може бути витіснено — тоді
    користувач просто входить знову.

    Невдалі спроби входу рахуються лічильником за логіном з вікном: перша
    невдача ставить термін ключа, наступні його не продовжують.
    """

    FAILURES_KEY = "auth:failures:{}"
    REVOKED_KEY = "auth:revoked:{}"

    def __init__(self, client: Any) -> None:
        #: Клієнт redis.asyncio з decode_responses=True — моделі Redis OM
        #: читають поля хешу рядками
        self._client = client
        SessionRecord._meta.database = client

    @staticmethod
    def key_of(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    async def issue(self, session: Session, ttl_seconds: int) -> str:
        token = secrets.token_urlsafe(32)
        record = SessionRecord(pk=self.key_of(token), user_id=session.user_id, login=session.login,
                               role=session.role.value, issued_at=session.issued_at)
        async with self._client.pipeline(transaction=True) as pipeline:
            await record.save(pipeline=pipeline)
            await record.expire(ttl_seconds, pipeline=pipeline)
            await pipeline.execute()
        return token

    async def resolve(self, token: str) -> Session | None:
        if not token:
            return None
        try:
            record = await SessionRecord.get(self.key_of(token))
        except NotFoundError:
            return None
        try:
            session = Session(user_id=record.user_id, login=record.login, role=Role(record.role),
                              issued_at=float(record.issued_at))
        except ValueError:
            log.warning("сеанс %s… з невідомою роллю %r — відхилено", self.key_of(token)[:8], record.role)
            return None
        revoked = await self._client.get(self.REVOKED_KEY.format(session.user_id))
        if revoked is not None and session.issued_at <= float(revoked):
            return None
        return session

    async def revoke(self, token: str) -> None:
        if token:
            await SessionRecord.delete(self.key_of(token))

    async def revoke_user(self, user_id: str) -> None:
        await self._client.set(self.REVOKED_KEY.format(user_id), repr(time.time()))
        log.info("сеанси користувача %s закрито", user_id)

    async def failures(self, login: str) -> int:
        value = await self._client.get(self.FAILURES_KEY.format(login))
        return int(value or 0)

    async def register_failure(self, login: str, window_seconds: int) -> int:
        key = self.FAILURES_KEY.format(login)
        async with self._client.pipeline(transaction=True) as pipeline:
            pipeline.incr(key)
            pipeline.expire(key, window_seconds, nx=True)
            count, _ = await pipeline.execute()
        return int(count)

    async def reset_failures(self, login: str) -> None:
        await self._client.delete(self.FAILURES_KEY.format(login))
