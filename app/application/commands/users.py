"""Сценарії облікових записів (блок K): реєстрація, вхід, вихід."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone

from app.application.dto import CredentialsDTO, PrincipalDTO, SessionDTO
from app.domain.entities import User
from app.domain.errors import AuthenticationRequired, Conflict, TooManyAttempts, ValidationError
from app.domain.ports import MetricsSink, PasswordHasher, SessionStore, UserRepository
from app.domain.values import Role

log = logging.getLogger("auth")


def principal_of(user: User) -> PrincipalDTO:
    return PrincipalDTO.of(user.user_id, user.login, user.role)


class RegisterUserHandler:
    """Реалізує порт `RegisterUserUseCase`.

    Реєстрація відкрита й дає роль user; адміністратора призначає консольний
    засіб tools/users. Логін приводиться до нижнього регістру; пароль одразу
    хешується — відкритий текст не залишає сценарію.

    Невдалі спроби входу за логіном, якого ще не було, після реєстрації
    скидаються: вони стосувалися неіснуючого облікового запису, а без
    скидання щойно створений запис лишався б заблокованим до 15 хв (власника
    чужого логіна це не стосується — зайнятий логін не зареєструвати).
    """

    def __init__(self, users: UserRepository, hasher: PasswordHasher, metrics: MetricsSink | None = None,
                 sessions: SessionStore | None = None) -> None:
        self._users = users
        self._hasher = hasher
        self._metrics = metrics
        self._sessions = sessions

    async def handle(self, credentials: CredentialsDTO) -> PrincipalDTO:
        login = User.normalize_login(credentials.login)
        problems = User.credential_problems(login, credentials.password)
        if problems:
            raise ValidationError("user", problems)
        if await self._users.find_by_login(login) is not None:
            raise Conflict(f"логін {login} уже зайнятий")
        user = User(user_id=str(uuid.uuid4()), login=login, password_hash=await self._hasher.hash(credentials.password),
                    role=Role.USER, created_at=datetime.now(timezone.utc))
        if not await self._users.add(user):  # той самий логін зареєстрували одночасно
            raise Conflict(f"логін {login} уже зайнятий")
        if self._sessions is not None:
            await self._sessions.reset_failures(login)
        if self._metrics is not None:
            await self._metrics.inc("auth.register")
        log.info("зареєстровано користувача %s", login)
        return principal_of(user)


class LoginHandler:
    """Реалізує порт `LoginUseCase`.

    Після MAX_FAILURES невдалих спроб за вікно WINDOW_SECONDS вхід за цим
    логіном тимчасово відхиляється (відповідь 429): підбір пароля перебором
    стає непрактичним. Для неіснуючого логіна хеш однаково перевіряється —
    за часом відповіді не видно, чи існує користувач.
    """

    MAX_FAILURES = 5
    WINDOW_SECONDS = 15 * 60
    #: Хеш, який ніколи не збігається, — для вирівнювання часу відповіді
    DUMMY_HASH = "scrypt$16384$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

    def __init__(self, users: UserRepository, hasher: PasswordHasher, sessions: SessionStore,
                 ttl_seconds: int = 24 * 3600, metrics: MetricsSink | None = None) -> None:
        self._users = users
        self._hasher = hasher
        self._sessions = sessions
        self._ttl = ttl_seconds
        self._metrics = metrics

    async def handle(self, credentials: CredentialsDTO) -> SessionDTO:
        login = User.normalize_login(credentials.login)
        if await self._sessions.failures(login) >= self.MAX_FAILURES:
            log.warning("вхід %s: забагато невдалих спроб — тимчасово відхилено", login)
            raise TooManyAttempts(self.WINDOW_SECONDS)
        user = await self._users.find_by_login(login) if login else None
        valid = await self._hasher.verify(credentials.password or "",
                                          user.password_hash if user is not None else self.DUMMY_HASH)
        if user is None or not user.is_active or not valid:
            failures = await self._sessions.register_failure(login, self.WINDOW_SECONDS)
            if self._metrics is not None:
                await self._metrics.inc("auth.login.failed")
            log.warning("невдалий вхід: %s (спроба %d з %d)", login or "—", failures, self.MAX_FAILURES)
            raise AuthenticationRequired("невірний логін або пароль")
        await self._sessions.reset_failures(login)
        token = await self._sessions.issue(user.session(time.time()), self._ttl)
        if self._metrics is not None:
            await self._metrics.inc("auth.login")
        log.info("вхід: %s (%s)", login, user.role.value)
        return SessionDTO(token=token, expires_in=self._ttl, user=principal_of(user))


class LogoutHandler:
    """Реалізує порт `LogoutUseCase`: сеанс видаляється одразу."""

    def __init__(self, sessions: SessionStore) -> None:
        self._sessions = sessions

    async def handle(self, token: str) -> None:
        session = await self._sessions.resolve(token)
        await self._sessions.revoke(token)
        if session is not None:
            log.info("вихід: %s", session.login)
