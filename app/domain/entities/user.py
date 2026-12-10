"""Сутність «Користувач» (блок K): облікові дані й роль."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar

from app.domain.values import Permission, Role, Session, permissions_of


@dataclass(slots=True)
class User:
    """Зареєстрований користувач.

    Пароль у сутності лише у вигляді хешу: відкритий текст не виходить за
    межі сценарію входу й реєстрації. Логін унікальний (унікальний індекс
    колекції users), ідентифікатор не змінюється.
    """

    user_id: str
    login: str
    password_hash: str
    role: Role = Role.USER
    created_at: datetime | None = None
    is_active: bool = True

    #: Логін — 3–32 символи: малі латинські літери, цифри, «_», «.», «-»
    LOGIN_PATTERN: ClassVar[re.Pattern[str]] = re.compile(r"^[a-z0-9_.-]{3,32}$")
    PASSWORD_MIN_LENGTH: ClassVar[int] = 8
    PASSWORD_MAX_LENGTH: ClassVar[int] = 128

    @staticmethod
    def normalize_login(login: str) -> str:
        """Логін без різниці регістру: «Bob» і «bob» — той самий користувач."""
        return (login or "").strip().lower()

    @classmethod
    def credential_problems(cls, login: str, password: str) -> list[str]:
        """Порушені правила облікових даних; порожній список — дані прийнятні."""
        reasons: list[str] = []
        if not cls.LOGIN_PATTERN.match(cls.normalize_login(login)):
            reasons.append("login: 3–32 символи — латинські літери, цифри, «_», «.», «-»")
        if not cls.PASSWORD_MIN_LENGTH <= len(password or "") <= cls.PASSWORD_MAX_LENGTH:
            reasons.append(f"password: від {cls.PASSWORD_MIN_LENGTH} до {cls.PASSWORD_MAX_LENGTH} символів")
        return reasons

    def can(self, permission: Permission) -> bool:
        """Право на дію за матрицею ролей; заблокований користувач не діє."""
        return self.is_active and permission in permissions_of(self.role)

    def session(self, issued_at: float) -> Session:
        """Сеанс після успішного входу."""
        return Session(user_id=self.user_id, login=self.login, role=self.role, issued_at=issued_at)
