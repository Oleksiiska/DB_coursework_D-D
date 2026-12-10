"""Хто діє: сеанс за токеном і перевірка права на дію (блок K)."""

from __future__ import annotations

from app.application.access import require
from app.application.dto import PrincipalDTO
from app.domain.ports import SessionStore
from app.domain.values import Permission


class AuthenticateHandler:
    """Реалізує порт `AuthenticateUseCase`.

    Роль береться із сеансу, виданого при вході. Зміна ролі чи пароля
    консольним засобом закриває всі сеанси користувача (SessionStore.revoke_user),
    тож нова роль діє з його наступного входу, а стара не доживає до кінця
    терміну сеансу.
    """

    def __init__(self, sessions: SessionStore) -> None:
        self._sessions = sessions

    async def handle(self, token: str | None) -> PrincipalDTO | None:
        if not token:
            return None
        session = await self._sessions.resolve(token)
        if session is None:
            return None
        return PrincipalDTO.of(session.user_id, session.login, session.role)

    async def require(self, token: str | None, permission: str) -> PrincipalDTO:
        """Невідома назва права — ValueError: це помилка коду маршруту, а не запиту."""
        return require(await self.handle(token), Permission(permission))
