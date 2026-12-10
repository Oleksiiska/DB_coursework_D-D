"""Перевірка права на дію за матрицею «дія × роль» (блок K).

Сама матриця — правило предметної області (`ROLE_PERMISSIONS`); сценарії
лише питають її, перш ніж змінювати дані.
"""

from __future__ import annotations

from app.application.dto import PrincipalDTO
from app.domain.errors import AccessDenied, AuthenticationRequired
from app.domain.values import Permission


def require(actor: PrincipalDTO | None, permission: Permission) -> PrincipalDTO:
    """Той, хто діє, якщо роль дає право на дію; гість — AuthenticationRequired
    (відповідь 401), роль без права — AccessDenied (403)."""
    if actor is None:
        raise AuthenticationRequired(f"{permission.value}: потрібно увійти")
    if not actor.can(permission):
        raise AccessDenied(permission.value, actor.role)
    return actor
