"""Модель сеансу користувача на Redis OM (етап 17, блок K).

Сеанс — хеш Redis з ключем `auth:session:<хеш токена>` і часом життя ключа:
після закінчення терміну Redis видаляє сеанс сам. Сам токен у Redis не
зберігається — лише його SHA-256, тож витік вмісту Redis не дає входу.
Пошук сеансу — лише за первинним ключем, тож модулі пошуку Redis
(RediSearch) для цієї моделі не потрібні.
"""

from __future__ import annotations

from aredis_om import HashModel


class SessionRecord(HashModel, index=True):
    """Сеанс: хто увійшов, з якою роллю й коли."""

    user_id: str
    login: str
    role: str
    issued_at: float = 0.0

    class Meta:
        global_key_prefix = "auth"
        model_key_prefix = "session"
