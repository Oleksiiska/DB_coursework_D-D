"""Хешування паролів функцією scrypt стандартної бібліотеки (блок K)."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import os


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


class ScryptPasswordHasher:
    """Реалізує порт `PasswordHasher`.

    scrypt — функція, навмисно дорога за пам'яттю й часом: перебір паролів
    за викраденими хешами повільний, а один вхід користувача — непомітний.
    Параметри n = 2^14, r = 8, p = 1 (≈16 МБ пам'яті, десятки мілісекунд),
    сіль — 16 випадкових байтів для кожного пароля, тож однакові паролі
    мають різні хеші. Обчислення виконується в окремому потоці й не зупиняє
    обробку інших запитів процесу. Формат запису:
    ``scrypt$n$r$p$сіль$хеш`` (base64) — параметри зберігаються разом із
    хешем, тож їх можна посилити без скидання наявних паролів.
    """

    PREFIX = "scrypt"
    N = 2 ** 14
    R = 8
    P = 1
    DKLEN = 32
    SALT_BYTES = 16
    MAXMEM = 64 * 1024 * 1024

    async def hash(self, password: str) -> str:
        return await asyncio.to_thread(self.hash_sync, password)

    async def verify(self, password: str, encoded: str) -> bool:
        return await asyncio.to_thread(self.verify_sync, password, encoded)

    def hash_sync(self, password: str, salt: bytes | None = None) -> str:
        salt = salt if salt is not None else os.urandom(self.SALT_BYTES)
        digest = self._derive(password, salt, self.N, self.R, self.P, self.DKLEN)
        return "$".join((self.PREFIX, str(self.N), str(self.R), str(self.P), _b64(salt), _b64(digest)))

    def verify_sync(self, password: str, encoded: str) -> bool:
        """Порівняння за сталий час (hmac.compare_digest): час відповіді не
        підказує, скільки байтів хешу збіглося."""
        try:
            prefix, n, r, p, salt, digest = (encoded or "").split("$")
            if prefix != self.PREFIX:
                return False
            expected = base64.b64decode(digest)
            candidate = self._derive(password, base64.b64decode(salt), int(n), int(r), int(p), len(expected))
        except (ValueError, TypeError):
            return False
        return hmac.compare_digest(candidate, expected)

    def _derive(self, password: str, salt: bytes, n: int, r: int, p: int, dklen: int) -> bytes:
        return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=r, p=p, dklen=dklen, maxmem=self.MAXMEM)
