"""Клієнт стовпцевого сховища ClickHouse через HTTP-інтерфейс (порт 8123).

Асинхронний HTTP-клієнт (httpx) — той самий, що й у краулера: окремого
драйвера сховище не потребує. Запит — тіло POST, результат запиту читання —
рядки JSON (формат JSONEachRow), вставка — рядки JSON у тілі після
`INSERT … FORMAT JSONEachRow`.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

log = logging.getLogger("db.clickhouse")


class ClickHouseError(RuntimeError):
    """Сховище відповіло помилкою запиту (код DB::Exception у тексті відповіді)."""


def clickhouse_datetime(value: datetime | None) -> str | None:
    """Час для стовпця DateTime64(3, 'UTC'): рядок без часового поясу в UTC."""
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def parse_clickhouse_datetime(value: Any) -> datetime | None:
    if value in (None, "", "1970-01-01 00:00:00.000"):
        return None
    text = str(value)
    for pattern in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, pattern).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


class ClickHouseHttp:
    """Мінімальний клієнт: виконання запиту, читання рядків JSON, вставка рядків.

    Збій зв'язку чи тайм-аут — ConnectionError (сховище недоступне), відповідь
    з помилкою запиту — ClickHouseError. Кожен запит з рівнем DEBUG журналу
    `db.clickhouse` пише тривалість (п. 4.10).
    """

    def __init__(self, url: str, database: str, user: str = "default", password: str = "",
                 timeout_seconds: float = 30.0, transport: Any = None) -> None:
        import httpx

        self.url = url.rstrip("/")
        self.database = database
        headers = {"X-ClickHouse-User": user}
        if password:
            headers["X-ClickHouse-Key"] = password
        self._client = httpx.AsyncClient(base_url=self.url, headers=headers, timeout=timeout_seconds,
                                         transport=transport)

    async def close(self) -> None:
        await self._client.aclose()

    async def _post(self, query: str, body: bytes | None = None, params: Mapping[str, Any] | None = None,
                    database: bool = True) -> bytes:
        import httpx

        arguments: dict[str, Any] = dict(params or {})
        if database:
            arguments.setdefault("database", self.database)
        started = time.perf_counter()
        try:
            if body is None:
                response = await self._client.post("/", params=arguments, content=query.encode("utf-8"))
            else:
                arguments["query"] = query
                response = await self._client.post("/", params=arguments, content=body)
        except (httpx.TransportError, OSError) as error:
            raise ConnectionError(f"ClickHouse {self.url} недоступний: {type(error).__name__}: {error}") from error
        if response.status_code >= 400:
            text = response.text.strip()
            if response.status_code in (502, 503, 504):
                raise ConnectionError(f"ClickHouse {self.url}: {response.status_code} {text[:300]}")
            raise ClickHouseError(text[:2000] or f"HTTP {response.status_code}")
        if log.isEnabledFor(logging.DEBUG):
            log.debug("clickhouse %.1f мс: %s", (time.perf_counter() - started) * 1000, " ".join(query.split())[:200])
        return response.content

    async def execute(self, query: str, database: bool = True) -> None:
        await self._post(query, database=database)

    async def rows(self, query: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        """Рядки результату запиту читання; `params` — параметри {name:Type} запиту."""
        arguments = {f"param_{name}": value for name, value in (params or {}).items()}
        raw = await self._post(f"{query.rstrip().rstrip(';')}\nFORMAT JSONEachRow", params=arguments)
        return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]

    async def insert(self, table: str, rows: Iterable[Mapping[str, Any]],
                     settings: Mapping[str, Any] | None = None) -> int:
        lines = [json.dumps(row, ensure_ascii=False, default=str) for row in rows]
        if not lines:
            return 0
        await self._post(f"INSERT INTO {table} FORMAT JSONEachRow", body=("\n".join(lines) + "\n").encode("utf-8"),
                         params=dict(settings or {}))
        return len(lines)

    async def ping(self) -> bool:
        import httpx

        try:
            response = await self._client.get("/ping")
        except (httpx.TransportError, OSError):
            return False
        return response.status_code == 200
