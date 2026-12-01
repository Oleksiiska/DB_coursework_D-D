"""Ведучий адаптер: нові записи журналу в реальному часі (Server-Sent Events)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import AsyncIterator

from app.application.dto import LogQueryDTO, dto_to_dict
from app.application.ports import TailLogsUseCase

log = logging.getLogger("api")


class LogStream:
    """`GET /api/logs/stream` — потік подій text/event-stream для сервісного вікна.

    Подія — пакет нових записів, що підходять під умови (рівень, підсистема,
    процес, текст); раз на 15 с без записів — коментар-сигнал, щоб проміжні
    вузли не закрили з'єднання. Недоступний журнал — подія error, а не обрив.
    """

    HEARTBEAT_SECONDS = 15.0
    ERROR_PAUSE_SECONDS = 2.0
    #: Пауза, якщо нових записів немає: журнал сам чекає до секунди, а пауза
    #: не дає циклу крутитися вхолосту, якщо він повернувся одразу
    IDLE_SECONDS = 0.2

    def __init__(self, use_case: TailLogsUseCase) -> None:
        self._use_case = use_case

    async def events(self, query: LogQueryDTO) -> AsyncIterator[str]:
        cursor: str | None = None
        quiet_since = time.monotonic()
        while True:
            try:
                tail = await self._use_case.handle(query, cursor)
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 — вікно лишається підключеним
                yield f"event: error\ndata: {json.dumps({'detail': str(error)}, ensure_ascii=False)}\n\n"
                await asyncio.sleep(self.ERROR_PAUSE_SECONDS)
                continue
            cursor = tail.cursor
            if tail.items:
                quiet_since = time.monotonic()
                yield f"data: {json.dumps(dto_to_dict(tail.items), ensure_ascii=False)}\n\n"
            else:
                if time.monotonic() - quiet_since >= self.HEARTBEAT_SECONDS:
                    quiet_since = time.monotonic()
                    yield ": ping\n\n"
                await asyncio.sleep(self.IDLE_SECONDS)
