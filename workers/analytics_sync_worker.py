"""Процес analytics-sync: стовпцеве сховище аналітики веде потік змін
документного сховища (етап 16, п. 4.12)."""

from __future__ import annotations

import asyncio
import logging

from app.application.dto import AnalyticsSyncRequestDTO
from app.application.ports import SyncAnalyticsUseCase

log = logging.getLogger("analytics.sync")


class AnalyticsSyncWorker:
    """Запускає сценарій потоку змін і перезапускає його після збою.

    Збій сховища (ClickHouse чи шард недоступні) — пауза зі зростанням до
    MAX_PAUSE і продовження з останнього збереженого токена: зміни не
    губляться, лише відстає стовпцеве сховище. Застарілий токен (журнал
    операцій перезаписано) сценарій сам переводить у повторне завантаження.
    """

    FIRST_PAUSE = 2.0
    MAX_PAUSE = 30.0

    def __init__(self, sync: SyncAnalyticsUseCase) -> None:
        self._sync = sync

    async def run(self) -> bool:
        pause = self.FIRST_PAUSE
        while True:
            try:
                report = await self._sync.handle(AnalyticsSyncRequestDTO())
                if report.history_lost:
                    continue
                pause = self.FIRST_PAUSE
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 — потік відновлюється з токена
                log.warning("потік змін зупинився (%s: %s) — повтор через %.0f с з останнього токена",
                            type(error).__name__, error, pause)
                await asyncio.sleep(pause)
                pause = min(self.MAX_PAUSE, pause * 2)
