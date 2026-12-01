"""Запобіжник розділів документного сховища (п. 4.4).

Розділ — зона шардованої колекції («zone2») або первинний шард, де лежать
нешардовані колекції («primary»). Якщо запис чи читання розділу впали зі
збоєм сховища, розділ вважається недоступним: наступні звернення до нього
одразу відмовляють, не чекаючи тайм-ауту, а документи цього розділу йдуть у
відкладений запис. Через 5 с дозволяється спроба-перевірка; кожна невдала
подвоює паузу до 60 с, перша вдала закриває запобіжник.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

log = logging.getLogger("db.mongo")


@dataclass(slots=True)
class _Outage:
    since: float
    since_wall: datetime
    error: str
    failures: int
    delay: float
    retry_at: float


class PartitionHealth:
    """Реалізує порт `StorageHealth`.

    Один екземпляр на процес: його поділяють репозиторії документного
    сховища (оновлюють стан) і процес запису (повертає відкладені частини,
    лише коли розділ знову доступний). `on_change(розділ, стан)` отримує
    кожну зміну — недоступність (словник стану) і відновлення (None);
    композиційний корінь публікує її для панелі моніторингу.
    """

    FIRST_DELAY_SECONDS = 5.0
    MAX_DELAY_SECONDS = 60.0
    ERROR_TEXT_LIMIT = 300

    def __init__(
        self,
        on_change: Callable[[str, dict | None], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._outages: dict[str, _Outage] = {}
        self._on_change = on_change
        self._clock = clock

    # --- для адаптерів сховища (без очікування) ---

    def is_blocked(self, partition: str) -> bool:
        """Розділ недоступний, і час перевірки ще не настав."""
        outage = self._outages.get(partition)
        return outage is not None and self._clock() < outage.retry_at

    def record_failure(self, partition: str, error: BaseException | str) -> None:
        now = self._clock()
        text = str(error)[: self.ERROR_TEXT_LIMIT] or type(error).__name__
        outage = self._outages.get(partition)
        if outage is None:
            outage = _Outage(now, datetime.now(timezone.utc), text, 1, self.FIRST_DELAY_SECONDS,
                             now + self.FIRST_DELAY_SECONDS)
            self._outages[partition] = outage
            log.error("розділ %s документного сховища недоступний, документи йдуть у відкладений запис: %s",
                      partition, text)
        else:
            outage.failures += 1
            outage.error = text
            outage.delay = min(self.MAX_DELAY_SECONDS, outage.delay * 2)
            outage.retry_at = now + outage.delay
            log.warning("розділ %s досі недоступний (спроба %d), наступна перевірка за %.0f с: %s",
                        partition, outage.failures, outage.delay, text)
        self._notify(partition, self._describe(outage))

    def record_success(self, partition: str) -> None:
        outage = self._outages.pop(partition, None)
        if outage is None:
            return
        log.warning("розділ %s документного сховища знову доступний після %.0f с недоступності",
                    partition, self._clock() - outage.since)
        self._notify(partition, None)

    def outage(self, partition: str) -> dict | None:
        outage = self._outages.get(partition)
        return None if outage is None else self._describe(outage)

    # --- порт StorageHealth ---

    async def available(self, partition: str) -> bool:
        return not self.is_blocked(partition)

    async def confirmed(self, partition: str) -> bool:
        return partition not in self._outages

    async def snapshot(self) -> dict[str, dict]:
        return {partition: self._describe(outage) for partition, outage in sorted(self._outages.items())}

    # --- допоміжне ---

    def _describe(self, outage: _Outage) -> dict:
        return {
            "state": "down",
            "since": outage.since_wall.isoformat(),
            "error": outage.error,
            "failures": outage.failures,
            "retry_in_seconds": max(0.0, round(outage.retry_at - self._clock(), 1)),
        }

    def _notify(self, partition: str, state: dict | None) -> None:
        if self._on_change is None:
            return
        try:
            self._on_change(partition, state)
        except Exception as error:  # noqa: BLE001 — публікація стану не має ламати запис
            log.warning("стан розділу %s не опубліковано: %s", partition, error)
