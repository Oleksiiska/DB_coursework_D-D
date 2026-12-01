"""Окремі процеси системи (п. 3.6). Запуск — `python -m workers.launcher <назва>`.

Процеси-джерела працюють за одним циклом (п. 4.8): отримати пакет від
DocumentSource, передати його лічильники в MetricsSink, перевірити глибину
черги й опублікувати документи через EventPublisher. Спільний крок —
публікацію зі зворотним тиском — винесено сюди.
"""

from __future__ import annotations

import asyncio
import logging
import time

from app.domain.ports import DeferredQueue, EventPublisher, MetricsSink

#: Тема черги пакетів документів
TOPIC = "documents"


def stamp_versions(documents: list[dict]) -> None:
    """Версія документа — час публікації в мікросекундах (п. 4.4).

    Ставиться один раз, на спільному кроці публікації всіх джерел, і далі
    їде з документом: повторна доставка й відкладений запис її не змінюють,
    тож сховища розрізняють запізнілу копію й новіше надходження. Версію,
    яку задало саме джерело, крок не перезаписує.
    """
    version = time.time_ns() // 1000
    for document in documents:
        document.setdefault("version", version)


class BackpressurePublisher:
    """Публікація пакетів зі зворотним тиском (п. 4.3, 4.8).

    Якщо глибина черги перевищує межу (за замовчуванням 50 пакетів),
    публікація відкладається на 100 мс із повторною перевіркою, а кожна
    пауза рахується лічильником queue.backpressure. Те саме — якщо
    відкладених частин пакетів (документи недоступних розділів, п. 4.4)
    накопичилося понад утричі більше за межу черги: пам'ять Redis, де вони
    чекають, обмежена. Попередження пишеться один раз на початку тиску, а
    повідомлення про відновлення — один раз після нього, тож тривале
    насичення не засмічує журнал.
    """

    #: Межа відкладених частин відносно межі черги
    DEFERRED_FACTOR = 3

    def __init__(
        self,
        publisher: EventPublisher,
        metrics: MetricsSink,
        limit: int = 50,
        pause_seconds: float = 0.1,
        log: logging.Logger | None = None,
    ) -> None:
        self._publisher = publisher
        self._metrics = metrics
        self._limit = limit
        self._pause_seconds = pause_seconds
        self._log = log
        self._pressed = False
        #: Відкладені частини — якщо черга їх підтримує (QueueAdapter)
        self._deferred = publisher if isinstance(publisher, DeferredQueue) else None

    async def publish(self, documents: list[dict]) -> None:
        stamp_versions(documents)
        waited = False
        while (reason := await self._pressure()) is not None:
            if not self._pressed and self._log is not None:
                self._log.warning("%s — публікацію призупинено", reason)
            self._pressed = waited = True
            await self._metrics.inc("queue.backpressure")
            await asyncio.sleep(self._pause_seconds)
        if self._pressed and not waited:
            self._pressed = False
            if self._log is not None:
                self._log.info("черга нижче межі — публікацію відновлено")
        await self._publisher.publish(TOPIC, documents)

    async def _pressure(self) -> str | None:
        if await self._publisher.queue_depth(TOPIC) > self._limit:
            return f"черга досягла межі {self._limit} пакетів"
        if self._deferred is not None:
            parts, _ = await self._deferred.deferred_depth(TOPIC)
            if parts > self._limit * self.DEFERRED_FACTOR:
                return f"відкладених частин пакетів понад {self._limit * self.DEFERRED_FACTOR} (розділи сховища недоступні)"
        return None
