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

from app.domain.errors import ResourceExhausted
from app.domain.ports import DeferredQueue, EventPublisher, MetricsSink, ResourceMonitor
from app.domain.services import MemoryPolicy
from app.domain.values import DEFERRED_LIMIT_FACTOR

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

    Публікація відкладається на 100 мс із повторною перевіркою, доки діє
    одна з причин тиску, і кожна пауза рахується лічильником
    queue.backpressure (і queue.backpressure.<причина>):

    * queue — глибина черги перевищує межу (за замовчуванням 50 пакетів);
    * deferred — відкладених частин пакетів (документи недоступних розділів,
      п. 4.4) накопичилося понад утричі більше за межу черги;
    * memory — тиск на пам'ять (ризик R18): Redis зайняв 80 % своєї межі
      maxmemory чи на машині лишилося менше 10 % вільної пам'яті, або Redis
      уже відхилив запис через межу пам'яті. Черга й відкладені частини часу
      життя не мають і не витісняються, тож без паузи Redis дійшов би до
      відмови в записі, а машина — до вбивства процесів (OOM).

    Попередження з причиною пишеться один раз на початку тиску (і при зміні
    причини), а повідомлення про відновлення — один раз після нього, тож
    тривале насичення не засмічує журнал.
    """

    #: Межа відкладених частин відносно межі черги (правило предметної області):
    #: понад неї адміністратор отримує сповіщення про переповнення й обирає дію
    DEFERRED_FACTOR = DEFERRED_LIMIT_FACTOR
    RESUMED = {
        "queue": "черга нижче межі — публікацію відновлено",
        "deferred": "відкладених частин менше за межу — публікацію відновлено",
        "memory": "пам'яті знову досить — публікацію відновлено",
    }

    def __init__(
        self,
        publisher: EventPublisher,
        metrics: MetricsSink,
        limit: int = 50,
        pause_seconds: float = 0.1,
        log: logging.Logger | None = None,
        monitor: ResourceMonitor | None = None,
        policy: MemoryPolicy | None = None,
    ) -> None:
        self._publisher = publisher
        self._metrics = metrics
        self._limit = limit
        self._pause_seconds = pause_seconds
        self._log = log
        self._monitor = monitor
        self._policy = policy or MemoryPolicy()
        self._pressed = False
        self._cause: str | None = None
        #: Остання причина тиску на пам'ять (None — пам'яті досить) — для регулятора швидкості
        self.memory_reason: str | None = None
        #: Відкладені частини — якщо черга їх підтримує (QueueAdapter)
        self._deferred = publisher if isinstance(publisher, DeferredQueue) else None

    @property
    def limit(self) -> int:
        return self._limit

    async def publish(self, documents: list[dict]) -> None:
        stamp_versions(documents)
        waited = False
        while True:
            reason, cause = await self._pressure()
            if reason is None:
                try:
                    await self._publisher.publish(TOPIC, documents)
                    break
                except ResourceExhausted as error:
                    reason, cause = str(error), "memory"
                    self.memory_reason = reason
            if self._log is not None and (not self._pressed or cause != self._cause):
                self._log.warning("%s — публікацію призупинено", reason)
            self._pressed = waited = True
            self._cause = cause
            await self._metrics.inc_many({"queue.backpressure": 1, f"queue.backpressure.{cause}": 1})
            await asyncio.sleep(self._pause_seconds)
        if self._pressed and not waited:
            self._pressed = False
            if self._log is not None:
                self._log.info(self.RESUMED.get(self._cause or "queue", self.RESUMED["queue"]))
            self._cause = None

    async def _pressure(self) -> tuple[str | None, str | None]:
        if await self._publisher.queue_depth(TOPIC) > self._limit:
            return f"черга досягла межі {self._limit} пакетів", "queue"
        if self._deferred is not None:
            parts, _ = await self._deferred.deferred_depth(TOPIC)
            if parts > self._limit * self.DEFERRED_FACTOR:
                return (f"відкладених частин пакетів понад {self._limit * self.DEFERRED_FACTOR} "
                        "(розділи сховища недоступні)"), "deferred"
        if self._monitor is not None:
            state = await self._monitor.memory()
            self.memory_reason = self._policy.pressure(state, paused=self._cause == "memory", own_process=False)
            if self.memory_reason is not None:
                return self.memory_reason, "memory"
        return None, None
