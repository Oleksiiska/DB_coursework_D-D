"""Процес генератора.

Винесений окремо: генерація навантажує процесор і в межах одного
процесу з асинхронним циклом подій блокувала б обслуговування
запитів користувача.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import time
from typing import Callable

from app.domain.errors import ResourceExhausted
from app.domain.ports import CacheStore, DocumentSource, EventPublisher, MetricsSink, ResourceMonitor
from app.domain.services import GovernorStep, MemoryPolicy, RateGovernor
from workers import BackpressurePublisher

log = logging.getLogger("generator")


class GeneratorWorker:
    """Керується цільовою сумарною швидкістю R зі спільного сховища (п. 4.8).

    Перед кожним пакетом екземпляр позначає себе живим у реєстрі
    екземплярів (CacheStore.heartbeat) і отримує кількість N екземплярів,
    що подавали сигнал протягом останніх 5 с; свою частку r = R' / N він
    передає джерелу, а N зберігає в кеші для панелі. R' — ефективна
    швидкість: ціль оператора R, яку регулятор (RateGovernor) знижує до
    швидкості, з якою сховища встигають записувати, — так система не
    тримає чергу на межі й показує на панелі, скільки справді може записати.
    Регулятор вимикається ключем config:generator_adaptive («0»), і тоді
    R' = R, а чергу стримує лише зворотний тиск. Оскільки R, N і R'
    перечитуються перед кожним пакетом, зміна положення повзунка діє не
    пізніше ніж за секунду. Отримує порти, а не контейнер: залежності
    процесу видно з сигнатури.
    """

    RATE_KEY = "config:generator_rate"
    INSTANCES_KEY = "config:generator_instances"
    ADAPTIVE_KEY = "config:generator_adaptive"
    #: Рішення регулятора для панелі й сторінки «Система»: ціль, ефективна
    #: швидкість, режим, оцінка межі запису, причина; живе 10 с — після
    #: зупинки генератора панель не показує застарілого
    GOVERNOR_KEY = "config:generator_governor"
    GOVERNOR_TTL_SECONDS = 10
    HEARTBEAT_GROUP = "generator"
    HEARTBEAT_WINDOW_SECONDS = 5
    TOPIC = "documents"
    BATCH_SIZE = 500

    def __init__(
        self,
        source: DocumentSource,
        publisher: EventPublisher,
        cache: CacheStore,
        metrics: MetricsSink,
        default_rate: int = 100,
        queue_limit: int = 50,
        pause_seconds: float = 0.1,
        member: str | None = None,
        monitor: ResourceMonitor | None = None,
        policy: MemoryPolicy | None = None,
        adaptive: bool = True,
        governor: RateGovernor | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._source = source
        self._publisher = publisher
        self._cache = cache
        self._metrics = metrics
        self._default_rate = default_rate
        self._queue_limit = queue_limit
        self._outbox = BackpressurePublisher(publisher, metrics, queue_limit, pause_seconds, log, monitor=monitor,
                                             policy=policy)
        self._member = member or f"{socket.gethostname()}-{os.getpid()}"
        self._default_adaptive = adaptive
        self._governor = governor or RateGovernor()
        self._clock = clock
        self._running = False
        self._state: tuple[int, int] | None = None
        self._instances = 1
        self._signals: tuple[float, float] = (0.0, 0.0)
        self._signals_at = float("-inf")
        self._mode: str | None = None
        self._published_at = float("-inf")

    async def run(self) -> None:
        """Цикл: сигнал живості й частка швидкості, пакет, лічильник, публікація."""
        self._running = True
        await self._tune()
        async for batch in self._source.stream(self.BATCH_SIZE):
            await self._metrics.inc("generator.generated", batch.stats.succeeded)
            await self._outbox.publish(batch.documents)
            if not self._running:
                break
            await self._tune()

    async def stop(self) -> None:
        self._running = False

    async def _tune(self) -> None:
        try:
            self._instances = max(1, await self._cache.heartbeat(self.HEARTBEAT_GROUP, self._member,
                                                                 self.HEARTBEAT_WINDOW_SECONDS))
            await self._cache.set(self.INSTANCES_KEY, str(self._instances).encode("ascii"))
        except ResourceExhausted as error:
            # Redis на межі пам'яті: лишається остання відома кількість екземплярів,
            # а публікацію пригальмує зворотний тиск — процес не падає
            log.debug("сигнал живості не записано: %s", error)
        payload = await self._cache.get(self.RATE_KEY)
        total = self._default_rate if payload is None else int(payload)
        step = await self._govern(total)
        instances = self._instances
        await self._source.set_rate(step.effective / instances)
        if self._state != (total, instances):
            self._state = (total, instances)
            log.info("цільова швидкість %d док/с, екземплярів %d, частка %.1f док/с", total, instances,
                     step.effective / instances)

    async def _govern(self, total: int) -> GovernorStep:
        """Рішення регулятора на цей пакет; сигнали (глибина черги, швидкість
        запису) — раз на крок регулятора, а не на кожен пакет."""
        adaptive = await self._adaptive()
        now = self._clock()
        if now - self._signals_at >= RateGovernor.STEP_SECONDS:
            self._signals_at = now
            try:
                depth = await self._publisher.queue_depth(self.TOPIC)
                rates = await self._metrics.rates()
                saved = sum(value for name, value in rates.items() if name.startswith("ingest.saved."))
                self._signals = (depth / max(1, self._queue_limit), saved)
            except Exception as error:  # noqa: BLE001 — без сигналів регулятор тримає попереднє рішення
                log.debug("сигнали регулятора недоступні: %s", error)
        queue_share, saved = self._signals
        step = self._governor.update(total, queue_share, saved, self._outbox.memory_reason, now, enabled=adaptive)
        if step.mode != self._mode:
            if step.throttled:
                log.warning("регулятор: ціль %d док/с, ефективна %.0f док/с (%s: %s)", total, step.effective,
                            step.mode, step.reason)
            elif self._mode is not None:
                log.info("регулятор: %s — %.0f док/с (%s)", step.mode, step.effective, step.reason)
            self._mode = step.mode
        if now - self._published_at >= 1.0:
            self._published_at = now
            try:
                state = {**step.to_dict(), "instances": self._instances}
                await self._cache.set(self.GOVERNOR_KEY, json.dumps(state, ensure_ascii=False).encode("utf-8"),
                                      self.GOVERNOR_TTL_SECONDS)
            except ResourceExhausted as error:
                log.debug("стан регулятора не записано: %s", error)
        return step

    async def _adaptive(self) -> bool:
        payload = await self._cache.get(self.ADAPTIVE_KEY)
        if payload is None:
            return self._default_adaptive
        return payload not in (b"0", "0")
