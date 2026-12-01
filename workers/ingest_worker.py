"""Процес запису: споживання черги та пакетний запис у сховища."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time

from app.application.ports import IngestDocumentUseCase
from app.domain.ports import DeferredQueue, EventConsumer, EventPublisher, StorageHealth

log = logging.getLogger("ingest")


class IngestWorker:
    """Забирає пакети з черги й передає сценарію приймання.

    Пакет підтверджується лише після запису в усі три сховища; збій
    лишає його непідтвердженим, і через 60 с його забере інший екземпляр
    (повторна доставка). Пакетний запис зменшує кількість звернень до
    сховищ на два порядки й є основним чинником пропускної здатності.

    Якщо розділ документного сховища (зона шарда) недоступний, сценарій
    записує решту пакета й повертає документи цього розділу. Процес
    відкладає їх окремою частиною (DeferredQueue) і лише потім підтверджує
    пакет, тож документи не губляться й не блокують запису в доступні
    розділи (п. 4.4). Фонове завдання раз на секунду повертає відкладені
    частини в чергу: одразу — якщо їхні розділи знову доступні, по одній
    на розділ як перевірку — коли настав час спроби.
    """

    TOPIC = "documents"
    #: Пауза після збою сховища, щоб не перебирати чергу вхолосту
    FAILURE_PAUSE_SECONDS = 1.0
    #: Пауза перед спробою відкладеної частини залежно від номера спроби, с
    RETRY_DELAYS = (5, 15, 30, 60)
    RELEASE_INTERVAL_SECONDS = 1.0
    #: Скільки частин повертати за один такт — не більше, ніж є місця в черзі
    RELEASE_PER_TICK = 10

    def __init__(
        self,
        consumer: EventConsumer,
        ingest: IngestDocumentUseCase,
        batch_size: int = 500,
        deferred: DeferredQueue | None = None,
        health: StorageHealth | None = None,
        publisher: EventPublisher | None = None,
        queue_limit: int = 50,
    ) -> None:
        self._consumer = consumer
        self._ingest = ingest
        self._batch_size = batch_size
        self._deferred = deferred
        self._health = health
        self._publisher = publisher
        self._queue_limit = queue_limit
        self._running = False

    async def run(self) -> None:
        """Читання пакета, обробка, відкладення недоступного, підтвердження за `batch_id`."""
        self._running = True
        releaser = asyncio.create_task(self._release_loop()) if self._deferred is not None else None
        try:
            async for batch in self._consumer.consume(self.TOPIC, self._batch_size):
                origins = sorted({f"{d.get('origin')}:{d.get('kind')}" for d in batch.documents})
                try:
                    report = await self._ingest.handle(batch.documents, ", ".join(origins) or "—")
                    if report is not None and report.deferred:
                        await self._defer(batch.batch_id, batch.attempt + 1, report.deferred,
                                          report.deferred_partitions)
                except Exception as error:  # noqa: BLE001 — пакет лишається непідтвердженим
                    log.error("пакет %s не записано: %s", batch.batch_id, str(error) or type(error).__name__)
                    await asyncio.sleep(self.FAILURE_PAUSE_SECONDS)
                else:
                    await self._consumer.acknowledge(self.TOPIC, batch.batch_id)
                if not self._running:
                    break
        finally:
            if releaser is not None:
                releaser.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await releaser

    async def stop(self) -> None:
        """Зупинка після завершення поточного пакета."""
        self._running = False

    async def _defer(self, batch_id: str, attempt: int, documents: list[dict], partitions: tuple[str, ...]) -> None:
        if self._deferred is None:
            raise ConnectionError(f"розділи {', '.join(partitions)} недоступні, а відкладений запис вимкнено")
        delay = self.RETRY_DELAYS[min(attempt, len(self.RETRY_DELAYS)) - 1]
        await self._deferred.defer(self.TOPIC, documents, partitions, attempt, delay,
                                   f"розділи {', '.join(partitions)} недоступні")
        log.warning("пакет %s: %d док. відкладено до відновлення %s (спроба %d, перевірка не раніше ніж за %d с)",
                    batch_id, len(documents), ", ".join(partitions), attempt, delay)

    async def _release_loop(self) -> None:
        while True:
            await asyncio.sleep(self.RELEASE_INTERVAL_SECONDS)
            try:
                await self.release_ready()
            except Exception as error:  # noqa: BLE001 — повернення повториться в наступному такті
                log.warning("відкладені частини не повернуто в чергу: %s", error)

    async def release_ready(self) -> int:
        """Повертає в чергу частини, чиї розділи доступні: усі готові — якщо
        розділ підтверджено, одну на розділ — якщо настав лише час перевірки."""
        if self._deferred is None:
            return 0
        entries = await self._deferred.deferred(self.TOPIC, limit=50)
        if not entries:
            return 0
        room = self.RELEASE_PER_TICK
        if self._publisher is not None:
            room = min(room, self._queue_limit - await self._publisher.queue_depth(self.TOPIC))
        released = 0
        probing: set[str] = set()
        now = time.time()
        for entry in entries:
            if released >= room:
                break
            partitions = list(entry.get("partitions") or [])
            if await self._all(partitions, confirmed=True):
                pass  # розділи доступні — частина повертається одразу
            elif entry.get("due", 0) <= now and not probing & set(partitions) and await self._all(partitions):
                probing.update(partitions)  # перевірка: одна частина на розділ
            else:
                continue
            if await self._deferred.release(self.TOPIC, entry["id"]):
                released += 1
        if released:
            log.info("відкладених частин повернуто в чергу: %d", released)
        return released

    async def _all(self, partitions: list[str], confirmed: bool = False) -> bool:
        if self._health is None:
            return True
        check = self._health.confirmed if confirmed else self._health.available
        for partition in partitions:
            if not await check(partition):
                return False
        return True
