"""Процес запису: споживання черги та пакетний запис у сховища."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import AsyncIterator, Sequence

from app.application.ports import CleanDiscardedUseCase, IngestDocumentUseCase, ReturnRelocatedUseCase
from app.domain.ports import DeferredQueue, EventConsumer, EventPublisher, RelocationSwitch, StorageHealth
from app.domain.values import PRIMARY_PARTITION, QueuedBatch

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
    на розділ як перевірку — коли настав час спроби. Те саме завдання
    прибирає записи індексу й графа для пригод, чиї відкладені частини
    адміністратор очистив (CleanDiscardedUseCase), — щойно їхні зони доступні.

    Перерозподіл (адміністратор увімкнув RelocationSwitch): пригоди недоступної
    зони сценарій записує в живі зони, а не повертає для відкладення;
    накопичені частини недоступних зон фонове завдання повертає в чергу
    одразу, якщо жива зона є, — і вони теж розміщуються в живих. Те саме
    завдання раз на такт повертає розміщені пригоди додому, щойно домашня
    зона доступна (ReturnRelocatedUseCase).

    Коректна зупинка (`stop`, SIGTERM від `docker compose stop`): процес
    дописує пакет, який уже обробляє, підтверджує його й виходить; якщо він
    чекав на чергу, виходить одразу — нічого не обірвано посередині.
    """

    TOPIC = "documents"
    #: Пауза після збою сховища, щоб не перебирати чергу вхолосту
    FAILURE_PAUSE_SECONDS = 1.0
    #: Пауза перед спробою відкладеної частини залежно від номера спроби, с
    RETRY_DELAYS = (5, 15, 30, 60)
    RELEASE_INTERVAL_SECONDS = 1.0
    #: Скільки частин повертати за один такт — не більше, ніж є місця в черзі
    RELEASE_PER_TICK = 10
    #: Як довго пам'ятати вибір «перерозподіляти»: не читати Redis на кожен пакет
    RELOCATION_CACHE_SECONDS = 2.0

    def __init__(
        self,
        consumer: EventConsumer,
        ingest: IngestDocumentUseCase,
        batch_size: int = 500,
        deferred: DeferredQueue | None = None,
        health: StorageHealth | None = None,
        publisher: EventPublisher | None = None,
        queue_limit: int = 50,
        cleanup: CleanDiscardedUseCase | None = None,
        relocation: RelocationSwitch | None = None,
        handback: ReturnRelocatedUseCase | None = None,
        zones: Sequence[str] = (),
    ) -> None:
        self._consumer = consumer
        self._ingest = ingest
        self._batch_size = batch_size
        self._deferred = deferred
        self._health = health
        self._publisher = publisher
        self._queue_limit = queue_limit
        self._cleanup = cleanup
        self._relocation = relocation
        self._handback = handback
        #: Розділи-зони шардованої колекції (без первинного шарда): куди можна перерозподілити
        self._zones = tuple(p for p in zones if p != PRIMARY_PARTITION)
        self._relocating = (False, float("-inf"))
        self._running = False
        self._stopping: asyncio.Event | None = None
        #: Пакет, який зараз обробляється (None — процес чекає на чергу)
        self.current_batch: str | None = None

    async def run(self) -> None:
        """Читання пакета, обробка, відкладення недоступного, підтвердження за `batch_id`."""
        self._running = True
        if self._stopping is None:
            self._stopping = asyncio.Event()
        background = asyncio.create_task(self._release_loop()) \
            if self._deferred is not None or self._cleanup is not None or self._handback is not None else None
        batches = self._consumer.consume(self.TOPIC, self._batch_size).__aiter__()
        try:
            while self._running:
                batch = await self._next(batches)
                if batch is None:
                    break
                self.current_batch = batch.batch_id
                try:
                    await self._handle(batch)
                finally:
                    self.current_batch = None
        finally:
            with contextlib.suppress(Exception):
                await batches.aclose()
            if background is not None:
                background.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await background

    async def stop(self) -> None:
        """Зупинка після завершення поточного пакета; якщо пакета немає —
        одразу, не чекаючи наступного з черги."""
        self._running = False
        if self._stopping is None:
            self._stopping = asyncio.Event()
        self._stopping.set()

    async def _next(self, batches: AsyncIterator[QueuedBatch]) -> QueuedBatch | None:
        """Наступний пакет; None — черга скінченна й дочитана або попросили
        зупинитися, поки процес чекав. Пакет, який черга вже видала, але який
        збігся в часі із зупинкою, не відкидається: його теж буде дописано."""
        assert self._stopping is not None
        if self._stopping.is_set():
            return None
        getter = asyncio.create_task(self._pull(batches))
        stopper = asyncio.create_task(self._stopping.wait())
        try:
            await asyncio.wait({getter, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopper.cancel()
            if not getter.done():
                getter.cancel()
                await asyncio.wait({getter})
        if getter.cancelled():
            return None
        return getter.result()

    @staticmethod
    async def _pull(batches: AsyncIterator[QueuedBatch]) -> QueuedBatch | None:
        try:
            return await batches.__anext__()
        except StopAsyncIteration:
            return None

    async def _relocation_enabled(self) -> bool:
        """Вибір адміністратора «перерозподіляти» — з Redis не частіше ніж раз на 2 с."""
        if self._relocation is None:
            return False
        value, at = self._relocating
        if time.monotonic() - at < self.RELOCATION_CACHE_SECONDS:
            return value
        try:
            value = await self._relocation.relocation_enabled(self.TOPIC)
        except Exception as error:  # noqa: BLE001 — без відповіді Redis лишається попередній вибір
            log.debug("вибір перерозподілу не прочитано: %s", error)
        self._relocating = (value, time.monotonic())
        return value

    async def _handle(self, batch: QueuedBatch) -> None:
        origins = sorted({f"{d.get('origin')}:{d.get('kind')}" for d in batch.documents})
        try:
            source = ", ".join(origins) or "—"
            if await self._relocation_enabled():
                report = await self._ingest.handle(batch.documents, source, relocate=True)
            else:
                report = await self._ingest.handle(batch.documents, source)
            if report is not None and report.deferred:
                await self._defer(batch.batch_id, batch.attempt + 1, report.deferred, report.deferred_partitions)
        except Exception as error:  # noqa: BLE001 — пакет лишається непідтвердженим
            log.error("пакет %s не записано: %s", batch.batch_id, str(error) or type(error).__name__)
            await asyncio.sleep(self.FAILURE_PAUSE_SECONDS)
        else:
            await self._consumer.acknowledge(self.TOPIC, batch.batch_id)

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
            if self._cleanup is not None:
                try:
                    await self._cleanup.handle()
                except Exception as error:  # noqa: BLE001 — прибирання повториться в наступному такті
                    log.debug("проекції очищених пригод не прибрано: %s", error)
            if self._handback is not None:
                try:
                    await self._handback.handle()
                except Exception as error:  # noqa: BLE001 — повернення повториться в наступному такті
                    log.warning("тимчасово розміщені пригоди не повернуто додому: %s", error)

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
        relocating = await self._relocation_enabled() and await self._live_zone_exists()
        for entry in entries:
            if released >= room:
                break
            partitions = list(entry.get("partitions") or [])
            if await self._all(partitions, confirmed=True):
                pass  # розділи доступні — частина повертається одразу
            elif relocating and partitions and all(p in self._zones for p in partitions):
                pass  # перерозподіл: сценарій розмістить документи частини в живих зонах
            elif entry.get("due", 0) <= now and not probing & set(partitions) and await self._all(partitions):
                probing.update(partitions)  # перевірка: одна частина на розділ
            else:
                continue
            if await self._deferred.release(self.TOPIC, entry["id"]):
                released += 1
        if released:
            log.info("відкладених частин повернуто в чергу: %d", released)
        return released

    async def _live_zone_exists(self) -> bool:
        """Є зона, до якої можна писати, — інакше перерозподіляти нікуди."""
        if not self._zones:
            return False
        for zone in self._zones:
            if await self._all([zone]):
                return True
        return False

    async def _all(self, partitions: list[str], confirmed: bool = False) -> bool:
        if self._health is None:
            return True
        check = self._health.confirmed if confirmed else self._health.available
        for partition in partitions:
            if not await check(partition):
                return False
        return True
