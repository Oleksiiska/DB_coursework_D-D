"""Процес фонового читання з бази — «шедоу-режим» (методичні вказівки, п. 3).

Повзунок «Фонове читання» в «Кузні» задає цільову сумарну швидкість читання
(ключ config:reader_rate, 0 — читання зупинено); процес виконує стільки
читань за секунду через ті самі сценарії, що й інтерфейс: пошук пригод,
пошук монстрів і картку пригоди за ключем. Що читати, вирішує доменна служба
ShadowReadPlanner: повторів — не більше 20 % за весь час роботи, решта —
нові запити, тож кеш не «прикрашає» швидкість читання з бази.

Панель бачить, скільки читань виконується зараз (у польоті), скільки за
секунду завершено, частку повторів і влучань у кеш, затримку й помилки.
Читання не накопичуються без меж: якщо сховища не встигають і в польоті вже
MAX_IN_FLIGHT запитів, нові читання пропускаються з лічильником
reader.dropped — швидкість читання впирається в межу сховищ, а не росте
черга в пам'яті процесу. Тиск на пам'ять (Redis, машина чи власна межа
контейнера) ставить читання на паузу.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import socket
import time
from collections import Counter
from typing import Callable

from app.application.dto import SearchQueryDTO
from app.application.ports import GetAdventureCardUseCase, SearchUseCase
from app.domain.errors import EntityNotFound, ResourceExhausted
from app.domain.ports import CacheStore, MetricsSink, ResourceMonitor
from app.domain.services import MemoryPolicy, ReadRequest, ShadowReadPlanner

log = logging.getLogger("reader")


class ReaderWorker:
    """Читання з цільовою швидкістю: кредит запитів поповнюється щотакту
    (r = R / N, N — живі екземпляри, як у генератора), кожне читання —
    окреме завдання з тайм-аутом; лічильники скидаються в MetricsSink раз
    на секунду одним зверненням."""

    RATE_KEY = "config:reader_rate"
    INSTANCES_KEY = "config:reader_instances"
    HEARTBEAT_GROUP = "reader"
    HEARTBEAT_WINDOW_SECONDS = 5
    TICK_SECONDS = 0.05
    TUNE_SECONDS = 1.0
    MAX_IN_FLIGHT = 64
    READ_TIMEOUT_SECONDS = 10.0
    #: Скільки вимірів затримки на секунду передавати в MetricsSink (вибірка)
    LATENCY_SAMPLES_PER_SECOND = 50
    #: Попередження про збої читання — не частіше
    WARNING_SECONDS = 10.0

    def __init__(
        self,
        search_adventures: SearchUseCase,
        search_monsters: SearchUseCase,
        adventure_card: GetAdventureCardUseCase,
        cache: CacheStore,
        metrics: MetricsSink,
        planner: ShadowReadPlanner | None = None,
        monitor: ResourceMonitor | None = None,
        policy: MemoryPolicy | None = None,
        max_in_flight: int = MAX_IN_FLIGHT,
        member: str | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._search = {"adventures": search_adventures, "monsters": search_monsters}
        self._card = adventure_card
        self._cache = cache
        self._metrics = metrics
        self._planner = planner or ShadowReadPlanner()
        self._monitor = monitor
        self._policy = policy or MemoryPolicy()
        self._max_in_flight = max_in_flight
        self._member = member or f"{socket.gethostname()}-{os.getpid()}"
        self._clock = clock
        self._running = False
        self._tasks: set[asyncio.Task] = set()
        self._share = 0.0
        self._target = 0
        self._instances = 1
        self._paused: str | None = None
        self._counts: Counter[str] = Counter()
        self._latencies: list[int] = []
        self._inflight_sum = 0
        self._ticks = 0
        self._errors_logged_at = float("-inf")
        self._rng = random.Random()

    async def run(self) -> None:
        self._running = True
        credit = 0.0
        last = self._clock()
        tuned_at = flushed_at = float("-inf")
        try:
            while self._running:
                now = self._clock()
                if now - tuned_at >= self.TUNE_SECONDS:
                    tuned_at = now
                    await self._tune()
                share = 0.0 if self._paused else self._share
                credit = min(credit + share * (now - last), max(1.0, share))
                last = now
                while credit >= 1.0:
                    credit -= 1.0
                    if len(self._tasks) >= self._max_in_flight:
                        self._counts["reader.dropped"] += 1
                        continue
                    task = asyncio.create_task(self._read(self._planner.next()))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
                self._inflight_sum += len(self._tasks)
                self._ticks += 1
                if now - flushed_at >= 1.0:
                    flushed_at = now
                    await self._flush()
                await asyncio.sleep(self.TICK_SECONDS)
        finally:
            if self._tasks:
                await asyncio.wait(self._tasks, timeout=self.READ_TIMEOUT_SECONDS)
            await self._flush()

    async def stop(self) -> None:
        self._running = False

    # --- налаштування ---

    async def _tune(self) -> None:
        """Сигнал живості, частка цілі, тиск на пам'ять — раз на секунду."""
        try:
            self._instances = max(1, await self._cache.heartbeat(self.HEARTBEAT_GROUP, self._member,
                                                                 self.HEARTBEAT_WINDOW_SECONDS))
            await self._cache.set(self.INSTANCES_KEY, str(self._instances).encode("ascii"))
        except ResourceExhausted as error:
            log.debug("сигнал живості не записано: %s", error)
        payload = await self._cache.get(self.RATE_KEY)
        target = 0 if payload is None else max(0, int(payload))
        if target != self._target:
            log.info("цільова швидкість фонового читання %d запитів/с, екземплярів %d", target, self._instances)
            self._target = target
        self._share = target / self._instances
        if self._monitor is not None:
            reason = self._policy.pressure(await self._monitor.memory(), paused=self._paused is not None)
            if reason and not self._paused:
                log.warning("фонове читання призупинено: %s", reason)
            elif self._paused and not reason:
                log.info("фонове читання відновлено: пам'яті знову досить")
            self._paused = reason
        if self._paused and self._target:
            self._counts["reader.paused_seconds"] += 1

    # --- одне читання ---

    async def _read(self, request: ReadRequest) -> None:
        started = time.perf_counter()
        counts = self._counts
        counts["reader.requests"] += 1
        counts[f"reader.{request.kind}"] += 1
        if request.repeat:
            counts["reader.repeats"] += 1
        try:
            hit = await asyncio.wait_for(self._execute(request), self.READ_TIMEOUT_SECONDS)
        except EntityNotFound:
            hit = False  # пригоду видалено між пошуком і карткою — читання все одно відбулося
        except Exception as error:  # noqa: BLE001 — збій читання — предмет заміру, а не аварія процесу
            counts["reader.errors"] += 1
            now = self._clock()
            if now - self._errors_logged_at >= self.WARNING_SECONDS:
                self._errors_logged_at = now
                log.warning("фонове читання: збій %s — %s", request.kind,
                            str(error)[:200] or type(error).__name__)
            return
        counts["reader.done"] += 1
        if hit:
            counts["reader.cache_hits"] += 1
        elif not (request.kind == "card" and request.repeat):
            counts["reader.db"] += 1
        self._latencies.append(round((time.perf_counter() - started) * 1000))

    async def _execute(self, request: ReadRequest) -> bool:
        """Читання через сценарій; повертає, чи відповідь узято з кешу пошуку."""
        if request.kind == "card":
            await self._card.handle(request.adventure_id or "")
            return False
        query = SearchQueryDTO(raw_text=request.text, filters=request.filters, page=request.page, sort=request.sort,
                               shadow=True)
        result = await self._search[request.kind].handle(query)
        if request.kind == "adventures":
            self._planner.remember([item.adventure_id for item in result.items])
        return bool(result.cache_hit)

    # --- лічильники ---

    async def _flush(self) -> None:
        counts, self._counts = self._counts, Counter()
        counts["reader.inflight.sum"] += self._inflight_sum
        counts["reader.inflight.ticks"] += self._ticks
        self._inflight_sum = self._ticks = 0
        latencies, self._latencies = self._latencies, []
        if len(latencies) > self.LATENCY_SAMPLES_PER_SECOND:
            latencies = self._rng.sample(latencies, self.LATENCY_SAMPLES_PER_SECOND)
        try:
            await self._metrics.inc_many({name: value for name, value in counts.items() if value})
            for value in latencies:
                await self._metrics.observe_latency("reader.read", value)
        except Exception as error:  # noqa: BLE001 — лічильники не першоджерело: читання триває
            log.debug("лічильники фонового читання не записано: %s", error)
