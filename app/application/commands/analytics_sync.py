"""Ведення стовпцевого сховища аналітики потоком змін (процес analytics-sync)."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

from app.application.commands.migrations import analytics_rows
from app.application.dto import AnalyticsSyncReportDTO, AnalyticsSyncRequestDTO, MigrationRequestDTO
from app.application.ports import MigrateDataUseCase
from app.domain.ports import AnalyticsStore, CacheStore, ChangeFeed, MetricsSink
from app.domain.services import NicheAggregator
from app.domain.values import AnalyticsSyncState, MigrationPlan, position_time

log = logging.getLogger("analytics.sync")


def _now() -> datetime:
    return datetime.now(timezone.utc)


class SyncAnalyticsHandler:
    """Реалізує порт `SyncAnalyticsUseCase` — change data capture з документного
    сховища в стовпцеве.

    1. Початкове завантаження (стан backfill): час кластера T0 запам'ятовується
       до початку, далі план adventures-to-clickhouse переносить усі пригоди з
       версією T0 — перерване завантаження продовжується з місця зупинки.
    2. Потік змін від T0 (стан stream): кожна зміна після T0 надходить як рядок
       з версією — часом кластера цієї зміни, видалення — надгробком; з кількох
       рядків пригоди сховище лишає новіший, тож зміни, що встигли потрапити й у
       завантаження, і в потік, нічого не псують.
    3. Після кожного пакета зберігається токен відновлення: перезапущений процес
       продовжує з нього (доставка щонайменше раз — повтор безпечний з тієї ж
       причини). Якщо журнал операцій документного сховища вже перезаписано й
       токен застарів, сховище завантажується заново.

    Стан для панелі (фаза, відставання, швидкість) публікується в кеш з часом
    життя: процес, що впав, зникає з панелі сам.
    """

    BATCH = 2000
    MAX_WAIT_MS = 1000
    BACKFILL_BATCH = 2000
    #: Порожній пакет (змін не було) зберігає токен не частіше ніж раз на стільки секунд
    IDLE_SAVE_SECONDS = 10.0
    STATUS_KEY = "analytics:sync"
    STATUS_TTL_SECONDS = 30

    def __init__(self, feed: ChangeFeed, store: AnalyticsStore, migrate: MigrateDataUseCase,
                 aggregator: NicheAggregator, metrics: MetricsSink, cache: CacheStore) -> None:
        self._feed = feed
        self._store = store
        self._migrate = migrate
        self._aggregator = aggregator
        self._metrics = metrics
        self._cache = cache

    async def handle(self, request: AnalyticsSyncRequestDTO) -> AnalyticsSyncReportDTO:
        report = AnalyticsSyncReportDTO()
        state = None if request.rebuild else await self._store.load_state()
        if state is None or state.phase != "stream":
            state, report.backfilled = await self._backfill(state)
        report.phase = state.phase
        await self._publish(state, caught_up=False, rate=0.0)
        saved_at = time.monotonic()
        window_started, window_events = time.monotonic(), 0
        start_at = None if state.token else state.position
        async for batch in self._feed.changes(state.token, start_at, self.BATCH, self.MAX_WAIT_MS):
            if batch.history_lost:
                log.error("потік змін утратив позицію (журнал операцій перезаписано) — стовпцеве сховище "
                          "буде завантажено заново")
                await self._store.save_state(AnalyticsSyncState(phase="backfill"))
                report.history_lost = True
                return report
            rows = analytics_rows(self._aggregator, batch.upserts, batch.deletes)
            if rows:
                await self._store.write_rows(rows)
                await self._metrics.inc_many({"analytics.sync.events": batch.size,
                                              "analytics.sync.deletes": len(batch.deletes)})
            state = AnalyticsSyncState(
                phase="stream", token=batch.token or state.token, position=batch.position or state.position,
                applied_at=_now(), events=state.events + batch.size, started_at=state.started_at)
            idle = batch.size == 0
            if not idle or time.monotonic() - saved_at >= self.IDLE_SAVE_SECONDS:
                await self._store.save_state(state)
                saved_at = time.monotonic()
            window_events += batch.size
            elapsed = time.monotonic() - window_started
            rate = window_events / elapsed if elapsed > 0 else 0.0
            if elapsed >= 10:
                window_started, window_events = time.monotonic(), 0
            await self._publish(state, caught_up=idle, rate=rate)
            report.batches += 1
            report.events += batch.size
            report.position_at = position_time(state.position)
            if not idle and log.isEnabledFor(logging.DEBUG):
                log.debug("потік змін: %d змін (%d видалень), позиція %s", batch.size, len(batch.deletes),
                          report.position_at)
            if request.max_batches is not None and report.batches >= request.max_batches:
                break
        return report

    async def _backfill(self, state: AnalyticsSyncState | None) -> tuple[AnalyticsSyncState, int]:
        """Початкове завантаження: T0 фіксується до читання першої пригоди й
        зберігається, тож перезапуск продовжує те саме завантаження з тією ж T0.
        Нове завантаження починається з порожньої таблиці: інакше в ній лишилися
        б пригоди, видалені, поки потоку змін не було."""
        if state is None or not state.position:
            position = await self._feed.position() or 0
            state = AnalyticsSyncState(phase="backfill", position=position, started_at=_now())
            await self._store.truncate()
            await self._store.save_state(state)
            restart = True
            log.info("стовпцеве сховище: початкове завантаження від часу кластера %s", position_time(position))
        else:
            restart = False
            log.info("стовпцеве сховище: продовження початкового завантаження від %s", position_time(state.position))
        await self._publish(state, caught_up=False, rate=0.0)
        report = await self._migrate.handle(MigrationRequestDTO(
            plan=MigrationPlan.ADVENTURES_TO_CLICKHOUSE.value, restart=restart, verify=True,
            batch_size=self.BACKFILL_BATCH, sample_size=200, version=state.position))
        copied = sum(step.copied for step in report.steps)
        state = AnalyticsSyncState(phase="stream", token=None, position=state.position, applied_at=_now(),
                                   events=0, started_at=state.started_at)
        await self._store.save_state(state)
        log.info("стовпцеве сховище: завантажено %d пригод, далі — потік змін від %s", copied,
                 position_time(state.position))
        return state, copied

    async def _publish(self, state: AnalyticsSyncState, caught_up: bool, rate: float) -> None:
        """Стан для панелі: відставання — 0, якщо потік щойно повернув порожній пакет
        (змін немає), інакше — від часу кластера останньої застосованої зміни."""
        at = position_time(state.position)
        lag = 0.0 if caught_up else (max(0.0, (_now() - at).total_seconds()) if at else None)
        payload = {
            "phase": state.phase, "events": state.events, "position_at": at.isoformat() if at else None,
            "applied_at": state.applied_at.isoformat() if state.applied_at else None,
            "lag_seconds": round(lag, 1) if lag is not None else None, "caught_up": caught_up,
            "events_per_second": round(rate, 1), "updated_at": _now().isoformat(),
        }
        try:
            await self._cache.set(self.STATUS_KEY, json.dumps(payload).encode("utf-8"), self.STATUS_TTL_SECONDS)
        except Exception as error:  # noqa: BLE001 — панель не важливіша за сам потік
            log.debug("стан потоку змін не опубліковано: %s", error)
