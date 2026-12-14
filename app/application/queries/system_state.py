"""Зведений стан системи (сторінка «Система», навчальні відмови — етап 21)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from app.application.dto import DatabaseNodeDTO, ReplicaMemberDTO, ReplicaSetDTO, SystemEventDTO, SystemStateDTO
from app.domain.ports import CacheStore, ClusterInspector, DeferredQueue, EventPublisher, LogJournal
from app.domain.services import ShardKeyService

log = logging.getLogger("system")


def _now() -> datetime:
    return datetime.now(timezone.utc)


class GetSystemStateHandler:
    """Реалізує порт `GetSystemStateUseCase`.

    Зріз збирається з усіх вузлів паралельно з коротким тайм-аутом на кожен
    і кешується на SNAPSHOT_SECONDS: сторінка в кількох вкладках і фонова
    перевірка не множать навантаження на сховища. Кожен новий зріз
    порівнюється з попереднім: зміна ролі чи доступності вузла стає подією
    з часом (журнал подій сторінки й засобу навчальних відмов — коли
    помічено відмову, коли обрано новий первинний, коли вузол повернувся).
    """

    SNAPSHOT_SECONDS = 1.5
    STATE_KEY = "system:state"
    EVENTS_KEY = "system:events"
    EVENTS_LIMIT = 60
    ANALYTICS_KEY = "analytics:sync"
    #: Стовпцеве сховище вважається таким, що відстає, якщо потік змін відстав на стільки секунд
    ANALYTICS_LAG_WARNING = 60.0

    def __init__(self, inspector: ClusterInspector, cache: CacheStore, journal: LogJournal | None,
                 publisher: EventPublisher | None, deferred: DeferredQueue | None, shard_keys: ShardKeyService,
                 settings: dict[str, Any]) -> None:
        self._inspector = inspector
        self._cache = cache
        self._journal = journal
        self._publisher = publisher
        self._deferred = deferred
        self._shard_keys = shard_keys
        self._settings = dict(settings)
        self._last: SystemStateDTO | None = None
        self._last_at = 0.0
        self._lock = asyncio.Lock()

    async def handle(self) -> SystemStateDTO:
        async with self._lock:
            if self._last is not None and time.monotonic() - self._last_at < self.SNAPSHOT_SECONDS:
                return self._last
            state = await self._probe()
            state.events = await self._record_events(state)
            self._last, self._last_at = state, time.monotonic()
            return state

    # --- зріз ---

    async def _probe(self) -> SystemStateDTO:
        state = SystemStateDTO(taken_at=_now(), settings=dict(self._settings))
        routers, sets, relational, services, processes, queue, analytics = await asyncio.gather(
            self._safe(self._inspector.routers(), []),
            self._safe(self._inspector.replica_sets(), []),
            self._safe(self._inspector.relational(), []),
            self._safe(self._inspector.services(), {}),
            self._safe(self._journal.processes(), []) if self._journal is not None else self._value([]),
            self._safe(self._queue(), {}),
            self._safe(self._analytics(), {}),
        )
        state.routers = routers
        zones = {f"shard{zone.index + 1}": zone for zone in self._shard_keys.zones()}
        for status in sets:
            role = status.role
            healthy_voting = status.healthy_voting
            zone = zones.get(status.name) if role == "shard" else None
            state.replica_sets.append(ReplicaSetDTO(
                name=status.name, role=role, members=[ReplicaMemberDTO.from_value(m) for m in status.members],
                primary=status.primary, zone=f"zone{zone.index + 1}" if zone else None,
                range=zone.label if zone else None, writable=status.primary is not None,
                quorum=healthy_voting >= status.majority, majority=status.majority, error=status.error))
        state.relational = [DatabaseNodeDTO.from_value(node) for node in relational]
        state.services = services
        state.processes = processes
        state.queue = queue
        state.analytics = analytics
        state.problems = self._problems(state)
        state.status = self._status(state)
        return state

    @staticmethod
    async def _safe(awaitable: Any, default: Any) -> Any:
        try:
            return await awaitable
        except Exception as error:  # noqa: BLE001 — зріз не падає через одне сховище
            log.debug("зріз стану: %s", error)
            return default

    @staticmethod
    async def _value(value: Any) -> Any:
        return value

    async def _queue(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self._publisher is not None:
            result["depth"] = await self._publisher.queue_depth("documents")
        if self._deferred is not None:
            parts, documents = await self._deferred.deferred_depth("documents")
            result["deferred_parts"], result["deferred_documents"] = parts, documents
        return result

    async def _analytics(self) -> dict[str, Any]:
        raw = await self._cache.get(self.ANALYTICS_KEY)
        return json.loads(raw) if raw else {"phase": "stopped"}

    def _problems(self, state: SystemStateDTO) -> list[str]:
        problems: list[str] = []
        if state.routers and not any(r.get("up") for r in state.routers):
            problems.append("жоден маршрутизатор mongos не відповідає — документне сховище недоступне")
        for router in state.routers:
            if not router.get("up"):
                problems.append(f"маршрутизатор {router['host']} недоступний (застосунок працює через інші)")
        for rs in state.replica_sets:
            what = "сервер конфігурації" if rs.role == "config" else f"{rs.name} ({rs.zone})"
            if not rs.writable:
                problems.append(f"{what}: немає первинного вузла — запис "
                                + ("метаданих кластера" if rs.role == "config" else "зони відкладається") + " до виборів")
            for member in rs.members:
                if not member.healthy:
                    problems.append(f"{what}: вузол {member.host} — {member.state}")
                elif member.lag_seconds is not None and member.lag_seconds > 30:
                    problems.append(f"{what}: {member.host} відстає на {member.lag_seconds:.0f} с")
        if state.relational:
            primary = [n for n in state.relational if n.up and n.role == "primary"]
            if not primary:
                problems.append("PostgreSQL: немає primary — лайки, відгуки й вхід недоступні; standby віддає читання")
            elif len(primary) > 1:
                problems.append("PostgreSQL: ДВА primary — розщеплення (split brain), старий primary треба повернути "
                                "як standby")
            for node in state.relational:
                if not node.up:
                    problems.append(f"PostgreSQL: вузол {node.host} недоступний")
        for name, service in state.services.items():
            if not service.get("up"):
                problems.append(f"{name}: недоступний")
            elif name == "elasticsearch" and service.get("status") == "red":
                problems.append("elasticsearch: стан red — частина індексу недоступна")
        phase = state.analytics.get("phase")
        lag = state.analytics.get("lag_seconds")
        if not self._settings.get("clickhouse"):
            pass  # стовпцевого сховища в цій конфігурації немає — і потоку змін теж
        elif phase == "stopped":
            problems.append("потік змін у ClickHouse не працює (процес analytics-sync)")
        elif lag is not None and lag > self.ANALYTICS_LAG_WARNING:
            problems.append(f"ClickHouse відстає від MongoDB на {lag:.0f} с")
        deferred = state.queue.get("deferred_documents") or 0
        if deferred:
            problems.append(f"відкладено документів недоступних зон: {deferred}")
        return problems

    @staticmethod
    def _status(state: SystemStateDTO) -> str:
        """down — без чого система не працює зовсім: жоден mongos не відповідає
        або недоступний Redis (черга, сеанси). Сервер конфігурації без
        первинного — degraded: маршрутизатори працюють з кешу метаданих, а
        шард без первинного — теж degraded: документи його зони відкладаються."""
        routers_down = bool(state.routers) and not any(r.get("up") for r in state.routers)
        redis_down = not state.services.get("redis", {"up": True}).get("up")
        if routers_down or redis_down:
            return "down"
        return "degraded" if state.problems else "ok"

    # --- події ---

    @staticmethod
    def _signature(state: SystemStateDTO) -> dict[str, str]:
        """Стан кожного вузла одним рядком — те, зміна чого є подією."""
        signature: dict[str, str] = {}
        for router in state.routers:
            signature[f"mongos {router['host']}"] = "працює" if router.get("up") else "недоступний"
        for rs in state.replica_sets:
            for member in rs.members:
                signature[f"{rs.name} {member.host}"] = member.state
            signature[f"{rs.name} первинний"] = rs.primary or "немає"
        for node in state.relational:
            signature[f"postgres {node.host}"] = node.role if node.up else "недоступний"
        for name, service in state.services.items():
            signature[name] = ("працює" if service.get("up") else "недоступний") + (
                f" ({service['status']})" if service.get("status") else "")
        signature["analytics-sync"] = str(state.analytics.get("phase") or "stopped")
        return signature

    async def _record_events(self, state: SystemStateDTO) -> list[SystemEventDTO]:
        events: list[dict[str, Any]] = []
        previous: dict[str, str] = {}
        try:
            raw_state, raw_events = await asyncio.gather(self._cache.get(self.STATE_KEY),
                                                         self._cache.get(self.EVENTS_KEY))
            previous = json.loads(raw_state) if raw_state else {}
            events = json.loads(raw_events) if raw_events else []
        except Exception as error:  # noqa: BLE001
            log.debug("журнал подій стану недоступний: %s", error)
        current = self._signature(state)
        fresh = []
        if previous:
            for key in sorted(set(previous) | set(current)):
                before, after = previous.get(key), current.get(key)
                if before != after and after is not None:
                    bad = any(word in after for word in ("недоступ", "DOWN", "not reachable", "немає", "stopped",
                                                         "RECOVERING", "ROLLBACK"))
                    fresh.append({"at": state.taken_at.isoformat(), "component": key,
                                  "change": f"{before or '—'} → {after}", "level": "warning" if bad else "info"})
            for event in fresh:
                (log.warning if event["level"] == "warning" else log.info)("стан: %s: %s", event["component"],
                                                                          event["change"])
        events = (fresh[::-1] + events)[: self.EVENTS_LIMIT]
        try:
            await asyncio.gather(
                self._cache.set(self.STATE_KEY, json.dumps(current, ensure_ascii=False).encode("utf-8"), 3600),
                self._cache.set(self.EVENTS_KEY, json.dumps(events, ensure_ascii=False).encode("utf-8"), 24 * 3600))
        except Exception as error:  # noqa: BLE001
            log.debug("журнал подій стану не збережено: %s", error)
        return [SystemEventDTO(at=datetime.fromisoformat(e["at"]), component=e["component"], change=e["change"],
                               level=e.get("level", "info")) for e in events]

