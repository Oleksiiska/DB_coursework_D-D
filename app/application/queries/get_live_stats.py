"""Сценарій «статистика в реальному часі» для панелі моніторингу (група 10)."""

from __future__ import annotations

import json
import logging
import statistics
import time
from datetime import datetime, timezone

from typing import Sequence

from app.application.dto import LiveStatsDTO, QueryLogItemDTO
from app.domain.ports import (
    AdventureRepository,
    CacheStore,
    DeferredQueue,
    EventPublisher,
    MetricsSink,
    RelocationSwitch,
    ResourceMonitor,
)
from app.domain.services import MemoryPolicy
from app.domain.values import DEFERRED_LIMIT_FACTOR, ZoneBounds, zone_partition

log = logging.getLogger("api")


class GetLiveStatsHandler:
    """Зріз стану системи з трьох джерел (п. 4.9).

    Лічильники, швидкості й журнал останніх запитів дає MetricsSink, глибину
    черги — EventPublisher, а кількість документів пригод — сама MongoDB
    через AdventureRepository.count_by_shard(). Результат підрахунку
    зберігається в CacheStore на 1 с, тож кілька відкритих панелей не
    множать звернень до сховища.

    Діагностика запису (п. 4.8): середня тривалість етапів пакета за 5 с
    з лічильників ingest.batch.*, останній зріз розміру сховищ, недоступні
    розділи документного сховища й відкладені частини пакетів (п. 4.4).
    Якщо підрахунок за шардами не вдався (шард вимкнено), живі шарди
    рахуються окремими запитами в їхні зони (count_by_zone): маршрутизатор
    спрямовує такий запит лише на шард зони, тож вимкнений шард його не
    зупиняє. Зона, позначена недоступною, не опитується зовсім — для її шарда
    панель показує останню відому кількість; підрахунок $collStats
    пробується знову через 10 с.
    """

    #: Скільки останніх запитів показує панель (таблиця 4.16)
    RECENT_QUERIES_LIMIT = 20
    SHARDS_CACHE_KEY = "stats:adventures_by_shard"
    SHARDS_CACHE_TTL_SECONDS = 1
    #: Підрахунок за зонами (шард недоступний) — дорожчий: кешується на 3 с
    ZONES_CACHE_KEY = "stats:adventures_by_zone"
    ZONES_CACHE_TTL_SECONDS = 3
    #: Тимчасово розміщені пригоди (перерозподіл, п. 4.4) — за домашніми зонами, кеш на 3 с
    RELOCATED_CACHE_KEY = "stats:adventures_relocated"
    #: Спільні ключі конфігурації: цільова швидкість (ConfigureRateUseCase)
    #: і кількість живих екземплярів генератора, яку зберігає сам генератор
    RATE_KEY = "config:generator_rate"
    INSTANCES_KEY = "config:generator_instances"
    QUEUE_TOPIC = "documents"
    #: Етапи обходу краулера в порядку виконання (п. 4.8)
    CRAWLER_STAGES = ("lists", "cards", "authors", "tags")
    #: Походження зібраних пригод (каталог) і згенерованих
    COLLECTED_ORIGINS = ("csv", "crawler")
    GENERATED_ORIGINS = ("generated",)
    #: Етапи пакета з лічильників ingest.batch.ms.<етап> (п. 4.8)
    PIPELINE_STAGES = ("total", "prepare", "write", "mongo", "es", "neo4j", "other")
    STORAGE_KEY = "stats:storage"
    PARTITION_KEY = "health:partition:{}"
    #: Після невдалого підрахунку за шардами — пауза перед наступною спробою
    SHARDS_RETRY_SECONDS = 10.0
    #: Регулятор генератора й фонове читання (п. 4.8)
    ADAPTIVE_KEY = "config:generator_adaptive"
    GOVERNOR_KEY = "config:generator_governor"
    READER_RATE_KEY = "config:reader_rate"
    READER_INSTANCES_KEY = "config:reader_instances"
    #: Черга, глибша за стільки пакетів, — запис насичений: його швидкість і є межа
    SATURATED_DEPTH = 2

    def __init__(
        self,
        metrics: MetricsSink,
        cache: CacheStore,
        publisher: EventPublisher,
        adventures: AdventureRepository,
        queue_limit: int = 50,
        default_rate: int = 100,
        deferred: DeferredQueue | None = None,
        partitions: Sequence[str] = (),
        monitor: ResourceMonitor | None = None,
        policy: MemoryPolicy | None = None,
        default_adaptive: bool = True,
        zones: Sequence[ZoneBounds] = (),
        relocation: RelocationSwitch | None = None,
    ) -> None:
        self._metrics = metrics
        self._cache = cache
        self._publisher = publisher
        self._adventures = adventures
        self._queue_limit = queue_limit
        self._default_rate = default_rate
        self._deferred = deferred
        self._partitions = tuple(partitions)
        self._last_shards: dict[str, int] = {}
        self._shards_retry_at = 0.0
        self._monitor = monitor
        self._policy = policy or MemoryPolicy()
        self._default_adaptive = default_adaptive
        self._zones = tuple(zones)
        self._relocation = relocation

    async def handle(self) -> LiveStatsDTO:
        """Лічильники, швидкості, глибина черги, документи на шардах,
        частка влучань у кеш, процентилі затримки, стрічка запитів."""
        snapshot = await self._metrics.snapshot()
        counters: dict[str, int] = snapshot.get("counters", {})
        queries = [self._query(item) for item in snapshot.get("recent_queries", [])]
        latencies = sorted(q.latency_ms for q in queries)
        partitions = await self._partition_states()
        shards, source, unavailable, stale = await self._shards(partitions)
        rates = snapshot.get("rates", {})
        deferred_batches, deferred_documents = (
            await self._deferred.deferred_depth(self.QUEUE_TOPIC) if self._deferred is not None else (0, 0))
        queue_depth = await self._publisher.queue_depth(self.QUEUE_TOPIC)
        governor = await self._json_value(self.GOVERNOR_KEY)
        capacity, basis = self._capacity(governor, rates, queue_depth)
        memory, pressure = await self._memory()
        flag = await self._cache.get(self.ADAPTIVE_KEY)
        relocation = (await self._relocation.relocation_enabled(self.QUEUE_TOPIC)
                      if self._relocation is not None else False)
        return LiveStatsDTO(
            generated_at=datetime.now(timezone.utc),
            counters=counters,
            rates=snapshot.get("rates", {}),
            target_rate=await self._int_value(self.RATE_KEY, self._default_rate),
            generator_instances=await self._int_value(self.INSTANCES_KEY, 0),
            queue_depth=queue_depth,
            queue_limit=self._queue_limit,
            shards=shards,
            adventures_total=sum(shards.values()),
            cache_hit_ratio=sum(q.cache_hit for q in queries) / len(queries) if queries else None,
            latency_p50_ms=statistics.median(latencies) if latencies else None,
            latency_p95_ms=self._percentile(latencies, 0.95),
            recent_queries=queries[: self.RECENT_QUERIES_LIMIT],
            fill=self._fill(counters),
            crawler_stage=self._crawler_stage(counters),
            pipeline=self._pipeline(rates),
            storage=await self._json_value(self.STORAGE_KEY),
            partitions=partitions,
            deferred_batches=deferred_batches,
            deferred_documents=deferred_documents,
            deferred_limit=self._queue_limit * DEFERRED_LIMIT_FACTOR,
            relocation=relocation,
            relocated=await self._relocated(counters, partitions, relocation),
            shards_stale=stale,
            shards_source=source,
            shards_unavailable=unavailable,
            adaptive=self._default_adaptive if flag is None else flag not in (b"0", "0"),
            governor=governor,
            write_capacity=capacity,
            write_capacity_basis=basis,
            memory=memory,
            memory_pressure=pressure,
            reader=await self._reader(counters, rates, snapshot.get("latency", {})),
        )

    # --- межа запису, пам'ять, фонове читання ---

    def _capacity(self, governor: dict | None, rates: dict[str, float],
                  queue_depth: int) -> tuple[float | None, str | None]:
        """Скільки система справді записує за секунду: оцінка регулятора
        генератора, а без неї — швидкість запису, поки черга насичена (тоді
        запис обмежують сховища, а не джерела). Без насичення межа невідома."""
        if governor and governor.get("capacity") is not None:
            return float(governor["capacity"]), "регулятор генератора"
        saved = sum(value for name, value in rates.items() if name.startswith("ingest.saved."))
        if queue_depth >= self.SATURATED_DEPTH and saved > 0:
            return saved, "насичена черга"
        return None, None

    async def _memory(self) -> tuple[dict | None, str | None]:
        if self._monitor is None:
            return None, None
        try:
            state = await self._monitor.memory()
        except Exception as error:  # noqa: BLE001 — зріз пам'яті не зупиняє панель
            log.debug("зріз пам'яті недоступний: %s", error)
            return None, None
        return state.to_dict(), self._policy.pressure(state, own_process=False)

    async def _reader(self, counters: dict[str, int], rates: dict[str, float],
                      latency: dict[str, dict[str, float]]) -> dict:
        """Фонове читання: скільки виконується зараз (у польоті — середнє за 5 с
        з вибірок кожного такту процесу), скільки завершено за секунду, частки
        повторів (за весь час) і влучань у кеш (за 5 с), затримка."""
        target = await self._int_value(self.READER_RATE_KEY, 0)
        instances = await self._int_value(self.READER_INSTANCES_KEY, 0)
        ticks = rates.get("reader.inflight.ticks", 0.0)
        inflight = rates.get("reader.inflight.sum", 0.0) / ticks * max(1, instances) if ticks else 0.0
        done = rates.get("reader.done", 0.0)
        total = counters.get("reader.requests", 0)
        reads = latency.get("reader.read") or {}
        return {
            "target": target, "instances": instances, "rate": done, "requests_rate": rates.get("reader.requests", 0.0),
            "db_rate": rates.get("reader.db", 0.0), "inflight": round(inflight, 1),
            "repeat_share": counters.get("reader.repeats", 0) / total if total else None,
            "cache_share": rates.get("reader.cache_hits", 0.0) / done if done else None,
            "errors_rate": rates.get("reader.errors", 0.0), "dropped_rate": rates.get("reader.dropped", 0.0),
            "paused": rates.get("reader.paused_seconds", 0.0) > 0,
            "p50_ms": reads.get("p50"), "p95_ms": reads.get("p95"), "total": total,
        }

    # --- джерела ---

    async def _shards(self, partitions: dict[str, dict]) -> tuple[dict[str, int], str, list[str], bool]:
        """Кількість пригод на шардах, звідки вона ("collstats" чи "zones"),
        шарди, для яких показано останню відому кількість, і чи є такі."""
        payload = await self._cache.get(self.SHARDS_CACHE_KEY)
        if payload is not None:
            return json.loads(payload), "collstats", [], False
        if time.monotonic() >= self._shards_retry_at:
            try:
                shards = await self._adventures.count_by_shard()
            except ConnectionError as error:
                self._shards_retry_at = time.monotonic() + self.SHARDS_RETRY_SECONDS
                log.warning("кількість документів на шардах недоступна, рахую живі шарди за зонами: %s", error)
            else:
                self._last_shards = shards
                await self._cache.set(self.SHARDS_CACHE_KEY, json.dumps(shards).encode("utf-8"),
                                      self.SHARDS_CACHE_TTL_SECONDS)
                return shards, "collstats", [], False
        return await self._shards_by_zone(partitions)

    async def _shards_by_zone(self, partitions: dict[str, dict]) -> tuple[dict[str, int], str, list[str], bool]:
        """Запасний підрахунок, поки $collStats відмовляє: кількість у кожній
        доступній зоні — окремим запитом лише на її шард. Зона i лежить на
        шарді i (стандартне розміщення, етап E), тож назву шарда дає
        останній вдалий підрахунок; без нього рядок підписано номером зони."""
        if not self._zones:
            return self._last_shards, "collstats", sorted(self._last_shards), True
        payload = await self._cache.get(self.ZONES_CACHE_KEY)
        if payload is not None:
            cached = json.loads(payload)
            return cached["shards"], "zones", cached["unavailable"], bool(cached["unavailable"])
        names = sorted(self._last_shards)
        if len(names) != len(self._zones):
            names = [f"зона {zone.index + 1}" for zone in self._zones]
        down = {p for p, state in partitions.items() if state.get("state") == "down"}
        live = [zone for zone in self._zones if zone_partition(zone.index) not in down]
        try:
            counts = await self._adventures.count_by_zone(live) if live else {}
        except ConnectionError as error:
            log.warning("підрахунок за зонами недоступний: %s", error)
            counts = {}
        shards: dict[str, int] = {}
        unavailable: list[str] = []
        for zone, name in zip(self._zones, names):
            count = counts.get(zone.index)
            if count is None:
                unavailable.append(name)
                count = self._last_shards.get(name, 0)
            shards[name] = count
        await self._cache.set(self.ZONES_CACHE_KEY, json.dumps({"shards": shards, "unavailable": unavailable},
                                                               ensure_ascii=False).encode("utf-8"),
                              self.ZONES_CACHE_TTL_SECONDS)
        return shards, "zones", unavailable, bool(unavailable)

    async def _relocated(self, counters: dict[str, int], partitions: dict[str, dict],
                         enabled: bool) -> dict[str, int]:
        """Скільки пригод тимчасово розміщено в живих зонах (перерозподіл, п. 4.4),
        за домашньою зоною. Рахується в сховищі (частковий індекс) лише тоді, коли
        перерозподіл увімкнено або лічильники кажуть, що повернуто ще не все."""
        moved = sum(v for k, v in counters.items() if k.startswith("ingest.zone.relocated."))
        back = sum(v for k, v in counters.items() if k.startswith("ingest.zone.returned."))
        if not self._zones or (not enabled and moved <= back):
            return {}
        payload = await self._cache.get(self.RELOCATED_CACHE_KEY)
        if payload is not None:
            return json.loads(payload)
        down = {p for p, state in partitions.items() if state.get("state") == "down"}
        live = [zone for zone in self._zones if zone_partition(zone.index) not in down]
        try:
            counts = await self._adventures.count_relocated(live) if live else {}
        except Exception as error:  # noqa: BLE001 — зведення не зупиняє панелі
            log.debug("тимчасово розміщені пригоди не пораховано: %s", error)
            counts = {}
        await self._cache.set(self.RELOCATED_CACHE_KEY, json.dumps(counts).encode("utf-8"),
                              self.ZONES_CACHE_TTL_SECONDS)
        return counts

    async def _json_value(self, key: str) -> dict | None:
        payload = await self._cache.get(key)
        return None if payload is None else json.loads(payload)

    async def _partition_states(self) -> dict[str, dict]:
        """Розділи, про недоступність чи відновлення яких повідомив будь-який процес."""
        states = {}
        for partition in self._partitions:
            state = await self._json_value(self.PARTITION_KEY.format(partition))
            if state is not None:
                states[partition] = state
        return states

    def _pipeline(self, rates: dict[str, float]) -> dict[str, float | None]:
        """Середня тривалість етапу на пакет за вікно швидкостей: сума мілісекунд
        етапу, поділена на кількість пакетів за те саме вікно."""
        batches = rates.get("ingest.batch.count", 0.0)
        result: dict[str, float | None] = {"batches_per_second": batches}
        for stage in self.PIPELINE_STAGES:
            total = rates.get(f"ingest.batch.ms.{stage}")
            result[stage] = None if not batches or total is None else total / batches
        documents = rates.get("ingest.batch.docs")
        result["documents_per_batch"] = None if not batches or documents is None else documents / batches
        return result

    async def _int_value(self, key: str, default: int) -> int:
        payload = await self._cache.get(key)
        return default if payload is None else int(payload)

    # --- перетворення ---

    @staticmethod
    def _query(item: dict) -> QueryLogItemDTO:
        return QueryLogItemDTO(
            raw_query=item.get("raw_query", ""),
            kind=item.get("kind", "adventure"),
            status=item.get("status", "EMPTY"),
            results_count=int(item.get("results_count", 0)),
            latency_ms=int(item.get("latency_ms", 0)),
            cache_hit=bool(item.get("cache_hit", False)),
            created_at=datetime.fromisoformat(item["created_at"]) if item.get("created_at") else datetime.now(timezone.utc),
        )

    @staticmethod
    def _percentile(sorted_values: list[int], share: float) -> float | None:
        if not sorted_values:
            return None
        position = min(len(sorted_values) - 1, max(0, round(share * len(sorted_values) + 0.5) - 1))
        return float(sorted_values[position])

    def _fill(self, counters: dict[str, int]) -> dict[str, dict[str, float | None]]:
        """Частка пригод із заповненим полем окремо за походженням (таблиця 4.14)."""

        def share(field: str, origins: tuple[str, ...]) -> float | None:
            total = sum(counters.get(f"ingest.filled.adventures.{o}", 0) for o in origins)
            filled = sum(counters.get(f"ingest.filled.{field}.{o}", 0) for o in origins)
            return None if total == 0 else filled / total

        return {
            field: {"collected": share(field, self.COLLECTED_ORIGINS), "generated": share(field, self.GENERATED_ORIGINS)}
            for field in LiveStatsDTO.FILL_FIELDS
        }

    def _crawler_stage(self, counters: dict[str, int]) -> dict | None:
        """Поточний етап обходу: перший етап, у якому оброблено не всі
        виявлені адреси, інакше — останній розпочатий."""
        current = None
        for stage in self.CRAWLER_STAGES:
            discovered = counters.get(f"crawler.stage.{stage}.discovered", 0)
            done = counters.get(f"crawler.stage.{stage}.done", 0)
            if discovered == 0:
                continue
            current = {"stage": stage, "done": done, "total": discovered}
            if done < discovered:
                break
        return current
