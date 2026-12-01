"""Зріз розміру сховищ і диска (п. 4.8)."""

from __future__ import annotations

import json
import logging
import time

from app.domain.ports import CacheStore, StorageInspector

log = logging.getLogger("db")


class MonitorStorageHandler:
    """Реалізує порт `MonitorStorageUseCase`.

    Процес API викликає сценарій раз на 30 с: зріз потрапляє в кеш для панелі
    «Кузня» й рядком INFO у журнал. Поруч із розміром — приріст за хвилину
    від попереднього зрізу: за ним видно, чи росте обсяг даних рівно, а
    падіння швидкості запису можна зіставити з розміром індексів і кількістю
    сегментів пошукового індексу.
    """

    CACHE_KEY = "stats:storage"
    CACHE_TTL_SECONDS = 120
    INTERVAL_SECONDS = 30

    def __init__(self, inspector: StorageInspector, cache: CacheStore) -> None:
        self._inspector = inspector
        self._cache = cache
        self._previous: tuple[float, dict] | None = None

    async def handle(self) -> dict:
        snapshot = await self._inspector.snapshot()
        now = time.monotonic()
        if self._previous is not None:
            snapshot["growth_per_minute"] = self._growth(self._previous[1], snapshot, (now - self._previous[0]) / 60)
        self._previous = (now, snapshot)
        await self._cache.set(self.CACHE_KEY, json.dumps(snapshot, ensure_ascii=False).encode("utf-8"),
                              self.CACHE_TTL_SECONDS)
        log.info("сховища: %s", self.summary(snapshot))
        return snapshot

    @staticmethod
    def _growth(before: dict, after: dict, minutes: float) -> dict:
        if minutes <= 0:
            return {}
        pairs = {
            "mongo_objects": ("mongo", "objects"), "mongo_data_size": ("mongo", "data_size"),
            "mongo_storage_size": ("mongo", "storage_size"), "es_size": ("es", "size"), "es_docs": ("es", "docs"),
            "neo4j_nodes": ("neo4j", "nodes"), "disk_used": ("disk", "used"),
        }
        growth = {}
        for name, (section, field) in pairs.items():
            old, new = (before.get(section) or {}).get(field), (after.get(section) or {}).get(field)
            if isinstance(old, int) and isinstance(new, int):
                growth[name] = round((new - old) / minutes)
        return growth

    @staticmethod
    def summary(snapshot: dict) -> str:
        """Рядок журналу: обсяги в ГіБ і МіБ, кількості в тисячах."""

        def size(value: int | None) -> str:
            if value is None:
                return "—"
            return f"{value / 2**30:.2f} ГіБ" if value >= 2**30 else f"{value / 2**20:.0f} МіБ"

        parts = []
        mongo, es, graph, redis, disk = (snapshot.get(k) or {} for k in ("mongo", "es", "neo4j", "redis", "disk"))
        parts.append(f"MongoDB помилка: {mongo['error']}" if "error" in mongo else
                     f"MongoDB {mongo.get('objects', 0)} док., дані {size(mongo.get('data_size'))}, "
                     f"на диску {size(mongo.get('storage_size'))}, індекси {size(mongo.get('index_size'))}")
        parts.append(f"Elasticsearch помилка: {es['error']}" if "error" in es else
                     f"Elasticsearch {es.get('docs', 0)} док., {size(es.get('size'))}, сегментів {es.get('segments', 0)}")
        parts.append(f"Neo4j помилка: {graph['error']}" if "error" in graph else
                     f"Neo4j вузлів {graph.get('nodes', 0)}, ребер {graph.get('relationships', 0)}")
        parts.append(f"Redis помилка: {redis['error']}" if "error" in redis else
                     f"Redis {size(redis.get('used_memory'))} з {size(redis.get('maxmemory'))}")
        parts.append(f"диск помилка: {disk['error']}" if "error" in disk else
                     f"диск вільно {size(disk.get('free'))} з {size(disk.get('total'))}")
        return "; ".join(parts)
