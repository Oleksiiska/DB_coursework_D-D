"""Розмір сховищ і диска — діагностика падіння швидкості запису (п. 4.8)."""

from __future__ import annotations

import asyncio
import logging
import shutil
from datetime import datetime, timezone
from typing import Any, Sequence

log = logging.getLogger("db")


class StorageInspectorAdapter:
    """Реалізує порт `StorageInspector`.

    Один зріз — кілька легких службових запитів: dbStats документного
    сховища (через маршрутизатор — разом із розкладом за шардами), статистика
    пошукових індексів (розмір, документи, сегменти), кількість вузлів і
    ребер графа з лічильників рушія, пам'ять Redis і місце на диску, з якого
    працює контейнер (у Docker Desktop томи сховищ лежать на тому самому
    віртуальному диску). Недоступне сховище дає в зрізі поле error, а не
    виняток: решта зрізу лишається корисною.
    """

    TIMEOUT_SECONDS = 5.0

    def __init__(
        self,
        documents: Any,
        search: Any,
        index_names: Sequence[str],
        graph: Any,
        redis: Any,
        graph_database: str = "neo4j",
        disk_path: str = "/",
    ) -> None:
        self._documents = documents
        self._search = search
        self._index_names = list(index_names)
        self._graph = graph
        self._redis = redis
        self._graph_database = graph_database
        self._disk_path = disk_path

    async def snapshot(self) -> dict[str, Any]:
        sections = ("mongo", "es", "neo4j", "redis", "disk")
        results = await asyncio.gather(
            self._mongo(), self._es(), self._neo4j(), self._redis_memory(), asyncio.to_thread(self._disk),
            return_exceptions=True,
        )
        snapshot: dict[str, Any] = {"taken_at": datetime.now(timezone.utc).isoformat()}
        for name, result in zip(sections, results):
            snapshot[name] = {"error": str(result) or type(result).__name__} if isinstance(result, BaseException) else result
        return snapshot

    async def _mongo(self) -> dict[str, Any]:
        import pymongo

        with pymongo.timeout(self.TIMEOUT_SECONDS):
            stats = await self._documents.command("dbStats")
        shards = {}
        for key, part in (stats.get("raw") or {}).items():
            shards[str(key).split("/")[0]] = {
                "data_size": int(part.get("dataSize", 0)), "storage_size": int(part.get("storageSize", 0)),
                "index_size": int(part.get("indexSize", 0)), "objects": int(part.get("objects", 0)),
            }
        return {
            "data_size": int(stats.get("dataSize", 0)), "storage_size": int(stats.get("storageSize", 0)),
            "index_size": int(stats.get("indexSize", 0)), "objects": int(stats.get("objects", 0)),
            "shards": dict(sorted(shards.items())),
        }

    async def _es(self) -> dict[str, Any]:
        client = self._search.options(request_timeout=self.TIMEOUT_SECONDS, ignore_status=404)
        stats = await client.indices.stats(index=",".join(self._index_names), metric="store,docs,segments")
        primaries = ((stats.get("_all") or {}).get("primaries")) or {}
        return {
            "size": int((primaries.get("store") or {}).get("size_in_bytes", 0)),
            "docs": int((primaries.get("docs") or {}).get("count", 0)),
            "segments": int((primaries.get("segments") or {}).get("count", 0)),
        }

    async def _neo4j(self) -> dict[str, Any]:
        from neo4j import RoutingControl

        async def count(query: str) -> int:
            result = await self._graph.execute_query(query, routing_=RoutingControl.READ, database_=self._graph_database)
            return int(result.records[0]["n"]) if result.records else 0

        nodes, relationships = await asyncio.wait_for(asyncio.gather(
            count("MATCH (n) RETURN count(n) AS n"), count("MATCH ()-[r]->() RETURN count(r) AS n")),
            self.TIMEOUT_SECONDS)
        return {"nodes": nodes, "relationships": relationships}

    async def _redis_memory(self) -> dict[str, Any]:
        info = await self._redis.info("memory")
        return {"used_memory": int(info.get("used_memory", 0)), "maxmemory": int(info.get("maxmemory", 0))}

    def _disk(self) -> dict[str, Any]:
        usage = shutil.disk_usage(self._disk_path)
        return {"total": usage.total, "used": usage.used, "free": usage.free}
