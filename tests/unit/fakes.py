"""Заглушки вихідних портів для модульних тестів.

Демонструють головну практичну властивість гексагональної архітектури:
сценарії використання перевіряються без жодного сховища.
"""

from __future__ import annotations

import json
import time
from typing import AsyncIterator, Generic, Sequence, TypeVar

from app.domain.entities import Adventure, SearchLogEntry
from app.domain.services import NicheAggregator, ShardKeyService
from app.domain.values import (
    CatalogDimension,
    CatalogScope,
    DocumentKind,
    LogRecord,
    PurgeCriteria,
    MergedAggregate,
    QueuedBatch,
    ReadSnapshot,
    SearchHits,
    SearchSpecification,
    SortOrder,
    SourceBatch,
    SourceStats,
    ZoneBounds,
    ZonePartial,
)

T = TypeVar("T")


class InMemoryRepository(Generic[T]):
    """Задовольняє контракт `CrudRepository` без успадкування."""

    def __init__(self, id_field: str, items: list[T] | None = None) -> None:
        self._id_field = id_field
        self._items: dict[str, T] = {self._key(i): i for i in (items or [])}
        self.calls: list[str] = []

    def _key(self, entity: T) -> str:
        return ":".join(str(getattr(entity, name)) for name in self._id_field.split("+"))

    async def get(self, entity_id: str) -> T | None:
        self.calls.append("get")
        return self._items.get(entity_id)

    async def get_many(self, entity_ids: Sequence[str]) -> list[T]:
        self.calls.append("get_many")
        return [self._items[i] for i in entity_ids if i in self._items]

    async def add(self, entity: T) -> None:
        self._items[self._key(entity)] = entity

    async def add_many(self, entities: Sequence[T]) -> int:
        for entity in entities:
            await self.add(entity)
        return len(entities)

    async def update(self, entity: T) -> bool:
        key = self._key(entity)
        existed = key in self._items
        self._items[key] = entity
        return existed

    async def delete(self, entity_id: str) -> bool:
        return self._items.pop(entity_id, None) is not None

    async def count(self, spec: SearchSpecification | None = None) -> int:
        if spec is None or spec.is_empty():
            return len(self._items)
        return sum(1 for item in self._items.values() if item.matches(spec))  # type: ignore[attr-defined]

    # --- порт DocumentEraser ---

    def _matches(self, item: T, criteria: PurgeCriteria) -> bool:
        provenance = getattr(item, "provenance", None)
        if criteria.origins and (provenance is None or provenance.origin not in criteria.origins):
            return False
        if criteria.created_before is not None:
            created = getattr(item, "created_at", None)
            if created is None or created >= criteria.created_before:
                return False
        if criteria.zone_bounds is not None:
            key = getattr(item, "shard_key", None) or ""
            lower, upper = criteria.zone_bounds.lower, criteria.zone_bounds.upper
            if (lower is not None and key < lower) or (upper is not None and key >= upper):
                return False
        return not criteria.tag or criteria.tag in getattr(item, "tags", ())

    async def count_matching(self, criteria: PurgeCriteria) -> int:
        return sum(1 for item in self._items.values() if self._matches(item, criteria))

    async def key_batches(self, criteria: PurgeCriteria, batch_size: int,
                          fields: Sequence[str] = ()) -> AsyncIterator[list[dict]]:
        keys = sorted(k for k, item in self._items.items() if self._matches(item, criteria))
        for start in range(0, len(keys), batch_size):
            yield [{"_id": k, **{f: getattr(self._items[k], f, None) for f in fields}}
                   for k in keys[start:start + batch_size]]

    async def delete_keys(self, keys: Sequence[str]) -> int:
        return sum(self._items.pop(k, None) is not None for k in keys)

    async def delete_all(self) -> int:
        count = len(self._items)
        self._items.clear()
        return count


class InMemoryAdventureRepository(InMemoryRepository[Adventure]):
    """Задовольняє контракт `AdventureRepository`.

    Аналітику ніш рахує еталонна доменна служба: зона — діапазон shard_key,
    шард зони — «shard<номер>». `failing_zones` імітує недоступні шарди.
    """

    def __init__(self, items: list[Adventure] | None = None, failing_zones: set[int] | None = None,
                 snapshot: str | None = "1732464000.1") -> None:
        super().__init__("adventure_id", items)
        self.failing_zones = set(failing_zones or ())
        self.snapshot_token = snapshot
        self.niche_calls: list[tuple] = []
        self._keys = ShardKeyService()
        self._aggregator = NicheAggregator()

    async def read_snapshot(self, zone: ZoneBounds | None = None) -> ReadSnapshot | None:
        if self.snapshot_token is None or (zone is not None and zone.index in self.failing_zones):
            return None
        return ReadSnapshot(token=self.snapshot_token)

    def _in_zone(self, adventure: Adventure, zone: ZoneBounds) -> bool:
        key = adventure.shard_key or self._keys.key_value(adventure.adventure_id)
        return (zone.lower is None or key >= zone.lower) and (zone.upper is None or key < zone.upper)

    async def niche_partial(self, zone: ZoneBounds, dimension: CatalogDimension, scope: CatalogScope,
                            snapshot: ReadSnapshot | None = None) -> ZonePartial:
        self.niche_calls.append(("partial", zone.index, dimension, scope, snapshot))
        if zone.index in self.failing_zones:
            raise ConnectionError(f"adventures: зона {zone.index + 1} ({zone.label}): shard unreachable (код 133)")
        groups, documents = self._aggregator.map(
            (a for a in self._items.values() if self._in_zone(a, zone)), dimension, scope)
        return ZonePartial(zone=zone, groups=groups, documents=documents, shard=f"shard{zone.index + 1}", elapsed_ms=5)

    async def niche_merged(self, dimension: CatalogDimension, scope: CatalogScope,
                           snapshot: ReadSnapshot | None = None) -> MergedAggregate:
        self.niche_calls.append(("merged", dimension, scope, snapshot))
        if self.failing_zones:
            raise ConnectionError("adventures: вбудована агрегація: shard unreachable (код 133)")
        groups, documents = self._aggregator.map(self._items.values(), dimension, scope)
        return MergedAggregate(groups=groups, documents=documents, elapsed_ms=7,
                               shards=("shard1", "shard2", "shard3"), shards_part=("$project", "$group"),
                               merger_part=("$mergeCursors", "$group"), merge_type="mongos")

    async def find_by_author(self, author_id: str, limit: int = 50) -> list[Adventure]:
        return [a for a in self._items.values() if author_id in a.author_ids][:limit]

    async def count_by_shard(self) -> dict[str, int]:
        return {"shard1": len(self._items)}

    async def author_stats(self, author_ids: Sequence[str]) -> dict[str, dict]:
        stats: dict[str, dict] = {}
        for author_id in author_ids:
            works = [a for a in self._items.values() if author_id in a.author_ids]
            if not works:
                continue
            ratings = [w.rating_avg for w in works if w.rating_avg is not None]
            years = [w.published_year for w in works if w.published_year is not None]
            stats[author_id] = {
                "adventures_count": len(works),
                "avg_rating": sum(ratings) / len(ratings) if ratings else None,
                "first_published_year": min(years) if years else None,
                "co_author_ids": sorted({a for w in works for a in w.author_ids} - {author_id}),
            }
        return stats


class FakeSearchIndex:
    def __init__(self, ids: list[str] | None = None, tag_counts: dict[str, int] | None = None) -> None:
        self._ids = tuple(ids or [])
        self._tag_counts = tag_counts or {}
        self.queries: list[str] = []
        self.specs: list[SearchSpecification] = []
        self.indexed: list[dict] = []
        self.deleted: list[str] = []

    async def search(self, text, spec, page, sort=SortOrder.RELEVANCE) -> SearchHits:
        self.queries.append(text)
        self.specs.append(spec)
        return SearchHits(ids=self._ids, total=len(self._ids), tag_counts=dict(self._tag_counts))

    async def index_many(self, documents: Sequence[dict]) -> int:
        self.indexed.extend(documents)
        return len(documents)

    async def delete(self, document_id: str) -> bool:
        return True

    async def delete_many(self, document_ids: Sequence[str]) -> int:
        self.deleted.extend(document_ids)
        return len(document_ids)

    async def delete_all(self) -> int:
        self.deleted.append("*")
        return len(self.indexed)


class FakeCacheStore:
    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}
        self.ttl: dict[str, int | None] = {}
        self.members: dict[str, dict[str, float]] = {}

    async def get(self, key: str) -> bytes | None:
        return self.store.get(key)

    async def set(self, key: str, value: bytes, ttl_seconds: int | None = None) -> None:
        self.store[key] = value
        self.ttl[key] = ttl_seconds

    async def delete(self, key: str) -> bool:
        return self.store.pop(key, None) is not None

    async def incr(self, key: str, amount: int = 1) -> int:
        current = int(self.store.get(key, b"0")) + amount
        self.store[key] = str(current).encode()
        return current

    async def push_capped(self, key: str, value: bytes, max_length: int) -> None:
        pass

    async def delete_prefix(self, prefix: str) -> int:
        keys = [k for k in self.store if k.startswith(prefix)]
        for key in keys:
            del self.store[key]
        return len(keys)

    async def heartbeat(self, group: str, member: str, window_seconds: int) -> int:
        now = time.time()
        members = self.members.setdefault(group, {})
        members[member] = now
        for name, seen in list(members.items()):
            if seen < now - window_seconds:
                del members[name]
        return len(members)


class BrokenCacheStore(FakeCacheStore):
    """Кеш, недоступний на кожному зверненні."""

    async def get(self, key: str) -> bytes | None:
        raise ConnectionError("cache is down")

    async def set(self, key: str, value: bytes, ttl_seconds: int | None = None) -> None:
        raise ConnectionError("cache is down")


class FakeMetricsSink:
    def __init__(self) -> None:
        self.entries: list[SearchLogEntry] = []
        self.counters: dict[str, int] = {}
        self.latencies: list[tuple[str, int]] = []

    async def record_query(self, entry: SearchLogEntry) -> None:
        self.entries.append(entry)

    async def inc(self, counter: str, amount: int = 1) -> None:
        self.counters[counter] = self.counters.get(counter, 0) + amount

    async def inc_many(self, counters: dict[str, int]) -> None:
        for counter, amount in counters.items():
            if amount:
                await self.inc(counter, amount)

    async def observe_latency(self, operation: str, milliseconds: int) -> None:
        self.latencies.append((operation, milliseconds))

    async def snapshot(self) -> dict:
        return {
            "counters": dict(self.counters),
            "rates": {},
            "recent_queries": [
                {"raw_query": e.raw_query, "kind": e.kind.value, "status": e.status.value,
                 "results_count": e.results_count, "latency_ms": e.latency_ms, "cache_hit": e.cache_hit,
                 "created_at": e.created_at.isoformat()}
                for e in reversed(self.entries)
            ],
            "latency": {},
        }


class FakeGraphRepository:
    def __init__(self, similar: list[str] | None = None, chain: list[str] | None = None) -> None:
        self._similar = similar or []
        self._chain = chain or []
        self.merged: list[dict] = []
        self.deleted: list[tuple[str, str]] = []
        self.pruned: list[str] = []

    async def similar_adventures(self, adventure_id: str, limit: int = 10) -> list[str]:
        return self._similar[:limit]

    async def adventures_with_monster(self, monster_id: str, limit: int = 20) -> list[tuple[str, str]]:
        return []

    async def co_authors(self, author_id: str) -> list[str]:
        return []

    async def seen_together(self, monster_id: str, limit: int = 10) -> list[tuple[str, int]]:
        return []

    async def campaign_chain(
        self, setting_id: str, level_from: int, level_to: int, through: str | None = None
    ) -> list[str]:
        return list(self._chain)

    async def merge_nodes_and_edges(self, batch: Sequence[dict]) -> int:
        self.merged.extend(batch)
        return len(batch)

    # --- порт GraphEraser ---

    async def delete_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> int:
        self.deleted.extend((kind.value, i) for i in ids)
        return len(ids)

    async def remove_participations(self, rows: Sequence[dict]) -> int:
        self.deleted.extend(("participation", r.get("instance_label")) for r in rows)
        return len(rows)

    async def prune_co_authors(self, author_ids: Sequence[str]) -> int:
        self.pruned.extend(author_ids)
        return 0

    async def delete_all(self) -> int:
        self.deleted.append(("*", "*"))
        return len(self.merged)


class FakeQueue:
    """Задовольняє три порти черги: `EventPublisher`, `EventConsumer` і `DeferredQueue`."""

    def __init__(self) -> None:
        self.published: list[dict] = []
        self.batches: list[list[dict]] = []
        self.acknowledged: list[str] = []
        self.depth = 0
        self.parked: dict[str, dict] = {}
        self.released: list[str] = []

    async def publish(self, topic: str, batch: Sequence[dict]) -> None:
        self.published.extend(batch)
        self.batches.append(list(batch))

    async def queue_depth(self, topic: str) -> int:
        return self.depth

    async def consume(self, topic: str, batch_size: int = 500) -> AsyncIterator[QueuedBatch]:
        for number, batch in enumerate(self.batches):
            yield QueuedBatch(batch_id=str(number), documents=json.loads(json.dumps(batch, default=str)))

    async def acknowledge(self, topic: str, batch_id: str) -> None:
        self.acknowledged.append(batch_id)

    # --- порт DeferredQueue ---

    async def defer(self, topic: str, documents: Sequence[dict], partitions: Sequence[str],
                    attempt: int, delay_seconds: float, reason: str) -> None:
        entry_id = f"d{len(self.parked) + len(self.released)}"
        self.parked[entry_id] = {"id": entry_id, "documents": list(documents), "partitions": sorted(partitions),
                                 "attempt": attempt, "due": time.time() + delay_seconds, "reason": reason}

    async def deferred(self, topic: str, limit: int = 50) -> list[dict]:
        entries = sorted(self.parked.values(), key=lambda e: e["due"])[:limit]
        return [{k: v for k, v in e.items() if k != "documents"} | {"documents_count": len(e["documents"])}
                for e in entries]

    async def release(self, topic: str, entry_id: str) -> bool:
        entry = self.parked.pop(entry_id, None)
        if entry is None:
            return False
        self.released.append(entry_id)
        self.batches.append(entry["documents"])
        return True

    async def deferred_depth(self, topic: str) -> tuple[int, int]:
        return len(self.parked), sum(len(e["documents"]) for e in self.parked.values())


class FakeDataQualityLog:
    def __init__(self) -> None:
        self.rejected_documents: list[tuple[dict, list[str]]] = []
        self.unknown_terms: list[tuple[str, str]] = []

    async def rejected(self, document: dict, reasons: list[str]) -> None:
        self.rejected_documents.append((document, reasons))

    async def unknown_term(self, vocabulary: str, term: str) -> None:
        self.unknown_terms.append((vocabulary, term))


class ListSource:
    """Джерело з наперед заданого переліку — для тестів конвеєра."""

    def __init__(self, documents: list[dict], name: str = "list") -> None:
        self._documents = documents
        self._name = name
        self.rates: list[float] = []

    @property
    def name(self) -> str:
        return self._name

    async def stream(self, batch_size: int = 500) -> AsyncIterator[SourceBatch]:
        for start in range(0, len(self._documents), batch_size):
            chunk = self._documents[start : start + batch_size]
            yield SourceBatch(chunk, SourceStats(requested=len(chunk), succeeded=len(chunk)))

    async def set_rate(self, documents_per_second: int) -> None:
        self.rates.append(documents_per_second)


def repository_registry() -> dict[DocumentKind, InMemoryRepository]:
    """Реєстр репозиторіїв на кожен вид документа."""
    registry: dict[DocumentKind, InMemoryRepository] = {
        kind: InMemoryRepository(f"{kind.value}_id") for kind in DocumentKind
    }
    registry[DocumentKind.PARTICIPATION] = InMemoryRepository("encounter_id+instance_label")
    registry[DocumentKind.ADVENTURE] = InMemoryAdventureRepository()
    return registry


class FakeLogJournal:
    """Задовольняє порт `LogJournal`: записи в пам'яті, від старіших до новіших."""

    def __init__(self, records: list[LogRecord] | None = None) -> None:
        self.records: list[LogRecord] = list(records or [])
        self.overrides: dict[str, str] = {}
        self.forward_calls: list[str] = []

    async def read_backward(self, before: str | None, count: int) -> list[LogRecord]:
        older = [r for r in self.records if before is None or _sequence(r.record_id) < _sequence(before)]
        return list(reversed(older))[:count]

    async def read_forward(self, after: str, count: int, block_ms: int) -> list[LogRecord]:
        self.forward_calls.append(after)
        return [r for r in self.records if _sequence(r.record_id) > _sequence(after)][:count]

    async def levels(self) -> dict[str, str]:
        return dict(sorted(self.overrides.items()))

    async def set_level(self, logger: str, level: str | None) -> None:
        if level is None:
            self.overrides.pop(logger, None)
        else:
            self.overrides[logger] = level

    async def processes(self) -> list[dict]:
        return [{"process": "api", "host": "h", "seconds_ago": 0.5, "alive": True, "applied": dict(self.overrides)}]


def _sequence(record_id: str) -> tuple[int, int]:
    millis, _, sequence = record_id.partition("-")
    return int(millis), int(sequence or 0)


class FakeStorageInspector:
    """Задовольняє порт `StorageInspector`: наперед задані зрізи по черзі."""

    def __init__(self, snapshots: list[dict]) -> None:
        self._snapshots = list(snapshots)

    async def snapshot(self) -> dict:
        return self._snapshots.pop(0) if len(self._snapshots) > 1 else dict(self._snapshots[0])
