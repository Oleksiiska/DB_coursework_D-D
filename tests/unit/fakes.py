"""Заглушки вихідних портів для модульних тестів.

Демонструють головну практичну властивість гексагональної архітектури:
сценарії використання перевіряються без жодного сховища.
"""

from __future__ import annotations

import asyncio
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
    RelocationOutcome,
    SearchHits,
    SearchSpecification,
    SortOrder,
    SourceBatch,
    SourceStats,
    ZoneBounds,
    ZonePartial,
    zone_partition,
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
        if criteria.ids and self._key(item) not in criteria.ids:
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
        #: Тимчасово розміщені пригоди: ключ → (домашня зона, зона розміщення)
        self.relocated: dict[str, tuple[str, str]] = {}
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

    async def count_by_zone(self, zones: Sequence[ZoneBounds]) -> dict[int, int | None]:
        return {zone.index: None if zone.index in self.failing_zones
                else sum(1 for a in self._items.values() if self._in_zone(a, zone)) for zone in zones}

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

    # --- перерозподіл (п. 4.4): «зони» — за shard_key; failing_zones недоступні ---

    async def add_relocated(self, entities: Sequence[Adventure]) -> RelocationOutcome:
        available = [z for z in range(self._keys.shard_count) if z not in self.failing_zones]
        targets: dict[str, str] = {}
        failed: list[str] = []
        homes: set[str] = set()
        for entity in entities:
            home_key = self._keys.key_value(entity.adventure_id)
            target = self._keys.relocation_target(home_key, available)
            if target is None:
                failed.append(entity.adventure_id)
                homes.add(zone_partition(self._keys.zone_of_key(home_key)))
                continue
            self._items[entity.adventure_id] = entity
            self.relocated[entity.adventure_id] = (zone_partition(self._keys.zone_of_key(home_key)),
                                                   zone_partition(target))
            targets[entity.adventure_id] = zone_partition(target)
        return RelocationOutcome(saved=len(targets), targets=targets, failed_keys=tuple(failed),
                                 partitions=tuple(sorted(homes)))

    async def return_relocated(self, zone: ZoneBounds, limit: int) -> int:
        home = zone_partition(zone.index)
        if zone.index in self.failing_zones:
            from app.domain.errors import StorageUnavailable

            raise StorageUnavailable(f"розділ {home} недоступний", (home,))
        moved = [key for key, (origin, _) in self.relocated.items() if origin == home][:limit]
        for key in moved:
            del self.relocated[key]
        return len(moved)

    async def count_relocated(self, zones: Sequence[ZoneBounds]) -> dict[str, int]:
        live = {zone_partition(zone.index) for zone in zones}
        counts: dict[str, int] = {}
        for origin, target in self.relocated.values():
            if target in live:
                counts[origin] = counts.get(origin, 0) + 1
        return counts


class FakeSearchIndex:
    def __init__(self, ids: list[str] | None = None, tag_counts: dict[str, int] | None = None) -> None:
        self._ids = tuple(ids or [])
        self._tag_counts = tag_counts or {}
        self.queries: list[str] = []
        self.specs: list[SearchSpecification] = []
        self.briefs: list[bool] = []
        self.indexed: list[dict] = []
        self.deleted: list[str] = []
        #: Затримка відповіді рушія — для перевірки одночасних запитів
        self.delay = 0.0

    async def search(self, text, spec, page, sort=SortOrder.RELEVANCE, brief=False) -> SearchHits:
        self.queries.append(text)
        self.specs.append(spec)
        self.briefs.append(brief)
        if self.delay:
            await asyncio.sleep(self.delay)
        return SearchHits(ids=self._ids, total=len(self._ids), tag_counts={} if brief else dict(self._tag_counts))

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

    # --- порт IndexPresence ---

    async def existing(self, document_ids: Sequence[str]) -> set[str]:
        indexed = {d["id"] for d in self.indexed} - set(self.deleted)
        return {i for i in document_ids if i in indexed}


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
        #: Середні швидкості лічильників, які віддають rates() і snapshot()
        self.rate_values: dict[str, float] = {}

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

    async def rates(self) -> dict[str, float]:
        return dict(self.rate_values)

    async def snapshot(self) -> dict:
        return {
            "counters": dict(self.counters),
            "rates": dict(self.rate_values),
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

    # --- порт GraphPresence ---

    async def existing_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> set[str]:
        merged = {d.get("id") for d in self.merged if d.get("kind") == kind.value}
        removed = {i for k, i in self.deleted if k == kind.value}
        return {i for i in ids if i in merged and i not in removed}


class FakeQueue:
    """Задовольняє порти черги: `EventPublisher`, `EventConsumer`, `DeferredQueue` і `RelocationSwitch`."""

    def __init__(self) -> None:
        self.published: list[dict] = []
        self.batches: list[list[dict]] = []
        self.acknowledged: list[str] = []
        self.depth = 0
        self.parked: dict[str, dict] = {}
        self.released: list[str] = []
        self.relocation = False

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
        return [{k: v for k, v in e.items() if k != "documents"}
                | {"documents_count": len(e["documents"]), "documents": len(e["documents"])} for e in entries]

    async def release(self, topic: str, entry_id: str) -> bool:
        entry = self.parked.pop(entry_id, None)
        if entry is None:
            return False
        self.released.append(entry_id)
        self.batches.append(entry["documents"])
        return True

    async def deferred_depth(self, topic: str) -> tuple[int, int]:
        return len(self.parked), sum(len(e["documents"]) for e in self.parked.values())

    # --- порт RelocationSwitch (перерозподіл, п. 4.4) ---

    async def relocation_enabled(self, topic: str) -> bool:
        return self.relocation

    async def set_relocation(self, topic: str, enabled: bool) -> None:
        self.relocation = enabled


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


# --------------------------------------------------------------------------
# Користувачі й дії користувачів (блок K)
# --------------------------------------------------------------------------


class FakeUserRepository:
    """Облікові записи в пам'яті; логін унікальний."""

    def __init__(self) -> None:
        self.users: dict[str, object] = {}

    async def get(self, user_id):
        return self.users.get(user_id)

    async def find_by_login(self, login):
        return next((u for u in self.users.values() if u.login == login), None)

    async def add(self, user) -> bool:
        if user.user_id in self.users or await self.find_by_login(user.login) is not None:
            return False
        self.users[user.user_id] = user
        return True

    async def set_role(self, login, role) -> bool:
        user = await self.find_by_login(login)
        if user is None:
            return False
        user.role = role
        return True

    async def set_password_hash(self, login, password_hash) -> bool:
        user = await self.find_by_login(login)
        if user is None:
            return False
        user.password_hash = password_hash
        return True

    async def list_users(self, limit: int = 100):
        return sorted(self.users.values(), key=lambda u: u.login)[:limit]

    async def count_users(self) -> int:
        return len(self.users)


class FakePasswordHasher:
    """Без справжнього scrypt — швидко й детерміновано."""

    async def hash(self, password: str) -> str:
        return f"plain${password}"

    async def verify(self, password: str, encoded: str) -> bool:
        return encoded == f"plain${password}"


class FakeSessionStore:
    def __init__(self) -> None:
        self.sessions: dict[str, object] = {}
        self.failed: dict[str, int] = {}
        self._next = 0

    async def issue(self, session, ttl_seconds: int) -> str:
        self._next += 1
        token = f"token-{self._next}"
        self.sessions[token] = session
        return token

    async def resolve(self, token):
        return self.sessions.get(token)

    async def revoke(self, token) -> None:
        self.sessions.pop(token, None)

    async def revoke_user(self, user_id: str) -> None:
        for token in [t for t, s in self.sessions.items() if s.user_id == user_id]:
            del self.sessions[token]

    async def failures(self, login: str) -> int:
        return self.failed.get(login, 0)

    async def register_failure(self, login: str, window_seconds: int) -> int:
        self.failed[login] = self.failed.get(login, 0) + 1
        return self.failed[login]

    async def reset_failures(self, login: str) -> None:
        self.failed.pop(login, None)


class FakeLikeRepository:
    def __init__(self) -> None:
        self.likes: dict[str, object] = {}

    async def add(self, like) -> bool:
        if like.key in self.likes:
            return False
        self.likes[like.key] = like
        return True

    async def remove(self, user_id, adventure_id) -> bool:
        return self.likes.pop(f"{user_id}:{adventure_id}", None) is not None

    async def liked(self, user_id, adventure_ids):
        return {a for a in adventure_ids if f"{user_id}:{a}" in self.likes}

    async def count_for(self, adventure_ids):
        counts: dict[str, int] = {}
        for like in self.likes.values():
            if like.adventure_id in adventure_ids:
                counts[like.adventure_id] = counts.get(like.adventure_id, 0) + 1
        return counts

    async def delete_for(self, adventure_ids) -> int:
        keys = [k for k, like in self.likes.items() if like.adventure_id in set(adventure_ids)]
        for key in keys:
            del self.likes[key]
        return len(keys)

    async def delete_all(self) -> int:
        count = len(self.likes)
        self.likes.clear()
        return count


class FakeActivityRepository:
    """Активність у пам'яті з тими самими правилами, що й адаптер сховища."""

    def __init__(self) -> None:
        from app.domain.entities import AdventureActivity

        self._factory = AdventureActivity
        self.items: dict[str, object] = {}
        self.fail = False

    def _check(self) -> None:
        if self.fail:
            raise ConnectionError("сховище активності недоступне")

    def _of(self, adventure_id):
        return self.items.setdefault(adventure_id, self._factory(adventure_id=adventure_id))

    async def get(self, adventure_id, reviews_limit=None, fresh=True):
        self._check()
        import copy

        activity = copy.deepcopy(self.items.get(adventure_id))
        if activity is not None and reviews_limit is not None:
            activity.reviews = activity.reviews[-reviews_limit:] if reviews_limit else []
        return activity

    async def get_many(self, adventure_ids):
        self._check()
        return [self.items[a] for a in adventure_ids if a in self.items]

    async def review_of(self, adventure_id, user_id):
        activity = self.items.get(adventure_id)
        return activity.review_of(user_id) if activity is not None else None

    async def add_review(self, adventure_id, review) -> bool:
        self._check()
        activity = self._of(adventure_id)
        if activity.review_of(review.user_id) is not None:
            return False
        activity.reviews.append(review)
        activity.reviews_count += 1
        activity.rating_sum += review.rating
        return True

    async def edit_review(self, adventure_id, user_id, rating, text, edited_at) -> bool:
        review = await self.review_of(adventure_id, user_id)
        if review is None:
            return False
        activity = self.items[adventure_id]
        activity.rating_sum += rating - review.rating
        review.rating, review.text, review.edited_at = rating, text, edited_at
        return True

    async def remove_review(self, adventure_id, user_id):
        review = await self.review_of(adventure_id, user_id)
        if review is None:
            return None
        activity = self.items[adventure_id]
        activity.reviews.remove(review)
        activity.reviews_count -= 1
        activity.rating_sum -= review.rating
        return review

    async def add_counts(self, changes) -> int:
        self._check()
        for adventure_id, delta in changes.items():
            activity = self._of(adventure_id)
            activity.likes_count += delta.likes
            activity.downloads_count += delta.downloads
        return len(changes)

    async def set_likes(self, counts) -> int:
        self._check()
        for adventure_id, count in counts.items():
            if count or adventure_id in self.items:
                self._of(adventure_id).likes_count = count
        return len(counts)

    async def delete_for(self, adventure_ids) -> int:
        removed = [a for a in adventure_ids if self.items.pop(a, None) is not None]
        return len(removed)

    async def delete_all(self) -> int:
        count = len(self.items)
        self.items.clear()
        return count


class FakeActivityBuffer:
    def __init__(self) -> None:
        self.pending: dict[str, int] = {}
        self.changed: set[str] = set()
        self.known: set[str] = set()

    async def add_downloads(self, adventure_id, amount=1) -> None:
        self.pending[adventure_id] = self.pending.get(adventure_id, 0) + amount
        self.changed.add(adventure_id)
        self.known.add(adventure_id)

    async def pending_downloads(self, adventure_ids):
        return {a: self.pending[a] for a in adventure_ids if self.pending.get(a)}

    async def drain_downloads(self, limit):
        taken = dict(list(self.pending.items())[:limit])
        for key in taken:
            del self.pending[key]
        return taken

    async def restore_downloads(self, counts) -> None:
        for key, value in counts.items():
            self.pending[key] = self.pending.get(key, 0) + value

    async def mark_changed(self, adventure_ids) -> None:
        self.changed.update(adventure_ids)
        self.known.update(adventure_ids)

    async def take_changed(self, limit):
        taken = sorted(self.changed)[:limit]
        self.changed.difference_update(taken)
        return taken

    async def with_activity(self, adventure_ids):
        return [a for a in adventure_ids if a in self.known]


class FakePopularityIndex:
    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}
        self.fail = False

    async def update_popularity(self, rows) -> int:
        if self.fail:
            raise ConnectionError("індекс недоступний")
        for row in rows:
            self.rows[row["id"]] = dict(row)
        return len(rows)


class FakePurge:
    """Сценарій видалення, що лише запам'ятовує запити (для DeleteDataHandler)."""

    def __init__(self, matched: int = 1) -> None:
        self.requests: list = []
        self.matched = matched

    async def handle(self, request):
        from app.application.dto import PurgeReportDTO

        self.requests.append(request)
        kinds = [k.value for k in request.criteria.kinds]
        return PurgeReportDTO(description=request.criteria.describe(), executed=request.execute,
                              matched={k: self.matched for k in kinds},
                              deleted={k: self.matched for k in kinds} if request.execute else {})


class FakeShardLayout:
    """Розміщення даних за шардами в пам'яті (порт `ShardLayoutControl`).

    Імітує кластер із трьох шардів і стандартні зони: зона N лежить на shardN;
    `assign(k)` залишає в роботі k перших шардів, останній з яких бере решту зон
    (як `mapping_for` адаптера). Фрагментів колекції — по 4 на шард; ті, що лежать
    на шардах без зон, лічаться як такі, що ще переносяться (`settle()` завершує
    перенесення: фрагменти рівномірно лягають на шарди зон).
    """

    SHARDS = ("shard1", "shard2", "shard3")

    def __init__(self, available: bool = True, in_use: int = 3) -> None:
        self.available = available
        self.calls: list[int] = []
        self.moving_chunks = 0
        self._zones = self._mapping(in_use)
        self._chunks = {"adventures": {shard: 4 for shard in self.SHARDS}}

    @classmethod
    def _mapping(cls, count: int) -> dict[str, list[str]]:
        return {f"zone{n}": [cls.SHARDS[min(n - 1, count - 1)]] for n in (1, 2, 3)}

    async def layout(self):
        from app.domain.values import ShardLayout

        if not self.available:
            return ShardLayout(available=False)
        serving = {shard for shards in self._zones.values() for shard in shards}
        moving = sum(count for shard, count in self._chunks["adventures"].items() if shard not in serving)
        in_use = len(serving) if self._zones == self._mapping(len(serving)) else None
        return ShardLayout(
            available=True, shards=list(self.SHARDS), zones={z: list(s) for z, s in self._zones.items()},
            chunks={name: dict(counts) for name, counts in self._chunks.items()},
            moving=moving, settled=moving == 0, in_use=in_use,
        )

    async def assign(self, shards: int):
        self.calls.append(shards)
        self._zones = self._mapping(shards)
        self.moving_chunks = sum(count for shard, count in self._chunks["adventures"].items()
                                 if shard not in {s for v in self._zones.values() for s in v})
        return await self.layout()

    def settle(self) -> None:
        """Балансувальник переніс усе: фрагменти лежать на шардах своїх зон."""
        serving = [shard for shard in self.SHARDS if any(shard in v for v in self._zones.values())]
        total = sum(self._chunks["adventures"].values())
        base, extra = divmod(total, len(serving))
        self._chunks["adventures"] = {shard: 0 for shard in self.SHARDS}
        for position, shard in enumerate(serving):
            self._chunks["adventures"][shard] = base + (1 if position < extra else 0)


class FakeClusterInspector:
    """Стан вузлів для сторінки «Система»: набори реплік з трьох вузлів, два
    вузли PostgreSQL, решта сховищ; `down` — вузли, які «зупинено» в тесті."""

    MEMBERS = {
        "cfg": ("mongo-config:27019", "mongo-config-b:27019", "mongo-config-c:27019"),
        **{f"shard{n}": tuple(f"mongo-shard-{n}{x}:27018" for x in ("", "b", "c")) for n in (1, 2, 3)},
    }

    def __init__(self) -> None:
        self.down: set[str] = set()
        self.primary = {name: hosts[0] for name, hosts in self.MEMBERS.items()}
        self.pg_primary = "postgres"

    async def routers(self):
        return [{"host": h, "up": h not in self.down} for h in ("mongos:27017", "mongos-2:27017")]

    async def replica_sets(self):
        from app.domain.values import ReplicaMember, ReplicaSetStatus

        sets = []
        for name, primary in self.primary.items():
            members = []
            for host in self.MEMBERS[name]:
                if host in self.down:
                    members.append(ReplicaMember(host=host, state="(not reachable/healthy)", healthy=False, votes=1))
                else:
                    members.append(ReplicaMember(host=host, state="PRIMARY" if host == primary else "SECONDARY",
                                                 healthy=True, votes=1, lag_seconds=0.0))
            sets.append(ReplicaSetStatus(name=name, members=tuple(members), role="config" if name == "cfg" else "shard"))
        return sets

    async def relational(self):
        from app.domain.values import DatabaseNode

        nodes = []
        for host in ("postgres", "postgres-replica"):
            if host in self.down:
                nodes.append(DatabaseNode(host=host, up=False, role="down"))
            else:
                nodes.append(DatabaseNode(host=host, up=True, role="primary" if host == self.pg_primary else "standby"))
        return nodes

    async def services(self):
        return {name: {"up": name not in self.down} for name in ("elasticsearch", "neo4j", "redis", "clickhouse")}


class FakeReplicationControl:
    def __init__(self, inspector: FakeClusterInspector) -> None:
        self._inspector = inspector

    async def step_down(self, replica_set, seconds=30):
        previous = self._inspector.primary[replica_set]
        healthy = [h for h in FakeClusterInspector.MEMBERS[replica_set] if h != previous and h not in self._inspector.down]
        if not healthy:
            from app.domain.errors import Conflict

            raise Conflict("немає здорового вторинного вузла")
        self._inspector.primary[replica_set] = healthy[0]
        return previous

    async def promote_standby(self):
        from app.domain.errors import Conflict

        if self._inspector.pg_primary not in self._inspector.down:
            raise Conflict("primary доступний")
        self._inspector.pg_primary = "postgres-replica"
        return "postgres-replica"


class FakeMigrateData:
    """Сценарій міграції даних без сховищ: запуски фіксуються."""

    def __init__(self) -> None:
        self.requests = []

    async def handle(self, request):
        from datetime import datetime, timezone

        from app.application.dto import MigrationReportDTO, MigrationStepDTO

        request.validate()
        self.requests.append(request)
        return MigrationReportDTO(plan=request.plan, source="mongo", target="postgres",
                                  started_at=datetime.now(timezone.utc), finished_at=datetime.now(timezone.utc),
                                  steps=[MigrationStepDTO(dataset="users", copied=2, source_count=2, target_count=2)])

    async def status(self):
        from app.application.dto import MigrationStatusDTO

        return MigrationStatusDTO(history=[{"plan": r.plan} for r in self.requests])


def user_use_cases(adventures=None, buffered: bool = False):
    """Сценарії блоків K і E на фейках, що потребують прав (користувачі, видалення,
    шарди); повертає (сценарії, стан). У стані вже є адміністратор admin і
    користувач bob з паролем password123."""
    from types import SimpleNamespace

    from app.application.commands import (
        ConfigureShardLayoutHandler,
        DeleteDataHandler,
        DownloadAdventureHandler,
        LikeAdventureHandler,
        LoginHandler,
        LogoutHandler,
        RegisterUserHandler,
        ReviewAdventureHandler,
        SyncActivityHandler,
    )
    from app.application.queries import AuthenticateHandler, GetAdventureActivityHandler
    from app.domain.entities import User
    from app.domain.values import Role

    state = SimpleNamespace(
        users=FakeUserRepository(), hasher=FakePasswordHasher(), sessions=FakeSessionStore(),
        likes=FakeLikeRepository(), activity=FakeActivityRepository(), buffer=FakeActivityBuffer(),
        popularity=FakePopularityIndex(), metrics=FakeMetricsSink(), purge=FakePurge(), shards=FakeShardLayout(),
        adventures=adventures if adventures is not None else InMemoryAdventureRepository(),
    )
    for user_id, login, role in (("u-admin", "admin", Role.ADMIN), ("u-bob", "bob", Role.USER)):
        state.users.users[user_id] = User(user_id=user_id, login=login, password_hash="plain$password123", role=role)
    view = GetAdventureActivityHandler(state.activity, state.likes, state.buffer)
    use_cases = dict(
        register=RegisterUserHandler(state.users, state.hasher, metrics=state.metrics, sessions=state.sessions),
        login=LoginHandler(state.users, state.hasher, state.sessions, metrics=state.metrics),
        logout=LogoutHandler(state.sessions),
        authenticate=AuthenticateHandler(state.sessions),
        adventure_activity=view,
        like=LikeAdventureHandler(state.adventures, state.likes, state.activity, state.buffer, view, state.metrics),
        review=ReviewAdventureHandler(state.adventures, state.activity, state.buffer, view, state.metrics),
        download=DownloadAdventureHandler(state.adventures, state.activity, state.buffer, state.metrics,
                                          buffered=buffered),
        sync_activity=SyncActivityHandler(state.activity, state.likes, state.buffer, state.popularity,
                                          state.metrics, buffered=buffered),
        delete_data=DeleteDataHandler(state.purge),
        configure_shards=ConfigureShardLayoutHandler(state.shards),
    )
    from app.application.commands import ManageReplicationHandler
    from app.application.queries import GetSystemStateHandler
    from app.domain.services import ShardKeyService

    state.cluster = FakeClusterInspector()
    state.system_cache = FakeCacheStore()
    state.migrations = FakeMigrateData()
    use_cases.update(
        system_state=GetSystemStateHandler(state.cluster, state.system_cache, None, None, None, ShardKeyService(3),
                                           settings={"mongo_replicas": 3, "accounts_store": "postgres"}),
        replication=ManageReplicationHandler(FakeReplicationControl(state.cluster)),
        migrate_data=state.migrations,
    )
    return use_cases, state
