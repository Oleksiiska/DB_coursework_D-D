"""Куди документне сховище складає дані: зони ключа розподілу й шарди (етап E).

Кластер має три шарди й три зони ключа розподілу (zone1–zone3, п. 4.3). Кількість
шардів, що тримають дані, змінюється без перебудови кластера: перепризначаються
зони. `1` віддає всі зони шарду shard1, `2` — зону 1 шарду shard1, зони 2 і 3 —
shard2, `3` повертає початкове «зона i — шард i». Фрагменти колекцій пригод і
активності на нові шарди переносить балансувальник сховища — це триває, тому
перепризначення повертається одразу, а завершення видно за `ShardLayout.settled`.

Той самий код працює і з інтерфейсу (адміністратор, `/api/admin/shards`), і з
консолі (`tools.zones`, scripts/zones).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from app.domain.errors import StorageUnavailable
from app.domain.values import ShardLayout

SHARDS = ("shard1", "shard2", "shard3")
ZONES = ("zone1", "zone2", "zone3")
#: Колекції, розподілені за зонами; тим самим ключем і з тими самими зонами
COLLECTIONS = ("adventures", "adventure_activity")
NAMESPACES = tuple(f"dnd.{collection}" for collection in COLLECTIONS)


def namespaces_of(database: str) -> tuple[str, ...]:
    return tuple(f"{database}.{collection}" for collection in COLLECTIONS)


def mapping_for(shards: int) -> dict[str, str]:
    """Зона → шард для N вузлів: перші N шардів, останній бере решту зон."""
    if shards not in ShardLayout.VALID_COUNTS:
        raise ValueError("--shards: 1, 2 або 3")
    return {zone: SHARDS[min(i, shards - 1)] for i, zone in enumerate(ZONES)}


async def zone_members(config) -> dict[str, set[str]]:
    members: dict[str, set[str]] = {zone: set() for zone in ZONES}
    async for shard in config.shards.find({}, {"_id": 1, "tags": 1}):
        for zone in shard.get("tags", []):
            members.setdefault(zone, set()).add(shard["_id"])
    return members


async def chunks_by_shard(config, namespaces: tuple[str, ...] = NAMESPACES) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for namespace in namespaces:
        collection = await config.collections.find_one({"_id": namespace})
        counts: dict[str, int] = {}
        if collection is not None:
            cursor = await config.chunks.aggregate([{"$match": {"uuid": collection["uuid"]}},
                                                   {"$group": {"_id": "$shard", "n": {"$sum": 1}}}])
            counts = {row["_id"]: row["n"] async for row in cursor}
        result[namespace] = counts
    return result


async def apply(admin, config, target: dict[str, str]) -> None:
    """Спершу додати новий шард у зону, потім прибрати старі: зона з діапазоном
    не може лишитися без шарда."""
    members = await zone_members(config)
    for zone, shard in target.items():
        if shard not in members.get(zone, set()):
            await admin.command("addShardToZone", shard, zone=zone)
    for zone, shard in target.items():
        for other in sorted(members.get(zone, set()) - {shard}):
            await admin.command("removeShardFromZone", other, zone=zone)


#: Причини, з якими зони вже дотримано: balancerCollectionStatus повідомляє
#: першу з draining → zoneViolation → chunksImbalance, тож нерівномірність
#: фрагментів означає, що порушень зон немає
ZONES_SATISFIED = {None, "chunksImbalance", "defragmentingChunks"}


def _shards_of(target: Mapping[str, Any]) -> set[str]:
    return {shard for value in target.values() for shard in ([value] if isinstance(value, str) else value)}


async def settled(admin, config, target: Mapping[str, Any], namespaces: tuple[str, ...] = NAMESPACES) -> bool:
    """Фрагменти лежать на шардах своїх зон: жоден не лишився на шарді поза
    ціллю, і балансувальник не бачить порушень зон (balancerCollectionStatus) —
    друге потрібне, бо при поверненні з 1 на 3 шарди фрагменти зон 2 і 3 ще
    лежать на shard1, що теж у цілі."""
    used = _shards_of(target)
    for namespace, counts in (await chunks_by_shard(config, namespaces)).items():
        if any(n for shard, n in counts.items() if shard not in used):
            return False
        if counts:
            status = await admin.command("balancerCollectionStatus", namespace)
            if not status.get("balancerCompliant", False) and status.get("firstComplianceViolation") not in ZONES_SATISFIED:
                return False
    return True


def in_use_of(members: Mapping[str, set[str]]) -> int | None:
    """Скільки шардів тримають дані, якщо призначення стандартне, інакше None."""
    for count in ShardLayout.VALID_COUNTS:
        if all(members.get(zone) == {shard} for zone, shard in mapping_for(count).items()):
            return count
    return None


class MongoShardLayout:
    """Реалізує порт `ShardLayoutControl` над `mongos`: зони й фрагменти беруться
    з бази `config`, зони перепризначаються командами адміністрування шардів."""

    def __init__(self, client: Any, database: str) -> None:
        self._admin = client.admin
        self._config = client["config"]
        self._namespaces = namespaces_of(database)

    async def layout(self) -> ShardLayout:
        from pymongo.errors import OperationFailure, PyMongoError

        try:
            try:
                reply = await self._admin.command("listShards")
            except OperationFailure:  # один вузол без mongos: шардів немає
                return ShardLayout(available=False)
            shards = tuple(sorted(shard["_id"] for shard in reply.get("shards", [])))
            # лише зони системи: зони заміру (bench-*) і чужі теги на шардах розміщення не міняють
            members = {zone: shards for zone, shards in (await zone_members(self._config)).items() if zone in ZONES}
            chunks = await chunks_by_shard(self._config, self._namespaces)
            in_use = in_use_of(members)
            serving = {shard for zone_shards in members.values() for shard in zone_shards}
            draining = sum(n for counts in chunks.values() for shard, n in counts.items() if shard not in serving)
            done = await settled(self._admin, self._config, members, self._namespaces)
        except PyMongoError as error:
            raise StorageUnavailable(f"розміщення даних за шардами недоступне: {error}") from error
        return ShardLayout(
            available=True,
            shards=shards,
            zones={zone: tuple(sorted(members.get(zone, ()))) for zone in ZONES},
            chunks={namespace.split(".", 1)[1]: dict(sorted(counts.items())) for namespace, counts in chunks.items()},
            moving=draining,
            settled=done,
            in_use=in_use,
        )

    async def assign(self, shards: int) -> ShardLayout:
        from pymongo.errors import PyMongoError

        target = mapping_for(shards)
        try:
            await apply(self._admin, self._config, target)
        except PyMongoError as error:
            raise StorageUnavailable(f"зони не перепризначено: {error}") from error
        return await self.layout()
