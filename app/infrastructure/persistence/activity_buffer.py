"""Буфер змін активності пригод у Redis (блок K)."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

#: Атомарно забирає до ARGV[1] полів хешу приростів: між читанням і
#: видаленням ніхто не встигне додати приріст, який загубився б
_DRAIN_SCRIPT = """
local all = redis.call('HGETALL', KEYS[1])
local out = {}
local taken = 0
for i = 1, #all, 2 do
  if taken >= tonumber(ARGV[1]) then break end
  out[#out + 1] = all[i]
  out[#out + 1] = all[i + 1]
  redis.call('HDEL', KEYS[1], all[i])
  taken = taken + 1
end
return out
"""


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


class RedisActivityBuffer:
    """Реалізує порт `ActivityBuffer`.

    * `activity:downloads:pending` — хеш «пригода → приріст завантажень»
      (режим buffered): HINCRBY — одна атомарна операція в пам'яті замість
      $inc у гарячий документ сховища;
    * `activity:changed` — множина пригод, змінених з останньої синхронізації
      (звіряння лайків і поля популярності індексу);
    * `activity:known` — пригоди, що мають хоч якусь активність: при повторній
      індексації такої пригоди синхронізація поверне поля популярності.

    Після збою Redis без збереження на диск губляться лише останні секунди
    приростів завантажень: лічильник — не першоджерело (таблиця 4.9), а Redis
    стенда пише журнал AOF, що звужує це вікно до секунди.
    """

    PENDING_KEY = "activity:downloads:pending"
    CHANGED_KEY = "activity:changed"
    KNOWN_KEY = "activity:known"

    def __init__(self, client: Any) -> None:
        self._client = client
        self._drain = client.register_script(_DRAIN_SCRIPT) if client is not None else None

    async def add_downloads(self, adventure_id: str, amount: int = 1) -> None:
        async with self._client.pipeline(transaction=True) as pipeline:
            pipeline.hincrby(self.PENDING_KEY, adventure_id, amount)
            pipeline.sadd(self.CHANGED_KEY, adventure_id)
            pipeline.sadd(self.KNOWN_KEY, adventure_id)
            await pipeline.execute()

    async def pending_downloads(self, adventure_ids: Sequence[str]) -> dict[str, int]:
        if not adventure_ids:
            return {}
        values = await self._client.hmget(self.PENDING_KEY, list(adventure_ids))
        return {key: int(value) for key, value in zip(adventure_ids, values) if value is not None and int(value)}

    async def drain_downloads(self, limit: int) -> dict[str, int]:
        flat = await self._drain(keys=[self.PENDING_KEY], args=[limit])
        return {_text(flat[i]): int(flat[i + 1]) for i in range(0, len(flat), 2)}

    async def restore_downloads(self, counts: Mapping[str, int]) -> None:
        if not counts:
            return
        async with self._client.pipeline(transaction=True) as pipeline:
            for adventure_id, amount in counts.items():
                pipeline.hincrby(self.PENDING_KEY, adventure_id, int(amount))
            await pipeline.execute()

    async def mark_changed(self, adventure_ids: Sequence[str]) -> None:
        if not adventure_ids:
            return
        async with self._client.pipeline(transaction=True) as pipeline:
            pipeline.sadd(self.CHANGED_KEY, *adventure_ids)
            pipeline.sadd(self.KNOWN_KEY, *adventure_ids)
            await pipeline.execute()

    async def take_changed(self, limit: int) -> list[str]:
        values = await self._client.spop(self.CHANGED_KEY, limit)
        return sorted(_text(value) for value in values or [])

    async def with_activity(self, adventure_ids: Sequence[str]) -> list[str]:
        if not adventure_ids:
            return []
        flags = await self._client.smismember(self.KNOWN_KEY, list(adventure_ids))
        return [adventure_id for adventure_id, flag in zip(adventure_ids, flags) if flag]
