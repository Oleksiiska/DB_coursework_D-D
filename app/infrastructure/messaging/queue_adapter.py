"""Адаптер черги повідомлень — потік Redis Streams із групою споживачів (п. 4.8).

Черга розв'язує швидкості виробника й споживача: генератор може
випереджати сховище, не втрачаючи документів.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import time
import uuid
from datetime import date, datetime, timezone
from typing import Any, AsyncIterator, Sequence

from app.domain.errors import ResourceExhausted
from app.domain.values import DeferredPart, QueuedBatch
from app.infrastructure.observability.resources import is_out_of_memory

log = logging.getLogger("db.redis")


#: Повернення відкладеної частини в чергу однією атомарною дією: частину
#: забирає з множини відкладених лише той процес, чий ZREM її видалив, тож
#: дві копії процесу запису не повернуть її двічі, а збій між кроками її не загубить
_RELEASE_SCRIPT = """
if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
local payload = redis.call('HGET', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
if not payload then return 0 end
redis.call('XADD', KEYS[4], '*', 'documents', payload, 'attempt', ARGV[2])
return 1
"""

#: Вилучення частин адміністратором (вивантаження на диск, очищення) тим самим
#: правилом: частина вилучається, лише якщо її ZREM прибрав саме цей виклик —
#: частину, яку тим часом повернув у чергу процес запису, не зачіпає
_REMOVE_SCRIPT = """
local removed = {}
for _, id in ipairs(ARGV) do
  if redis.call('ZREM', KEYS[1], id) == 1 then
    redis.call('HDEL', KEYS[2], id)
    redis.call('HDEL', KEYS[3], id)
    removed[#removed + 1] = id
  end
end
return removed
"""

#: Повернення частини з диска: опис, документи й готовність — однією дією;
#: частина, що вже чекає, не дублюється
_RESTORE_SCRIPT = """
if redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[1], ARGV[3])
redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
return 1
"""


class QueueAdapter:
    """Реалізує п'ять портів: `EventPublisher`, `EventConsumer`, `DeferredQueue`,
    `DeferredArchive` і `RelocationSwitch`.

    Один адаптер — вузькі контракти: джерела бачать лише публікацію,
    процес запису — читання й відкладення. Запис потоку — один пакет документів;
    процес запису читає пакети командою XREADGROUP, після запису в три
    сховища підтверджує пакет командою XACK і видаляє його з потоку
    командою XDEL, тож довжина потоку дорівнює кількості ще не записаних
    пакетів. Пакет, не підтверджений протягом 60 с (CLAIM_IDLE_MS, змінна
    середовища QUEUE_CLAIM_IDLE_MS), забирає інший екземпляр командою
    XAUTOCLAIM — це й є повторна доставка.

    Відкладені частини пакетів — документи недоступних розділів сховища —
    чекають поза потоком (п. 4.4): упорядкована множина з часом готовності
    як вагою, тексти документів і опис частини — у двох хешах. Ключі
    документів, які адміністратор відкинув (очищення відкладеного), чекають
    прибирання проекцій у множині DISCARDED_KEY. Вибір адміністратора
    «перерозподіляти записи недоступної зони між живими» — рядок RELOCATION_KEY,
    спільний для всіх процесів запису.
    """

    TOPIC_DOCUMENTS = "documents"
    GROUP = "ingest"
    STREAM_KEY = "queue:{}"
    DEFERRED_KEY = "queue:{}:deferred"
    DEFERRED_PAYLOAD_KEY = "queue:{}:deferred:payload"
    DEFERRED_META_KEY = "queue:{}:deferred:meta"
    DISCARDED_KEY = "queue:{}:discarded"
    RELOCATION_KEY = "queue:{}:relocate"
    CLAIM_IDLE_MS = 60_000
    #: Як часто шукати завислі пакети, якщо нових немає
    CLAIM_INTERVAL_SECONDS = 5.0
    BLOCK_MS = 1000

    def __init__(self, client: Any, consumer_name: str | None = None, claim_idle_ms: int | None = None) -> None:
        self._client = client
        self._consumer = consumer_name or f"{socket.gethostname()}-{os.getpid()}"
        self._groups: set[str] = set()
        self._claim_idle_ms = self.CLAIM_IDLE_MS if claim_idle_ms is None else claim_idle_ms

    async def publish(self, topic: str, batch: Sequence[dict]) -> None:
        """Пакет — один запис потоку. Redis на межі maxmemory відхиляє запис
        («OOM command not allowed»): це ResourceExhausted — сигнал джерелу стати
        на паузу (п. 4.8), а не аварія процесу."""
        payload = json.dumps(list(batch), default=_json_default, ensure_ascii=False)
        try:
            await self._client.xadd(self.STREAM_KEY.format(topic), {"documents": payload})
        except Exception as error:
            if is_out_of_memory(error):
                raise ResourceExhausted("Redis відхилив запис черги: пам'ять на межі maxmemory") from error
            raise

    async def queue_depth(self, topic: str) -> int:
        """Глибина черги робить вузьке місце вимірюваним."""
        return int(await self._client.xlen(self.STREAM_KEY.format(topic)))

    async def consume(self, topic: str, batch_size: int = 500) -> AsyncIterator[QueuedBatch]:
        """Нескінченний потік пакетів: спершу завислі (XAUTOCLAIM), потім нові
        (XREADGROUP); пакет розміром до `batch_size` документів формує джерело."""
        stream = self.STREAM_KEY.format(topic)
        await self._ensure_group(stream)
        claim_cursor = "0-0"
        last_claim = 0.0
        while True:
            entries: list[tuple[Any, dict]] = []
            if time.monotonic() - last_claim >= self.CLAIM_INTERVAL_SECONDS:
                last_claim = time.monotonic()
                claimed = await self._client.xautoclaim(
                    stream, self.GROUP, self._consumer, self._claim_idle_ms, start_id=claim_cursor, count=1
                )
                claim_cursor = claimed[0]
                entries = [(entry_id, fields) for entry_id, fields in claimed[1] if fields]
                if entries:
                    log.warning("повторна доставка пакета %s після %d с без підтвердження",
                                _text(entries[0][0]), self._claim_idle_ms // 1000)
            if not entries:
                response = await self._client.xreadgroup(
                    self.GROUP, self._consumer, {stream: ">"}, count=1, block=self.BLOCK_MS
                )
                entries = [entry for _, items in (response or []) for entry in items]
            for entry_id, fields in entries:
                raw = fields.get(b"documents", fields.get("documents"))
                attempt = fields.get(b"attempt", fields.get("attempt"))
                yield QueuedBatch(batch_id=_text(entry_id), documents=json.loads(raw),
                                  attempt=int(_text(attempt)) if attempt is not None else 0)

    async def acknowledge(self, topic: str, batch_id: str) -> None:
        """Підтвердження обробки пакета: XACK і XDEL однією транзакцією."""
        stream = self.STREAM_KEY.format(topic)
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.xack(stream, self.GROUP, batch_id)
            pipe.xdel(stream, batch_id)
            await pipe.execute()

    # --- відкладені частини пакетів (порт DeferredQueue, п. 4.4) ---

    async def defer(self, topic: str, documents: Sequence[dict], partitions: Sequence[str],
                    attempt: int, delay_seconds: float, reason: str) -> None:
        """Частина пакета чекає відновлення розділів: тексти документів і опис —
        в одній транзакції з позначкою часу готовності."""
        entry_id = uuid.uuid4().hex
        payload = json.dumps(list(documents), default=_json_default, ensure_ascii=False)
        due = time.time() + max(0.0, delay_seconds)
        meta = json.dumps({
            "partitions": sorted(partitions), "attempt": attempt, "documents": len(documents),
            "reason": reason[:300], "deferred_at": datetime.now(timezone.utc).isoformat(),
        }, ensure_ascii=False)
        try:
            async with self._client.pipeline(transaction=True) as pipe:
                pipe.hset(self.DEFERRED_PAYLOAD_KEY.format(topic), entry_id, payload)
                pipe.hset(self.DEFERRED_META_KEY.format(topic), entry_id, meta)
                pipe.zadd(self.DEFERRED_KEY.format(topic), {entry_id: due})
                await pipe.execute()
        except Exception as error:
            if is_out_of_memory(error):
                raise ResourceExhausted("Redis відхилив відкладену частину: пам'ять на межі maxmemory") from error
            raise

    async def deferred(self, topic: str, limit: int = 50) -> list[dict]:
        """Частини в порядку готовності (найраніші — першими) з описом."""
        entries = await self._client.zrange(self.DEFERRED_KEY.format(topic), 0, max(0, limit - 1), withscores=True)
        if not entries:
            return []
        ids = [_text(entry_id) for entry_id, _ in entries]
        metas = await self._client.hmget(self.DEFERRED_META_KEY.format(topic), ids)
        result = []
        for (entry_id, due), raw in zip(entries, metas):
            meta = json.loads(raw) if raw else {}
            result.append({"id": _text(entry_id), "due": float(due), **meta})
        return result

    async def release(self, topic: str, entry_id: str) -> bool:
        """Повернення частини в основну чергу (скрипт _RELEASE_SCRIPT)."""
        metas = await self._client.hmget(self.DEFERRED_META_KEY.format(topic), [entry_id])
        attempt = json.loads(metas[0]).get("attempt", 1) if metas and metas[0] else 1
        released = await self._client.eval(
            _RELEASE_SCRIPT, 4,
            self.DEFERRED_KEY.format(topic), self.DEFERRED_PAYLOAD_KEY.format(topic),
            self.DEFERRED_META_KEY.format(topic), self.STREAM_KEY.format(topic),
            entry_id, str(attempt),
        )
        return bool(released)

    async def deferred_depth(self, topic: str) -> tuple[int, int]:
        metas = await self._client.hvals(self.DEFERRED_META_KEY.format(topic))
        return len(metas), sum(int(json.loads(raw).get("documents", 0)) for raw in metas)

    # --- дії адміністратора з відкладеним (порт DeferredArchive, п. 4.4) ---

    async def deferred_parts(self, topic: str, chunk: int = 20) -> AsyncIterator[list[DeferredPart]]:
        """Знімок ключів відкладених частин, далі документи порціями по `chunk`:
        увесь вміст відкладеного не опиняється в пам'яті процесу одночасно."""
        keys = (self.DEFERRED_KEY.format(topic), self.DEFERRED_PAYLOAD_KEY.format(topic),
                self.DEFERRED_META_KEY.format(topic))
        ids = [_text(entry_id) for entry_id in await self._client.zrange(keys[0], 0, -1)]
        step = max(1, chunk)
        for start in range(0, len(ids), step):
            batch = ids[start:start + step]
            async with self._client.pipeline(transaction=False) as pipe:
                pipe.zmscore(keys[0], batch)
                pipe.hmget(keys[1], batch)
                pipe.hmget(keys[2], batch)
                scores, payloads, metas = await pipe.execute()
            parts = []
            for entry_id, due, payload, raw in zip(batch, scores, payloads, metas):
                if due is None or payload is None:
                    continue  # частину тим часом повернув у чергу процес запису
                meta = json.loads(raw) if raw else {}
                parts.append(DeferredPart(
                    entry_id=entry_id, partitions=tuple(meta.get("partitions") or ()),
                    attempt=int(meta.get("attempt", 1)), documents=int(meta.get("documents", 0)),
                    payload=_text(payload), due=float(due), deferred_at=meta.get("deferred_at"),
                    reason=str(meta.get("reason") or ""),
                ))
            if parts:
                yield parts

    async def remove_deferred(self, topic: str, entry_ids: Sequence[str]) -> list[str]:
        """Атомарне вилучення частин (скрипт _REMOVE_SCRIPT)."""
        if not entry_ids:
            return []
        removed = await self._client.eval(
            _REMOVE_SCRIPT, 3,
            self.DEFERRED_KEY.format(topic), self.DEFERRED_PAYLOAD_KEY.format(topic),
            self.DEFERRED_META_KEY.format(topic), *entry_ids,
        )
        return [_text(entry_id) for entry_id in removed or []]

    async def restore_deferred(self, topic: str, parts: Sequence[DeferredPart]) -> int:
        """Частини з диска — знову у відкладених, готові «зараз»: процес запису
        поверне їх у чергу в найближчому такті, якщо розділи доступні, і не
        швидше, ніж черга має місце (п. 4.4). Готовність зростає на мікросекунду
        від частини до частини: порядок повернення — порядок файла. Redis на
        межі maxmemory — ResourceExhausted, а не аварія."""
        now = time.time()
        restored_at = datetime.now(timezone.utc).isoformat()
        added = 0
        try:
            for position, part in enumerate(parts):
                meta = json.dumps({
                    "partitions": sorted(part.partitions), "attempt": part.attempt, "documents": part.documents,
                    "reason": part.reason[:300], "deferred_at": part.deferred_at or restored_at,
                    "restored_at": restored_at,
                }, ensure_ascii=False)
                added += int(await self._client.eval(
                    _RESTORE_SCRIPT, 3,
                    self.DEFERRED_KEY.format(topic), self.DEFERRED_PAYLOAD_KEY.format(topic),
                    self.DEFERRED_META_KEY.format(topic), part.entry_id, part.payload, meta,
                    repr(now + position * 1e-6),
                ))
        except Exception as error:
            if is_out_of_memory(error):
                raise ResourceExhausted("Redis відхилив повернення відкладених частин: пам'ять на межі maxmemory") \
                    from error
            raise
        return added

    async def discard_keys(self, topic: str, keys: Sequence[str]) -> int:
        if not keys:
            return 0
        return int(await self._client.sadd(self.DISCARDED_KEY.format(topic), *keys))

    async def discarded_keys(self, topic: str, limit: int) -> list[str]:
        members = await self._client.srandmember(self.DISCARDED_KEY.format(topic), max(1, limit))
        return [_text(member) for member in members or []]

    async def forget_discarded(self, topic: str, keys: Sequence[str]) -> int:
        if not keys:
            return 0
        return int(await self._client.srem(self.DISCARDED_KEY.format(topic), *keys))

    async def discarded_count(self, topic: str) -> int:
        return int(await self._client.scard(self.DISCARDED_KEY.format(topic)))

    # --- порт RelocationSwitch (перерозподіл записів недоступної зони, п. 4.4) ---

    async def relocation_enabled(self, topic: str) -> bool:
        return _text(await self._client.get(self.RELOCATION_KEY.format(topic)) or b"") == "1"

    async def set_relocation(self, topic: str, enabled: bool) -> None:
        if enabled:
            await self._client.set(self.RELOCATION_KEY.format(topic), "1")
        else:
            await self._client.delete(self.RELOCATION_KEY.format(topic))

    async def _ensure_group(self, stream: str) -> None:
        """Група споживачів читає потік від початку: пакети, опубліковані до
        старту процесу запису, не губляться."""
        if stream in self._groups:
            return
        try:
            await self._client.xgroup_create(stream, self.GROUP, id="0", mkstream=True)
        except Exception as error:  # noqa: BLE001 — група вже існує (BUSYGROUP)
            if "BUSYGROUP" not in str(error):
                raise
        self._groups.add(stream)


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (set, frozenset, tuple)):
        return list(value)
    raise TypeError(f"тип {type(value).__name__} не серіалізується")


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)
