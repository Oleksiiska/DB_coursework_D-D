"""Спільний журнал подій усіх процесів у Redis (п. 4.10).

Кожен процес, крім файлу й стандартного виводу, пише записи журналу в один
потік Redis Streams `logs:stream`. Звідти їх читає API: сервісне вікно
«Журнал» показує записи всіх процесів у реальному часі й шукає за рівнем,
підсистемою, процесом і текстом. Перевизначені рівні лежать у хеші
`logs:levels`; кожен процес перечитує його раз на 2 с і змінює рівні
своїх журналів без перезапуску.

Запис у Redis не блокує процес: обробник кладе запис у кільцевий буфер
(10 000 записів), а окремий потік пересилає буфер пакетами раз на 0,5 с.
Якщо Redis недоступний, найстаріші записи буфера витісняються, а після
відновлення в журнал потрапляє одне попередження з кількістю втрачених.
Файл журналу процесу від цього не залежить і містить усі записи.

Той самий потік раз на 2 с позначає процес живим у хеші `logs:processes`
(час старту й останнього сигналу, пам'ять процесу й межа його контейнера), а
штатна зупинка — позначкою `stopped`. Процес, що змовк, коли займав майже
всю межу пам'яті, найімовірніше вбило ядро (OOM) — сторінка «Система» так і
пише: причину падіння видно, хоча сам процес записати її не встиг.
Тож сторінка «Система» відрізняє процес, що впав чи завис (сигнал зник без
позначки), від зупиненого чи заміненого: контейнер, перестворений
`docker compose up`, дістає нове ім'я вузла, і старий екземпляр, якого
змінив новий, не показується.
"""

from __future__ import annotations

import atexit
import collections
import json
import logging
import os
import socket
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Iterable

from app.domain.values import LogRecord
from app.infrastructure.observability.resources import process_memory

STREAM_KEY = "logs:stream"
LEVELS_KEY = "logs:levels"
PROCESSES_KEY = "logs:processes"
#: Перевизначення для «root» діє на кореневий журнал і на всі журнали
#: застосунку, яким конфігурація задала власний рівень (db, crawler)
ROOT = "root"
MESSAGE_LIMIT = 8000


class RedisLogHandler(logging.Handler):
    """Обробник журналу: буфер у пам'яті й фоновий потік, що пересилає його в Redis.

    Той самий потік раз на 2 с застосовує рівні з `logs:levels` і позначає
    процес живим у `logs:processes` разом із рівнями, які він застосував.
    """

    FLUSH_SECONDS = 0.5
    SYNC_SECONDS = 2.0
    BUFFER = 10_000
    BATCH = 1000

    def __init__(
        self,
        url: str,
        process: str,
        app_loggers: Iterable[str] = (),
        maxlen: int = 100_000,
        client_factory: Callable[[], Any] | None = None,
    ) -> None:
        super().__init__(logging.NOTSET)
        self._url = url
        self._process = process
        self._host = socket.gethostname()
        self._app_loggers = tuple(sorted(set(app_loggers)))
        self._maxlen = maxlen
        self._client_factory = client_factory or self._default_client
        self._buffer: collections.deque[dict[str, str]] = collections.deque(maxlen=self.BUFFER)
        self._dropped = 0
        self._original: dict[str, int] = {}
        self._applied: dict[str, str] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._client: Any = None
        self._last_sync = 0.0
        self._started = time.time()
        self._closed = False

    # --- logging.Handler ---

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.startswith("redis") or (self._thread is not None and record.thread == self._thread.ident):
            return  # власні звернення до Redis не породжують нових записів
        try:
            message = record.getMessage()
            if record.exc_info:
                message += "\n" + logging.Formatter().formatException(record.exc_info)
            if len(self._buffer) == self._buffer.maxlen:
                self._dropped += 1
            self._buffer.append({
                "t": str(int(record.created * 1000)), "l": record.levelname, "g": record.name,
                "p": self._process, "m": message[:MESSAGE_LIMIT],
            })
        except Exception:  # noqa: BLE001 — журнал не має ламати процес
            self.handleError(record)

    def close(self) -> None:
        """Штатна зупинка (кінець роботи, SIGTERM від `docker compose stop`):
        решта буфера — у потік, а в хеш процесів — позначка `stopped`."""
        self._stop.set()
        if self._thread is not None and self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2)
        if not self._closed:
            self._closed = True
            for step in (self._flush, self._mark_stopped):
                try:
                    step()
                except Exception:  # noqa: BLE001 — Redis недоступний: позначки не буде, процес однаково завершиться
                    pass
        super().close()

    # --- фоновий потік ---

    def start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, name="log-stream", daemon=True)
            self._thread.start()
            atexit.register(self.close)

    def _loop(self) -> None:
        while not self._stop.wait(self.FLUSH_SECONDS):
            try:
                self._flush()
                if time.monotonic() - self._last_sync >= self.SYNC_SECONDS:
                    self._last_sync = time.monotonic()
                    self._sync_levels()
            except Exception:  # noqa: BLE001 — Redis недоступний: записи чекають у буфері
                self._client = None

    def _connection(self) -> Any:
        if self._client is None:
            self._client = self._client_factory()
        return self._client

    def _default_client(self) -> Any:
        from redis import Redis

        return Redis.from_url(self._url, socket_timeout=2, socket_connect_timeout=2)

    def _flush(self) -> None:
        if not self._buffer and not self._dropped:
            return
        client = self._connection()
        while self._buffer or self._dropped:
            batch = [self._buffer.popleft() for _ in range(min(self.BATCH, len(self._buffer)))]
            lost = self._dropped
            notice = [{
                "t": str(int(time.time() * 1000)), "l": "WARNING", "g": "launcher", "p": self._process,
                "m": f"журнал: втрачено {lost} записів, поки Redis був недоступний (у файлі журналу вони є)",
            }] if lost else []
            try:
                pipe = client.pipeline(transaction=False)
                for fields in notice + batch:
                    pipe.xadd(STREAM_KEY, fields, maxlen=self._maxlen, approximate=True)
                pipe.execute()
                self._dropped -= lost
            except Exception:
                # Назад у буфер; якщо місця бракує, витісняються найстаріші записи
                overflow = max(0, len(self._buffer) + len(batch) - self.BUFFER)
                self._dropped += overflow
                self._buffer.extendleft(reversed(batch[overflow:]))
                raise

    def _sync_levels(self) -> None:
        """Перевизначені рівні з Redis → рівні журналів процесу; сигнал живості."""
        client = self._connection()
        raw = client.hgetall(LEVELS_KEY) or {}
        overrides = {_text(k): _text(v).upper() for k, v in raw.items()}
        self.apply_levels(overrides)
        client.hset(PROCESSES_KEY, self._process, json.dumps(self._signal(), ensure_ascii=False))

    def _signal(self, **extra: Any) -> dict[str, Any]:
        rss, limit = process_memory()
        return {"host": self._host, "pid": os.getpid(), "started": self._started, "seen": time.time(),
                "applied": dict(sorted(self._applied.items())), "rss": rss, "memory_limit": limit, **extra}

    def _mark_stopped(self) -> None:
        self._connection().hset(PROCESSES_KEY, self._process, json.dumps(self._signal(stopped=True), ensure_ascii=False))

    def apply_levels(self, overrides: dict[str, str]) -> None:
        """Рівні з нуля для кожної синхронізації: «root» — кореневий журнал і
        журнали застосунку з власним рівнем, решта — свої підсистеми. Журнал,
        перевизначення якого зняли, отримує рівень із конфігурації."""
        desired: dict[str, str] = {}
        if ROOT in overrides:
            desired[ROOT] = overrides[ROOT]
            desired.update((name, overrides[ROOT]) for name in self._app_loggers)
        desired.update((name, level) for name, level in overrides.items() if name != ROOT)
        for name in set(self._applied) | set(desired):
            logger = logging.getLogger() if name == ROOT else logging.getLogger(name)
            if name in desired:
                self._original.setdefault(name, logger.level)
                level = logging.getLevelName(desired[name])
                if isinstance(level, int) and logger.level != level:
                    logger.setLevel(level)
                self._applied[name] = desired[name]
            else:
                logger.setLevel(self._original.pop(name, logging.NOTSET))
                self._applied.pop(name, None)


class RedisLogJournal:
    """Реалізує порт `LogJournal` поверх того самого потоку для процесу API."""

    #: Процес вважається живим, якщо подавав сигнал протягом стількох секунд
    ALIVE_SECONDS = 15

    def __init__(self, client: Any) -> None:
        self._client = client

    async def read_backward(self, before: str | None, count: int) -> list[LogRecord]:
        upper = "+" if before is None else f"({before}"
        entries = await self._client.xrevrange(STREAM_KEY, max=upper, min="-", count=count)
        return [_record(entry_id, fields) for entry_id, fields in entries]

    async def read_forward(self, after: str, count: int, block_ms: int) -> list[LogRecord]:
        response = await self._client.xread({STREAM_KEY: after}, count=count, block=block_ms)
        return [_record(entry_id, fields) for _, entries in (response or []) for entry_id, fields in entries]

    async def levels(self) -> dict[str, str]:
        raw = await self._client.hgetall(LEVELS_KEY)
        return {_text(k): _text(v) for k, v in sorted(raw.items())}

    async def set_level(self, logger: str, level: str | None) -> None:
        if level is None:
            await self._client.hdel(LEVELS_KEY, logger)
        else:
            await self._client.hset(LEVELS_KEY, logger, level.upper())

    async def processes(self) -> list[dict]:
        """Процеси з останнім сигналом живості.

        Масштабовані процеси (generator, ingest-worker) мають у назві ім'я
        вузла: перестворений контейнер з'являється під новою назвою. Екземпляр,
        що змовк раніше, ніж стартував живий екземпляр тієї самої ролі, —
        замінений, а не збійний: його не показано, а запис видалено. Змовклий
        без позначки `stopped` і без заміни — збій (червоний на сторінці)."""
        raw = await self._client.hgetall(PROCESSES_KEY)
        now = time.time()
        entries = []
        for name, payload in raw.items():
            info = json.loads(payload)
            name = _text(name)
            host = info.get("host")
            role = name[: -len(host) - 1] if host and name.endswith(f"-{host}") else name
            entries.append((name, role, info, now - float(info.get("seen", 0))))
        alive_since: dict[str, float] = {}  # роль → коли стартував найстаріший живий екземпляр
        for _, role, info, age in entries:
            if age <= self.ALIVE_SECONDS and info.get("started") is not None:
                alive_since[role] = min(alive_since.get(role, now), float(info["started"]))
        result = []
        for name, role, info, age in entries:
            alive = age <= self.ALIVE_SECONDS
            replaced = not alive and role != name and float(info.get("seen", 0)) <= alive_since.get(role, 0.0)
            if age > 24 * 3600 or replaced:
                await self._client.hdel(PROCESSES_KEY, name)  # давно зупинено або замінено новим екземпляром
                continue
            rss, limit = info.get("rss"), info.get("memory_limit")
            result.append({"process": name, "role": role, "host": info.get("host"), "seconds_ago": round(age, 1),
                           "alive": alive, "stopped": bool(info.get("stopped")) and not alive,
                           "applied": info.get("applied", {}), "rss": rss, "memory_limit": limit,
                           "memory_share": round(rss / limit, 3) if rss and limit else None})
        return sorted(result, key=lambda p: (not p["alive"], p["process"]))


def _record(entry_id: Any, fields: dict) -> LogRecord:
    get = lambda name: _text(fields.get(name.encode(), fields.get(name, b"")))  # noqa: E731
    millis = int(get("t") or 0)
    return LogRecord(
        record_id=_text(entry_id),
        time=datetime.fromtimestamp(millis / 1000, tz=timezone.utc),
        level=get("l") or "INFO",
        logger=get("g"),
        process=get("p"),
        message=get("m"),
    )


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)
