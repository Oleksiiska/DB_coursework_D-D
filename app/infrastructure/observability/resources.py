"""Зріз пам'яті для порту `ResourceMonitor` (п. 4.8, ризик R18).

Три джерела:

* Redis — `INFO memory`: used_memory і maxmemory (межа з
  docker-compose.cluster.yml, 256 МБ);
* машина — /proc/meminfo: MemTotal і MemAvailable. У контейнері Docker
  Desktop це віртуальна машина Docker, тобто пам'ять, яку ділять усі
  сховища й процеси (lxcfs не підставляє межу контейнера);
* власний процес — VmRSS з /proc/self/status і межа контейнера з cgroup
  (v2: memory.max; v1: memory.limit_in_bytes); без `mem_limit` межі немає.

Зріз кешується на секунду: публікація пакета перевіряє тиск на пам'ять
щоразу, а INFO Redis раз на секунду не навантажує його.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

from app.domain.values import MemoryState

log = logging.getLogger("db.redis")

#: Межі cgroup, більші за цю, означають «без межі» (cgroup v1 пише 2^63 − 4096)
_UNLIMITED = 2**60


def read_meminfo(path: str | Path = "/proc/meminfo") -> tuple[int | None, int | None]:
    """MemTotal і MemAvailable у байтах; (None, None) — файлу немає (не Linux)."""
    try:
        values: dict[str, int] = {}
        for line in Path(path).read_text(encoding="ascii").splitlines():
            name, _, rest = line.partition(":")
            if name in ("MemTotal", "MemAvailable"):
                values[name] = int(rest.split()[0]) * 1024
        return values.get("MemTotal"), values.get("MemAvailable")
    except (OSError, ValueError, IndexError):
        return None, None


def process_memory(status_path: str | Path = "/proc/self/status",
                   cgroup_root: str | Path = "/sys/fs/cgroup") -> tuple[int | None, int | None]:
    """Пам'ять процесу (VmRSS) і межа його контейнера в байтах; None — невідомо чи без межі."""
    rss: int | None = None
    try:
        for line in Path(status_path).read_text(encoding="ascii").splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError, IndexError):
        rss = None
    limit: int | None = None
    root = Path(cgroup_root)
    for candidate in (root / "memory.max", root / "memory" / "memory.limit_in_bytes"):
        try:
            raw = candidate.read_text(encoding="ascii").strip()
        except OSError:
            continue
        if raw and raw != "max":
            try:
                value = int(raw)
            except ValueError:
                value = 0
            limit = value if 0 < value < _UNLIMITED else None
        break
    return rss, limit


class MemoryProbeAdapter:
    """Реалізує порт `ResourceMonitor`."""

    CACHE_SECONDS = 1.0

    def __init__(self, redis: Any | None = None, meminfo_path: str | Path = "/proc/meminfo",
                 status_path: str | Path = "/proc/self/status", cgroup_root: str | Path = "/sys/fs/cgroup",
                 clock: Any = time.monotonic) -> None:
        self._redis = redis
        self._meminfo_path = meminfo_path
        self._status_path = status_path
        self._cgroup_root = cgroup_root
        self._clock = clock
        self._last: MemoryState | None = None
        self._last_at = float("-inf")

    async def memory(self) -> MemoryState:
        if self._last is not None and self._clock() - self._last_at < self.CACHE_SECONDS:
            return self._last
        used = limit = None
        if self._redis is not None:
            try:
                info = await self._redis.info("memory")
                used = int(info.get("used_memory", 0)) or None
                limit = int(info.get("maxmemory", 0)) or None
            except Exception as error:  # noqa: BLE001 — недоступний Redis — не тиск на пам'ять
                log.debug("зріз пам'яті Redis не зроблено: %s", error)
        total, available = read_meminfo(self._meminfo_path)
        rss, own_limit = process_memory(self._status_path, self._cgroup_root)
        self._last = MemoryState(redis_used=used, redis_max=limit, host_total=total, host_available=available,
                                 process_rss=rss, process_limit=own_limit)
        self._last_at = self._clock()
        return self._last


def is_out_of_memory(error: BaseException) -> bool:
    """Відмова Redis через межу пам'яті: «OOM command not allowed when used
    memory > 'maxmemory'» (redis-py — OutOfMemoryError)."""
    return type(error).__name__ == "OutOfMemoryError" or str(error).startswith("OOM ")
