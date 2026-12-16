"""Сценарії зміни швидкості генерації й фонового читання зі слайдерів інтерфейсу."""

from __future__ import annotations

import json
import logging

from app.application.dto import ReadRateSettingDTO, ReadRateStateDTO, RateSettingDTO, RateStateDTO
from app.domain.errors import ResourceExhausted
from app.domain.ports import CacheStore, ResourceMonitor
from app.domain.services import MemoryPolicy

log = logging.getLogger("api")


async def _refuse_increase_under_pressure(monitor: ResourceMonitor | None, policy: MemoryPolicy,
                                          what: str, before: int, after: int) -> None:
    """Підвищення навантаження, коли пам'ять на межі, — відмова 503 з причиною
    (ризик R18): система не має падати, а зменшувати навантаження. Зниження
    дозволене завжди — саме воно й рятує систему."""
    if monitor is None or after <= before:
        return
    reason = policy.pressure(await monitor.memory(), own_process=False)
    if reason is not None:
        log.warning("%s не підвищено (%d → %d): %s", what, before, after, reason)
        raise ResourceExhausted(f"{what} не підвищено: {reason}. Зменшіть навантаження або зачекайте")


class ConfigureRateHandler:
    """Запис цільової сумарної швидкості у спільне сховище.

    Генератор працює окремим процесом і зчитує значення перед кожним
    пакетом. Взаємодія між процесами — через спільний ключ, а не
    прямими викликами (п. 3.6.3). Ключ не має часу життя й не
    витісняється з пам'яті (п. 4.7).

    Відповідь повідомляє, скільки система справді може записувати: останнє
    рішення регулятора генератора (ефективна швидкість і виміряна межа запису)
    і попередження, якщо нова ціль вища за межу. Підвищення цілі, коли пам'ять
    на межі, відхиляється (503).
    """

    CONFIG_KEY = "config:generator_rate"
    ADAPTIVE_KEY = "config:generator_adaptive"
    GOVERNOR_KEY = "config:generator_governor"

    def __init__(self, cache: CacheStore, default_rate: int = 100, monitor: ResourceMonitor | None = None,
                 policy: MemoryPolicy | None = None, default_adaptive: bool = True) -> None:
        self._cache = cache
        self._default_rate = default_rate
        self._monitor = monitor
        self._policy = policy or MemoryPolicy()
        self._default_adaptive = default_adaptive

    async def handle(self, setting: RateSettingDTO) -> RateStateDTO:
        """Валідує діапазон 10–5000 і зберігає значення (і режим регулятора, якщо задано)."""
        setting.validate()
        previous = await self.current(setting.source_name)
        await _refuse_increase_under_pressure(self._monitor, self._policy, "швидкість генерації",
                                              previous.documents_per_second, setting.documents_per_second)
        await self._cache.set(self.CONFIG_KEY, str(setting.documents_per_second).encode("ascii"))
        if previous.documents_per_second != setting.documents_per_second:
            log.info("зміна цільової швидкості: %d → %d док/с",
                     previous.documents_per_second, setting.documents_per_second)
        if setting.adaptive is not None and setting.adaptive != previous.adaptive:
            await self._cache.set(self.ADAPTIVE_KEY, b"1" if setting.adaptive else b"0")
            log.info("регулятор швидкості генератора %s", "увімкнено" if setting.adaptive else "вимкнено")
        return await self.current(setting.source_name)

    async def current(self, source_name: str = "generator") -> RateStateDTO:
        payload = await self._cache.get(self.CONFIG_KEY)
        rate = self._default_rate if payload is None else int(payload)
        flag = await self._cache.get(self.ADAPTIVE_KEY)
        adaptive = self._default_adaptive if flag is None else flag not in (b"0", "0")
        raw = await self._cache.get(self.GOVERNOR_KEY)
        governor = json.loads(raw) if raw else {}
        state = RateStateDTO(documents_per_second=rate, source_name=source_name, adaptive=adaptive,
                             effective_rate=governor.get("effective"), capacity=governor.get("capacity"),
                             mode=governor.get("mode"))
        state.warning = self._warning(state)
        return state

    @staticmethod
    def _warning(state: RateStateDTO) -> str | None:
        capacity = state.capacity
        if capacity is None or state.documents_per_second <= capacity * 1.1:
            return None
        if state.adaptive:
            return (f"ціль {state.documents_per_second} док/с вища за виміряну межу запису ≈ {capacity:.0f} док/с: "
                    "генератор працюватиме на швидкості, яку встигають сховища, і підніметься, щойно вони встигатимуть")
        return (f"ціль {state.documents_per_second} док/с вища за виміряну межу запису ≈ {capacity:.0f} док/с: "
                "черга заповниться до межі, і джерела стоятимуть на паузі зворотного тиску")


class ConfigureReadRateHandler:
    """Цільова сумарна швидкість фонового читання (процес reader, повзунок
    «Фонове читання» в «Кузні»). Взаємодія — через спільний ключ, як і для
    генератора; підвищення, коли пам'ять на межі, відхиляється (503)."""

    CONFIG_KEY = "config:reader_rate"

    def __init__(self, cache: CacheStore, monitor: ResourceMonitor | None = None,
                 policy: MemoryPolicy | None = None, repeat_share_limit: float = 0.2) -> None:
        self._cache = cache
        self._monitor = monitor
        self._policy = policy or MemoryPolicy()
        self._repeat_share_limit = repeat_share_limit

    async def handle(self, setting: ReadRateSettingDTO) -> ReadRateStateDTO:
        setting.validate()
        previous = await self.current()
        await _refuse_increase_under_pressure(self._monitor, self._policy, "швидкість читання",
                                              previous.reads_per_second, setting.reads_per_second)
        await self._cache.set(self.CONFIG_KEY, str(setting.reads_per_second).encode("ascii"))
        if previous.reads_per_second != setting.reads_per_second:
            log.info("зміна цільової швидкості фонового читання: %d → %d запитів/с",
                     previous.reads_per_second, setting.reads_per_second)
        return await self.current()

    async def current(self) -> ReadRateStateDTO:
        payload = await self._cache.get(self.CONFIG_KEY)
        rate = 0 if payload is None else int(payload)
        return ReadRateStateDTO(reads_per_second=rate, max_rate=ReadRateSettingDTO.MAX_RATE,
                                repeat_share_limit=self._repeat_share_limit)
