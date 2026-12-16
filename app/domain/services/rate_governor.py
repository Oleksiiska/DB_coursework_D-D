"""Адаптивна швидкість джерела під пропускну здатність запису (п. 4.8).

Зворотний тиск сам по собі лише зупиняє джерело, коли черга вже повна:
черга стоїть на межі (25 тис. документів у пам'яті Redis), а запізнення
від генерації до запису — десятки секунд. Регулятор діє раніше: стежить за
глибиною черги й виміряною швидкістю запису і знижує швидкість джерела до
тієї, яку сховища встигають записати, а коли черга спорожніла — обережно
пробує більше. Так система «повідомляє, скільки може записувати»: оцінка
межі й ефективна швидкість видно на панелі, а ціль оператора лишається
незмінною й буде досягнута, щойно сховища встигатимуть (наприклад, після
додавання процесу запису).

Схема — збільшення множенням, поки черга коротка, і зниження до виміряної
швидкості запису, коли черга довшає (близько до AIMD керування
перевантаженням у TCP). Межа записується лише під насиченням: коли в черзі
є запас пакетів, швидкість запису — це справді межа сховищ, а не попит.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class GovernorStep:
    """Рішення регулятора: ефективна швидкість, режим і оцінка межі запису.

    Режими: full — ціль досяжна, джерело працює на ній; probe — черга коротка,
    швидкість піднімається; hold — черга на бажаному рівні, швидкість дорівнює
    виміряній межі; drain — черга задовга, швидкість нижча за межу, щоб її
    розвантажити; memory — тиск на пам'ять, швидкість зменшено вдвічі;
    off — регулятор вимкнено, джерело працює на цілі.
    """

    target: float
    effective: float
    mode: str
    capacity: float | None
    queue_share: float
    reason: str

    @property
    def throttled(self) -> bool:
        return self.mode in ("probe", "hold", "drain", "memory") and self.effective < self.target

    def to_dict(self) -> dict:
        return {"target": self.target, "effective": round(self.effective, 1), "mode": self.mode,
                "capacity": None if self.capacity is None else round(self.capacity, 1),
                "queue_share": round(self.queue_share, 3), "reason": self.reason, "throttled": self.throttled}


class RateGovernor:
    """Регулятор ефективної швидкості джерела.

    Крок — раз на STEP_SECONDS: між кроками рішення не змінюється, тож
    регулятор бачить наслідок попереднього кроку (швидкість запису — середнє
    за 5 с). Зміна цілі оператором діє одразу: підвищення — до відомої межі
    (або до цілі, якщо межу ще не виміряно), зниження — до нової цілі.
    """

    STEP_SECONDS = 2.0
    #: Бажана глибина черги — частка межі: 10 пакетів із 50 — запас роботи
    #: процесу запису на кілька секунд без запізнення в десятки секунд
    TARGET_QUEUE_SHARE = 0.2
    HIGH_QUEUE_SHARE = 0.5
    #: Черга, коротша за цю частку межі (2 пакети з 50), — сховища не завантажені
    EMPTY_QUEUE_SHARE = 0.04
    INCREASE_FACTOR = 1.2
    EMPTY_INCREASE_FACTOR = 1.5
    DRAIN_FACTOR = 0.8
    MEMORY_FACTOR = 0.5
    #: Після простою (черга порожня) — повернення до цієї частки відомої межі
    RELAUNCH_SHARE = 0.9
    #: Згладжування оцінки межі запису (експоненційне середнє)
    CAPACITY_ALPHA = 0.5

    def __init__(self, min_rate: float = 10.0) -> None:
        self.min_rate = min_rate
        self.effective: float | None = None
        self.capacity: float | None = None
        self._target: float | None = None
        self._last_step = -math.inf
        self._last: GovernorStep | None = None

    def update(self, target: float, queue_share: float, saved_rate: float, memory_pressure: str | None,
               now: float, enabled: bool = True) -> GovernorStep:
        """Ефективна швидкість для поточного пакета.

        target — ціль оператора (сумарна); queue_share — глибина черги як
        частка межі; saved_rate — документів, записаних за секунду (середнє за
        5 с); memory_pressure — причина тиску на пам'ять або None; now — час
        у секундах (монотонний).
        """
        target = float(max(0.0, target))
        if not enabled:
            # межа запису міряється й без регулятора: панель показує, скільки сховища встигають
            if now - self._last_step >= self.STEP_SECONDS:
                self._last_step = now
                self._measure(queue_share, saved_rate)
            self.effective, self._target = target, target
            self._last = GovernorStep(target, target, "off", self.capacity, queue_share,
                                      "регулятор вимкнено: джерело працює на цілі, черга стримується лише межею")
            return self._last
        floor = min(self.min_rate, target)
        if self.effective is None:
            self.effective = target
        elif self._target is not None and target != self._target:
            if target > self._target:
                known = self.capacity if self.capacity is not None else target
                self.effective = min(target, max(self.effective, known))
            else:
                self.effective = min(self.effective, target)
            self._last_step = -math.inf  # нова ціль — новий крок одразу
        self._target = target
        if now - self._last_step < self.STEP_SECONDS and self._last is not None and self._last.target == target:
            return self._last
        self._last_step = now
        saved = max(0.0, saved_rate)
        self._measure(queue_share, saved)
        effective = self.effective
        if memory_pressure:
            effective, mode = effective * self.MEMORY_FACTOR, "memory"
            reason = f"тиск на пам'ять: {memory_pressure}"
        elif queue_share > self.HIGH_QUEUE_SHARE:
            effective, mode = min(effective, saved or effective) * self.DRAIN_FACTOR, "drain"
            reason = f"черга {queue_share * 100:.0f} % межі — джерело нижче за швидкість запису, щоб її розвантажити"
        elif queue_share > self.TARGET_QUEUE_SHARE:
            effective, mode = min(effective, saved or effective), "hold"
            reason = "черга на бажаному рівні — джерело на виміряній швидкості запису"
        else:
            factor = self.EMPTY_INCREASE_FACTOR if queue_share < self.EMPTY_QUEUE_SHARE else self.INCREASE_FACTOR
            effective = effective * factor
            if queue_share < self.EMPTY_QUEUE_SHARE and self.capacity is not None:
                effective = max(effective, self.capacity * self.RELAUNCH_SHARE)
            mode = "probe"
            reason = "черга коротка — швидкість піднімається, доки сховища встигають"
        effective = max(floor, min(target, effective))
        if effective >= target and mode == "probe":
            mode, reason = "full", "сховища встигають за ціллю"
        self.effective = effective
        self._last = GovernorStep(target, effective, mode, self.capacity, queue_share, reason)
        return self._last

    def _measure(self, queue_share: float, saved_rate: float) -> None:
        """Межа запису — лише під насиченням: коли в черзі є запас пакетів,
        швидкість запису обмежують сховища, а не попит."""
        saved = max(0.0, saved_rate)
        if queue_share >= self.EMPTY_QUEUE_SHARE and saved > 0:
            self.capacity = saved if self.capacity is None else (
                self.CAPACITY_ALPHA * saved + (1 - self.CAPACITY_ALPHA) * self.capacity)
