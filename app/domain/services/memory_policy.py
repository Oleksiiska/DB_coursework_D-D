"""Пороги пам'яті, за яких система не падає, а зменшує навантаження (п. 4.8, ризик R18).

Без порогів нестача пам'яті закінчується аварією: Redis на межі maxmemory
відхиляє запис черги («OOM command not allowed»), а машина без вільної
пам'яті вбиває найбільший процес (часто mongod чи Elasticsearch). Служба
порівнює зріз пам'яті з порогами й повертає причину паузи — текст для
журналу й панелі, — або None, якщо пам'яті досить.

Гістерезис: щойно пауза настала, запис відновлюється лише після спаду
нижче нижчого порогу. Інакше біля межі пауза вмикалася б і вимикалася
з кожним пакетом.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.domain.values import MemoryState


def format_bytes(value: int | None) -> str:
    """«256 МБ», «7,6 ГБ» — для причин паузи в журналі й на панелі."""
    if value is None:
        return "—"
    if value >= 2**30:
        return f"{value / 2**30:.1f} ГБ".replace(".", ",")
    return f"{value / 2**20:.0f} МБ"


def _percent(share: float) -> str:
    return f"{share * 100:.0f} %"


@dataclass(frozen=True, slots=True)
class MemoryPolicy:
    """Пороги тиску на пам'ять.

    redis_pause_share — частка maxmemory Redis, з якої джерела стають на
    паузу: черга, відкладені частини й журнал часу життя не мають і за
    політики volatile-lru не витісняються, тож без паузи Redis дійшов би
    до відмови в записі. host_min_free_share — найменша частка вільної
    пам'яті машини. process_pause_share — частка власної межі контейнера:
    процес, що її перейде, ядро вб'є (OOM), і контейнер перезапуститься.
    """

    redis_pause_share: float = 0.80
    redis_resume_share: float = 0.70
    host_min_free_share: float = 0.10
    host_resume_free_share: float = 0.15
    process_pause_share: float = 0.90
    process_resume_share: float = 0.80

    def pressure(self, state: MemoryState, paused: bool = False, own_process: bool = True) -> str | None:
        """Причина паузи або None. `paused` — чи пауза вже діє (гістерезис);
        `own_process` — чи зважати на власну межу контейнера: пауза допомагає
        лише процесу, чия пам'ять росте з навантаженням (фонове читання), а не
        джерелу, чия пам'ять — сталий словник генератора."""
        redis = state.redis_share
        if redis is not None and redis >= (self.redis_resume_share if paused else self.redis_pause_share):
            return (f"пам'ять Redis {_percent(redis)} від межі {format_bytes(state.redis_max)} "
                    f"(поріг паузи {_percent(self.redis_pause_share)})")
        free = state.host_free_share
        if free is not None and free <= (self.host_resume_free_share if paused else self.host_min_free_share):
            return (f"вільної пам'яті машини {_percent(free)} ({format_bytes(state.host_available)} з "
                    f"{format_bytes(state.host_total)}, поріг {_percent(self.host_min_free_share)})")
        own = state.process_share if own_process else None
        if own is not None and own >= (self.process_resume_share if paused else self.process_pause_share):
            return (f"процес займає {_percent(own)} своєї межі пам'яті ({format_bytes(state.process_rss)} з "
                    f"{format_bytes(state.process_limit)})")
        return None
