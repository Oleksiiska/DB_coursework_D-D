"""Розміщення даних за шардами: читання й зміна кількості шардів (етап E)."""

from __future__ import annotations

import logging

from app.application.access import require
from app.application.dto import PrincipalDTO, ShardLayoutDTO
from app.domain.errors import Conflict, ValidationError
from app.domain.ports import ShardLayoutControl
from app.domain.values import Permission, ShardLayout

log = logging.getLogger("api")


class ConfigureShardLayoutHandler:
    """Реалізує порт `ConfigureShardLayoutUseCase`.

    Змінює не кластер, а розміщення даних у ньому: перепризначає зони ключа
    розподілу шардам (1, 2 або 3), а фрагменти колекцій переносить балансувальник
    сховища у фоні. Метод повертається одразу; прогрес видно за `settled` і
    кількістю фрагментів на шардах. Запис і пошук під час перенесення працюють:
    документ лягає на шард, що обслуговує його зону в цю мить.
    """

    def __init__(self, control: ShardLayoutControl) -> None:
        self._control = control

    @staticmethod
    def _dto(layout: ShardLayout) -> ShardLayoutDTO:
        return ShardLayoutDTO(
            available=layout.available,
            shards=list(layout.shards),
            zones={zone: list(shards) for zone, shards in layout.zones.items()},
            chunks={collection: dict(counts) for collection, counts in layout.chunks.items()},
            in_use=layout.in_use,
            settled=layout.settled,
            draining=layout.moving,
        )

    async def current(self, actor: PrincipalDTO | None) -> ShardLayoutDTO:
        require(actor, Permission.CONFIGURE)
        return self._dto(await self._control.layout())

    async def handle(self, shards: int, actor: PrincipalDTO | None) -> ShardLayoutDTO:
        actor = require(actor, Permission.CONFIGURE)
        if shards not in ShardLayout.VALID_COUNTS:
            raise ValidationError("shards", ["дані можуть лежати на 1, 2 або 3 шардах"])
        before = await self._control.layout()
        if not before.available:
            raise Conflict("кластер не шардований: розміщувати дані за шардами нема де")
        if shards > len(before.shards):
            raise Conflict(f"у кластері {len(before.shards)} шарди, а запитано {shards}")
        if before.in_use == shards:
            return self._dto(before)
        after = await self._control.assign(shards)
        log.warning("шарди: кількість шардів, що тримають дані, %s → %d (адміністратор %s)",
                    before.in_use if before.in_use is not None else "нестандартне розміщення", shards, actor.login)
        return self._dto(after)
