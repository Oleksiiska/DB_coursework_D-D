"""Дії адміністратора над реплікацією (етап 21): перевибори й підвищення standby."""

from __future__ import annotations

import logging

from app.application.access import require
from app.application.dto import PrincipalDTO, ReplicationActionDTO
from app.domain.ports import ReplicationControl
from app.domain.values import Permission

log = logging.getLogger("system")


class ManageReplicationHandler:
    """Реалізує порт `ManageReplicationUseCase`.

    Обидві дії — право configure (лише адміністратор): вони змінюють ролі
    вузлів, хоча й не дані. Перевибори показують, як набір реплік переживає
    втрату первинного без зупинки контейнера: первинний поступається, решта
    за секунди обирає новий, запис із повторною спробою драйвера триває.
    Підвищення standby — крок відновлення після втрати primary PostgreSQL:
    дозволене лише тоді, коли primary справді недоступний (інакше два primary).
    """

    STEP_DOWN_SECONDS = 30

    def __init__(self, control: ReplicationControl) -> None:
        self._control = control

    async def step_down(self, replica_set: str, actor: PrincipalDTO | None) -> ReplicationActionDTO:
        actor = require(actor, Permission.CONFIGURE)
        previous = await self._control.step_down(replica_set, self.STEP_DOWN_SECONDS)
        log.warning("перевибори в %s ініціював %s: %s поступився роллю первинного", replica_set, actor.login,
                    previous)
        return ReplicationActionDTO(
            action="step_down", target=replica_set, previous=previous,
            message=f"{previous} поступився роллю первинного на {self.STEP_DOWN_SECONDS} с; набір {replica_set} "
                    f"обирає новий первинний вузол")

    async def promote(self, actor: PrincipalDTO | None) -> ReplicationActionDTO:
        actor = require(actor, Permission.CONFIGURE)
        promoted = await self._control.promote_standby()
        log.warning("PostgreSQL: %s підвищив standby %s до primary", actor.login, promoted)
        return ReplicationActionDTO(
            action="promote", target=promoted,
            message=f"{promoted} тепер primary; старий primary після запуску повернеться як standby (pg_rewind)")
