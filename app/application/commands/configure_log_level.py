"""Сценарій зміни рівня журналу на льоту (п. 4.10)."""

from __future__ import annotations

import logging

from app.application.dto import LOG_SUBSYSTEMS, LogLevelSettingDTO, LogLevelsDTO
from app.domain.ports import LogJournal

log = logging.getLogger("api")


class ConfigureLogLevelHandler:
    """Реалізує порт `ConfigureLogLevelUseCase`.

    Рівень зберігається у спільному сховищі, а не змінюється в процесі API:
    журнали пишуть шість видів процесів у різних контейнерах. Кожен процес
    перечитує перевизначення раз на 2 с, тож зміна діє на всі екземпляри
    без перезапуску; порожній рівень повертає рівень із config/logging.yaml.
    """

    def __init__(self, journal: LogJournal) -> None:
        self._journal = journal

    async def handle(self, setting: LogLevelSettingDTO) -> LogLevelsDTO:
        setting.validate(LOG_SUBSYSTEMS)
        level = setting.level.upper() if setting.level else None
        previous = (await self._journal.levels()).get(setting.logger)
        await self._journal.set_level(setting.logger, level)
        if previous != level:
            log.info("рівень журналу %s: %s → %s", setting.logger, previous or "з конфігурації",
                     level or "з конфігурації")
        return LogLevelsDTO(subsystems=list(LOG_SUBSYSTEMS), overrides=await self._journal.levels(),
                            processes=await self._journal.processes())
