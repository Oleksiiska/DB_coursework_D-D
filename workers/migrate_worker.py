"""Одноразовий процес migrate (етап 16): схеми всіх сховищ і перша міграція
користувачів у реляційне сховище перед стартом решти процесів.

У Compose процеси API, запису й analytics-sync чекають на його успішне
завершення (depends_on: service_completed_successfully), тож жоден процес
не стартує на схемі документного сховища старої версії. Код завершення 1 —
лише якщо не застосовано схему документного сховища (без нього система не
працює зовсім). Реляційне чи стовпцеве сховище, недоступне під час запуску,
не зупиняє систему (етап 21: відмова частини — деградація, а не простій):
помилка записується в журнал, а процес API застосує їхні міграції й перенесе
облікові дані, щойно сховище відповість.
"""

from __future__ import annotations

import logging

from app.application.commands import first_accounts_migration
from app.application.ports import MigrateDataUseCase, MigrateSchemaUseCase
from app.domain.ports import MigrationSource, MigrationTarget

log = logging.getLogger("migrations")


class MigrateWorker:
    """Схеми — завжди; дані користувачів — лише коли перемикання на реляційне
    сховище ще не відбулося: у ньому немає жодного користувача, а в
    документному вони є. Повторний запуск після перемикання нічого не переносить."""

    def __init__(self, schema: MigrateSchemaUseCase, data: MigrateDataUseCase, auto_accounts: bool,
                 source: MigrationSource | None = None, target: MigrationTarget | None = None) -> None:
        self._schema = schema
        self._data = data
        self._auto_accounts = auto_accounts
        self._source = source
        self._target = target

    #: Без цього сховища система не працює — його схема є умовою запуску
    ESSENTIAL = "mongo"

    async def run(self) -> bool:
        status = await self._schema.handle()
        failed = set()
        for store in status.stores:
            if store.error:
                failed.add(store.store)
                log.error("схема %s: %s%s", store.store, store.error, "" if store.store == self.ESSENTIAL else
                          " — система запускається без цього сховища; процес API застосує міграції, щойно воно відповість")
            else:
                version = f"{store.applied[-1].version:04d}_{store.applied[-1].name}" if store.applied else "—"
                log.info("схема %s: версія %s, застосовано зараз %d", store.store, version, len(store.applied_now))
        if self.ESSENTIAL in failed:
            return False
        if self._auto_accounts and self._source is not None and self._target is not None and "postgres" not in failed:
            try:
                if not await first_accounts_migration(self._data, self._source, self._target):
                    log.error("перша міграція облікових даних не зійшлася — див. звіт вище; повтор: "
                              "scripts\\migrate.ps1 data --plan accounts-to-postgres")
            except Exception as error:  # noqa: BLE001 — облікові дані не зупиняють каталог
                log.error("перша міграція облікових даних не виконана: %s: %s", type(error).__name__, error)
        return True
