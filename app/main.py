"""Точка входу процесу API.

Запуск: ``python -m app.main`` — так стартує контейнер api
у docker-compose.cluster.yml (таблиця 3.7). Той самий процес віддає
статичну сторінку інтерфейсу й потік статистики SSE (п. 4.9).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from app.infrastructure.config import Container, Settings
from app.presentation.rest import RouteRegistry

log = logging.getLogger("api")


class Application:
    """Складання та життєвий цикл процесу API."""

    WATCH_SECONDS = 2.0
    #: Як часто перевіряти сховище, недоступне під час запуску (міграції схем)
    KEEP_SECONDS = 15.0

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or Settings.from_env()
        self._container: Container | None = None
        self._routes = RouteRegistry()
        self._monitor: asyncio.Task | None = None
        self._sync: asyncio.Task | None = None
        self._watch: asyncio.Task | None = None
        self._keep: asyncio.Task | None = None

    async def startup(self) -> None:
        """Складання об'єктного графа, підключення до сховищ, створення
        індексів і обмежень, підстановка вхідних портів у контролери;
        фоновий зріз розміру сховищ раз на 30 с (п. 4.8), синхронізація
        активності користувачів раз на 2 с (блок K), зріз стану вузлів раз
        на 2 с — журнал подій відмов і відновлень, і міграції сховищ, які були
        недоступні під час запуску (етап 21)."""
        self._container = Container(self._settings)
        adapters = await self._container.build_adapters()
        await self._container.ensure_storage(adapters)
        use_cases = self._container.build_use_cases(adapters)
        self._routes.bind(use_cases)
        self._monitor = asyncio.create_task(self._monitor_storage(use_cases.monitor_storage))
        self._sync = asyncio.create_task(self._sync_activity(use_cases.sync_activity))
        self._watch = asyncio.create_task(self._watch_system(use_cases.system_state))
        self._keep = asyncio.create_task(self._keep_stores(use_cases))
        log.info("API готовий: порт %d, сховище %s", self._settings.api_port, self._settings.redacted_mongo_uri())

    async def shutdown(self) -> None:
        for task in (self._monitor, self._sync, self._watch, self._keep):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._monitor = self._sync = self._watch = self._keep = None
        if self._container is not None:
            await self._container.shutdown()
            self._container = None

    @staticmethod
    async def _monitor_storage(use_case) -> None:
        """Зріз розміру сховищ; збій зрізу — попередження, а не зупинка API."""
        while True:
            try:
                await use_case.handle()
            except Exception as error:  # noqa: BLE001
                log.warning("зріз розміру сховищ не зроблено: %s", error)
            await asyncio.sleep(use_case.INTERVAL_SECONDS)

    @staticmethod
    async def _sync_activity(use_case) -> None:
        """Буфер завантажень, звіряння лайків і популярність в індексі; збій
        кроку — попередження, а зміни лишаються в черзі змінених до наступного.
        Повний пакет — наступний крок одразу, без паузи."""
        while True:
            more = False
            try:
                more = (await use_case.handle()).more
            except Exception as error:  # noqa: BLE001
                log.warning("синхронізацію активності відкладено: %s", error)
            await asyncio.sleep(0 if more else use_case.INTERVAL_SECONDS)

    @staticmethod
    async def _watch_system(use_case) -> None:
        """Зріз стану вузлів кожні WATCH_SECONDS: зміни ролей і доступності
        потрапляють у журнал подій, навіть коли сторінку «Система» не відкрито."""
        while True:
            try:
                await use_case.handle()
            except Exception as error:  # noqa: BLE001
                log.debug("зріз стану не зроблено: %s", error)
            await asyncio.sleep(Application.WATCH_SECONDS)

    async def _keep_stores(self, use_cases) -> None:
        """Реляційне чи стовпцеве сховище, недоступне під час запуску, не
        зупиняє систему (процес migrate завершується без нього). Щойно воно
        відповідає — застосувати його міграції схем, а для реляційного й перше
        перенесення облікових даних, якщо його ще не було. Коли схеми всіх
        сховищ актуальні, перевірка завершується."""
        from app.application.commands import first_accounts_migration
        from app.domain.values import StoreKind

        while True:
            try:
                status = await use_cases.migrate_schema.status()
                waiting = [store.store for store in status.stores if store.error or store.pending]
                if not waiting:
                    return
                applied = await use_cases.migrate_schema.handle()
                ready = [store.store for store in applied.stores if not store.error and store.store in waiting]
                if ready:
                    log.warning("сховища %s відповідають: міграції схем застосовано", ", ".join(ready))
                container = self._container
                if ("postgres" in ready and container is not None and container.accounts_in_postgres
                        and container.settings.accounts_auto_migrate):
                    data = use_cases.migrate_data
                    await first_accounts_migration(data, data.source_of(StoreKind.MONGO),
                                                   data.target_of(StoreKind.POSTGRES))
                broken = [f"{store.store}: {store.error}" for store in applied.stores if store.error]
                if not broken:
                    return
                raise RuntimeError("; ".join(broken))
            except Exception as error:  # noqa: BLE001 — сховище ще недоступне
                log.info("міграції сховищ чекають: %s", str(error)[:300])
            await asyncio.sleep(self.KEEP_SECONDS)

    def build(self):
        """Створення об'єкта веб-застосунку з зареєстрованими маршрутами."""
        from fastapi import FastAPI

        @asynccontextmanager
        async def lifespan(_: FastAPI) -> AsyncIterator[None]:
            await self.startup()
            try:
                yield
            finally:
                await self.shutdown()

        app = FastAPI(
            title="D&D Adventures",
            description="Пошук, картки, рекомендації, статистика гри й моніторинг (таблиця 4.15)",
            lifespan=lifespan,
        )
        self._routes.register(app, data_dir=Path(self._settings.data_dir))
        return app


def create_app(settings: Settings | None = None):
    settings = settings or Settings.from_env()
    Container(settings).configure_logging("api")
    return Application(settings).build()


def main() -> None:
    """Запуск веб-сервера з об'єктом create_app()."""
    import uvicorn

    settings = Settings.from_env()
    # Журнали налаштовує композиційний корінь (config/logging.yaml), тож
    # власна конфігурація журналів Uvicorn вимкнена. limit_concurrency —
    # скидання навантаження: понад API_MAX_CONCURRENCY одночасних з'єднань і
    # запитів сервер одразу відповідає 503, а не тримає їх у черзі пам'яті,
    # доки затримка не виросте до десятків секунд (S2 на 400 користувачах)
    uvicorn.run(create_app(settings), host=settings.api_host, port=settings.api_port, log_config=None,
                limit_concurrency=settings.api_max_concurrency or None)


if __name__ == "__main__":
    main()
