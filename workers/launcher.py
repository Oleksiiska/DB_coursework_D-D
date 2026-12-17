"""Точка входу окремих процесів.

Складає процес через композиційний корінь і запускає його::

    python -m workers.launcher storage-check

Самі процеси отримують лише порти: контейнер знає про них, а вони
про контейнер — ні. Тому залежності кожного процесу видно з його
конструктора, а заміна адаптера не зачіпає код процесу.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
from typing import Any

from app.domain.values import DocumentKind, StoreKind
from app.infrastructure.config import Container, Settings
from workers.analytics_sync_worker import AnalyticsSyncWorker
from workers.crawler_worker import CrawlerWorker
from workers.csv_loader import CsvLoader
from workers.generator_worker import GeneratorWorker
from workers.ingest_worker import IngestWorker
from workers.migrate_worker import MigrateWorker
from workers.reader_worker import ReaderWorker
from workers.storage_check import StorageCheck

#: Процеси за назвою в командному рядку
PROCESSES: dict[str, type] = {
    "csv": CsvLoader,
    "generator": GeneratorWorker,
    "crawler": CrawlerWorker,
    "ingest": IngestWorker,
    "storage-check": StorageCheck,
    "migrate": MigrateWorker,
    "analytics-sync": AnalyticsSyncWorker,
    "reader": ReaderWorker,
}

log = logging.getLogger("launcher")


async def build(name: str, container: Container):
    """Процес із портами, отриманими від композиційного кореня."""
    settings = container.settings
    flow = {"queue_limit": settings.queue_limit, "pause_seconds": settings.queue_pause_ms / 1000}
    if name == "storage-check":
        await container.connect_documents()
        return StorageCheck(container.repository(DocumentKind.ADVENTURE), container.shard_keys())
    if name == "csv":
        return CsvLoader(container.file_sources(), container.queue(), container.metrics(),
                         monitor=container.resource_monitor(), policy=container.memory_policy(), **flow)
    if name == "generator":
        return GeneratorWorker(container.generator_source(), container.queue(), container.cache(), container.metrics(),
                               default_rate=settings.default_rate, monitor=container.resource_monitor(),
                               policy=container.memory_policy(), adaptive=bool(settings.generator_adaptive),
                               **flow)
    if name == "crawler":
        return CrawlerWorker(container.crawler_source(), container.queue(), container.metrics(),
                             monitor=container.resource_monitor(), policy=container.memory_policy(), **flow)
    if name == "reader":
        adapters = await container.build_adapters()
        return ReaderWorker(**container.reader_use_cases(adapters), cache=adapters.cache, metrics=adapters.metrics,
                            monitor=container.resource_monitor(), policy=container.memory_policy(),
                            max_in_flight=settings.reader_max_in_flight)
    if name == "ingest":
        adapters = await container.build_adapters()
        await container.ensure_storage(adapters)
        return IngestWorker(adapters.consumer, container.ingest_handler(adapters), batch_size=settings.batch_size,
                            deferred=adapters.deferred, health=adapters.health, publisher=adapters.publisher,
                            queue_limit=settings.queue_limit, cleanup=container.clean_discarded_handler(adapters),
                            relocation=adapters.archive, handback=container.return_relocated_handler(adapters),
                            zones=container.partitions())
    if name == "migrate":
        await container.connect_documents()
        data = container.migrate_data_handler()
        accounts = container.accounts_in_postgres and bool(settings.accounts_auto_migrate)
        return MigrateWorker(container.migrate_schema_handler(), data, auto_accounts=accounts,
                             source=data.source_of(StoreKind.MONGO), target=data.target_of(StoreKind.POSTGRES))
    if name == "analytics-sync":
        await container.connect_documents()
        return AnalyticsSyncWorker(container.sync_analytics_handler())
    raise ValueError(f"невідомий процес {name}")


async def run(name: str, settings: Settings | None = None) -> int:
    """Складання, запуск і коректна зупинка процесу; повертає код завершення.

    Перший SIGTERM (`docker compose stop`) чи SIGINT просить процес
    зупинитися коректно: процес, що це вміє (метод `stop`), дописує поточну
    роботу — процес запису дописує й підтверджує пакет, який уже обробляє, —
    не довше SHUTDOWN_GRACE_SECONDS; що не встигло, скасовується, і
    непідтверджений пакет повернеться в чергу. Другий сигнал скасовує роботу
    одразу, як і сигнал під час складання процесу (дописувати ще нічого).
    Наприкінці з'єднання зі сховищами закриваються штатно, а спільний журнал
    позначає процес зупиненим.
    """
    settings = settings or Settings.from_env()
    container = Container(settings)
    log_path = container.configure_logging(name)
    log.info("процес %s, сховище %s, журнал %s", name, settings.redacted_mongo_uri(), log_path)
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    stopping = asyncio.Event()
    started: dict[str, Any] = {}

    def on_signal() -> None:
        if started and not stopping.is_set():
            stopping.set()
        else:
            task.cancel()

    for signum in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(signum, on_signal)
    work: asyncio.Task | None = None
    try:
        worker = await build(name, container)
        work = asyncio.create_task(worker.run())
        started["worker"] = worker
        result = await until_stopped(name, worker, work, stopping, settings.shutdown_grace_seconds)
    except asyncio.CancelledError:
        log.info("процес %s зупинено", name)
        return 0
    except Exception:
        log.exception("процес %s завершився з помилкою", name)
        return 1
    finally:
        if work is not None and not work.done():
            work.cancel()
            with contextlib.suppress(BaseException):
                await work
        await container.shutdown()
    return 1 if result is False else 0


async def until_stopped(name: str, worker: Any, work: asyncio.Task, stopping: asyncio.Event,
                        grace_seconds: float) -> Any:
    """Результат роботи процесу: вона завершилася сама або, після сигналу
    зупинки, дописала поточне (`worker.stop()`) за `grace_seconds` чи
    скасована. Помилка роботи піднімається далі."""
    waiter = asyncio.create_task(stopping.wait())
    try:
        await asyncio.wait({work, waiter}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        waiter.cancel()
    if work.done():
        return work.result()
    stop = getattr(worker, "stop", None)
    if stop is not None:
        log.info("процес %s: сигнал зупинки — дописую поточну роботу, не довше %.0f с", name, grace_seconds)
        await stop()
        done, _ = await asyncio.wait({work}, timeout=grace_seconds)
        if work in done:
            work.result()
            log.info("процес %s зупинено: поточну роботу дописано", name)
            return None
        log.warning("процес %s не дописав поточну роботу за %.0f с — її скасовано; непідтверджений пакет "
                    "повернеться в чергу й буде записаний повторно", name, grace_seconds)
    work.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await work
    log.info("процес %s зупинено", name)
    return None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Запуск окремого процесу системи")
    parser.add_argument("process", choices=sorted(PROCESSES))
    args = parser.parse_args(argv)
    sys.exit(asyncio.run(run(args.process)))


if __name__ == "__main__":
    main()
