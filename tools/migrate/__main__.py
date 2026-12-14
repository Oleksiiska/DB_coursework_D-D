"""Міграції (етап 16): ``python -m tools.migrate``.

    status                      — версії схем усіх сховищ, місця зупинки й останні запуски
    schema                      — застосувати відсутні міграції схем (те саме робить процес migrate)
    data --plan <план>          — перенести дані між СУБД:
          accounts-to-postgres      користувачі, лайки, активність: MongoDB → PostgreSQL
          accounts-to-mongo         зворотний план (відкат перемикання ACCOUNTS_STORE)
          adventures-to-clickhouse  пригоди в стовпцеве сховище (зазвичай це робить analytics-sync)
        --restart                 почати з нуля (очистити набори в цілі)
        --no-verify               без звірки кількостей і вибірки
        --verify-only             лише звірка вже перенесеного
        --batch N --sample N --rate N  пакет, розмір вибірки, обмеження док/с
    analytics-reset [--force]   — завантажити стовпцеве сховище заново: процес
                                  analytics-sync після запуску почне з початкового
                                  завантаження (спершу зупиніть його — scripts/rebuild)

Перерваний запуск продовжується з останнього перенесеного ключа (місце
зупинки в Redis); повтор пакета нічого не дублює — ціль пише за ключем.

Коди завершення: 0 — виконано, звірка збіглася; 1 — сховище недоступне або
помилка; 2 — невірні параметри; 4 — звірка не збіглася.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys

from app.application.dto import MigrationRequestDTO, dto_to_dict
from app.domain.errors import ValidationError
from app.domain.values import MigrationPlan
from app.infrastructure.config import Container, Settings

log = logging.getLogger("migrations")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.migrate", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="версії схем і стан перенесення")
    commands.add_parser("schema", help="застосувати міграції схем")
    data = commands.add_parser("data", help="перенести дані між СУБД")
    data.add_argument("--plan", required=True, choices=[p.value for p in MigrationPlan])
    data.add_argument("--restart", action="store_true")
    data.add_argument("--no-verify", dest="verify", action="store_false")
    data.add_argument("--verify-only", action="store_true")
    data.add_argument("--batch", type=int, default=1000)
    data.add_argument("--sample", type=int, default=200)
    data.add_argument("--rate", type=int, default=0)
    reset = commands.add_parser("analytics-reset", help="стовпцеве сховище — заново з документного")
    reset.add_argument("--force", action="store_true", help="навіть якщо analytics-sync ще працює")
    parser.add_argument("--json", action="store_true", help="звіт у форматі JSON")
    return parser.parse_args(argv)


def _print(value) -> None:
    print(json.dumps(dto_to_dict(value), ensure_ascii=False, indent=2, default=str))


async def run(args: argparse.Namespace) -> int:
    container = Container(Settings.from_env())
    container.configure_logging("migrate")
    try:
        await container.connect_documents()
        if args.command == "schema":
            status = await container.migrate_schema_handler().handle()
            if args.json:
                _print(status)
            for store in status.stores:
                applied = ", ".join(f"{v.version:04d}_{v.name}" for v in store.applied) or "—"
                print(f"{store.store:<11} {'ПОМИЛКА: ' + store.error if store.error else 'застосовано: ' + applied}")
            return 0 if status.ok else 1
        if args.command == "analytics-reset":
            return await analytics_reset(container, args.force)
        handler = container.migrate_data_handler()
        if args.command == "status":
            status = await handler.status()
            if args.json:
                _print(status)
                return 0
            for store in (status.schema.stores if status.schema else []):
                pending = ", ".join(f"{v.version:04d}_{v.name}" for v in store.pending)
                version = f"{store.applied[-1].version:04d}_{store.applied[-1].name}" if store.applied else "—"
                print(f"схема {store.store:<11} версія {version}"
                      + (f"; очікують: {pending}" if pending else "") + (f"; ПОМИЛКА: {store.error}" if store.error else ""))
            for point in status.checkpoints:
                state = "завершено" if point["finished_at"] else f"зупинено після {point['last_key']}"
                print(f"{point['plan']:<25} {point['dataset']:<11} перенесено {point['copied']}, "
                      f"пропущено {point['skipped']} — {state}")
            for item in status.history[:5]:
                print(f"запуск {item['started_at']}: {item['plan']} — {'успішно' if item['ok'] else 'з помилкою'}")
            return 0
        request = MigrationRequestDTO(plan=args.plan, restart=args.restart, verify=args.verify or args.verify_only,
                                      batch_size=args.batch, sample_size=args.sample, rate=args.rate,
                                      copy=not args.verify_only)
        report = await handler.handle(request)
        if args.json:
            _print(report)
        for step in report.steps:
            verdict = {True: "звірка збіглася", False: "ЗВІРКА НЕ ЗБІГЛАСЯ", None: "без звірки"}[step.verified]
            print(f"{step.dataset:<11} перенесено {step.copied}, пропущено {step.skipped}, {step.elapsed_ms / 1000:.1f} с; "
                  f"джерело {step.source_count}, ціль {step.target_count}, вибірка {step.sampled}, "
                  f"розбіжностей {len(step.mismatched)} — {verdict}")
            for reason in step.reasons:
                print(f"    пропуск: {reason}")
        return 0 if report.ok else 4
    except ValidationError as error:
        print(f"невірні параметри: {error}", file=sys.stderr)
        return 2
    except (ConnectionError, OSError, TimeoutError) as error:
        print(f"сховище недоступне: {error}", file=sys.stderr)
        return 1
    except Exception as error:  # noqa: BLE001
        log.exception("міграція завершилась з помилкою")
        print(f"помилка: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


async def analytics_reset(container: Container, force: bool) -> int:
    """Стан потоку змін → «початкове завантаження без позиції»: процес
    analytics-sync після запуску очистить таблицю й завантажить пригоди заново.
    Поки процес працює, він перезаписав би стан своїм токеном, тож скидання
    відмовляє, якщо стан процесу в кеші свіжий."""
    from app.domain.values import AnalyticsSyncState

    store = container.analytics_store()
    if store is None:
        print("стовпцеве сховище не налаштовано (CLICKHOUSE_URL)", file=sys.stderr)
        return 2
    if not force and await container.cache().get("analytics:sync"):
        print("процес analytics-sync ще працює — зупиніть його (scripts/rebuild -Target clickhouse робить це "
              "сам) або додайте --force", file=sys.stderr)
        return 2
    before = await store.size()
    await store.save_state(AnalyticsSyncState(phase="backfill"))
    print(f"стан потоку змін скинуто (пригод у стовпцевому сховищі: {before}); після запуску analytics-sync "
          "завантажить їх заново")
    return 0


def main(argv: list[str] | None = None) -> None:
    sys.exit(asyncio.run(run(parse_args(argv))))


if __name__ == "__main__":
    main()
