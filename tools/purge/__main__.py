"""Часткове або повне видалення даних з усіх сховищ: ``python -m tools.purge``.

Без --yes засіб лише показує, скільки документів підпадає під умови, і
питає підтвердження; без підтвердження нічого не видаляється. Видалення
узгоджене в чотирьох сховищах: документне сховище, пошуковий індекс, граф
і кеш Redis (видачі, картки, рекомендації, статистика).

Приклади (у контейнері — scripts/purge.ps1 або scripts/purge.sh з тими самими параметрами)::

    python -m tools.purge --kind adventure --origin generated            # усі згенеровані пригоди
    python -m tools.purge --kind adventure --older-than 2026-11-28      # додані раніше дати (UTC)
    python -m tools.purge --kind adventure --zone 2 --yes               # пригоди зони 2 (кошики 0342–0682)
    python -m tools.purge --kind adventure --tag horror                 # пригоди з тегом
    python -m tools.purge --kind encounter --kind participation         # зустрічі разом із записами участі
    python -m tools.purge --kind adventure --id <ключ> --id <ключ>       # конкретні пригоди
    python -m tools.purge --all                                         # усе, без зупинки сервісів

Разом із пригодами видаляються їхні лайки й документи активності (блок K);
облікові записи користувачів не видаляються ніколи.

Коди завершення: 0 — виконано або лише план; 1 — сховище недоступне; 2 —
невірні умови; 3 — підтвердження не отримано.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from datetime import datetime, timezone

from app.application.dto import PurgeRequestDTO
from app.domain.errors import ValidationError
from app.domain.values import DocumentKind, PurgeCriteria, SourceOrigin
from app.infrastructure.config import Container, Settings

log = logging.getLogger("purge")

#: Слово, яке треба ввести для підтвердження
CONFIRMATION = "DELETE"


def _date(text: str) -> datetime:
    """Дата або дата й час ISO 8601; без часового поясу — UTC."""
    try:
        value = datetime.fromisoformat(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"очікувалася дата ISO 8601, наприклад 2026-11-28 або 2026-11-28T18:00: {text!r}") from error
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.purge", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--all", action="store_true", help="усі документи всіх видів у всіх сховищах")
    parser.add_argument("--kind", action="append", default=[], choices=[k.value for k in DocumentKind],
                        help="вид документів (можна кілька разів)")
    parser.add_argument("--origin", action="append", default=[], choices=[o.value for o in SourceOrigin],
                        help="походження: generated, csv, crawler, manual (можна кілька разів)")
    parser.add_argument("--older-than", type=_date, help="лише пригоди, додані раніше цієї дати (created_at)")
    parser.add_argument("--zone", type=int, help="лише пригоди зони N (1 — перша), тобто одного шарда")
    parser.add_argument("--tag", help="лише пригоди з цим тегом")
    parser.add_argument("--id", action="append", default=[], dest="ids",
                        help="лише документи з цим ключем (можна кілька разів; з одним --kind)")
    parser.add_argument("--batch", type=int, default=2000, help="документів у пакеті видалення (2000)")
    parser.add_argument("--yes", action="store_true", help="видалити без запитання підтвердження")
    return parser.parse_args(argv)


def criteria_of(args: argparse.Namespace) -> PurgeCriteria:
    return PurgeCriteria(
        kinds=tuple(dict.fromkeys(DocumentKind(k) for k in args.kind)),
        origins=tuple(dict.fromkeys(SourceOrigin(o) for o in args.origin)),
        created_before=args.older_than,
        zone=args.zone,
        tag=args.tag,
        everything=args.all,
        ids=tuple(dict.fromkeys(args.ids)),
    )


def describe(report) -> str:
    lines = [f"Умови: {report.description}"]
    for kind, count in report.matched.items():
        lines.append(f"  {kind}: {count} док. у документному сховищі")
    if report.queue_depth:
        lines.append(f"Увага: у черзі {report.queue_depth} пакетів — їх буде записано вже після видалення. "
                     "Для повного очищення спершу зупиніть джерела (генератор, краулер, завантаження CSV).")
    if report.executed:
        lines.append(f"Видалено за {report.elapsed_seconds} с: " + ", ".join(
            f"{kind} {count}" for kind, count in report.deleted.items()))
        lines.append(f"  пошуковий індекс: {report.index_deleted}; граф: {report.graph_deleted} (вузли, ребра, мітки); "
                     f"кеш: {report.cache_deleted} ключів" + (f"; відкладені частини: {report.deferred_deleted} ключів"
                                                               if report.deferred_deleted else ""))
        if report.activity_deleted or report.likes_deleted:
            lines.append(f"  дії гравців: документів активності {report.activity_deleted}, лайків {report.likes_deleted}")
        if report.recounted:
            lines.append("  перераховано похідні лічильники: авторів {authors}, тегів {tags}, світів {settings}"
                         .format(**report.recounted))
        lines.append("  лишилося за умовами: " + ", ".join(f"{k} {v}" for k, v in report.remaining.items())
                     + (" (джерела продовжують запис)" if any(report.remaining.values()) else ""))
    return "\n".join(lines)


async def main(argv: list[str] | None = None, ask=input) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exit_:
        return 2 if exit_.code else 0
    settings = Settings.from_env()
    container = Container(settings)
    container.configure_logging("purge")
    criteria = criteria_of(args)
    try:
        adapters = await container.build_adapters()
        handler = container.purge_handler(adapters)
        plan = await handler.handle(PurgeRequestDTO(criteria, execute=False, batch_size=args.batch))
        print(describe(plan))
        if not sum(plan.matched.values()) and not criteria.everything:
            print("Під умови не підпадає жоден документ — видаляти нічого.")
            return 0
        if not args.yes:
            try:
                answer = ask(f"Видалення незворотне. Введіть {CONFIRMATION}, щоб продовжити: ")
            except EOFError:
                answer = ""
            if answer.strip() != CONFIRMATION:
                print("Підтвердження не отримано — нічого не видалено.")
                return 3
        report = await handler.handle(PurgeRequestDTO(criteria, execute=True, batch_size=args.batch))
        print(describe(report))
        return 0
    except ValidationError as error:
        print(f"Невірні умови: {'; '.join(error.reasons)}", file=sys.stderr)
        return 2
    except ConnectionError as error:
        print(f"Сховище недоступне: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
