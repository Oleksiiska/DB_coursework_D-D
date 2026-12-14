"""Перебудова проекцій з документного сховища: ``python -m tools.rebuild``.

Пошуковий індекс і граф — проекції документного сховища (таблиця 4.9). Після
втрати чи пошкодження їхнього тому (ризики R8, R9 у docs/RISKS.md) їх будують
заново з MongoDB тими самими перетвореннями, що й шлях запису; повтор безпечний.

    python -m tools.rebuild                       — усі види, індекс і граф
    python -m tools.rebuild --target index        — лише пошуковий індекс
    python -m tools.rebuild --kind adventure --kind monster --target graph

Стовпцеве сховище перебудовує сам процес analytics-sync після
``python -m tools.migrate analytics-reset`` (scripts/rebuild -Target clickhouse).

Коди завершення: 0 — виконано; 1 — сховище недоступне або помилка частини
видів; 2 — невірні параметри.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys

from app.application.dto import RebuildRequestDTO, dto_to_dict
from app.domain.errors import ValidationError
from app.domain.values import DocumentKind
from app.infrastructure.config import Container, Settings

log = logging.getLogger("rebuild")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.rebuild", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--kind", action="append", default=[], choices=[k.value for k in DocumentKind],
                        help="вид документа (можна кілька; типово — усі)")
    parser.add_argument("--target", action="append", default=[], choices=list(RebuildRequestDTO.TARGETS),
                        help="index або graph (можна обидва; типово — обидва)")
    parser.add_argument("--batch", type=int, default=500)
    parser.add_argument("--json", action="store_true", help="звіт у форматі JSON")
    return parser.parse_args(argv)


async def run(args: argparse.Namespace) -> int:
    container = Container(Settings.from_env())
    container.configure_logging("rebuild")
    try:
        await container.connect_documents()
        adapters = await container.build_adapters()
        await container.ensure_storage(adapters)
        request = RebuildRequestDTO(kinds=args.kind, targets=args.target or list(RebuildRequestDTO.TARGETS),
                                    batch_size=args.batch)
        report = await container.rebuild_handler(adapters).handle(request)
        if args.json:
            print(json.dumps(dto_to_dict(report), ensure_ascii=False, indent=2, default=str))
        for step in report.steps:
            print(f"{step.kind:<12} документів {step.documents}, в індексі {step.indexed}, у графі {step.graph_items}, "
                  f"{step.elapsed_ms / 1000:.1f} с" + (f" — ПОМИЛКА: {step.error}" if step.error else ""))
        return 0 if report.ok else 1
    except ValidationError as error:
        print(f"невірні параметри: {error}", file=sys.stderr)
        return 2
    except (ConnectionError, OSError, TimeoutError) as error:
        print(f"сховище недоступне: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


def main(argv: list[str] | None = None) -> None:
    sys.exit(asyncio.run(run(parse_args(argv))))


if __name__ == "__main__":
    main()
