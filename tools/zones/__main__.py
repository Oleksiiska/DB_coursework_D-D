"""Скільки шардів обслуговують дані: ``python -m tools.zones`` (етап E, «1 вузол проти 3+»).

Кластер має три шарди й три зони ключа розподілу (zone1–zone3, п. 4.3). Засіб
не перебудовує кластер, а перепризначає зони шардам: --shards 1 віддає всі
три зони шарду shard1, --shards 2 — зону 1 шарду shard1, зони 2 і 3 — shard2,
--shards 3 повертає початкове «зона i — шард i». Балансувальник переносить
фрагменти колекцій пригод і активності на нові шарди зон; засіб чекає, поки
перенесення завершиться. Так той самий повний конвеєр (черга → MongoDB,
Elasticsearch, Neo4j) вимірюється на 1, 2 і 3 вузлах документного сховища:

    python -m tools.zones status
    python -m tools.zones set --shards 1        # далі — tools.long_run run --label 1-shard
    python -m tools.zones set --shards 3

На порожній базі перенесення миттєве; з даними — триває, поки балансувальник
переносить фрагменти, тому для заміру спершу очистіть пригоди
(scripts/purge --kind adventure). Коди завершення: 0 — готово; 1 — сховище
недоступне; 2 — невірні параметри; 5 — перенесення не завершилося вчасно.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time

from app.infrastructure.persistence.shard_layout import (  # спільний код з інтерфейсом (панель «Шарди»)
    ZONES,
    apply,
    chunks_by_shard,
    mapping_for,
    namespaces_of,
    settled,
    zone_members,
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.zones", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="зони, шарди й фрагменти")
    setter = commands.add_parser("set", help="перепризначити зони")
    setter.add_argument("--shards", type=int, required=True, choices=(1, 2, 3))
    setter.add_argument("--timeout", type=int, default=1800, help="скільки чекати на перенесення, с (1800)")
    return parser.parse_args(argv)


def describe(members: dict[str, set[str]], chunks: dict[str, dict[str, int]]) -> str:
    lines = ["зони: " + ", ".join(f"{zone} → {', '.join(sorted(members.get(zone, ()))) or '—'}" for zone in ZONES)]
    for namespace, counts in chunks.items():
        lines.append(f"{namespace}: фрагменти " + (", ".join(f"{s} {n}" for s, n in sorted(counts.items())) or "—"))
    return "\n".join(lines)


async def main(argv: list[str] | None = None) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exit_:
        return 2 if exit_.code else 0
    from app.infrastructure.config import Container, Settings

    settings = Settings.from_env()
    container = Container(settings)
    container.configure_logging("zones")
    namespaces = namespaces_of(settings.mongo_database)
    try:
        await container.connect_documents()
        client = container.documents_database().client
        admin, config = client.admin, client["config"]
        if args.command == "status":
            print(describe(await zone_members(config), await chunks_by_shard(config, namespaces)))
            return 0
        target = mapping_for(args.shards)
        print(f"ціль: {args.shards} {'шард' if args.shards == 1 else 'шарди'} — "
              + ", ".join(f"{z} → {s}" for z, s in target.items()))
        await apply(admin, config, target)
        deadline = time.monotonic() + args.timeout
        quiet = 0
        while time.monotonic() < deadline:
            quiet = quiet + 1 if await settled(admin, config, target, namespaces) else 0
            if quiet >= 2:
                print("перенесення завершено\n"
                      + describe(await zone_members(config), await chunks_by_shard(config, namespaces)))
                return 0
            print(describe(await zone_members(config), await chunks_by_shard(config, namespaces)), flush=True)
            await asyncio.sleep(10)
        print(f"балансувальник не завершив перенесення за {args.timeout} с", file=sys.stderr)
        return 5
    except ConnectionError as error:
        print(f"Сховище недоступне: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
