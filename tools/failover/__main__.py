"""Демонстрація відмови шарда без втрат: ``python -m tools.failover``.

Засіб — половина сценарію демонстрації; друга половина (зупинка й запуск
контейнера шарда) — у scripts/failover-demo.ps1 і scripts/failover-demo.sh,
бо керувати контейнерами може лише хост. Кроки:

    probe   — публікує перевірочні пригоди через ту саму чергу й той самий крок
              публікації, що й генератор (версії, зворотний тиск), рівномірно
              в усі зони; ключі probe-<запуск>-<номер> записуються в Redis —
              реєстр опублікованого
    mark    — позначає подію сценарію (stopped, started) часом хоста
    status  — стан розділів сховища, глибина черги й відкладених частин
    wait    — чекає, поки черга й відкладені частини спорожніють
    verify  — звіряє кожен опублікований ключ у MongoDB, Elasticsearch і Neo4j:
              «втрат 0» або перелік відсутніх; час простою й відновлення
    cleanup — видаляє перевірочні документи з усіх сховищ

Приклади::

    python -m tools.failover probe --run 20261201 --rate 20 --seconds 120
    python -m tools.failover mark --run 20261201 --event stopped
    python -m tools.failover wait --run 20261201 --timeout 900
    python -m tools.failover verify --run 20261201

Коди завершення: 0 — виконано, втрат немає; 1 — сховище недоступне;
2 — невірні параметри; 4 — є відсутні документи; 5 — не дочекалися.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import time
from datetime import datetime, timezone

from app.application.dto import PurgeRequestDTO, ReconcileRequestDTO
from app.domain.values import DocumentKind, PurgeCriteria
from app.infrastructure.config import Container, Settings
from workers import TOPIC, BackpressurePublisher

log = logging.getLogger("failover")

#: Реєстр запуску — без терміну дії: Redis під тиском пам'яті витісняє лише
#: ключі з терміном (volatile-lru), а неповний реєстр дав би хибне «втрат 0».
#: Видаляє його cleanup (scripts/failover-demo -Cleanup).
IDS_KEY = "failover:{}:ids"
EVENTS_KEY = "failover:{}:events"


def probe_document(run: str, number: int) -> dict:
    """Перевірочна пригода: ключ передбачуваний, вміст — мінімальний валідний."""
    return {
        "kind": DocumentKind.ADVENTURE.value,
        "origin": "generated",
        "adventure_id": f"probe-{run}-{number:06d}",
        "title": f"Failover probe {run} #{number}",
        "synopsis": "Перевірочний документ демонстрації відмови шарда: його наявність у трьох сховищах "
                    "доводить, що запис під час відмови не загубив даних.",
        "level_min": 1, "level_max": 3, "players_min": 3, "players_max": 5,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.failover", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    probe = commands.add_parser("probe", help="публікувати перевірочні документи")
    probe.add_argument("--run", required=True)
    probe.add_argument("--rate", type=int, default=20, help="документів за секунду (20)")
    probe.add_argument("--seconds", type=int, default=120, help="скільки секунд публікувати (120)")
    mark = commands.add_parser("mark", help="позначити подію сценарію")
    mark.add_argument("--run", required=True)
    mark.add_argument("--event", required=True, choices=["stopped", "started"])
    for name in ("status", "wait", "verify", "cleanup"):
        command = commands.add_parser(name)
        command.add_argument("--run", required=name != "status")
        if name == "wait":
            command.add_argument("--timeout", type=int, default=900, help="секунд (900)")
    args = parser.parse_args(argv)
    if args.command == "probe" and (args.rate < 1 or args.seconds < 1):
        parser.error("--rate і --seconds мають бути додатними")
    return args


def _now() -> float:
    return time.time()


def _clock(epoch: float | None) -> str:
    return datetime.fromtimestamp(epoch).astimezone().strftime("%H:%M:%S") if epoch else "—"


async def _events(redis, run: str) -> dict[str, float]:
    raw = await redis.hgetall(EVENTS_KEY.format(run))
    return {(k.decode() if isinstance(k, bytes) else k): float(v) for k, v in raw.items()}


async def _mark(redis, run: str, event: str, value: float | None = None) -> None:
    await redis.hset(EVENTS_KEY.format(run), event, value if value is not None else _now())


async def _partitions(container: Container) -> dict[str, dict]:
    redis = container.redis()
    states: dict[str, dict] = {}
    for partition in container.partitions():
        raw = await redis.get(container.PARTITION_STATE_KEY.format(partition))
        if raw:
            states[partition] = json.loads(raw)
    return states


async def status_line(container: Container, run: str | None) -> str:
    queue = container.queue()
    depth = await queue.queue_depth(TOPIC)
    parts, documents = await queue.deferred_depth(TOPIC)
    states = await _partitions(container)
    down = [f"{p} з {_clock(datetime.fromisoformat(s['since']).timestamp())}" for p, s in states.items()
            if s.get("state") == "down"]
    line = (f"{_clock(_now())}  черга {depth} пакетів; відкладено {documents} док. у {parts} частинах; "
            f"{'недоступні: ' + ', '.join(down) if down else 'усі розділи доступні'}")
    if run:
        published = await container.redis().scard(IDS_KEY.format(run))
        line += f"; перевірочних опубліковано {published}"
    return line


async def probe(args: argparse.Namespace, container: Container) -> int:
    redis = container.redis()
    settings = container.settings
    publisher = BackpressurePublisher(container.queue(), container.metrics(), settings.queue_limit,
                                      settings.queue_pause_ms / 1000, log)
    ids_key = IDS_KEY.format(args.run)
    await _mark(redis, args.run, "probe_started")
    started = time.monotonic()
    number = 0
    last_report = 0.0
    while (elapsed := time.monotonic() - started) < args.seconds:
        batch = [probe_document(args.run, number + i) for i in range(args.rate)]
        await publisher.publish(batch)
        await redis.sadd(ids_key, *(d["adventure_id"] for d in batch))
        number += len(batch)
        await redis.hset(EVENTS_KEY.format(args.run), "published", number)
        if elapsed - last_report >= 5:
            last_report = elapsed
            print(await status_line(container, args.run), flush=True)
        await asyncio.sleep(max(0.0, number / args.rate - (time.monotonic() - started)))
    await _mark(redis, args.run, "probe_finished")
    print(f"опубліковано перевірочних документів: {number}", flush=True)
    return 0


async def wait(args: argparse.Namespace, container: Container) -> int:
    queue = container.queue()
    deadline = time.monotonic() + args.timeout
    quiet = 0
    while time.monotonic() < deadline:
        depth = await queue.queue_depth(TOPIC)
        parts, _ = await queue.deferred_depth(TOPIC)
        quiet = quiet + 1 if depth == 0 and parts == 0 else 0
        if quiet >= 2:  # дві перевірки поспіль: пакет, узятий у роботу, встиг підтвердитися
            await _mark(container.redis(), args.run, "drained")
            print(f"черга й відкладені частини порожні: {_clock(_now())}")
            return 0
        print(await status_line(container, args.run), flush=True)
        await asyncio.sleep(3)
    print(f"не дочекалися за {args.timeout} с", file=sys.stderr)
    return 5


async def verify(args: argparse.Namespace, container: Container) -> int:
    redis = container.redis()
    ids = sorted(value.decode() if isinstance(value, bytes) else value
                 for value in await redis.smembers(IDS_KEY.format(args.run)))
    events = await _events(redis, args.run)
    if not ids:
        print(f"запуск {args.run}: перевірочних документів не знайдено в реєстрі", file=sys.stderr)
        return 2
    if len(ids) != int(events.get("published", len(ids))):
        print(f"запуск {args.run}: у реєстрі {len(ids)} ключів, а опубліковано {int(events['published'])} — "
              "реєстр неповний, звірка не має сенсу", file=sys.stderr)
        return 2
    adapters = await container.build_adapters()
    report = await container.reconcile_handler(adapters).handle(ReconcileRequestDTO(DocumentKind.ADVENTURE, ids))
    keys = container.shard_keys()
    zones = {}
    for key in ids:
        zones[keys.shard_for(key)] = zones.get(keys.shard_for(key), 0) + 1
    print(f"Запуск {args.run}: опубліковано {len(ids)} перевірочних пригод, за зонами "
          + ", ".join(f"зона {zone + 1}: {count}" for zone, count in sorted(zones.items())))
    print(f"  MongoDB: бракує {len(report.missing_documents)}; Elasticsearch: бракує {len(report.missing_index)}; "
          f"Neo4j: бракує {len(report.missing_graph)}")
    if "stopped" in events and "started" in events:
        print(f"  шард зупинено {_clock(events['stopped'])}, запущено {_clock(events['started'])} — "
              f"простій {events['started'] - events['stopped']:.0f} с")
    if "started" in events and "drained" in events:
        print(f"  після запуску черга й відкладене спорожніли за {events['drained'] - events['started']:.0f} с")
    if report.unavailable:
        print(f"Частина зон досі недоступна ({', '.join(report.unavailable_partitions)}): "
              f"{len(report.unavailable)} ключів не перевірено — повторіть після відновлення.", file=sys.stderr)
        return 1
    if report.lost:
        sample = sorted(set(report.missing_documents) | set(report.missing_index) | set(report.missing_graph))[:5]
        print(f"ВТРАТИ: {report.lost} документів, наприклад {', '.join(sample)}", file=sys.stderr)
        return 4
    print("втрат 0: кожен опублікований документ є в усіх трьох сховищах")
    return 0


async def cleanup(args: argparse.Namespace, container: Container) -> int:
    redis = container.redis()
    ids = sorted(value.decode() if isinstance(value, bytes) else value
                 for value in await redis.smembers(IDS_KEY.format(args.run)))
    if not ids:
        print("видаляти нічого")
        return 0
    adapters = await container.build_adapters()
    handler = container.purge_handler(adapters)
    deleted = 0
    for start in range(0, len(ids), 1000):
        criteria = PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), ids=tuple(ids[start:start + 1000]))
        report = await handler.handle(PurgeRequestDTO(criteria, execute=True))
        deleted += report.deleted.get(DocumentKind.ADVENTURE.value, 0)
    await redis.delete(IDS_KEY.format(args.run), EVENTS_KEY.format(args.run))
    print(f"видалено перевірочних документів: {deleted}")
    return 0


async def main(argv: list[str] | None = None) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exit_:
        return 2 if exit_.code else 0
    container = Container(Settings.from_env())
    container.configure_logging("failover")
    try:
        if args.command == "probe":
            return await probe(args, container)
        if args.command == "mark":
            await _mark(container.redis(), args.run, args.event)
            print(f"{args.event}: {_clock(_now())}")
            return 0
        if args.command == "status":
            print(await status_line(container, args.run))
            return 0
        if args.command == "wait":
            return await wait(args, container)
        if args.command == "verify":
            return await verify(args, container)
        return await cleanup(args, container)
    except ConnectionError as error:
        print(f"Сховище недоступне: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
