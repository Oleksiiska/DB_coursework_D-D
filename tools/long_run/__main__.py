"""Довгий замір швидкості запису (етап E): ``python -m tools.long_run``.

Відповідає на запитання розділу 6: чи падає швидкість запису з часом і
через скільки; від якого сховища; що буде після паузи й повторного старту;
скільки часу потрібно, щоб накопичити ≈ 100 ГБ.

    run    — задає цільову швидкість генерації (той самий ключ, що й повзунок
             «Кузні») і що --interval секунд записує зріз: швидкість генерації й
             запису, тривалість пакета в кожному сховищі, глибину черги, розмір
             сховищ і диска. З --pause-at N --pause-minutes M на N-й хвилині
             швидкість падає до мінімуму (10 док/с) на M хвилин — «зупинка
             запису на середині» — і повертається. Наприкінці будує звіт.
    report — звіт за наявним CSV: таблиця за хвилинами, момент і причина
             падіння, швидкість після паузи, прогноз обсягу, графік SVG.

Приклади (у контейнері — scripts/long-run.ps1 або scripts/long-run.sh)::

    python -m tools.long_run run --minutes 30 --rate 5000
    python -m tools.long_run run --minutes 40 --rate 5000 --pause-at 15 --pause-minutes 3 --label pause
    python -m tools.long_run report logs/long-run/baseline-20261201-1830.csv

Результати — logs/long-run/<мітка>-<час>.csv, .md і .svg. Генератор і процес
запису мають працювати (scripts/start.ps1); масштаб — docker compose …
--scale generator=N --scale ingest-worker=M.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import statistics
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("long-run")

COLUMNS = ("seconds", "time", "phase", "target_rate", "generated_per_s", "saved_per_s", "batches_per_s",
           "batch_ms", "prepare_ms", "mongo_ms", "es_ms", "neo4j_ms", "queue_depth", "deferred_documents",
           "mongo_documents", "mongo_data_bytes", "mongo_storage_bytes", "mongo_index_bytes", "es_documents",
           "es_bytes", "es_segments", "neo4j_nodes", "neo4j_relationships", "disk_free_bytes")
STAGES = ("mongo", "es", "neo4j", "prepare")
#: Скільки відсотків від базової швидкості вважати падінням
SLOWDOWN_SHARE = 0.8
TARGET_BYTES = 100 * 10 ** 9


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.long_run", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="замір")
    run.add_argument("--minutes", type=float, default=30, help="тривалість, хвилин (30)")
    run.add_argument("--rate", type=int, default=5000, help="цільова швидкість генерації, док/с (5000)")
    run.add_argument("--interval", type=int, default=10, help="секунд між зрізами (10)")
    run.add_argument("--storage-every", type=int, default=30, help="секунд між зрізами розміру сховищ (30)")
    run.add_argument("--pause-at", type=float, help="на якій хвилині зупинити запис")
    run.add_argument("--pause-minutes", type=float, default=3, help="скільки хвилин пауза (3)")
    run.add_argument("--label", default="baseline", help="мітка заміру в назві файлів")
    run.add_argument("--out", default="logs/long-run", help="каталог результатів")
    report = commands.add_parser("report", help="звіт за CSV")
    report.add_argument("csv")
    args = parser.parse_args(argv)
    if args.command == "run":
        if args.minutes <= 0 or args.interval < 1:
            parser.error("--minutes і --interval мають бути додатними")
        if not 10 <= args.rate <= 5000:
            parser.error("--rate: від 10 до 5000 (межі повзунка)")
    return args


# --------------------------------------------------------------------------
# замір
# --------------------------------------------------------------------------


def phase_at(minute: float, pause_at: float | None, pause_minutes: float) -> str:
    if pause_at is None or minute < pause_at:
        return "run"
    return "pause" if minute < pause_at + pause_minutes else "resume"


def sample_row(seconds: float, phase: str, target: int, snapshot: dict, depth: int, deferred: int,
               storage: dict | None) -> dict:
    rates = snapshot.get("rates", {})
    batches = rates.get("ingest.batch.count", 0.0)

    def per_batch(stage: str) -> float | None:
        total = rates.get(f"ingest.batch.ms.{stage}")
        return round(total / batches, 1) if batches and total is not None else None

    storage = storage or {}
    mongo, es, neo4j, disk = (storage.get(k) or {} for k in ("mongo", "es", "neo4j", "disk"))
    return {
        "seconds": round(seconds), "time": datetime.now(timezone.utc).isoformat(timespec="seconds"), "phase": phase,
        "target_rate": target, "generated_per_s": round(rates.get("generator.generated", 0.0), 1),
        "saved_per_s": round(sum(v for k, v in rates.items() if k.startswith("ingest.saved.")), 1),
        "batches_per_s": round(batches, 2), "batch_ms": per_batch("total"), "prepare_ms": per_batch("prepare"),
        "mongo_ms": per_batch("mongo"), "es_ms": per_batch("es"), "neo4j_ms": per_batch("neo4j"),
        "queue_depth": depth, "deferred_documents": deferred,
        "mongo_documents": mongo.get("objects"), "mongo_data_bytes": mongo.get("data_size"),
        "mongo_storage_bytes": mongo.get("storage_size"), "mongo_index_bytes": mongo.get("index_size"),
        "es_documents": es.get("docs"), "es_bytes": es.get("size"), "es_segments": es.get("segments"),
        "neo4j_nodes": neo4j.get("nodes"), "neo4j_relationships": neo4j.get("relationships"),
        "disk_free_bytes": disk.get("free"),
    }


async def run(args: argparse.Namespace) -> int:
    from app.application.commands import ConfigureRateHandler
    from app.application.dto import RateSettingDTO
    from app.infrastructure.config import Container, Settings
    from workers import TOPIC

    container = Container(Settings.from_env())
    container.configure_logging("long-run")
    await container.connect_documents()
    rate = ConfigureRateHandler(container.cache(), default_rate=container.settings.default_rate)
    previous = (await rate.current()).documents_per_second
    metrics, queue, inspector = container.metrics(), container.queue(), container.storage_inspector()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{args.label}-{datetime.now().strftime('%Y%m%d-%H%M')}.csv"
    started = time.monotonic()
    storage: dict | None = None
    storage_at = -1e9
    current_target = None
    print(f"замір {args.minutes:g} хв, ціль {args.rate} док/с, зріз кожні {args.interval} с → {path}", flush=True)
    try:
        with path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=COLUMNS)
            writer.writeheader()
            while (elapsed := time.monotonic() - started) < args.minutes * 60:
                phase = phase_at(elapsed / 60, args.pause_at, args.pause_minutes)
                target = RateSettingDTO.MIN_RATE if phase == "pause" else args.rate
                if target != current_target:
                    await rate.handle(RateSettingDTO(target))
                    current_target = target
                    log.info("замір %s: фаза %s, ціль %d док/с", args.label, phase, target)
                if elapsed - storage_at >= args.storage_every:
                    try:
                        storage = await inspector.snapshot()
                    except Exception as error:  # noqa: BLE001 — зріз розміру не варто зупиняти замір
                        log.warning("зріз розміру сховищ не вдався: %s", error)
                    storage_at = elapsed
                snapshot = await metrics.snapshot()
                depth = await queue.queue_depth(TOPIC)
                _, deferred = await queue.deferred_depth(TOPIC)
                row = sample_row(elapsed, phase, target, snapshot, depth, deferred, storage)
                writer.writerow(row)
                stream.flush()
                print(f"{elapsed / 60:5.1f} хв  {phase:<6} збережено {row['saved_per_s']:>8} док/с  пакет "
                      f"{row['batch_ms']} мс (mongo {row['mongo_ms']}, es {row['es_ms']}, neo4j {row['neo4j_ms']})  "
                      f"черга {depth}", flush=True)
                await asyncio.sleep(max(0.0, args.interval - (time.monotonic() - started - elapsed)))
    finally:
        await rate.handle(RateSettingDTO(previous))
        await container.shutdown()
    print(write_report(path))
    return 0


# --------------------------------------------------------------------------
# звіт
# --------------------------------------------------------------------------


@dataclass
class Minute:
    index: int
    phase: str
    saved: float
    generated: float
    stages: dict[str, float | None] = field(default_factory=dict)
    batch_ms: float | None = None
    queue: float = 0.0
    mongo_documents: int | None = None
    data_bytes: int | None = None
    disk_free: int | None = None


def _number(value: str | None) -> float | None:
    return None if value in (None, "", "None") else float(value)


def _mean(values: list[float | None]) -> float | None:
    present = [v for v in values if v is not None]
    return statistics.fmean(present) if present else None


def load(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def minutes_of(rows: list[dict]) -> list[Minute]:
    groups: dict[int, list[dict]] = {}
    for row in rows:
        groups.setdefault(int(float(row["seconds"]) // 60), []).append(row)
    result = []
    for index, group in sorted(groups.items()):
        last = group[-1]
        data = [_number(last.get(k)) for k in ("mongo_data_bytes", "es_bytes")]
        result.append(Minute(
            index=index + 1, phase=max({r["phase"] for r in group}, key=lambda p: [r["phase"] for r in group].count(p)),
            saved=_mean([_number(r["saved_per_s"]) for r in group]) or 0.0,
            generated=_mean([_number(r["generated_per_s"]) for r in group]) or 0.0,
            stages={s: _mean([_number(r[f"{s}_ms"]) for r in group]) for s in STAGES},
            batch_ms=_mean([_number(r["batch_ms"]) for r in group]),
            queue=_mean([_number(r["queue_depth"]) for r in group]) or 0.0,
            mongo_documents=int(_number(last.get("mongo_documents")) or 0) or None,
            data_bytes=int(sum(v for v in data if v)) or None,
            disk_free=int(_number(last.get("disk_free_bytes")) or 0) or None,
        ))
    return result


@dataclass
class Findings:
    baseline: float | None = None
    slowdown_minute: int | None = None
    slowdown_rate: float | None = None
    culprit: str | None = None
    before_pause: float | None = None
    after_pause: float | None = None
    bytes_per_minute: float | None = None
    minutes_to_target: float | None = None
    lines: list[str] = field(default_factory=list)


def analyse(minutes: list[Minute]) -> Findings:
    """Базова швидкість — середнє 2–4-ї хвилини (перша — розгін); падіння —
    перша хвилина, з якої дві поспіль нижчі за SLOWDOWN_SHARE базової;
    винуватець — сховище, чия тривалість на пакет зросла найбільше."""
    found = Findings()
    running = [m for m in minutes if m.phase == "run"]
    warm = running[1:4] or running[:3]
    if not warm:
        found.lines.append("Замало даних для висновків.")
        return found
    found.baseline = statistics.fmean(m.saved for m in warm)
    base_stages = {s: _mean([m.stages.get(s) for m in warm]) for s in STAGES}
    for first, second in zip(running[3:], running[4:]):
        if first.saved < SLOWDOWN_SHARE * found.baseline and second.saved < SLOWDOWN_SHARE * found.baseline:
            found.slowdown_minute, found.slowdown_rate = first.index, first.saved
            growth = {s: (first.stages.get(s) or 0) - (base_stages.get(s) or 0) for s in STAGES}
            found.culprit = max(growth, key=growth.get)
            break
    paused = [m for m in minutes if m.phase == "pause"]
    if paused:
        before = [m for m in minutes if m.phase == "run" and m.index < paused[0].index][-3:]
        after = [m for m in minutes if m.phase == "resume"][1:4]
        found.before_pause = statistics.fmean(m.saved for m in before) if before else None
        found.after_pause = statistics.fmean(m.saved for m in after) if after else None
    sized = [m for m in minutes if m.data_bytes]
    if len(sized) >= 2 and sized[-1].index > sized[0].index:
        found.bytes_per_minute = (sized[-1].data_bytes - sized[0].data_bytes) / (sized[-1].index - sized[0].index)
        if found.bytes_per_minute > 0:
            found.minutes_to_target = max(0.0, (TARGET_BYTES - sized[-1].data_bytes) / found.bytes_per_minute)
    return found


def pause_verdict(found: Findings) -> str:
    """Чи повернула пауза початкову швидкість: якщо ні, а швидкість така сама,
    як перед паузою, — вона залежить від стану сховищ, а не від тривалості запису."""
    if found.after_pause >= 0.9 * found.baseline:
        return "після паузи запис знову йде з початковою швидкістю."
    if found.after_pause >= 0.9 * found.before_pause:
        return (f"після паузи запис іде так само, як перед нею ({_fmt(found.after_pause / found.baseline * 100)} % "
                "початкової): швидкість визначає стан сховищ (обсяг даних і індексів відносно кешу, кількість "
                "сегментів індексу), а не те, скільки часу триває запис.")
    return "після паузи запис іде повільніше, ніж перед нею."


STAGE_LABELS = {"mongo": "MongoDB", "es": "Elasticsearch", "neo4j": "Neo4j", "prepare": "підготовка"}
STAGE_COLORS = {"mongo": "#ef6a2e", "es": "#6f9cf2", "neo4j": "#5fb35a", "prepare": "#b37ee8"}


def _fmt(value: float | None, digits: int = 0) -> str:
    if value is None:
        return "—"
    return f"{value:,.{digits}f}".replace(",", " ")


def _gb(value: float | None) -> str:
    return "—" if value is None else f"{value / 10 ** 9:.2f}"


def render_markdown(path: Path, minutes: list[Minute], found: Findings) -> str:
    lines = [f"# Замір запису: {path.stem}", "",
             f"Хвилин: {len(minutes)}; базова швидкість (2–4-та хвилина): **{_fmt(found.baseline)} док/с**.", ""]
    if found.slowdown_minute:
        lines.append(f"Швидкість упала нижче {int(SLOWDOWN_SHARE * 100)} % базової з **{found.slowdown_minute}-ї хвилини** "
                     f"({_fmt(found.slowdown_rate)} док/с); найбільше зросла тривалість пакета в сховищі "
                     f"**{STAGE_LABELS[found.culprit]}**.")
    elif found.baseline:
        lines.append(f"Падіння нижче {int(SLOWDOWN_SHARE * 100)} % базової швидкості за час заміру не було.")
    if found.before_pause is not None and found.after_pause is not None and found.baseline:
        lines.append(f"Після паузи: {_fmt(found.after_pause)} док/с проти {_fmt(found.before_pause)} перед нею і "
                     f"{_fmt(found.baseline)} на початку — " + pause_verdict(found))
    if found.bytes_per_minute:
        lines.append(f"Дані ростуть на {_gb(found.bytes_per_minute)} ГБ/хв (MongoDB + Elasticsearch); до 100 ГБ за такого "
                     f"темпу — ще {_fmt(found.minutes_to_target)} хв.")
    lines += ["", "| Хв | Фаза | Збережено, док/с | Згенеровано, док/с | Пакет, мс | MongoDB | Elasticsearch | Neo4j | "
              "Черга | Документів | Дані, ГБ |",
              "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for m in minutes:
        lines.append(f"| {m.index} | {m.phase} | {_fmt(m.saved)} | {_fmt(m.generated)} | {_fmt(m.batch_ms)} | "
                     f"{_fmt(m.stages.get('mongo'))} | {_fmt(m.stages.get('es'))} | {_fmt(m.stages.get('neo4j'))} | "
                     f"{_fmt(m.queue, 1)} | {_fmt(m.mongo_documents)} | {_gb(m.data_bytes)} |")
    lines += ["", f"Графік: {path.with_suffix('.svg').name}", ""]
    return "\n".join(lines)


def render_svg(minutes: list[Minute], found: Findings) -> str:
    """Два графіки один під одним: швидкість запису й тривалість пакета за сховищами."""
    width, height, left, right, top, gap = 900, 600, 70, 20, 30, 50
    panel = (height - top - gap - 80) / 2
    xs = [m.index for m in minutes] or [1]
    x_max = max(xs)

    def x(value: float) -> float:
        return left + (value - 1) / max(1, x_max - 1) * (width - left - right)

    def line(points: list[tuple[float, float]], color: str, dash: str = "") -> str:
        path = " ".join(f"{'M' if i == 0 else 'L'}{px:.1f},{py:.1f}" for i, (px, py) in enumerate(points))
        return f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2"{dash}/>'

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" font-family="sans-serif" '
             f'font-size="12"><rect width="100%" height="100%" fill="#ffffff"/>']
    saved_max = max([m.saved for m in minutes] + [found.baseline or 0, 1])
    y0 = top + panel
    parts.append(f'<text x="{left}" y="{top - 10}" font-size="14">Збережено, док/с</text>')
    for tick in range(5):
        value = saved_max * tick / 4
        y = y0 - panel * tick / 4
        parts.append(f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="#e6e6e6"/>'
                     f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{_fmt(value)}</text>')
    paused = [m.index for m in minutes if m.phase == "pause"]
    if paused:
        step = (x(2) - x(1)) / 2 if x_max > 1 else 4
        start, end = x(paused[0]) - step, x(paused[-1]) + step
        parts.append(f'<rect x="{start:.1f}" y="{top}" width="{end - start:.1f}" height="{panel:.1f}" fill="#f0f0f0"/>'
                     f'<text x="{(start + end) / 2:.1f}" y="{top + 14}" text-anchor="middle" fill="#666">пауза</text>')
    parts.append(line([(x(m.index), y0 - panel * m.saved / saved_max) for m in minutes], "#ef6a2e"))
    if found.baseline:
        y = y0 - panel * found.baseline * SLOWDOWN_SHARE / saved_max
        parts.append(f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="#999" stroke-dasharray="5 4"/>'
                     f'<text x="{width - right}" y="{y - 4:.1f}" text-anchor="end" fill="#666">'
                     f'{int(SLOWDOWN_SHARE * 100)} % базової</text>')
    top2 = top + panel + gap
    y1 = top2 + panel
    stage_max = max([v for m in minutes for v in m.stages.values() if v is not None] + [1])
    parts.append(f'<text x="{left}" y="{top2 - 10}" font-size="14">Тривалість пакета в сховищі, мс</text>')
    for tick in range(5):
        y = y1 - panel * tick / 4
        parts.append(f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="#e6e6e6"/>'
                     f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{_fmt(stage_max * tick / 4)}</text>')
    legend_x = left
    for stage in STAGES:
        points = [(x(m.index), y1 - panel * m.stages[stage] / stage_max) for m in minutes if m.stages.get(stage) is not None]
        if points:
            parts.append(line(points, STAGE_COLORS[stage]))
        parts.append(f'<rect x="{legend_x}" y="{height - 16}" width="14" height="4" fill="{STAGE_COLORS[stage]}"/>'
                     f'<text x="{legend_x + 18}" y="{height - 11}">{STAGE_LABELS[stage]}</text>')
        legend_x += 130
    for m in minutes[:: max(1, len(minutes) // 12)]:
        parts.append(f'<text x="{x(m.index):.1f}" y="{y1 + 16:.1f}" text-anchor="middle">{m.index}</text>')
    parts.append(f'<text x="{width - right}" y="{y1 + 30:.1f}" text-anchor="end">хвилина заміру</text></svg>')
    return "".join(parts)


def write_report(path: Path) -> str:
    minutes = minutes_of(load(path))
    found = analyse(minutes)
    markdown = render_markdown(path, minutes, found)
    path.with_suffix(".md").write_text(markdown, encoding="utf-8")
    path.with_suffix(".svg").write_text(render_svg(minutes, found), encoding="utf-8")
    return markdown


async def main(argv: list[str] | None = None) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exit_:
        return 2 if exit_.code else 0
    if args.command == "report":
        path = Path(args.csv)
        if not path.is_file():
            print(f"файлу {path} немає", file=sys.stderr)
            return 2
        print(write_report(path))
        return 0
    try:
        return await run(args)
    except ConnectionError as error:
        print(f"Сховище недоступне: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
