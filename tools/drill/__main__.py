"""Навчальні відмови й заміри відновлення (етап 21): ``python -m tools.drill``.

Засіб — вимірювальна половина сценаріїв scripts/drill.ps1 і scripts/drill.sh:
зупиняти, вбивати й відокремлювати від мережі контейнери може лише хост.
Кроки:

    watch      — заміри кожні --interval с упродовж --seconds с, кожен замір у
                 власному циклі (завислий не затримує решту):
                   запис пригоди в кожну зону (більшістю вузлів набору реплік),
                   читання пригоди з кожної зони, запис лайка й читання з репліки
                   PostgreSQL, API (процес і зведений стан), пошук через API,
                   Elasticsearch, Neo4j, Redis, ClickHouse, відставання потоку змін;
                 наприкінці — перевірка, що кожен ПІДТВЕРДЖЕНИЙ запис є у сховищі
    mark       — позначка події сценарію часом хоста (відмова, відновлення, коментар)
    report     — звіт запуску: перерви кожного заміру, найдовша, відновлення після позначок
    state      — стан вузлів (як на сторінці «Система»)
    primary    — первинний вузол набору реплік (cfg, shard1…shard3) — для скриптів
    ready      — чи готові набори реплік до навчальної відмови: у кожному первинний
                 вузол і всі вузли PRIMARY чи SECONDARY (жоден не копіює дані)
    pg-primary — вузол PostgreSQL, що приймає запис — для скриптів
    step-down  — первинний вузол набору реплік поступається (планове перемикання)
    promote    — підвищити standby PostgreSQL до primary (лише якщо primary недоступний)
    redis-memory — сценарій memory (ризик R18): --squeeze ЧАСТКА знижує межу maxmemory
                 Redis так, щоб поточний зріз займав цю частку (типово 0,85 — понад поріг
                 паузи 80 %), і зберігає попередню межу; --restore повертає її
    cleanup    — видалити перевірочні пригоди й лайки запуску

Файли запуску — logs/drills/<запуск>.samples.jsonl (заміри), .events.jsonl
(позначки), .report.json (звіт); підсумок дописується в logs/drills.log. Файли,
а не Redis: Redis теж буває предметом навчальної відмови.

Коди завершення: 0 — виконано, підтверджених записів не втрачено; 1 — сховище
недоступне; 2 — невірні параметри; 3 — первинного вузла немає чи набір не готовий
до відмови; 4 — втрачено підтверджені записи.
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import logging
import os
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.application.commands.documents import build_entity
from app.domain.entities import Like, User
from app.domain.values import DocumentKind, ReplicaSetStatus, Role
from app.infrastructure.config import Container, Settings

log = logging.getLogger("drill")

PROBE_TIMEOUT = 2.0
DRILL_USER_ID = "drill-probe"
DRILL_LOGIN = "drill-probe"
#: Підписи замірів у звіті й живому рядку
LABELS = {
    "mongo.write.zone1": "запис, зона 1", "mongo.write.zone2": "запис, зона 2",
    "mongo.write.zone3": "запис, зона 3", "mongo.read.zone1": "читання, зона 1",
    "mongo.read.zone2": "читання, зона 2", "mongo.read.zone3": "читання, зона 3",
    "postgres.write": "PostgreSQL: запис лайка", "postgres.read": "PostgreSQL: читання",
    "api.live": "API: процес", "api.health": "API: стан не down", "api.search": "API: пошук",
    "elasticsearch": "Elasticsearch", "neo4j": "Neo4j", "redis": "Redis", "clickhouse": "ClickHouse",
    "memory.guard": "джерела без паузи (пам'ять)",
}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def drill_dir(settings: Settings) -> Path:
    directory = Path(settings.log_dir) / "drills"
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def probe_entity(adventure_id: str, run: str, number: int) -> Any:
    """Перевірочна пригода: мінімальна валідна, версія — номер заміру."""
    return build_entity(DocumentKind.ADVENTURE, {
        "adventure_id": adventure_id, "origin": "generated", "version": number,
        "title": f"Drill probe {run} #{number}",
        "slug": adventure_id,
        "synopsis": "Перевірочний документ навчальної відмови: якщо запис підтверджено, документ мусить "
                    "пережити відмову вузла.",
        "level_min": 1, "level_max": 3, "players_min": 3, "players_max": 5,
        "created_at": _now(), "indexed_at": _now(),
    })


# --------------------------------------------------------------------------
# Заміри
# --------------------------------------------------------------------------


@dataclass
class ProbeState:
    ok: bool | None = None
    since: float = 0.0
    error: str = ""
    samples: int = 0
    failures: int = 0


@dataclass
class Watch:
    container: Container
    run: str
    seconds: float
    interval: float
    scenario: str
    out: Path
    states: dict[str, ProbeState] = field(default_factory=dict)
    acked_documents: list[str] = field(default_factory=list)
    acked_likes: list[str] = field(default_factory=list)
    #: Усі спроби запису: перервана тайм-аутом спроба могла все ж записатися —
    #: cleanup видаляє й такі
    attempted_documents: list[str] = field(default_factory=list)
    attempted_likes: list[str] = field(default_factory=list)
    lag: float | None = None

    async def run_watch(self) -> int:
        settings = self.container._settings  # noqa: SLF001 — засіб композиційного кореня
        await self.container.connect_documents()
        self.repository = self.container.repository(DocumentKind.ADVENTURE, guarded=False)
        self.keys = self.container.shard_keys()
        self.users, self.likes = self.container.account_repositories()
        self.redis = self.container.redis()
        self.inspector = self.container.cluster_inspector()
        self.api_url = os.environ.get("API_URL", "http://api:8000").rstrip("/")
        import httpx

        self.http = httpx.AsyncClient(timeout=PROBE_TIMEOUT)
        await self._ensure_user()
        probes: dict[str, Callable[[], Awaitable[Any]]] = {}
        for zone in range(self.keys.shard_count):
            probes[f"mongo.write.zone{zone + 1}"] = self._writer(zone)
            probes[f"mongo.read.zone{zone + 1}"] = self._reader(zone)
        if settings.postgres_url and self.container.accounts_in_postgres:
            probes["postgres.write"] = self._like
            probes["postgres.read"] = self.users.count_users
        probes["api.live"] = lambda: self._get("/api/health/live")
        probes["api.health"] = self._health
        probes["api.search"] = lambda: self._get("/api/search/adventures?q=dragon")
        self._services: dict[str, Any] = {}
        for name in ("elasticsearch", "neo4j", "redis") + (("clickhouse",) if settings.clickhouse_url else ()):
            probes[name] = self._service(name)
        # тиск на пам'ять тими самими порогами, що й у джерел: «перерва» цього заміру — пауза джерел
        self._memory = self.container.resource_monitor()
        self._policy = self.container.memory_policy()
        self._memory_paused = False
        probes["memory.guard"] = self._memory_guard
        self.states = {name: ProbeState() for name in probes}
        samples = (self.out / f"{self.run}.samples.jsonl").open("a", encoding="utf-8")
        self._samples = samples
        started = time.monotonic()
        self._deadline = started + self.seconds
        self._started = started
        print(f"заміри {self.run} ({self.scenario}): {len(probes)} замірів кожні {self.interval} с упродовж "
              f"{self.seconds:.0f} с — файл logs/drills/{self.run}.samples.jsonl", flush=True)
        tasks = [asyncio.create_task(self._loop(name, probe)) for name, probe in probes.items()]
        tasks.append(asyncio.create_task(self._services_loop()))
        printer = asyncio.create_task(self._printer())
        await asyncio.gather(*tasks)
        printer.cancel()
        samples.close()
        (self.out / f"{self.run}.keys.json").write_text(json.dumps(
            {"documents": self.attempted_documents, "likes": self.attempted_likes}), encoding="utf-8")
        lost = await self._verify()
        report = build_report(self.out, self.run)
        report["verification"] = lost
        (self.out / f"{self.run}.report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2),
                                                         encoding="utf-8")
        print_report(report)
        append_summary(Path(settings.log_dir) / "drills.log", report)
        await self.http.aclose()
        return 4 if lost.get("documents_lost") or lost.get("likes_lost") else 0

    # --- окремі заміри ---

    def _zone_id(self, zone: int, number: int) -> str:
        """Ключ перевірочної пригоди, що потрапляє саме в цю зону."""
        for suffix in itertools.count():
            candidate = f"drill-{self.run}-z{zone + 1}-{number:06d}-{suffix}"
            if self.keys.shard_for(candidate) == zone:
                return candidate
        raise AssertionError  # pragma: no cover

    def _writer(self, zone: int) -> Callable[[], Awaitable[Any]]:
        numbers = itertools.count(1)

        async def write() -> None:
            import pymongo

            number = next(numbers)
            adventure_id = self._zone_id(zone, number)
            self.attempted_documents.append(adventure_id)
            with pymongo.timeout(PROBE_TIMEOUT):
                saved = await self.repository.add_many([probe_entity(adventure_id, self.run, number)])
            if saved != 1:
                raise RuntimeError(f"записано {saved}")
            self.acked_documents.append(adventure_id)

        return write

    def _reader(self, zone: int) -> Callable[[], Awaitable[Any]]:
        async def read() -> None:
            import pymongo

            written = [key for key in self.acked_documents[-30:] if self.keys.shard_for(key) == zone]
            key = written[-1] if written else self._zone_id(zone, 0)
            with pymongo.timeout(PROBE_TIMEOUT):
                await self.repository.get(key)

        return read

    async def _ensure_user(self) -> None:
        try:
            if await self.users.get(DRILL_USER_ID) is None:
                await self.users.add(User(user_id=DRILL_USER_ID, login=DRILL_LOGIN,
                                          password_hash="disabled$drill", role=Role.USER))
        except Exception as error:  # noqa: BLE001 — замір запису покаже недоступність
            print(f"перевірочного користувача не створено: {error}", flush=True)

    async def _like(self) -> None:
        number = len(self.attempted_likes) + 1
        adventure_id = f"drill-{self.run}-like-{number:06d}"
        self.attempted_likes.append(adventure_id)
        added = await self.likes.add(Like(user_id=DRILL_USER_ID, adventure_id=adventure_id, created_at=_now()))
        if not added:
            raise RuntimeError("лайк не додано")
        self.acked_likes.append(adventure_id)

    async def _get(self, path: str) -> None:
        response = await self.http.get(self.api_url + path)
        if response.status_code >= 500:
            raise RuntimeError(f"HTTP {response.status_code}")

    async def _health(self) -> None:
        response = await self.http.get(self.api_url + "/api/health")
        if response.status_code >= 500:
            try:
                problems = response.json().get("problems") or []
            except ValueError:
                problems = []
            raise RuntimeError(f"HTTP {response.status_code}" + (f": {problems[0]}" if problems else ""))

    async def _services_loop(self) -> None:
        """Стан сховищ без власного запису — один зріз на всі, як на сторінці «Система»."""
        while time.monotonic() < self._deadline:
            started = time.monotonic()
            try:
                self._services = await asyncio.wait_for(self.inspector.services(), PROBE_TIMEOUT * 2)
            except Exception as error:  # noqa: BLE001
                self._services = {name: {"up": False, "error": type(error).__name__}
                                  for name in ("elasticsearch", "neo4j", "redis", "clickhouse")}
            try:
                raw = await asyncio.wait_for(self.redis.get("analytics:sync"), PROBE_TIMEOUT)
                self.lag = json.loads(raw).get("lag_seconds") if raw else None
            except Exception:  # noqa: BLE001
                self.lag = None
            await asyncio.sleep(max(0.0, self.interval - (time.monotonic() - started)))

    async def _memory_guard(self) -> None:
        """Чи стоять джерела на паузі через тиск на пам'ять (ризик R18): той
        самий зріз і ті самі пороги, що й у BackpressurePublisher."""
        state = await self._memory.memory()
        reason = self._policy.pressure(state, paused=self._memory_paused, own_process=False)
        self._memory_paused = reason is not None
        if reason:
            raise RuntimeError(f"джерела на паузі: {reason}")

    def _service(self, name: str) -> Callable[[], Awaitable[Any]]:
        async def check() -> None:
            state = self._services.get(name)
            if state is None:
                return
            if not state.get("up"):
                raise RuntimeError(str(state.get("error") or "недоступний"))

        return check

    async def _loop(self, name: str, probe: Callable[[], Awaitable[Any]]) -> None:
        state = self.states[name]
        while time.monotonic() < self._deadline:
            started, started_at = time.monotonic(), time.time()
            error = ""
            try:
                await asyncio.wait_for(probe(), PROBE_TIMEOUT + 1.0)
                ok = True
            except Exception as failure:  # noqa: BLE001 — відмова і є предметом заміру
                ok, error = False, (f"{type(failure).__name__}: {failure}".splitlines() or ["?"])[0][:200]
            elapsed = time.monotonic() - started
            state.samples += 1
            if not ok:
                state.failures += 1
            if ok != state.ok:
                state.ok, state.since = ok, time.time()
            state.error = error
            record = {"ts": round(started_at, 3), "p": name, "ok": ok, "ms": round(elapsed * 1000)}
            if error:
                record["e"] = error
            self._samples.write(json.dumps(record, ensure_ascii=False) + "\n")
            await asyncio.sleep(max(0.0, self.interval - elapsed))

    async def _printer(self) -> None:
        last, printed = "", 0.0
        while True:
            await asyncio.sleep(1.0)
            self._samples.flush()
            line = self._line()
            if line != last or time.monotonic() - printed >= 10:
                elapsed = time.monotonic() - self._started
                print(f"+{elapsed:6.1f} с  {line}", flush=True)
                last, printed = line, time.monotonic()

    def _line(self) -> str:
        def mark(name: str) -> str:
            state = self.states.get(name)
            return "?" if state is None or state.ok is None else ("+" if state.ok else "-")

        zones = range(1, self.keys.shard_count + 1)
        parts = ["запис " + " ".join(f"z{z}{mark(f'mongo.write.zone{z}')}" for z in zones),
                 "читання " + " ".join(f"z{z}{mark(f'mongo.read.zone{z}')}" for z in zones)]
        if "postgres.write" in self.states:
            parts.append(f"pg запис{mark('postgres.write')} читання{mark('postgres.read')}")
        parts.append(f"api{mark('api.live')} стан{mark('api.health')} пошук{mark('api.search')}")
        parts.append(" ".join(f"{short}{mark(name)}" for name, short in (
            ("elasticsearch", "es"), ("neo4j", "neo4j"), ("redis", "redis"), ("clickhouse", "ch"))))
        if self.lag is not None:
            parts.append(f"ch відстає {self.lag:.0f} с")
        parts.append(f"пам'ять{mark('memory.guard')}")
        failing = [f"{LABELS.get(n, n)}: {s.error}" for n, s in self.states.items() if s.ok is False and s.error]
        text = " | ".join(parts)
        return text + (f"\n          перша помилка — {failing[0]}" if failing else "")

    # --- перевірка підтверджених записів ---

    async def _verify(self) -> dict[str, Any]:
        """Кожен підтверджений запис має бути у сховищі після відновлення: запис
        більшістю вузлів переживає втрату первинного вузла (MongoDB); для
        PostgreSQL з асинхронною реплікацією останні підтверджені коміти можуть
        не дійти до standby, який підвищили, — це й показує перевірка (RPO)."""
        import pymongo

        result: dict[str, Any] = {"documents_acked": len(self.acked_documents),
                                  "likes_acked": len(self.acked_likes)}
        missing: list[str] = []
        for attempt in range(30):
            try:
                found: set[str] = set()
                for chunk in range(0, len(self.acked_documents), 500):
                    keys = self.acked_documents[chunk:chunk + 500]
                    with pymongo.timeout(10):
                        found |= {e.adventure_id for e in await self.repository.get_many(keys)}
                missing = [key for key in self.acked_documents if key not in found]
                result["documents_lost"] = len(missing)
                result["documents_lost_sample"] = missing[:10]
                break
            except Exception as error:  # noqa: BLE001 — сховище ще відновлюється
                result["documents_error"] = f"{type(error).__name__}: {error}"[:300]
                await asyncio.sleep(2)
        if self.acked_likes:
            for attempt in range(30):
                try:
                    present: set[str] = set()
                    for chunk in range(0, len(self.acked_likes), 500):
                        present |= await self.likes.liked(DRILL_USER_ID, self.acked_likes[chunk:chunk + 500])
                    lost = [key for key in self.acked_likes if key not in present]
                    result["likes_lost"] = len(lost)
                    result["likes_lost_sample"] = lost[:10]
                    result.pop("likes_error", None)
                    break
                except Exception as error:  # noqa: BLE001
                    result["likes_error"] = f"{type(error).__name__}: {error}"[:300]
                    await asyncio.sleep(2)
        return result


# --------------------------------------------------------------------------
# Позначки й звіт
# --------------------------------------------------------------------------


def mark(out: Path, run: str, event: str, text: str = "") -> None:
    record = {"ts": round(time.time(), 3), "at": _now().isoformat(), "event": event, "text": text}
    with (out / f"{run}.events.jsonl").open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(f"{record['at']}: {event}" + (f" — {text}" if text else ""), flush=True)


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # обірваний останній рядок перерваного заміру
    return rows


def outages(samples: list[dict]) -> list[dict]:
    """Перерви одного заміру так, як їх бачить клієнт: від початку першої
    невдалої спроби до завершення першої вдалої після неї (ts — початок
    спроби, ms — її тривалість). Оцінка зверху: точність — один інтервал."""
    windows: list[dict] = []
    start: float | None = None
    error = ""
    for sample in samples:
        if not sample["ok"]:
            if start is None:
                start, error = sample["ts"], sample.get("e", "")
        elif start is not None:
            end = sample["ts"] + sample["ms"] / 1000
            windows.append({"start": start, "end": end, "seconds": round(end - start, 2), "error": error})
            start = None
    if start is not None:
        last = samples[-1]
        windows.append({"start": start, "end": None, "seconds": round(last["ts"] + last["ms"] / 1000 - start, 2),
                        "error": error, "open": True})
    return windows


def build_report(out: Path, run: str) -> dict[str, Any]:
    samples = _read_jsonl(out / f"{run}.samples.jsonl")
    events = _read_jsonl(out / f"{run}.events.jsonl")
    by_probe: dict[str, list[dict]] = {}
    for sample in samples:
        by_probe.setdefault(sample["p"], []).append(sample)
    started = min((s["ts"] for s in samples), default=time.time())
    fault = next((e["ts"] for e in events if e["event"] == "fault"), None)
    repair = next((e["ts"] for e in events if e["event"] == "repair"), None)
    probes: dict[str, Any] = {}
    for name, rows in sorted(by_probe.items()):
        rows.sort(key=lambda r: r["ts"])
        windows = outages(rows)
        longest = max((w["seconds"] for w in windows), default=0.0)
        latencies = sorted(r["ms"] for r in rows if r["ok"])
        entry = {"label": LABELS.get(name, name), "samples": len(rows), "failures": sum(not r["ok"] for r in rows),
                 "outages": [{**w, "start_offset": round(w["start"] - started, 1),
                              "end_offset": None if w["end"] is None else round(w["end"] - started, 1)}
                             for w in windows],
                 "longest_seconds": longest,
                 "p50_ms": latencies[len(latencies) // 2] if latencies else None,
                 "p99_ms": latencies[min(len(latencies) - 1, int(len(latencies) * 0.99))] if latencies else None}
        if fault is not None:
            after = [w for w in windows if (w["end"] or float("inf")) >= fault]
            if after:
                entry["detected_after_fault_seconds"] = round(max(0.0, after[0]["start"] - fault), 2)
                last = after[-1]
                entry["recovered_after_fault_seconds"] = None if last["end"] is None else round(last["end"] - fault, 2)
                if repair is not None and last["end"] is not None:
                    entry["recovered_after_repair_seconds"] = round(last["end"] - repair, 2)
        probes[name] = entry
    return {"run": run, "started_at": datetime.fromtimestamp(started, timezone.utc).isoformat(),
            "events": [{**e, "offset": round(e["ts"] - started, 1)} for e in events], "probes": probes}


def recovery_note(entry: dict[str, Any]) -> str:
    """Коли операція знову запрацювала. Відновлення до ремонту — справа самої
    системи (вибори нового первинного, перехід на інший маршрутизатор), і тоді
    важить час від відмови, а не від’ємний час «після ремонту»."""
    after_fault = entry.get("recovered_after_fault_seconds")
    after_repair = entry.get("recovered_after_repair_seconds")
    if after_repair is not None and after_repair >= 0:
        return f"; відновлено через {after_repair:.1f} с після ремонту"
    if after_fault is not None:
        return (f"; відновилося саме, до ремонту — через {after_fault:.1f} с після відмови" if after_repair is not None
                else f"; відновлено через {after_fault:.1f} с після відмови")
    return ""


def print_report(report: dict[str, Any]) -> None:
    print(f"\nЗвіт навчальної відмови {report['run']} (початок {report['started_at']})")
    for event in report["events"]:
        print(f"  +{event['offset']:6.1f} с  {event['event']}" + (f" — {event['text']}" if event.get("text") else ""))
    order = {name: index for index, name in enumerate(LABELS)}
    for name, entry in sorted(report["probes"].items(), key=lambda item: order.get(item[0], len(order))):
        if not entry["outages"]:
            verdict = "без перерв"
        else:
            parts = [f"перерв {len(entry['outages'])}, найдовша {entry['longest_seconds']:.1f} с"]
            for window in entry["outages"][:3]:
                end = "триває" if window["end_offset"] is None else f"+{window['end_offset']:.1f}"
                parts.append(f"+{window['start_offset']:.1f}…{end} с")
            verdict = "; ".join(parts) + recovery_note(entry)
        timed = name.startswith(("mongo.", "postgres.", "api."))
        latency = f" (p50 {entry['p50_ms']} мс)" if timed and entry.get("p50_ms") is not None else ""
        print(f"  {entry['label']:<26} {verdict}{latency}")
        if entry["outages"] and entry["outages"][0].get("error"):
            print(f"  {'':<26} причина: {entry['outages'][0]['error'][:150]}")
    check = report.get("verification") or {}
    if check:
        documents = (f"пригод підтверджено {check.get('documents_acked', 0)}, втрачено "
                     f"{check.get('documents_lost', '?')}")
        likes = (f"; лайків підтверджено {check.get('likes_acked', 0)}, втрачено {check.get('likes_lost', '?')}"
                 if check.get("likes_acked") else "")
        print(f"  перевірка підтверджених записів: {documents}{likes}")
        for key in ("documents_error", "likes_error"):
            if check.get(key) and check.get(key.replace("_error", "_lost")) is None:
                print(f"  перевірку не завершено: {check[key]}")


def append_summary(path: Path, report: dict[str, Any]) -> None:
    worst = sorted(((e["longest_seconds"], e["label"]) for e in report["probes"].values()), reverse=True)[:3]
    check = report.get("verification") or {}
    line = (f"{report['started_at']} {report['run']}: найдовші перерви — "
            + ", ".join(f"{label} {seconds:.1f} с" for seconds, label in worst if seconds)
            + f"; втрачено пригод {check.get('documents_lost', '?')}, лайків {check.get('likes_lost', '—')}\n")
    with path.open("a", encoding="utf-8") as file:
        file.write(line)


# --------------------------------------------------------------------------
# Стан вузлів
# --------------------------------------------------------------------------


async def print_state(container: Container) -> int:
    await container.connect_documents()
    inspector = container.cluster_inspector()
    routers, sets, nodes, services = await asyncio.gather(
        inspector.routers(), inspector.replica_sets(), inspector.relational(), inspector.services())
    for router in routers:
        print(f"mongos     {router['host']:<26} {'працює' if router.get('up') else 'НЕДОСТУПНИЙ'}")
    for status in sets:
        members = ", ".join(f"{m.host.split(':')[0]}={m.state}" for m in status.members)
        print(f"{status.name:<10} первинний {status.primary or 'НЕМАЄ':<24} {members}")
    for node in nodes:
        lag = f", відставання {node.lag_bytes} Б" if node.lag_bytes is not None else ""
        print(f"postgres   {node.host:<26} {node.role if node.up else 'НЕДОСТУПНИЙ'}{lag}")
    for name, state in services.items():
        print(f"{name:<10} {'працює' if state.get('up') else 'НЕДОСТУПНИЙ'}")
    return 0


async def print_primary(container: Container, replica_set: str) -> int:
    await container.connect_documents()
    for status in await container.cluster_inspector().replica_sets():
        if status.name == replica_set:
            if status.primary is None:
                print("", end="")
                return 3
            print(status.primary.split(":")[0])
            return 0
    print(f"набору реплік {replica_set} немає", file=sys.stderr)
    return 2


#: Стани, у яких вузол обслуговує набір; решта — копіювання даних первинного
#: (STARTUP, STARTUP2), наздоганяння журналу (RECOVERING) чи недоступність
SERVING_STATES = frozenset({"PRIMARY", "SECONDARY"})


def readiness_problems(sets: list[ReplicaSetStatus], members: int) -> list[str]:
    """Чому навчальну відмову не можна починати. Вузол, що ще копіює дані, не
    голосує: відмова первинного лишила б набір без більшості, тобто без запису,
    і замість виборів за ~10 с вийшов би простій до кінця копіювання."""
    problems = []
    for status in sets:
        if status.primary is None:
            problems.append(f"{status.name}: немає первинного вузла")
        if len(status.members) < members:
            problems.append(f"{status.name}: вузлів {len(status.members)}, а потрібно {members}")
        waiting = [f"{m.host.split(':')[0]} — {m.state}" for m in status.members if m.state not in SERVING_STATES]
        if waiting:
            problems.append(f"{status.name}: {', '.join(waiting)}")
    return problems


async def print_ready(container: Container, members: int) -> int:
    await container.connect_documents()
    problems = readiness_problems(await container.cluster_inspector().replica_sets(), members)
    for problem in problems:
        print(problem)
    if problems:
        return 3
    print("набори реплік готові: у кожному первинний вузол, усі вузли синхронні")
    return 0


async def print_pg_primary(container: Container) -> int:
    await container.connect_documents()
    primaries = [n.host for n in await container.cluster_inspector().relational() if n.up and n.role == "primary"]
    if len(primaries) != 1:
        print(",".join(primaries), end="")
        return 3
    print(primaries[0])
    return 0


async def replication(container: Container, action: str, replica_set: str | None) -> int:
    """Керування реплікацією з консолі оператора: ті самі перевірки, що й кнопки
    сторінки «Система» (немає здорового вторинного — поступки немає; primary
    PostgreSQL доступний — підвищення немає, бо це розщеплення)."""
    from app.domain.errors import Conflict
    from app.infrastructure.persistence import ReplicationControlAdapter

    await container.connect_documents()
    control = ReplicationControlAdapter(container.cluster_inspector())
    try:
        if action == "step-down":
            previous = await control.step_down(replica_set or "")
            print(f"{replica_set}: {previous} поступився; вибори нового первинного тривають кілька секунд")
        else:
            promoted = await control.promote_standby()
            print(f"PostgreSQL: {promoted} тепер primary; старий primary після запуску стане standby (pg_rewind)")
    except Conflict as error:
        print(f"відмовлено: {error}", file=sys.stderr)
        return 3
    return 0


async def redis_memory(container: Container, out: Path, run: str, squeeze: float | None, restore: bool) -> int:
    """Сценарій memory (ризик R18): межа maxmemory Redis — така, що поточний
    зріз займає частку `squeeze` (понад поріг паузи), попередня межа — у файлі
    запуску; --restore повертає її (без файлу — 256 МБ із docker-compose.cluster.yml)."""
    redis = container.redis(container.settings.queue_url)
    saved = out / f"{run}.redis-memory.json"
    if restore:
        previous = json.loads(saved.read_text(encoding="utf-8"))["maxmemory"] if saved.exists() else 256 * 2**20
        await redis.config_set("maxmemory", str(previous))
        print(f"межу пам'яті Redis повернуто: {previous / 2**20:.0f} МБ" if previous else "межу пам'яті Redis знято")
        return 0
    if squeeze is None or not 0.5 <= squeeze <= 0.98:
        print("--squeeze: частка від 0,5 до 0,98", file=sys.stderr)
        return 2
    info = await redis.info("memory")
    used, previous = int(info.get("used_memory", 0)), int(info.get("maxmemory", 0))
    if not saved.exists():
        saved.write_text(json.dumps({"maxmemory": previous, "used_memory": used}), encoding="utf-8")
    # не менше 8 МБ: інакше Redis відмовляв би навіть службовим записам (сеанси, журнал)
    limit = max(int(used / squeeze), 8 * 2**20)
    await redis.config_set("maxmemory", str(limit))
    pause = container.memory_policy().redis_pause_share
    print(f"межу пам'яті Redis знижено: {previous / 2**20:.0f} → {limit / 2**20:.1f} МБ; зайнято "
          f"{used / 2**20:.1f} МБ ({used / limit:.0%}), поріг паузи джерел — {pause:.0%}")
    if used / limit < pause:
        print("зріз Redis малий: пауза настане, щойно черга наросте (запустіть генератор)")
    return 0


async def cleanup(container: Container, out: Path, run: str) -> int:
    """Перевірочні пригоди й лайки запуску (all — усіх запусків) за списком
    спроб запису, збереженим заміром: без перегляду всієї колекції."""
    files = sorted(out.glob("*.keys.json")) if run == "all" else [out / f"{run}.keys.json"]
    files = [f for f in files if f.exists()]
    if not files:
        print(f"немає списку перевірочних ключів для {run}", file=sys.stderr)
        return 2
    await container.connect_documents()
    repository = container.repository(DocumentKind.ADVENTURE, guarded=False)
    _, likes = container.account_repositories()
    deleted = removed = 0
    for path in files:
        keys = json.loads(path.read_text(encoding="utf-8"))
        documents, liked = keys.get("documents", []), keys.get("likes", [])
        for chunk in range(0, len(documents), 500):
            deleted += await repository.delete_keys(documents[chunk:chunk + 500])
        for chunk in range(0, len(liked), 500):
            removed += await likes.delete_for(liked[chunk:chunk + 500])
        path.rename(path.with_suffix(".cleaned"))
    print(f"видалено перевірочних пригод: {deleted}, лайків: {removed}")
    return 0


# --------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.drill", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    watch = commands.add_parser("watch", help="заміри доступності")
    watch.add_argument("--run", required=True)
    watch.add_argument("--seconds", type=float, default=180)
    watch.add_argument("--interval", type=float, default=0.5)
    watch.add_argument("--scenario", default="manual")
    event = commands.add_parser("mark", help="позначка події сценарію")
    event.add_argument("--run", required=True)
    event.add_argument("--event", required=True, help="fault, repair або інша подія")
    event.add_argument("--text", default="")
    report = commands.add_parser("report", help="звіт запуску")
    report.add_argument("--run", required=True)
    report.add_argument("--json", action="store_true")
    commands.add_parser("state", help="стан вузлів")
    primary = commands.add_parser("primary", help="первинний вузол набору реплік")
    primary.add_argument("--set", required=True, dest="replica_set")
    ready = commands.add_parser("ready", help="чи готові набори реплік до навчальної відмови")
    ready.add_argument("--members", type=int, default=None,
                       help="скільки вузлів має бути в кожному наборі (типово MONGO_REPLICAS)")
    commands.add_parser("pg-primary", help="вузол PostgreSQL, що приймає запис")
    step_down = commands.add_parser("step-down", help="первинний вузол набору реплік поступається")
    step_down.add_argument("--set", required=True, dest="replica_set")
    commands.add_parser("promote", help="підвищити standby PostgreSQL")
    memory = commands.add_parser("redis-memory", help="знизити (--squeeze) чи повернути (--restore) межу пам'яті Redis")
    memory.add_argument("--run", required=True)
    memory.add_argument("--squeeze", type=float, default=None)
    memory.add_argument("--restore", action="store_true")
    clean = commands.add_parser("cleanup", help="видалити перевірочні дані запуску (all — усіх)")
    clean.add_argument("--run", required=True)
    return parser.parse_args(argv)


async def run(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    container = Container(settings)
    container.configure_logging("drill")
    # повтори клієнтів зупиненого сховища — очікувана частина заміру, а не новина
    for noisy in ("elastic_transport", "elasticsearch", "neo4j", "pymongo", "httpx"):
        logging.getLogger(noisy).setLevel(logging.CRITICAL)
    out = drill_dir(settings)
    try:
        if args.command == "mark":
            mark(out, args.run, args.event, args.text)
            return 0
        if args.command == "report":
            report = build_report(out, args.run)
            saved = out / f"{args.run}.report.json"
            if saved.exists():
                report["verification"] = json.loads(saved.read_text(encoding="utf-8")).get("verification")
            if args.json:
                print(json.dumps(report, ensure_ascii=False, indent=2))
            else:
                print_report(report)
            return 0
        if args.command == "watch":
            if not 0.1 <= args.interval <= 10 or not 5 <= args.seconds <= 3600:
                print("інтервал 0,1–10 с, тривалість 5–3600 с", file=sys.stderr)
                return 2
            return await Watch(container, args.run, args.seconds, args.interval, args.scenario, out).run_watch()
        if args.command == "state":
            return await print_state(container)
        if args.command == "primary":
            return await print_primary(container, args.replica_set)
        if args.command == "ready":
            return await print_ready(container, args.members or settings.mongo_replicas)
        if args.command == "pg-primary":
            return await print_pg_primary(container)
        if args.command in ("step-down", "promote"):
            return await replication(container, args.command, getattr(args, "replica_set", None))
        if args.command == "cleanup":
            return await cleanup(container, out, args.run)
        if args.command == "redis-memory":
            return await redis_memory(container, out, args.run, args.squeeze, args.restore)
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
