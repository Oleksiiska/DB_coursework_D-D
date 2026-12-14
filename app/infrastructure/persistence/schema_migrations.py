"""Версійні міграції схем сховищ (етап 16): реалізації порту `SchemaMigrator`.

Каталог migrations/<сховище>/ містить файли NNNN_назва.sql (PostgreSQL,
ClickHouse) або NNNN_назва.py (MongoDB — перетворення документів кодом).
Номер — порядок застосування. Кожне сховище веде власний журнал
schema_migrations: версія, назва, контрольна сума тексту, час і тривалість.

* Контрольна сума — SHA-256 тексту з нормалізованими кінцями рядків (CRLF у
  копії на Windows дає ту саму суму). Якщо файл уже застосованої міграції
  змінено, раннер відмовляється продовжувати: схема двох стендів інакше
  непомітно розійшлася б.
* PostgreSQL: кожна міграція — окрема транзакція разом із записом у журнал
  (DDL у PostgreSQL транзакційний), одночасний запуск виключає
  advisory-блокування.
* MongoDB: міграція — функція `async def up(db)`; блокування — документ
  у колекції журналу з унікальним ключем.
* ClickHouse: транзакцій немає, тож міграції пишуться ідемпотентними
  (CREATE … IF NOT EXISTS) і повтор після збою безпечний.
"""

from __future__ import annotations

import hashlib
import importlib.util
import logging
import re
import socket
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from app.domain.values import SchemaVersion, StoreKind
from app.infrastructure.persistence.clickhouse_client import ClickHouseHttp, clickhouse_datetime, parse_clickhouse_datetime

log = logging.getLogger("migrations")

FILE_PATTERN = re.compile(r"^(\d{4})_([a-z0-9_]+)\.(sql|py)$")


class SchemaMigrationError(RuntimeError):
    """Міграцію неможливо застосувати: змінений файл, пропуск версії, помилка."""


@dataclass(frozen=True, slots=True)
class MigrationScript:
    version: int
    name: str
    path: Path
    text: str
    checksum: str


def checksum_of(text: str) -> str:
    normalized = text.lstrip("﻿").replace("\r\n", "\n").replace("\r", "\n").rstrip() + "\n"
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def load_scripts(directory: Path, suffix: str) -> list[MigrationScript]:
    """Файли міграцій каталогу в порядку версій; дві міграції з однією версією — помилка."""
    scripts: dict[int, MigrationScript] = {}
    if not directory.is_dir():
        return []
    for path in sorted(directory.iterdir()):
        match = FILE_PATTERN.match(path.name)
        if not match or match.group(3) != suffix:
            continue
        version = int(match.group(1))
        if version in scripts:
            raise SchemaMigrationError(f"{directory}: дві міграції з версією {version:04d}")
        text = path.read_text(encoding="utf-8-sig")
        scripts[version] = MigrationScript(version, match.group(2), path, text, checksum_of(text))
    return [scripts[v] for v in sorted(scripts)]


def _verify(store: StoreKind, scripts: list[MigrationScript], applied: list[SchemaVersion]) -> list[MigrationScript]:
    """Звірка журналу з файлами; повертає ще не застосовані міграції."""
    by_version = {s.version: s for s in scripts}
    problems = []
    for record in applied:
        script = by_version.get(record.version)
        if script is None:
            log.warning("%s: міграцію %s застосовано, але файлу немає", store.value, record.label)
        elif script.checksum != record.checksum:
            problems.append(f"{record.label}: файл змінено після застосування "
                            f"(було {record.checksum[:12]}, тепер {script.checksum[:12]})")
    if problems:
        raise SchemaMigrationError(f"{store.value}: " + "; ".join(problems))
    done = {record.version for record in applied}
    return [s for s in scripts if s.version not in done]


def _pending_versions(store: StoreKind, scripts: list[MigrationScript]) -> list[SchemaVersion]:
    return [SchemaVersion(store, s.version, s.name, s.checksum) for s in scripts]


def split_statements(text: str) -> list[str]:
    """Оператори SQL-файлу: межа — «;» в кінці рядка; рядки-коментарі відкидаються."""
    statements = []
    for chunk in re.split(r";[ \t]*(?:\r?\n|$)", text):
        body = "\n".join(line for line in chunk.splitlines() if not line.strip().startswith("--")).strip()
        if body:
            statements.append(body)
    return statements


# --------------------------------------------------------------------------
# PostgreSQL
# --------------------------------------------------------------------------


class PostgresSchemaMigrator:
    """Реалізує порт `SchemaMigrator` для PostgreSQL."""

    #: Ключ advisory-блокування раннера (довільна стала, однакова для всіх процесів)
    LOCK_KEY = 0x646E6431
    LEDGER = """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version     integer     PRIMARY KEY,
            name        text        NOT NULL,
            checksum    text        NOT NULL,
            applied_at  timestamptz NOT NULL DEFAULT now(),
            duration_ms integer     NOT NULL DEFAULT 0
        )"""

    def __init__(self, url: str, directory: Path) -> None:
        self._url = url
        self._directory = directory

    @property
    def store(self) -> StoreKind:
        return StoreKind.POSTGRES

    #: Скільки чекати на вузол, що приймає запис: щойно запущений primary перші
    #: секунди лише читає (сторож ha-entrypoint перевіряє сусіда), standby копіює дані
    CONNECT_SECONDS = 120

    async def _connect(self, wait_seconds: float = 0.0) -> Any:
        """З'єднання з вузлом, що приймає запис; wait_seconds — скільки чекати,
        поки він з'явиться (застосування міграцій під час запуску), 0 — одна
        спроба (стан міграцій для сторінки не повинен висіти на недоступному вузлі)."""
        import asyncio

        import asyncpg

        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                # усі вузли з адреси; мігрувати можна лише той, що приймає запис
                return await asyncpg.connect(self._url, target_session_attrs="read-write",
                                             timeout=10 if wait_seconds else 3)
            except (OSError, asyncpg.exceptions.TargetServerAttributeNotMatched,
                    asyncpg.exceptions.CannotConnectNowError, asyncpg.exceptions.PostgresConnectionError) as error:
                if time.monotonic() >= deadline:
                    raise
                log.info("postgres: вузла, що приймає запис, ще немає (%s) — чекаю", type(error).__name__)
                await asyncio.sleep(3)

    async def _applied(self, connection: Any) -> list[SchemaVersion]:
        await connection.execute(self.LEDGER)
        rows = await connection.fetch("SELECT version, name, checksum, applied_at, duration_ms FROM schema_migrations "
                                      "ORDER BY version")
        return [SchemaVersion(StoreKind.POSTGRES, r["version"], r["name"], r["checksum"], r["applied_at"],
                              r["duration_ms"]) for r in rows]

    async def applied(self) -> list[SchemaVersion]:
        connection = await self._connect()
        try:
            return await self._applied(connection)
        finally:
            await connection.close()

    async def pending(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "sql")
        return _pending_versions(self.store, _verify(self.store, scripts, await self.applied()))

    async def apply(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "sql")
        connection = await self._connect(self.CONNECT_SECONDS)
        done: list[SchemaVersion] = []
        try:
            await connection.execute("SELECT pg_advisory_lock($1)", self.LOCK_KEY)
            try:
                for script in _verify(self.store, scripts, await self._applied(connection)):
                    started = time.perf_counter()
                    async with connection.transaction():
                        await connection.execute(script.text)
                        duration = round((time.perf_counter() - started) * 1000)
                        await connection.execute(
                            "INSERT INTO schema_migrations (version, name, checksum, duration_ms) VALUES ($1, $2, $3, $4)",
                            script.version, script.name, script.checksum, duration)
                    record = SchemaVersion(self.store, script.version, script.name, script.checksum,
                                           datetime.now(timezone.utc), duration)
                    log.info("postgres: застосовано міграцію %s за %d мс", record.label, duration)
                    done.append(record)
            finally:
                await connection.execute("SELECT pg_advisory_unlock($1)", self.LOCK_KEY)
        finally:
            await connection.close()
        return done


# --------------------------------------------------------------------------
# ClickHouse
# --------------------------------------------------------------------------


class ClickHouseSchemaMigrator:
    """Реалізує порт `SchemaMigrator` для ClickHouse."""

    LEDGER = """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version     UInt32,
            name        String,
            checksum    String,
            applied_at  DateTime64(3, 'UTC'),
            duration_ms UInt32
        ) ENGINE = ReplacingMergeTree ORDER BY version"""

    def __init__(self, client: ClickHouseHttp, directory: Path) -> None:
        self._client = client
        self._directory = directory

    @property
    def store(self) -> StoreKind:
        return StoreKind.CLICKHOUSE

    async def _ensure(self) -> None:
        await self._client.execute(f"CREATE DATABASE IF NOT EXISTS {self._client.database}", database=False)
        await self._client.execute(self.LEDGER)

    async def applied(self) -> list[SchemaVersion]:
        await self._ensure()
        rows = await self._client.rows("SELECT version, name, checksum, applied_at, duration_ms "
                                       "FROM schema_migrations FINAL ORDER BY version")
        return [SchemaVersion(StoreKind.CLICKHOUSE, int(r["version"]), r["name"], r["checksum"],
                              parse_clickhouse_datetime(r["applied_at"]), int(r["duration_ms"])) for r in rows]

    async def pending(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "sql")
        return _pending_versions(self.store, _verify(self.store, scripts, await self.applied()))

    #: Скільки чекати, поки сервер почне відповідати (його запуск триває секунди)
    CONNECT_SECONDS = 60

    async def _wait(self) -> None:
        import asyncio

        deadline = time.monotonic() + self.CONNECT_SECONDS
        while not await self._client.ping():
            if time.monotonic() >= deadline:
                raise ConnectionError(f"clickhouse: сервер не відповідає {self.CONNECT_SECONDS} с")
            log.info("clickhouse: сервер ще не відповідає — чекаю")
            await asyncio.sleep(3)

    async def apply(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "sql")
        await self._wait()
        done: list[SchemaVersion] = []
        for script in _verify(self.store, scripts, await self.applied()):
            started = time.perf_counter()
            for statement in split_statements(script.text):
                await self._client.execute(statement)
            duration = round((time.perf_counter() - started) * 1000)
            now = datetime.now(timezone.utc)
            await self._client.insert("schema_migrations", [{
                "version": script.version, "name": script.name, "checksum": script.checksum,
                "applied_at": clickhouse_datetime(now), "duration_ms": duration}])
            record = SchemaVersion(self.store, script.version, script.name, script.checksum, now, duration)
            log.info("clickhouse: застосовано міграцію %s за %d мс", record.label, duration)
            done.append(record)
        return done


# --------------------------------------------------------------------------
# MongoDB
# --------------------------------------------------------------------------


class MongoSchemaMigrator:
    """Реалізує порт `SchemaMigrator` для MongoDB: міграції — модулі Python з
    функцією `async def up(db) -> str | None` (рядок — підсумок для журналу)."""

    COLLECTION = "schema_migrations"
    LOCK_ID = "lock"
    #: Блокування, старше за це, вважається покинутим (процес міграції впав)
    LOCK_STALE = timedelta(minutes=30)

    def __init__(self, database: Any, directory: Path) -> None:
        self._database = database
        self._directory = directory

    @property
    def store(self) -> StoreKind:
        return StoreKind.MONGO

    @property
    def _ledger(self) -> Any:
        return self._database[self.COLLECTION]

    async def applied(self) -> list[SchemaVersion]:
        records = await self._ledger.find({"_id": {"$type": "int"}}).sort("_id", 1).to_list(None)
        return [SchemaVersion(StoreKind.MONGO, int(r["_id"]), r["name"], r["checksum"], r.get("applied_at"),
                              r.get("duration_ms")) for r in records]

    async def pending(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "py")
        return _pending_versions(self.store, _verify(self.store, scripts, await self.applied()))

    async def _lock(self) -> None:
        from pymongo.errors import DuplicateKeyError

        now = datetime.now(timezone.utc)
        holder = f"{socket.gethostname()}:{id(self)}"
        try:
            await self._ledger.insert_one({"_id": self.LOCK_ID, "holder": holder, "at": now})
            return
        except DuplicateKeyError:
            pass
        stale = await self._ledger.find_one_and_update(
            {"_id": self.LOCK_ID, "at": {"$lt": now - self.LOCK_STALE}}, {"$set": {"holder": holder, "at": now}})
        if stale is None:
            raise SchemaMigrationError("mongo: міграції вже виконує інший процес (schema_migrations.lock)")
        log.warning("mongo: покинуте блокування міграцій від %s перехоплено", stale.get("holder"))

    async def _unlock(self) -> None:
        await self._ledger.delete_one({"_id": self.LOCK_ID})

    @staticmethod
    def _load(script: MigrationScript) -> Any:
        spec = importlib.util.spec_from_file_location(f"migration_mongo_{script.version:04d}", script.path)
        if spec is None or spec.loader is None:
            raise SchemaMigrationError(f"mongo: не вдалося завантажити {script.path.name}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        if not callable(getattr(module, "up", None)):
            raise SchemaMigrationError(f"mongo: {script.path.name} не має функції up(db)")
        return module

    async def apply(self) -> list[SchemaVersion]:
        scripts = load_scripts(self._directory, "py")
        await self._lock()
        done: list[SchemaVersion] = []
        try:
            for script in _verify(self.store, scripts, await self.applied()):
                started = time.perf_counter()
                summary = await self._load(script).up(self._database)
                duration = round((time.perf_counter() - started) * 1000)
                now = datetime.now(timezone.utc)
                await self._ledger.insert_one({"_id": script.version, "name": script.name, "checksum": script.checksum,
                                               "applied_at": now, "duration_ms": duration, "summary": summary})
                record = SchemaVersion(self.store, script.version, script.name, script.checksum, now, duration)
                log.info("mongo: застосовано міграцію %s за %d мс%s", record.label, duration,
                         f": {summary}" if summary else "")
                done.append(record)
        finally:
            await self._unlock()
        return done
