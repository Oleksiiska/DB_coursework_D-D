"""Міграції (етап 16): версії схем сховищ і перенесення даних між СУБД."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import asdict, fields, is_dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from app.application.dto import (
    MigrationReportDTO,
    MigrationRequestDTO,
    MigrationStatusDTO,
    MigrationStepDTO,
    SchemaStatusDTO,
    SchemaStoreDTO,
    SchemaVersionDTO,
)
from app.domain.ports import MetricsSink, MigrationLedger, MigrationSource, MigrationTarget, SchemaMigrator
from app.domain.services import NicheAggregator
from app.domain.values import (
    AnalyticsRow,
    MigrationCheckpoint,
    MigrationDataset,
    MigrationPlan,
    StoreKind,
)

log = logging.getLogger("migrations")


def _now() -> datetime:
    return datetime.now(timezone.utc)


class MigrateSchemaHandler:
    """Реалізує порт `MigrateSchemaUseCase`.

    Сховища мігруються по черзі — документне, реляційне, стовпцеве; збій
    одного не скасовує решти, а потрапляє в звіт (і процес migrate
    завершується з помилкою, тож решта контейнерів не стартує на старій схемі).
    """

    def __init__(self, migrators: Sequence[SchemaMigrator]) -> None:
        self._migrators = list(migrators)

    async def status(self) -> SchemaStatusDTO:
        report = SchemaStatusDTO()
        for migrator in self._migrators:
            store = SchemaStoreDTO(store=migrator.store.value)
            try:
                store.applied = [SchemaVersionDTO.from_value(v) for v in await migrator.applied()]
                store.pending = [SchemaVersionDTO.from_value(v) for v in await migrator.pending()]
            except Exception as error:  # noqa: BLE001 — недоступне сховище позначається у звіті
                store.error = f"{type(error).__name__}: {error}"
            report.stores.append(store)
        return report

    async def handle(self) -> SchemaStatusDTO:
        report = SchemaStatusDTO()
        for migrator in self._migrators:
            store = SchemaStoreDTO(store=migrator.store.value)
            try:
                store.applied_now = [SchemaVersionDTO.from_value(v) for v in await migrator.apply()]
                store.applied = [SchemaVersionDTO.from_value(v) for v in await migrator.applied()]
            except Exception as error:  # noqa: BLE001
                store.error = f"{type(error).__name__}: {error}"
                log.error("міграції схеми %s не застосовано: %s", migrator.store.value, store.error)
            else:
                label = ", ".join(f"{v.version:04d}_{v.name}" for v in store.applied_now) or "нових немає"
                log.info("схема %s: версія %s (%s)", migrator.store.value,
                         f"{store.applied[-1].version:04d}" if store.applied else "—", label)
            report.stores.append(store)
        return report


def _ms(value: datetime | None) -> datetime | None:
    """Час із точністю до мілісекунди: документне сховище зберігає саме так."""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).replace(microsecond=value.microsecond // 1000 * 1000)


def canonical(dataset: MigrationDataset, item: Any) -> Any:
    """Запис у порівнюваному вигляді для вибіркової звірки: перелік у фіксованому
    порядку, час — до мілісекунди, дробові — округлені, версія рядка
    стовпцевого сховища не порівнюється (потік змін її оновлює)."""
    if item is None:
        return None
    if dataset is MigrationDataset.ADVENTURES:
        values = {f.name: getattr(item, f.name) for f in fields(item) if f.name not in ("version", "deleted")}
        for name in ("rating", "price", "duration_hours"):
            if values[name] is not None:
                values[name] = round(float(values[name]), 6)
        values["created_at"] = _ms(values["created_at"])
        values["tag_keys"] = tuple(values["tag_keys"])
        return values
    data = asdict(item) if is_dataclass(item) else dict(item)
    for key, value in list(data.items()):
        if isinstance(value, datetime):
            data[key] = _ms(value)
        elif hasattr(value, "value") and not isinstance(value, (str, int, float)):
            data[key] = value.value
    if dataset is MigrationDataset.ACTIVITY:
        data["reviews"] = sorted(
            (tuple((k, _ms(v) if isinstance(v, datetime) else v) for k, v in sorted(review.items()))
             for review in data.get("reviews") or []))
        data.pop("updated_at", None)
    return data


class MigrateDataHandler:
    """Реалізує порт `MigrateDataUseCase`.

    Для кожного набору плану:

    1. Продовження: місце зупинки (останній перенесений ключ) з журналу
       міграцій; `restart` очищає набір у цілі й починає з нуля.
    2. Перенесення: джерело віддає пакет за зростанням ключа, план
       перетворює сутності (пригода → рядок стовпцевого сховища), ціль
       записує за ключем — повтор пакета після збою нічого не дублює; після
       кожного пакета місце зупинки зберігається.
    3. Звірка: кількості в джерелі й цілі та випадкова вибірка записів,
       порівняна поле за полем.

    Записи, які ціль не прийняла (наприклад, лайк неіснуючого користувача —
    порушення зовнішнього ключа), не зупиняють перенесення: вони рахуються
    як пропущені з причиною у звіті.
    """

    #: Як часто писати в журнал хід перенесення (пакетів)
    LOG_EVERY = 20
    #: Скільки ключів пропущених записів пам'ятати для звірки й звіту
    SKIPPED_KEYS_LIMIT = 1000

    def __init__(
        self,
        sources: Mapping[StoreKind, MigrationSource],
        targets: Mapping[StoreKind, MigrationTarget],
        ledger: MigrationLedger,
        aggregator: NicheAggregator,
        metrics: MetricsSink | None = None,
        schema: "MigrateSchemaHandler | None" = None,
    ) -> None:
        self._sources = dict(sources)
        self._targets = dict(targets)
        self._ledger = ledger
        self._aggregator = aggregator
        self._metrics = metrics
        self._schema = schema
        self._lock = asyncio.Lock()

    def source_of(self, store: StoreKind) -> MigrationSource | None:
        return self._sources.get(store)

    def target_of(self, store: StoreKind) -> MigrationTarget | None:
        return self._targets.get(store)

    def _endpoints(self, plan: MigrationPlan) -> tuple[MigrationSource, MigrationTarget]:
        source, target = self._sources.get(plan.source), self._targets.get(plan.target)
        if source is None or target is None:
            missing = plan.source.value if source is None else plan.target.value
            raise RuntimeError(f"план {plan.value}: сховище {missing} не налаштоване в цьому процесі")
        return source, target

    def _transform(self, plan: MigrationPlan, dataset: MigrationDataset, entity: Any, version: int) -> Any:
        if plan is MigrationPlan.ADVENTURES_TO_CLICKHOUSE:
            return self._aggregator.analytics_row(entity, version)
        return entity

    async def handle(self, request: MigrationRequestDTO) -> MigrationReportDTO:
        request.validate()
        plan = MigrationPlan(request.plan)
        source, target = self._endpoints(plan)
        if self._lock.locked():
            raise RuntimeError("інша міграція в цьому процесі ще триває")
        async with self._lock:
            report = MigrationReportDTO(plan=plan.value, source=plan.source.value, target=plan.target.value,
                                        started_at=_now())
            version = request.version
            if version is None and plan.target is StoreKind.CLICKHOUSE:
                version = await source.position() or 0
            try:
                if request.restart:
                    await self._ledger.reset(plan)
                    for dataset in plan.datasets:
                        cleared = await target.clear(dataset)
                        log.info("міграція %s: %s у цілі очищено (%d)", plan.value, dataset.value, cleared)
                # Перерваний запуск (є незавершене місце зупинки) продовжується: набори,
                # перенесені до перерви, не повторюються; інакше — новий повний прохід
                points = {d: await self._ledger.load(plan, d) for d in plan.datasets}
                resuming = any(p is not None and not p.finished for p in points.values())
                for dataset in plan.datasets:
                    point = points[dataset]
                    if request.copy and resuming and point is not None and point.finished:
                        step = MigrationStepDTO(dataset=dataset.value, copied=0, skipped_total=point.skipped,
                                                skipped_keys=list(point.skipped_keys))
                        log.info("міграція %s: %s уже перенесено до перерви (%d) — пропускається",
                                 plan.value, dataset.value, point.copied)
                    elif request.copy:
                        step = await self._copy(plan, dataset, source, target, request, version or 0)
                    else:
                        previous = await self._ledger.load(plan, dataset)
                        step = MigrationStepDTO(dataset=dataset.value,
                                                skipped_total=previous.skipped if previous is not None else 0,
                                                skipped_keys=list(previous.skipped_keys) if previous is not None else [])
                    if request.verify:
                        await self._verify(plan, dataset, source, target, step, request.sample_size, version or 0)
                    report.steps.append(step)
            except Exception as error:
                report.error = f"{type(error).__name__}: {error}"
                log.error("міграція %s перервана: %s — повторний запуск продовжить з місця зупинки",
                          plan.value, report.error)
                raise
            finally:
                report.finished_at = _now()
                await self._ledger.record(self._summary(report))
            self._log(report)
            return report

    async def _copy(self, plan: MigrationPlan, dataset: MigrationDataset, source: MigrationSource,
                    target: MigrationTarget, request: MigrationRequestDTO, version: int) -> MigrationStepDTO:
        checkpoint = await self._ledger.load(plan, dataset)
        if checkpoint is None or checkpoint.finished:
            checkpoint = MigrationCheckpoint(plan=plan, dataset=dataset, started_at=_now())
        step = MigrationStepDTO(dataset=dataset.value, resumed_from=checkpoint.last_key)
        if checkpoint.last_key is not None:
            log.info("міграція %s: %s продовжується після ключа %s (уже перенесено %d)",
                     plan.value, dataset.value, checkpoint.last_key, checkpoint.copied)
        started = time.perf_counter()
        async for batch in source.batches(dataset, checkpoint.last_key, request.batch_size):
            if not batch:
                continue
            batch_started = time.perf_counter()
            items = [self._transform(plan, dataset, entity, version) for _, entity in batch]
            written = await target.write(dataset, items)
            checkpoint.last_key = batch[-1][0]
            checkpoint.copied += written.written
            checkpoint.skipped += written.skipped
            room = max(0, self.SKIPPED_KEYS_LIMIT - len(checkpoint.skipped_keys))
            checkpoint.skipped_keys.extend(written.skipped_keys[:room])
            checkpoint.updated_at = _now()
            await self._ledger.save(checkpoint)
            step.copied += written.written
            step.skipped += written.skipped
            step.batches += 1
            for reason in written.reasons:
                if reason not in step.reasons and len(step.reasons) < 20:
                    step.reasons.append(reason)
            if self._metrics is not None:
                await self._metrics.inc_many({f"migration.{dataset.value}": written.written})
            if step.batches % self.LOG_EVERY == 0:
                log.info("міграція %s: %s — перенесено %d, пропущено %d, останній ключ %s",
                         plan.value, dataset.value, checkpoint.copied, checkpoint.skipped, checkpoint.last_key)
            if request.rate > 0:
                pause = len(batch) / request.rate - (time.perf_counter() - batch_started)
                if pause > 0:
                    await asyncio.sleep(pause)
        checkpoint.finished_at = _now()
        await self._ledger.save(checkpoint)
        step.elapsed_ms = round((time.perf_counter() - started) * 1000)
        step.skipped_total = checkpoint.skipped
        step.skipped_keys = list(checkpoint.skipped_keys)
        return step

    async def _verify(self, plan: MigrationPlan, dataset: MigrationDataset, source: MigrationSource,
                      target: MigrationTarget, step: MigrationStepDTO, sample_size: int, version: int) -> None:
        step.source_count, step.target_count = await asyncio.gather(source.count(dataset), target.count(dataset))
        if sample_size <= 0:
            return
        keys = await source.sample_keys(dataset, sample_size)
        if not keys:
            return
        expected, actual = await asyncio.gather(source.fetch(dataset, keys), target.fetch(dataset, keys))
        step.sampled = len(keys)
        skipped = set(step.skipped_keys)
        for key in keys:
            entity = expected.get(key)
            if entity is None or (key in skipped and key not in actual):
                continue  # видалено між вибіркою й читанням або свідомо пропущено
            want = canonical(dataset, self._transform(plan, dataset, entity, version))
            got = canonical(dataset, actual.get(key))
            if want != got:
                step.mismatched.append(key)
        if step.mismatched:
            log.warning("міграція %s: %s — вибірка %d, розбіжностей %d: %s", plan.value, dataset.value,
                        step.sampled, len(step.mismatched), ", ".join(step.mismatched[:5]))

    @staticmethod
    def _summary(report: MigrationReportDTO) -> dict[str, Any]:
        return {
            "plan": report.plan, "source": report.source, "target": report.target,
            "started_at": report.started_at.isoformat(),
            "finished_at": report.finished_at.isoformat() if report.finished_at else None,
            "ok": report.ok, "error": report.error,
            "steps": [{"dataset": s.dataset, "copied": s.copied, "skipped": s.skipped, "batches": s.batches,
                       "elapsed_ms": s.elapsed_ms, "source_count": s.source_count, "target_count": s.target_count,
                       "sampled": s.sampled, "mismatched": len(s.mismatched), "verified": s.verified,
                       "reasons": s.reasons[:5]}
                      for s in report.steps],
        }

    @staticmethod
    def _log(report: MigrationReportDTO) -> None:
        for step in report.steps:
            rate = step.copied / (step.elapsed_ms / 1000) if step.elapsed_ms else math.nan
            log.info("міграція %s: %s — перенесено %d, пропущено %d за %.1f с (%.0f зап./с); джерело %s, ціль %s, "
                     "вибірка %d, розбіжностей %d — %s", report.plan, step.dataset, step.copied, step.skipped,
                     step.elapsed_ms / 1000, rate, step.source_count, step.target_count, step.sampled,
                     len(step.mismatched),
                     {True: "збігається", False: "НЕ ЗБІГАЄТЬСЯ", None: "без звірки"}[step.verified])

    async def status(self) -> MigrationStatusDTO:
        status = MigrationStatusDTO()
        if self._schema is not None:
            status.schema = await self._schema.status()
        for plan in MigrationPlan:
            for dataset in plan.datasets:
                checkpoint = await self._ledger.load(plan, dataset)
                if checkpoint is None:
                    continue
                status.checkpoints.append({
                    "plan": plan.value, "dataset": dataset.value, "last_key": checkpoint.last_key,
                    "copied": checkpoint.copied, "skipped": checkpoint.skipped,
                    "started_at": checkpoint.started_at, "updated_at": checkpoint.updated_at,
                    "finished_at": checkpoint.finished_at,
                })
        status.history = await self._ledger.history(20)
        return status


async def first_accounts_migration(data: "MigrateDataHandler", source: MigrationSource, target: MigrationTarget) -> bool:
    """Перенесення облікових даних у реляційне сховище, якщо перемикання ще не
    відбулося: у ньому немає жодного користувача, а в документному вони є."""
    users = MigrationDataset.USERS
    target_users, source_users = await target.count(users), await source.count(users)
    if target_users or not source_users:
        log.info("користувачі: у реляційному сховищі %d, у документному %d — перша міграція не потрібна",
                 target_users, source_users)
        return True
    log.info("перша міграція користувачів, лайків і активності в PostgreSQL: %d користувачів", source_users)
    report = await data.handle(MigrationRequestDTO(plan=MigrationPlan.ACCOUNTS_TO_POSTGRES.value))
    for step in report.steps:
        log.info("  %s: перенесено %d, пропущено %d, звірка: %s", step.dataset, step.copied, step.skipped,
                 {True: "збігається", False: "НЕ ЗБІГАЄТЬСЯ", None: "—"}[step.verified])
    return report.ok


def analytics_rows(aggregator: NicheAggregator, upserts: Sequence[tuple[Any, int]],
                   deletes: Sequence[tuple[str, int]]) -> list[AnalyticsRow]:
    """Рядки стовпцевого сховища для пакета змін: проєкції нових і змінених
    пригод і надгробки видалених."""
    rows = [aggregator.analytics_row(entity, version) for entity, version in upserts]
    rows.extend(AnalyticsRow(adventure_id=key, version=version, deleted=True) for key, version in deletes)
    return rows
