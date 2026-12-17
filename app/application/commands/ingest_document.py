"""Сценарій приймання документів — шлях команд CQRS."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Mapping

from app.application.commands.documents import (
    as_list,
    assign_natural_id,
    build_entity,
    entity_id,
    graph_document,
    index_document,
    slugify,
)
from app.application.dto import IngestReport, LiveStatsDTO
from app.domain.errors import PartialWrite, StorageUnavailable
from app.domain.ports import (
    ActivityBuffer,
    AdventureRepository,
    CrudRepository,
    DataQualityLog,
    GraphRepository,
    MetricsSink,
    SearchIndex,
)
from app.domain.services import (
    DocumentValidator,
    EnvironmentClassifier,
    ShardKeyService,
    VocabularyNormalizer,
)
from app.domain.values import AdventureFilters, DocumentKind, zone_partition

log = logging.getLogger("ingest")


class IngestDocumentHandler:
    """Єдиний обробник для всіх джерел і всіх видів документів.

    Оскільки CSV, генератор і краулер реалізують спільний порт, логіка
    валідації, трансформацій, обчислення ключа розподілу та індексації
    існує в одному екземплярі.

    Сховище обирається за видом документа з реєстру репозиторіїв;
    індекс — з реєстру індексів. Перелік видів і ознака індексації
    оголошені в домені (`DocumentKind`), тож новий вид документа не
    змінює код обробника. Реєстр перевіряється при створенні: вид без
    репозиторію означав би, що документи цього виду мовчки губляться
    на шляху запису.
    """

    #: Похідні лічильники авторів, тегів і світів (таблиця 2.14) допускають
    #: тимчасове відставання (таблиця 4.2): їх перераховують не частіше
    #: ніж раз на цей інтервал і не більше ніж для стількох об'єктів кожного
    #: виду за прохід. Прохід по 500 авторів і 500 тегів на каталозі в 2 млн
    #: пригод тривав 28–90 с, і поки він ішов, пакет записувався в 2–5 разів
    #: довше: порції менші, щоб навантаження на сховище було короткою й
    #: невеликою хвилею, а не довгою й сильною
    DERIVED_REFRESH_SECONDS = 30
    DERIVED_REFRESH_LIMIT = 100
    #: Перерахунок читає всі роботи авторів, тегів і світів пакета, тож його
    #: тривалість росте з обсягом каталогу: на 1,9 млн пригод він забирав
    #: понад 30 с. Тому він іде окремою задачею, а пакети його не чекають, і
    #: наступний починається не раніше ніж через стільки його тривалостей:
    #: перерахунок не займає сховище довше за 1/(1 + K) часу (з K = 4 — п'яту
    #: частину; за K = 2 на стенді він займав близько 40 % часу)
    DERIVED_REFRESH_PAUSE_FACTOR = 4.0
    #: Скільки підрахунків (за тегами й світами) іде до сховища одночасно:
    #: п'ятсот запитів разом займали всі з'єднання пулу, і запис пакетів
    #: чекав у черзі за ними
    DERIVED_COUNT_CONCURRENCY = 4
    #: Частка відхилених документів у пакеті, понад яку — WARNING (таблиця 4.17)
    REJECTED_SHARE_WARNING = 0.05
    #: Етапи пакета, тривалість яких вимірюється (п. 4.8): підготовка документів,
    #: запис (паралельно в три сховища) і окремо кожне сховище
    TIMED_STAGES = ("prepare", "write", "mongo", "es", "neo4j")

    def __init__(
        self,
        repositories: Mapping[DocumentKind, CrudRepository],
        indexes: Mapping[DocumentKind, SearchIndex],
        graph: GraphRepository,
        metrics: MetricsSink,
        quality_log: DataQualityLog,
        validator: DocumentValidator,
        shard_keys: ShardKeyService,
        classifier: EnvironmentClassifier,
        vocabulary: VocabularyNormalizer,
        activity_changes: ActivityBuffer | None = None,
    ) -> None:
        missing_repositories = set(DocumentKind) - set(repositories)
        if missing_repositories:
            raise ValueError(f"немає репозиторію для: {sorted(k.value for k in missing_repositories)}")
        missing_indexes = {kind for kind in DocumentKind if kind.is_indexed} - set(indexes)
        if missing_indexes:
            raise ValueError(f"немає індексу для: {sorted(k.value for k in missing_indexes)}")

        self._repositories = dict(repositories)
        self._indexes = dict(indexes)
        self._graph = graph
        self._metrics = metrics
        self._quality_log = quality_log
        self._validator = validator
        self._shard_keys = shard_keys
        self._classifier = classifier
        self._vocabulary = vocabulary
        #: Пригоди з активністю користувачів (блок K): повторна індексація
        #: такої пригоди замінює документ індексу без полів популярності,
        #: тож їх треба повернути синхронізацією активності
        self._activity_changes = activity_changes
        #: Об'єкти, чиї похідні лічильники треба перерахувати
        self._pending: dict[DocumentKind, set[str]] = {
            DocumentKind.AUTHOR: set(), DocumentKind.TAG: set(), DocumentKind.SETTING: set(),
        }
        self._last_refresh = 0.0
        #: Не раніше цього моменту починається наступний перерахунок
        self._next_refresh_at = 0.0
        #: Задача перерахунку: одна на процес, живе, поки є що перераховувати
        self._deferred: asyncio.Task | None = None
        #: Годинник винесено, щоб перевіряти паузу між перерахунками без очікування
        self._clock = time.monotonic
        #: Теги, наявність яких у довіднику вже перевірено
        self._known_tags: set[str] = set()
        self._reported_tags: set[str] = set()

    async def handle(self, batch: list[dict], source_name: str, relocate: bool = False) -> IngestReport:
        """Обробка пакета: групування за видом, валідація, трансформації,
        паралельний запис у сховище, індекс і граф.

        Запис виконується пакетами, а не поодинці: кількість звернень
        до сховища зменшується на два порядки. Збій сховища піднімається
        вище, тож пакет лишається непідтвердженим і надійде повторно.
        Виняток — недоступний розділ документного сховища: документи
        цього розділу повертаються в `report.deferred`, а решта пакета
        записується (п. 4.4). З `relocate` (адміністратор увімкнув
        перерозподіл) пригоди недоступної зони записуються в живі зони з
        позначкою домашньої і повертаються додому, щойно та відновиться;
        відкладаються лише ті, яких розмістити не вдалося.

        Тривалість етапів (підготовка, запис у кожне сховище, решта)
        потрапляє в рядок журналу пакета й у лічильники панелі (п. 4.8):
        за ними видно, яке сховище сповільнює запис.
        """
        started = time.perf_counter()
        timing = dict.fromkeys(self.TIMED_STAGES, 0.0)
        report = IngestReport(source_name=source_name, received=len(batch))
        prepare_started = time.perf_counter()
        groups = self._group_by_kind(batch)
        timing["prepare"] += time.perf_counter() - prepare_started
        for document in groups.pop(None, []):
            await self._reject(document, [f"kind: невідомий вид документа {document.get('kind')!r}"])
            report.rejected += 1
        if report.rejected:
            await self._metrics.inc("ingest.rejected.unknown", report.rejected)

        for kind, documents in groups.items():
            prepare_started = time.perf_counter()
            entities: list[Any] = []
            originals: dict[str, dict] = {}
            rejected = 0
            for document in documents:
                entity, reasons = self._prepare(kind, document)
                if reasons:
                    await self._reject(document, reasons)
                    rejected += 1
                else:
                    entities.append(entity)
                    originals[entity_id(kind, entity)] = document
            timing["prepare"] += time.perf_counter() - prepare_started
            report.rejected += rejected
            if rejected:
                await self._metrics.inc(f"ingest.rejected.{kind.value}", rejected)
            if not entities:
                continue
            saved, indexed, edges, deferred = await self._persist(kind, entities, timing)
            relocated: dict[str, str] = {}
            if deferred is not None and relocate and kind is DocumentKind.ADVENTURE:
                relocated, deferred, moved = await self._relocate(entities, deferred, timing)
                saved += moved
                report.relocated += len(relocated)
            report.saved += saved
            report.indexed += indexed
            report.graph_edges += edges
            await self._metrics.inc(f"ingest.saved.{kind.value}", saved)
            if kind is DocumentKind.ADVENTURE:
                await self._count_zones(entities, set(deferred.failed_keys) if deferred is not None else set(),
                                        relocated)
            if deferred is not None:
                keys = set(deferred.failed_keys)
                report.deferred.extend(originals[key] for key in deferred.failed_keys if key in originals)
                report.deferred_partitions = tuple(sorted(set(report.deferred_partitions) | set(deferred.partitions)))
                await self._metrics.inc(f"ingest.deferred.{kind.value}", len(keys))
                entities = [e for e in entities if entity_id(kind, e) not in keys]
            await self._after_write(kind, entities)

        for vocabulary, term in self._vocabulary.drain_unknown():
            await self._quality_log.unknown_term(vocabulary, term)
            report.unknown_terms.append(f"{vocabulary}:{term}")
        self._schedule_derived_refresh()

        report.duration_ms = round((time.perf_counter() - started) * 1000)
        report.stage_ms = {stage: round(seconds * 1000) for stage, seconds in timing.items()}
        report.stage_ms["other"] = max(0, report.duration_ms - report.stage_ms["prepare"] - report.stage_ms["write"])
        await self._metrics.observe_latency("ingest.batch", report.duration_ms)
        await self._metrics.inc_many({
            "ingest.batch.count": 1,
            "ingest.batch.docs": report.received,
            "ingest.batch.ms.total": report.duration_ms,
            **{f"ingest.batch.ms.{stage}": value for stage, value in report.stage_ms.items()},
        })
        stages = report.stage_ms
        log.info("пакет від %s: отримано %d, збережено %d, відхилено %d за %d мс "
                 "(підготовка %d мс, запис %d мс: mongo %d, es %d, neo4j %d; решта %d мс)%s%s",
                 source_name, report.received, report.saved, report.rejected, report.duration_ms,
                 stages["prepare"], stages["write"], stages["mongo"], stages["es"], stages["neo4j"], stages["other"],
                 f"; перерозподілено в живі зони {report.relocated}" if report.relocated else "",
                 f"; відкладено {len(report.deferred)} до відновлення {', '.join(report.deferred_partitions)}"
                 if report.deferred else "")
        if report.received and report.rejected / report.received > self.REJECTED_SHARE_WARNING:
            log.warning("пакет від %s: відхилено %d із %d (понад %d %%)",
                        source_name, report.rejected, report.received, round(self.REJECTED_SHARE_WARNING * 100))
        return report

    async def recount_derived(self, author_ids: set[str], tags: set[str], setting_ids: set[str]) -> None:
        """Негайний перерахунок похідних лічильників зазначених об'єктів —
        після видалення пригод (tools/purge), без очікування інтервалу."""
        pending = {DocumentKind.AUTHOR: set(author_ids), DocumentKind.TAG: set(tags),
                   DocumentKind.SETTING: set(setting_ids)}
        while any(pending.values()):
            batch = {kind: set(sorted(ids)[: self.DERIVED_REFRESH_LIMIT]) for kind, ids in pending.items()}
            for kind, ids in batch.items():
                pending[kind] -= ids
            await self._refresh_derived(batch)

    def _group_by_kind(self, batch: list[dict]) -> dict[DocumentKind | None, list[dict]]:
        groups: dict[DocumentKind | None, list[dict]] = {}
        for document in batch:
            try:
                kind: DocumentKind | None = DocumentKind(document.get("kind"))
            except ValueError:
                kind = None
            groups.setdefault(kind, []).append(document)
        return groups

    def _prepare(self, kind: DocumentKind, document: dict) -> tuple[Any, list[str]]:
        """Валідація, трансформації формату, обчислювані поля й інваріанти сутності."""
        reasons = self._validator.check(kind.value, document)
        if reasons:
            return None, reasons
        try:
            entity = self._derive(kind, build_entity(kind, self._transform(kind, document)))
        except (KeyError, ValueError) as error:
            return None, [str(error)]
        validate = getattr(entity, "validate", None)
        reasons = validate() if validate is not None else []
        if not reasons and not entity_id(kind, entity):
            reasons = ["ідентифікатор: відсутній"]
        return entity, reasons

    def _transform(self, kind: DocumentKind, document: dict) -> dict:
        """Приведення типів і похідні значення.

        Розбір складених рядків винесено в офлайн-підготовку CSV,
        тут лишаються детерміновані ключі, ключ розподілу, класифікація
        середовища монстра та нормалізація за словниками.
        """
        doc = {k: v for k, v in document.items() if k != "kind"}
        derived = set(as_list(doc.get("derived_fields")))
        now = datetime.now(timezone.utc).replace(microsecond=0)
        if kind is DocumentKind.TAG:
            doc["name"] = self._vocabulary.normalize("tag", doc.get("name"))
        elif kind is DocumentKind.CHARACTER:
            doc["char_class"] = self._vocabulary.normalize("class", doc.get("char_class"))
            doc["race"] = self._vocabulary.normalize("race", doc.get("race"))
        assign_natural_id(kind, doc)
        if kind is DocumentKind.ADVENTURE:
            tags = [self._vocabulary.normalize("tag", t) for t in as_list(doc.get("tags"))]
            doc["tags"] = list(dict.fromkeys(t for t in tags if t))
            if not doc.get("slug") and doc.get("title") and doc.get("adventure_id"):
                doc["slug"] = f"{slugify(str(doc['title']))}-{str(doc['adventure_id'])[:8]}".lstrip("-")
                derived.add("slug")
            if doc.get("adventure_id"):
                doc["shard_key"] = self._shard_keys.key_value(str(doc["adventure_id"]))
            doc.setdefault("created_at", now)
            doc["indexed_at"] = now
            derived.update({"is_free", "reviews_count"})
        doc["derived_fields"] = sorted(derived)
        return doc

    def _derive(self, kind: DocumentKind, entity: Any) -> Any:
        """Обчислювані поля, що потребують сутності: середовище й текст
        здібностей монстра, тривалість і ознака викиду зустрічі."""
        if kind is DocumentKind.MONSTER:
            if not entity.environment:
                entity.environment = self._classifier.classify(entity)
                entity.provenance.mark_derived("environment")
            if not entity.abilities_text:
                entity.abilities_text = entity.build_abilities_text() or None
                entity.provenance.mark_derived("abilities_text")
        elif kind is DocumentKind.ENCOUNTER:
            if entity.duration_seconds is None and entity.ended_at and entity.started_at:
                entity.duration_seconds = int((entity.ended_at - entity.started_at).total_seconds())
                entity.provenance.mark_derived("duration_seconds")
            entity.is_abandoned = entity.detect_abandoned()
            entity.provenance.mark_derived("is_abandoned")
        return entity

    async def _persist(
        self, kind: DocumentKind, entities: list[Any], timing: dict[str, float]
    ) -> tuple[int, int, int, PartialWrite | None]:
        """Паралельний запис у три сховища. Повертає (збережено, проіндексовано,
        ребер, частковий запис документного сховища або None).

        Помилка будь-якого сховища піднімається після завершення решти
        записів: пакет не підтверджується, а повторна доставка ідемпотентна.
        Частковий запис документного сховища — недоступні розділи — не
        помилка пакета: ключі документів цих розділів повертаються для
        відкладеного запису. Індекс і граф отримують увесь пакет: повторний
        запис відкладених документів у них ідемпотентний (п. 4.4).
        """

        async def timed(stage: str, operation: Any) -> Any:
            stage_started = time.perf_counter()
            try:
                return await operation
            finally:
                timing[stage] += time.perf_counter() - stage_started

        tasks = [timed("mongo", self._repositories[kind].add_many(entities))]
        if kind.is_indexed:
            tasks.append(timed("es", self._indexes[kind].index_many([index_document(kind, e) for e in entities])))
        graph_batch = [doc for doc in (graph_document(kind, e) for e in entities) if doc is not None]
        if graph_batch:
            tasks.append(timed("neo4j", self._graph.merge_nodes_and_edges(graph_batch)))
        write_started = time.perf_counter()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        timing["write"] += time.perf_counter() - write_started
        partial = results[0] if isinstance(results[0], PartialWrite) else None
        for result in results:
            if isinstance(result, BaseException) and result is not partial:
                raise result
        saved = partial.saved if partial is not None else results[0]
        indexed = results[1] if kind.is_indexed else 0
        edges = results[-1] if graph_batch else 0
        return saved, indexed, edges, partial

    async def _relocate(self, entities: list[Any], partial: PartialWrite,
                        timing: dict[str, float]) -> tuple[dict[str, str], PartialWrite | None, int]:
        """Пригоди недоступних зон — у живі зони (перерозподіл, п. 4.4). Повертає
        ключ → зона розміщення, частковий запис з тими, кого розмістити не
        вдалося (або None), і скільки записано. Збій самого перерозподілу лишає
        документи відкладеному запису — як без нього."""
        keys = set(partial.failed_keys)
        candidates = [e for e in entities if entity_id(DocumentKind.ADVENTURE, e) in keys]
        repository: AdventureRepository = self._repositories[DocumentKind.ADVENTURE]  # type: ignore[assignment]
        started = time.perf_counter()
        try:
            outcome = await repository.add_relocated(candidates)
        except Exception as error:  # noqa: BLE001 — документи підуть у відкладений запис
            log.warning("перерозподіл %d пригод не вдався — вони відкладаються: %s", len(candidates),
                        str(error) or type(error).__name__)
            return {}, partial, 0
        finally:
            timing["mongo"] += time.perf_counter() - started
        rest = [key for key in partial.failed_keys if key not in outcome.targets]
        if not rest:
            return outcome.targets, None, outcome.saved
        partitions = tuple(sorted(set(outcome.partitions) or set(partial.partitions)))
        remaining = PartialWrite(f"adventures: не розміщено {len(rest)} пригод недоступних зон {', '.join(partitions)}",
                                 partial.saved, rest, partitions)
        return outcome.targets, remaining, outcome.saved

    async def _count_zones(self, adventures: list[Any], deferred: set[str],
                           relocated: Mapping[str, str] | None = None) -> None:
        """Скільки пригод пакета записано й скільки відкладено в кожній зоні —
        лічильники ingest.zone.saved.<зона> і ingest.zone.deferred.<зона>.
        За ними «Кузня» показує, що живі шарди отримують свою частку запису,
        поки документи недоступної зони відкладаються (п. 4.4). Перерозподілена
        пригода рахується в ingest.zone.relocated.<домашня зона> і в записаних
        зони, куди її розміщено."""
        relocated = relocated or {}
        counts: dict[str, int] = {}

        def add(name: str) -> None:
            counts[name] = counts.get(name, 0) + 1

        for adventure in adventures:
            key = adventure.shard_key or self._shard_keys.key_value(adventure.adventure_id)
            zone = zone_partition(self._shard_keys.zone_of_key(key))
            target = relocated.get(adventure.adventure_id)
            if target is not None:
                add(f"ingest.zone.relocated.{zone}")
                add(f"ingest.zone.saved.{target}")
            else:
                add(f"ingest.zone.{'deferred' if adventure.adventure_id in deferred else 'saved'}.{zone}")
        if counts:
            await self._metrics.inc_many(counts)

    async def _after_write(self, kind: DocumentKind, entities: list[Any]) -> None:
        """Статистика заповненості полів, перевірка тегів за довідником і
        позначення об'єктів, чиї похідні лічильники змінилися."""
        if kind is DocumentKind.ADVENTURE:
            await self._count_filled(entities)
            await self._check_tags({tag for e in entities for tag in e.tags})
            await self._resync_popularity([e.adventure_id for e in entities])
            for adventure in entities:
                self._pending[DocumentKind.AUTHOR].update(adventure.author_ids)
                self._pending[DocumentKind.TAG].update(adventure.tags)
                if adventure.setting_id:
                    self._pending[DocumentKind.SETTING].add(adventure.setting_id)
        elif kind is DocumentKind.AUTHOR:
            self._pending[kind].update(e.author_id for e in entities)
        elif kind is DocumentKind.TAG:
            self._known_tags.update(e.name for e in entities)
            self._pending[kind].update(e.name for e in entities)
        elif kind is DocumentKind.SETTING:
            self._pending[kind].update(e.setting_id for e in entities)

    async def _resync_popularity(self, adventure_ids: list[str]) -> None:
        """Пригоди з активністю, щойно переіндексовані, — у чергу синхронізації
        популярності: індексація замінила документ індексу без цих полів."""
        if self._activity_changes is None or not adventure_ids:
            return
        try:
            known = await self._activity_changes.with_activity(adventure_ids)
            if known:
                await self._activity_changes.mark_changed(known)
        except Exception as error:  # noqa: BLE001 — популярність не варта повтору всього пакета
            log.warning("популярність %d пригод не позначено до синхронізації: %s", len(adventure_ids), error)

    async def _count_filled(self, adventures: list[Any]) -> None:
        """Лічильники ingest.filled.<поле>.<origin> і знаменник
        ingest.filled.adventures.<origin> (таблиця 4.14)."""
        totals: dict[str, int] = {}
        filled: dict[str, int] = {}
        for adventure in adventures:
            origin = adventure.provenance.origin.value
            totals[origin] = totals.get(origin, 0) + 1
            flat = index_document(DocumentKind.ADVENTURE, adventure)
            for name in LiveStatsDTO.FILL_FIELDS:
                value = flat.get(name)
                if value not in (None, "", []):
                    filled[f"{name}.{origin}"] = filled.get(f"{name}.{origin}", 0) + 1
        for origin, count in totals.items():
            await self._metrics.inc(f"ingest.filled.adventures.{origin}", count)
        for key, count in filled.items():
            await self._metrics.inc(f"ingest.filled.{key}", count)

    async def _check_tags(self, tags: set[str]) -> None:
        """Теги, не знайдені в довіднику за псевдонімами, — у журнал
        нерозпізнаних значень для подальшого доповнення (п. 2.11)."""
        unchecked = [t for t in tags if t not in self._known_tags and t not in self._reported_tags]
        if not unchecked:
            return
        try:
            found = await self._repositories[DocumentKind.TAG].get_many(
                [DocumentKind.TAG.natural_id(t) for t in unchecked])
        except StorageUnavailable as error:
            # Перевірка за довідником допоміжна: теги перевіряться з наступним пакетом
            log.warning("теги не перевірено за довідником — розділ недоступний: %s", error)
            return
        self._known_tags.update(tag.name for tag in found)
        for tag in unchecked:
            if tag in self._known_tags or self._vocabulary.is_canonical_tag(tag):
                self._known_tags.add(tag)
            else:
                self._reported_tags.add(tag)
                await self._quality_log.unknown_term("tag", tag)

    def _schedule_derived_refresh(self) -> None:
        """Перерахунок похідних лічильників іде окремою задачею: пакет його
        не чекає. Задача одна; поки вона чекає свого часу, нові об'єкти лише
        додаються до черги `_pending`, тож їх підхопить наступний прохід.

        Лічильники авторів, тегів і світів допускають відставання (таблиця 4.2),
        а перерахунок за 1,9 млн пригод — це десятки секунд читання. Усередині
        пакета він за кожним пакетом, що тривав довше за інтервал, знову ставав
        «на часі», і запис падав зі 500 пакетів за секунду до 500 за 35 с.
        """
        if not any(self._pending.values()):
            return
        if self._deferred is None or self._deferred.done():
            self._deferred = asyncio.create_task(self._refresh_loop())

    async def _refresh_loop(self) -> None:
        """Проходи перерахунку, доки є об'єкти в черзі: не частіше ніж раз на
        `DERIVED_REFRESH_SECONDS` і з паузою щонайменше `DERIVED_REFRESH_PAUSE_FACTOR`
        тривалостей попереднього проходу; за помилки — повтор через інтервал."""
        while any(self._pending.values()):
            wait = self._next_refresh_at - self._clock()
            if wait > 0:
                await asyncio.sleep(wait)
            batch = {kind: set(list(ids)[: self.DERIVED_REFRESH_LIMIT]) for kind, ids in self._pending.items()}
            for kind, ids in batch.items():
                self._pending[kind] -= ids
            started = self._clock()
            self._last_refresh = started
            try:
                await self._refresh_derived(batch)
            except Exception as error:  # noqa: BLE001 — лічильники не першоджерело (таблиця 4.9)
                log.warning("похідні лічильники не перераховано, повтор за %d с: %s",
                            self.DERIVED_REFRESH_SECONDS, error)
                for kind, ids in batch.items():
                    self._pending[kind] |= ids
                self._next_refresh_at = self._clock() + self.DERIVED_REFRESH_SECONDS
                continue
            except BaseException:
                # Зупинка процесу: об'єкти лишаються в черзі для наступного запуску
                for kind, ids in batch.items():
                    self._pending[kind] |= ids
                raise
            finished = self._clock()
            took = finished - started
            self._next_refresh_at = max(started + self.DERIVED_REFRESH_SECONDS,
                                        finished + took * self.DERIVED_REFRESH_PAUSE_FACTOR)
            left = sum(len(ids) for ids in self._pending.values())
            (log.info if took >= 1 else log.debug)(
                "похідні лічильники: перераховано авторів %d, тегів %d, світів %d за %d мс; "
                "у черзі ще %d, наступний прохід не раніше ніж за %d с",
                len(batch[DocumentKind.AUTHOR]), len(batch[DocumentKind.TAG]), len(batch[DocumentKind.SETTING]),
                round(took * 1000), left, max(0, round(self._next_refresh_at - finished)))

    async def settle_derived(self, timeout: float | None = None) -> None:
        """Дочекатися, поки черга похідних лічильників спорожніє: для тестів,
        зупинки процесу й інструментів, що читають лічильники одразу після запису."""

        async def drained() -> None:
            while True:
                self._schedule_derived_refresh()
                task = self._deferred
                if task is None or task.done():
                    return
                await asyncio.wait({task})

        await asyncio.wait_for(drained(), timeout)

    async def _refresh_derived(self, batch: dict[DocumentKind, set[str]]) -> None:
        """Похідні лічильники (таблиця 2.14) перераховуються за роботами,
        а не накопичуються, тож повторна доставка пакета їх не спотворює."""
        adventures = self._repositories[DocumentKind.ADVENTURE]
        if not isinstance(adventures, AdventureRepository):
            return
        if batch[DocumentKind.AUTHOR]:
            ids = sorted(batch[DocumentKind.AUTHOR])
            stats = await adventures.author_stats(ids)
            authors = await self._repositories[DocumentKind.AUTHOR].get_many(ids)
            for author in authors:
                values = stats.get(author.author_id, {})
                author.adventures_count = values.get("adventures_count", 0)
                author.avg_rating = values.get("avg_rating")
                author.first_published_year = values.get("first_published_year")
                author.co_author_ids = values.get("co_author_ids", [])
                for name in ("adventures_count", "avg_rating", "first_published_year", "co_author_ids"):
                    author.provenance.mark_derived(name)
            if authors:
                await self._repositories[DocumentKind.AUTHOR].add_many(authors)
        for kind, filter_of, key_of in (
            (DocumentKind.TAG, lambda v: AdventureFilters(tags=(v,)), DocumentKind.TAG.natural_id),
            (DocumentKind.SETTING, lambda v: AdventureFilters(setting_id=v), lambda v: v),
        ):
            values = sorted(batch[kind])
            if not values:
                continue
            gate = asyncio.Semaphore(self.DERIVED_COUNT_CONCURRENCY)

            async def count(value: str, filter_of=filter_of) -> int:
                async with gate:
                    return await adventures.count(filter_of(value))

            counts = await asyncio.gather(*(count(v) for v in values))
            by_key = {key_of(v): count for v, count in zip(values, counts)}
            entities = await self._repositories[kind].get_many(list(by_key))
            for entity in entities:
                entity.adventures_count = by_key[entity_id(kind, entity)]
                entity.provenance.mark_derived("adventures_count")
            if entities:
                await self._repositories[kind].add_many(entities)

    async def _reject(self, document: dict, reasons: list[str]) -> None:
        """Журнал браку через порт якості даних."""
        await self._quality_log.rejected(document, reasons)

