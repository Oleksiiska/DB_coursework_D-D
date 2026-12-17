"""Сценарій видалення даних з усіх сховищ (консольний засіб tools/purge)."""

from __future__ import annotations

import dataclasses
import logging
import time
from typing import Awaitable, Callable, Mapping

from app.application.dto import PurgeReportDTO, PurgeRequestDTO
from app.domain.ports import (
    ActivityRepository,
    CacheEraser,
    DocumentEraser,
    EventPublisher,
    GraphEraser,
    IndexEraser,
    LikeRepository,
)
from app.domain.services import ShardKeyService
from app.domain.values import DocumentKind

log = logging.getLogger("purge")

#: Перерахунок похідних лічильників авторів, тегів і світів (IngestDocumentHandler.recount_derived)
Recount = Callable[[set[str], set[str], set[str]], Awaitable[None]]


class PurgeDocumentsHandler:
    """Реалізує порт `PurgeDocumentsUseCase`.

    Без підтвердження сценарій лише рахує, скільки документів підпадає під
    умови. Часткове видалення йде пакетами за зростанням ключа: спершу
    документи пакета видаляються з пошукового індексу й графа, потім із
    документного сховища. Якщо видалення перерветься, документ лишиться в
    основному сховищі, і повторний запуск його знайде; зворотний порядок
    лишав би в індексі й графі записи, яких уже ніщо не знайде.

    Після видалення пригод перераховуються похідні лічильники їхніх авторів,
    тегів і світів (таблиця 2.14) і зникають ребра співавторства без
    спільної пригоди. Разом із пригодою видаляються її активність і лайки
    (блок K); облікові записи користувачів не видаляються ніколи. Кеш видач,
    карток, рекомендацій і статистики очищається: інакше видача ще до 60 с
    показувала б видалене.
    """

    TOPIC = "documents"
    CACHE_PREFIXES = ("search:", "card:", "rec:", "stats:", "analytics:")
    DEFERRED_PREFIX = "queue:documents:deferred"
    #: Ключі очищених відкладених пригод, що чекають прибирання проекцій: після
    #: повного видалення прибирати нічого
    DISCARDED_PREFIX = "queue:documents:discarded"
    #: Буфер і множини змін активності (блок K) — лише при повному видаленні
    ACTIVITY_PREFIX = "activity:"
    #: Поля, без яких не обійтися після видалення пакета: зв'язки пригод —
    #: для перерахунку, назва тегу — ключ вузла графа, монстр участі — ребро графа
    FIELDS: dict[DocumentKind, tuple[str, ...]] = {
        DocumentKind.ADVENTURE: ("author_ids", "tags", "setting_id"),
        DocumentKind.TAG: ("name",),
        DocumentKind.PARTICIPATION: ("encounter_id", "monster_id", "instance_label"),
    }

    def __init__(
        self,
        erasers: Mapping[DocumentKind, DocumentEraser],
        indexes: Mapping[DocumentKind, IndexEraser],
        graph: GraphEraser,
        cache: CacheEraser,
        publisher: EventPublisher,
        shard_keys: ShardKeyService,
        recount: Recount | None = None,
        activity: ActivityRepository | None = None,
        likes: LikeRepository | None = None,
    ) -> None:
        missing = set(DocumentKind) - set(erasers)
        if missing:
            raise ValueError(f"немає сховища для видалення: {sorted(k.value for k in missing)}")
        self._erasers = dict(erasers)
        self._indexes = dict(indexes)
        self._graph = graph
        self._cache = cache
        self._publisher = publisher
        self._keys = shard_keys
        self._recount = recount
        self._activity = activity
        self._likes = likes

    async def handle(self, request: PurgeRequestDTO) -> PurgeReportDTO:
        request.validate(self._keys.shard_count)
        criteria = request.criteria
        if criteria.zone is not None:
            criteria = dataclasses.replace(criteria, zone_bounds=self._keys.zones()[criteria.zone - 1])
        kinds = list(DocumentKind) if criteria.everything else list(criteria.kinds)
        report = PurgeReportDTO(description=criteria.describe(), executed=request.execute)
        report.queue_depth = await self._publisher.queue_depth(self.TOPIC)
        for kind in kinds:
            report.matched[kind.value] = await self._erasers[kind].count_matching(criteria)
        if not request.execute:
            return report

        started = time.perf_counter()
        log.warning("видалення: %s — документів у сховищі %d", report.description, sum(report.matched.values()))
        if criteria.everything:
            await self._purge_everything(report)
        else:
            for kind in kinds:
                await self._purge_kind(kind, criteria, request.batch_size, report)
        for prefix in self.CACHE_PREFIXES:
            report.cache_deleted += await self._cache.delete_prefix(prefix)
        for kind in kinds:
            report.remaining[kind.value] = await self._erasers[kind].count_matching(criteria)
        report.elapsed_seconds = round(time.perf_counter() - started, 1)
        log.warning("видалення завершено за %.1f с: %s; індекс %d, граф %d, кеш %d, активність %d, лайки %d, "
                    "лишилося %s", report.elapsed_seconds, report.deleted, report.index_deleted, report.graph_deleted,
                    report.cache_deleted, report.activity_deleted, report.likes_deleted, report.remaining)
        return report

    async def _purge_kind(self, kind: DocumentKind, criteria, batch_size: int, report: PurgeReportDTO) -> None:
        eraser = self._erasers[kind]
        authors: set[str] = set()
        tags: set[str] = set()
        settings: set[str] = set()
        deleted = 0
        async for documents in eraser.key_batches(criteria, batch_size, self.FIELDS.get(kind, ())):
            keys = [str(d["_id"]) for d in documents]
            if kind.is_indexed and kind in self._indexes:
                report.index_deleted += await self._indexes[kind].delete_many(keys)
            if kind is DocumentKind.PARTICIPATION:
                report.graph_deleted += await self._graph.remove_participations(documents)
            else:
                graph_keys = [str(d.get("name")) for d in documents if d.get("name")] if kind is DocumentKind.TAG else keys
                report.graph_deleted += await self._graph.delete_nodes(kind, graph_keys)
            deleted += await eraser.delete_keys(keys)
            if kind is DocumentKind.ADVENTURE:
                if self._activity is not None:
                    report.activity_deleted += await self._activity.delete_for(keys)
                if self._likes is not None:
                    report.likes_deleted += await self._likes.delete_for(keys)
                for document in documents:
                    authors.update(document.get("author_ids") or [])
                    tags.update(document.get("tags") or [])
                    if document.get("setting_id"):
                        settings.add(document["setting_id"])
            log.info("видалення %s: пакет %d, усього %d", kind.value, len(keys), deleted)
        report.deleted[kind.value] = deleted
        if kind is DocumentKind.ADVENTURE and deleted:
            report.graph_deleted += await self._graph.prune_co_authors(sorted(authors))
            if self._recount is not None:
                await self._recount(authors, tags, settings)
                report.recounted = {"authors": len(authors), "tags": len(tags), "settings": len(settings)}

    async def _purge_everything(self, report: PurgeReportDTO) -> None:
        for kind, index in self._indexes.items():
            report.index_deleted += await index.delete_all()
        report.graph_deleted += await self._graph.delete_all()
        for kind in DocumentKind:
            report.deleted[kind.value] = await self._erasers[kind].delete_all()
            log.info("видалення %s: %d", kind.value, report.deleted[kind.value])
        if self._activity is not None:
            report.activity_deleted = await self._activity.delete_all()
        if self._likes is not None:
            report.likes_deleted = await self._likes.delete_all()
        report.cache_deleted += await self._cache.delete_prefix(self.ACTIVITY_PREFIX)
        report.deferred_deleted = await self._cache.delete_prefix(self.DEFERRED_PREFIX)
        await self._cache.delete_prefix(self.DISCARDED_PREFIX)
