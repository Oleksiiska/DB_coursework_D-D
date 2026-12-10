"""Звірка трьох сховищ за ключами (демонстрація відмови шарда, етап F)."""

from __future__ import annotations

import logging
from typing import Mapping

from app.application.dto import ReconcileReportDTO, ReconcileRequestDTO
from app.domain.errors import PartialRead
from app.domain.ports import CrudRepository, GraphPresence, IndexPresence
from app.domain.values import DocumentKind

log = logging.getLogger("failover")


class ReconcileDocumentsHandler:
    """Реалізує порт `ReconcileDocumentsUseCase`.

    Для кожного ключа перевіряє, що документ є в документному сховищі, у
    пошуковому індексі (для видів, що індексуються) і в графі. Ключі розділу,
    недоступного саме під час звірки, позначаються окремо: це не втрата, а
    привід повторити звірку після відновлення.
    """

    CHUNK = 1000

    def __init__(self, repositories: Mapping[DocumentKind, CrudRepository],
                 indexes: Mapping[DocumentKind, IndexPresence], graph: GraphPresence) -> None:
        self._repositories = dict(repositories)
        self._indexes = dict(indexes)
        self._graph = graph

    async def handle(self, request: ReconcileRequestDTO) -> ReconcileReportDTO:
        kind = DocumentKind(request.kind)
        report = ReconcileReportDTO(kind=kind.value)
        ids = sorted(dict.fromkeys(request.ids))
        for start in range(0, len(ids), self.CHUNK):
            chunk = ids[start:start + self.CHUNK]
            report.checked += len(chunk)
            try:
                entities = await self._repositories[kind].get_many(chunk)
            except PartialRead as partial:
                entities = partial.found
                report.unavailable.extend(partial.missing_keys)
                report.unavailable_partitions = sorted(set(report.unavailable_partitions) | set(partial.partitions))
            stored = {getattr(e, f"{kind.value}_id") for e in entities}
            report.missing_documents.extend(i for i in chunk if i not in stored and i not in report.unavailable)
            if kind.is_indexed and kind in self._indexes:
                present = await self._indexes[kind].existing(chunk)
                report.missing_index.extend(i for i in chunk if i not in present)
            present = await self._graph.existing_nodes(kind, chunk)
            report.missing_graph.extend(i for i in chunk if i not in present)
        log.info("звірка %s: перевірено %d, бракує — сховище %d, індекс %d, граф %d; недоступно %d",
                 kind.value, report.checked, len(report.missing_documents), len(report.missing_index),
                 len(report.missing_graph), len(report.unavailable))
        return report
