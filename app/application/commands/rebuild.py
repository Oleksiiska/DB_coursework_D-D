"""Перебудова проекцій з першоджерела (відновлення, етап 21)."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from typing import Any

from app.application.commands.documents import graph_document, index_document
from app.application.dto import RebuildReportDTO, RebuildRequestDTO, RebuildStepDTO
from app.domain.ports import CrudRepository, DocumentEraser, GraphRepository, SearchIndex
from app.domain.values import DocumentKind, PurgeCriteria

log = logging.getLogger("rebuild")


class RebuildProjectionsHandler:
    """Реалізує порт `RebuildProjectionsUseCase`.

    Документне сховище — першоджерело (таблиця 4.9); пошуковий індекс і граф —
    проекції, які шлях запису будує з тих самих сутностей. Якщо том індексу чи
    графа втрачено або пошкоджено, їх не відновлюють з резервної копії, а
    будують заново: документи читаються пакетами за зростанням ключа й
    проходять ті самі перетворення `index_document` і `graph_document`, що й
    під час запису. Запис у проекції ідемпотентний (версія документа в індексі,
    MERGE у графі), тож перебудову можна переривати й повторювати, у тому числі
    поверх частково збереженої проекції, а нові документи тим часом пишуться
    звичайним шляхом.
    """

    LOG_EVERY = 20

    def __init__(self, repositories: Mapping[DocumentKind, CrudRepository[Any]],
                 scanners: Mapping[DocumentKind, DocumentEraser], indexes: Mapping[DocumentKind, SearchIndex],
                 graph: GraphRepository) -> None:
        self._repositories = repositories
        self._scanners = scanners
        self._indexes = indexes
        self._graph = graph

    def kinds(self) -> list[DocumentKind]:
        """Види, що мають проекції: індекс (is_indexed) або вузли графа."""
        return [kind for kind in DocumentKind if kind in self._repositories and kind in self._scanners]

    async def handle(self, request: RebuildRequestDTO) -> RebuildReportDTO:
        request.validate()
        kinds = [DocumentKind(k) for k in request.kinds] if request.kinds else self.kinds()
        report = RebuildReportDTO(targets=list(request.targets))
        for kind in kinds:
            step = RebuildStepDTO(kind=kind.value)
            started = time.perf_counter()
            try:
                await self._rebuild(kind, request, step)
            except Exception as error:  # noqa: BLE001 — решта видів перебудовується далі
                step.error = f"{type(error).__name__}: {error}"
                log.error("перебудова %s зупинилася після %d документів: %s", kind.value, step.documents, error)
            step.elapsed_ms = int((time.perf_counter() - started) * 1000)
            report.steps.append(step)
            log.info("перебудова %s: документів %d, в індексі %d, у графі %d, %.1f с", kind.value, step.documents,
                     step.indexed, step.graph_items, step.elapsed_ms / 1000)
        return report

    async def _rebuild(self, kind: DocumentKind, request: RebuildRequestDTO, step: RebuildStepDTO) -> None:
        to_index = "index" in request.targets and kind.is_indexed and kind in self._indexes
        to_graph = "graph" in request.targets
        if not to_index and not to_graph:
            return
        repository, batches = self._repositories[kind], 0
        async for documents in self._scanners[kind].key_batches(PurgeCriteria(kinds=(kind,)), request.batch_size):
            entities = await repository.get_many([str(document["_id"]) for document in documents])
            step.documents += len(entities)
            if to_index and entities:
                step.indexed += await self._indexes[kind].index_many([index_document(kind, e) for e in entities])
            if to_graph:
                graph_batch = [doc for doc in (graph_document(kind, e) for e in entities) if doc is not None]
                if graph_batch:
                    step.graph_items += await self._graph.merge_nodes_and_edges(graph_batch)
            batches += 1
            if batches % self.LOG_EVERY == 0:
                log.info("перебудова %s: %d документів", kind.value, step.documents)
