"""Відкладені частини, коли їх забагато: дії адміністратора (п. 4.4).

Документи недоступної зони шарда чекають у Redis окремими частинами, а
джерела пишуть далі в решту зон. Якщо шард довго не повертається, частин
стає більше за межу (DEFERRED_LIMIT_FACTOR × межа черги): джерела стають на
паузу (зворотний тиск), «Кузня» й «Система» сповіщають адміністратора, а
він обирає, що робити з накопиченим.
"""

from __future__ import annotations

import json
import logging
from typing import AsyncIterator

from app.application.access import require
from app.application.commands.documents import assign_natural_id
from app.application.dto import DeferredActionDTO, DeferredFileDTO, DeferredStateDTO, PrincipalDTO
from app.domain.entities import Adventure
from app.domain.errors import Conflict, EntityNotFound, PartialRead, StorageUnavailable, ValidationError
from app.domain.ports import CrudRepository, DeferredArchive, DeferredQueue, DeferredSpool, GraphEraser, IndexEraser
from app.domain.values import DeferredPart, DocumentKind, Permission, SpoolFile

log = logging.getLogger("ingest")


class ManageDeferredHandler:
    """Реалізує порт `ManageDeferredUseCase`.

    * **Вивантажити на диск** (право configure) — частини переносяться з
      Redis у файл JSON Lines на диску хоста: пам'ять Redis звільняється,
      зворотний тиск спадає, і джерела знову пишуть у доступні зони.
      Документи недоступної зони нікуди не зникають — вони у файлі.
      Спершу файл записується повністю (fsync), і лише потім частини
      вилучаються з Redis: збій посередині лишає дані в обох місцях, а не в
      жодному; повторний запис документа ідемпотентний (версії, п. 4.4).
    * **Повернути з диска** (configure) — частини файла знову стають
      відкладеними з готовністю «зараз»: процес запису поверне їх у чергу,
      щойно розділи доступні, і не швидше, ніж у черзі є місце.
    * **Очистити** (право видаляти дані) — частини видаляються: у MongoDB ці
      документи вже не потраплять. Шлях запису пише в індекс і граф увесь
      пакет (п. 4.4), тож пригоди очищених частин там уже є; їхні ключі
      чекають, доки розділ знову стане доступним, і тоді
      `CleanDiscardedHandler` прибирає записи, яких немає в першоджерелі.

    «Перерозподілити між живими шардами» MongoDB не дає: діапазон зони
    переходить на інший шард лише перенесенням фрагментів, а переносить їх
    сам шард-донор — поки він недоступний, перенесення неможливе. Від втрати
    шарда захищає набір реплік (scripts\\replicas.ps1 on), а не перерозподіл.
    """

    TOPIC = "documents"
    #: Скільки частин переглядати для зведення за розділами
    STATE_PARTS_LIMIT = 10_000

    def __init__(self, archive: DeferredArchive, queue: DeferredQueue, spool: DeferredSpool, limit: int) -> None:
        self._archive = archive
        self._queue = queue
        self._spool = spool
        self._limit = limit

    async def state(self, actor: PrincipalDTO | None) -> DeferredStateDTO:
        require(actor, Permission.CONFIGURE)
        return await self._state()

    async def dump(self, actor: PrincipalDTO | None) -> DeferredActionDTO:
        actor = require(actor, Permission.CONFIGURE)
        taken: list[str] = []

        async def parts() -> AsyncIterator[list[DeferredPart]]:
            async for chunk in self._archive.deferred_parts(self.TOPIC):
                taken.extend(part.entry_id for part in chunk)
                yield chunk

        saved = await self._disk(self._spool.save(parts()))
        if saved is None:
            raise Conflict("відкладених частин немає — вивантажувати нічого")
        removed = set(await self._archive.remove_deferred(self.TOPIC, taken))
        missed = [entry_id for entry_id in taken if entry_id not in removed]
        if missed:  # їх тим часом повернув у чергу процес запису: у файлі вони зайві
            saved = await self._disk(self._spool.drop_parts(saved.name, missed))
            if not saved.parts:
                await self._disk(self._spool.archive(saved.name))
        log.warning("відкладене вивантажено на диск адміністратором %s: %s у %s — частин %d, документів %d%s",
                    actor.login, saved.name, self._spool.location, saved.parts, saved.documents,
                    f"; {len(missed)} частин тим часом повернулися в чергу" if missed else "")
        return DeferredActionDTO(action="dump", parts=saved.parts, documents=saved.documents, file=saved.name,
                                 skipped=len(missed), state=await self._state())

    async def restore(self, name: str, actor: PrincipalDTO | None) -> DeferredActionDTO:
        actor = require(actor, Permission.CONFIGURE)
        if name not in {file.name for file in await self._disk(self._spool.files())}:
            raise EntityNotFound("deferred_file", name)
        added = skipped = documents = 0
        try:
            async for chunk in self._spool.load(name):
                count = await self._archive.restore_deferred(self.TOPIC, chunk)
                added += count
                skipped += len(chunk) - count
                documents += sum(part.documents for part in chunk)
        except ValueError as error:
            raise ValidationError("deferred_file", [str(error)]) from error
        except OSError as error:
            raise StorageUnavailable(f"файл {name} не прочитано: {error}") from error
        await self._disk(self._spool.archive(name))
        log.warning("відкладене повернуто з диска адміністратором %s: %s — частин %d, документів %d%s",
                    actor.login, name, added, documents, f"; {skipped} частин уже чекали" if skipped else "")
        return DeferredActionDTO(action="restore", parts=added, documents=documents, file=name, skipped=skipped,
                                 state=await self._state())

    async def clear(self, actor: PrincipalDTO | None) -> DeferredActionDTO:
        actor = require(actor, Permission.DELETE_DATA)
        parts = documents = skipped = keys = 0
        async for chunk in self._archive.deferred_parts(self.TOPIC):
            # ключі — до вилучення: збій між кроками лишає частини, а не втрачає ключі
            keys += await self._archive.discard_keys(
                self.TOPIC, [key for part in chunk for key in adventure_keys(part.payload)])
            removed = set(await self._archive.remove_deferred(self.TOPIC, [part.entry_id for part in chunk]))
            parts += len(removed)
            skipped += len(chunk) - len(removed)
            documents += sum(part.documents for part in chunk if part.entry_id in removed)
        if not parts and not skipped:
            raise Conflict("відкладених частин немає — очищати нічого")
        log.warning("відкладене очищено адміністратором %s: частин %d, документів %d — у MongoDB їх не буде; "
                    "записи %d пригод в індексі й графі приберуться, щойно їхні зони стануть доступні",
                    actor.login, parts, documents, keys)
        return DeferredActionDTO(action="clear", parts=parts, documents=documents, skipped=skipped,
                                 discarded_keys=keys, state=await self._state())

    async def _state(self) -> DeferredStateDTO:
        parts, documents = await self._queue.deferred_depth(self.TOPIC)
        rows: dict[str, dict] = {}
        for entry in await self._queue.deferred(self.TOPIC, limit=self.STATE_PARTS_LIMIT):
            for partition in entry.get("partitions") or ():
                row = rows.setdefault(partition, {"partition": partition, "parts": 0, "documents": 0, "oldest": None})
                row["parts"] += 1
                row["documents"] += int(entry.get("documents", 0))
                at = entry.get("deferred_at")
                if at and (row["oldest"] is None or at < row["oldest"]):
                    row["oldest"] = at
        files: list[SpoolFile] = []
        error = None
        try:
            files = await self._spool.files()
        except OSError as failure:
            error = f"тека {self._spool.location} недоступна: {failure}"
            log.warning("відкладене: %s", error)
        return DeferredStateDTO(
            parts=parts, documents=documents, limit=self._limit, overflow=parts > self._limit,
            partitions=sorted(rows.values(), key=lambda row: row["partition"]),
            files=[DeferredFileDTO(name=f.name, parts=f.parts, documents=f.documents, size_bytes=f.size_bytes,
                                   created_at=f.created_at, partitions=list(f.partitions)) for f in files],
            spool=self._spool.location, spool_error=error,
            discarded_pending=await self._archive.discarded_count(self.TOPIC),
        )

    async def _disk(self, operation):
        """Збій диска (немає місця, немає доступу до теки) — стан середовища,
        як недоступне сховище: відповідь 503 з поясненням, а не 500."""
        try:
            return await operation
        except OSError as error:
            raise StorageUnavailable(f"тека вивантаження {self._spool.location}: {error}") from error


class CleanDiscardedHandler:
    """Реалізує порт `CleanDiscardedUseCase` — прибирання проекцій очищених пригод.

    Пригода з очищеної частини вже є в пошуковому індексі й графі, але
    ніколи не потрапить у документне сховище — першоджерело. Перевірити, чи
    її справді там немає, можна лише тоді, коли її розділ знову доступний,
    тож процес запису раз на такт передає сюди порцію ключів: ключ, якого
    немає в сховищі, видаляється з індексу й графа; ключ, що там є (пригода
    існувала раніше або її записали знову), лишається; ключ розділу, що й
    досі недоступний, чекає наступного такту.
    """

    TOPIC = "documents"
    BATCH = 500

    def __init__(self, archive: DeferredArchive, repository: CrudRepository[Adventure], index: IndexEraser,
                 graph: GraphEraser) -> None:
        self._archive = archive
        self._repository = repository
        self._index = index
        self._graph = graph

    async def handle(self, limit: int = BATCH) -> int:
        """Скільки ключів перевірено в цьому такті (0 — нічого не чекає або
        все чекає недоступних розділів)."""
        keys = await self._archive.discarded_keys(self.TOPIC, limit)
        if not keys:
            return 0
        unavailable: set[str] = set()
        try:
            found = await self._repository.get_many(keys)
        except PartialRead as partial:
            found = partial.found
            unavailable = set(partial.missing_keys)
        present = {adventure.adventure_id for adventure in found}
        checked = [key for key in keys if key not in unavailable]
        absent = [key for key in checked if key not in present]
        if absent:
            await self._index.delete_many(absent)
            await self._graph.delete_nodes(DocumentKind.ADVENTURE, absent)
        await self._archive.forget_discarded(self.TOPIC, checked)
        if checked:
            log.info("очищене відкладене: перевірено %d пригод, з індексу й графа прибрано %d; "
                     "чекають недоступних зон %d", len(checked), len(absent), len(unavailable))
        return len(checked)


def adventure_keys(payload: str) -> list[str]:
    """Ключі пригод частини — ті самі, що дасть їм шлях запису: власний
    adventure_id або детермінований з itch_id (assign_natural_id)."""
    try:
        documents = json.loads(payload)
    except ValueError:
        return []
    keys = []
    for document in documents if isinstance(documents, list) else ():
        if not isinstance(document, dict) or document.get("kind") != DocumentKind.ADVENTURE.value:
            continue
        copy = dict(document)
        assign_natural_id(DocumentKind.ADVENTURE, copy)
        if copy.get("adventure_id"):
            keys.append(str(copy["adventure_id"]))
    return keys
