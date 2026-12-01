"""Сценарії сервісного вікна «Журнал» — пошук і стан рівнів (п. 4.10)."""

from __future__ import annotations

from app.application.dto import LOG_SUBSYSTEMS, LogLevelsDTO, LogPageDTO, LogQueryDTO, LogRecordDTO, LogTailDTO
from app.domain.ports import LogJournal
from app.domain.values import LogFilter, LogRecord


class SearchLogsHandler:
    """Реалізує порт `SearchLogsUseCase`.

    Журнал читається від новіших записів до старіших частинами по 1000 і
    фільтрується тут, у сценарії: так умови пошуку однакові для пошуку в
    історії й для потоку в реальному часі (`LogFilter`). Перегляд обмежено
    100 000 записами — повним обсягом потоку; `next_before` дає наступну
    сторінку.
    """

    CHUNK = 1000
    SCAN_LIMIT = 100_000

    def __init__(self, journal: LogJournal) -> None:
        self._journal = journal

    async def handle(self, query: LogQueryDTO) -> LogPageDTO:
        query.validate()
        condition = log_filter(query)
        page = LogPageDTO()
        cursor = query.before
        while len(page.items) < query.limit and page.scanned < self.SCAN_LIMIT:
            records = await self._journal.read_backward(cursor, self.CHUNK)
            if not records:
                page.exhausted = True
                break
            for record in records:
                if query.since is not None and record.time < query.since:
                    page.exhausted = True
                    break
                page.scanned += 1
                cursor = record.record_id
                if condition.matches(record):
                    page.items.append(record_dto(record))
                    if len(page.items) >= query.limit:
                        break
            if page.exhausted:
                break
        page.next_before = None if page.exhausted else cursor
        return page


class TailLogsHandler:
    """Реалізує порт `TailLogsUseCase`: чекає нових записів до секунди й
    повертає ті, що підходять під умови, разом із новим курсором."""

    BATCH = 500
    BLOCK_MS = 1000

    def __init__(self, journal: LogJournal) -> None:
        self._journal = journal

    async def handle(self, query: LogQueryDTO, cursor: str | None) -> LogTailDTO:
        query.validate()
        if cursor in (None, "", "$"):
            latest = await self._journal.read_backward(None, 1)
            return LogTailDTO(cursor=latest[0].record_id if latest else "0-0")
        records = await self._journal.read_forward(cursor, self.BATCH, self.BLOCK_MS)
        condition = log_filter(query)
        return LogTailDTO(items=[record_dto(r) for r in records if condition.matches(r)],
                          cursor=records[-1].record_id if records else cursor)


class GetLogLevelsHandler:
    """Реалізує порт `GetLogLevelsUseCase`: перелік підсистем, перевизначені
    рівні та процеси з рівнями, які вони вже застосували."""

    def __init__(self, journal: LogJournal) -> None:
        self._journal = journal

    async def handle(self) -> LogLevelsDTO:
        return LogLevelsDTO(
            subsystems=list(LOG_SUBSYSTEMS),
            overrides=await self._journal.levels(),
            processes=await self._journal.processes(),
        )


def log_filter(query: LogQueryDTO) -> LogFilter:
    """Умови запиту як доменний фільтр; порожні рядки — без умови."""
    return LogFilter(
        min_level=str(query.level).upper(),
        logger=(query.logger or "").strip() or None,
        process=(query.process or "").strip() or None,
        text=(query.text or "").strip() or None,
    )


def record_dto(record: LogRecord) -> LogRecordDTO:
    return LogRecordDTO(id=record.record_id, time=record.time, level=record.level, logger=record.logger,
                        process=record.process, message=record.message)
