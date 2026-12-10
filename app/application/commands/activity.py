"""Сценарії дій користувачів над пригодою (блок K): лайк, відгук, завантаження,
фонова синхронізація активності, видалення даних адміністратором."""

from __future__ import annotations

import dataclasses
import logging
from datetime import datetime, timezone

from app.application.access import require
from app.application.dto import (
    ActivityDTO,
    ActivitySyncReportDTO,
    DownloadDTO,
    PrincipalDTO,
    PurgeReportDTO,
    PurgeRequestDTO,
    ReviewRequestDTO,
)
from app.application.ports import GetAdventureActivityUseCase, PurgeDocumentsUseCase
from app.domain.entities import Like, UserReview
from app.domain.errors import Conflict, EntityNotFound, ValidationError
from app.domain.ports import (
    ActivityBuffer,
    ActivityRepository,
    AdventureRepository,
    LikeRepository,
    MetricsSink,
    PopularityIndex,
)
from app.domain.values import ActivityDelta, DocumentKind, Permission, PurgeCriteria

log = logging.getLogger("activity")


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def _ensure_adventure(adventures: AdventureRepository, adventure_id: str):
    adventure = await adventures.get(adventure_id)
    if adventure is None:
        raise EntityNotFound("adventure", adventure_id)
    return adventure


class LikeAdventureHandler:
    """Реалізує порт `LikeAdventureUseCase`.

    Порядок: вставка лайка (ключ «користувач:пригода» — другий лайк того
    самого користувача не вставиться), і лише якщо вставлено — атомарний
    $inc лічильника. Між двома кроками можливий збій процесу, тож пригода
    позначається зміненою до й після: фонова синхронізація звіряє лічильник
    з кількістю лайків, і він сходиться до точного значення (п. 4.4).
    """

    def __init__(self, adventures: AdventureRepository, likes: LikeRepository, activity: ActivityRepository,
                 changes: ActivityBuffer, view: GetAdventureActivityUseCase, metrics: MetricsSink) -> None:
        self._adventures = adventures
        self._likes = likes
        self._activity = activity
        self._changes = changes
        self._view = view
        self._metrics = metrics

    async def like(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        actor = require(actor, Permission.LIKE)
        await _ensure_adventure(self._adventures, adventure_id)
        await self._changes.mark_changed([adventure_id])
        if await self._likes.add(Like(user_id=actor.user_id, adventure_id=adventure_id, created_at=_now())):
            await self._activity.add_counts({adventure_id: ActivityDelta(likes=1)})
            await self._changes.mark_changed([adventure_id])
            await self._metrics.inc("activity.like")
        return await self._view.handle(adventure_id, actor)

    async def unlike(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        actor = require(actor, Permission.LIKE)
        await self._changes.mark_changed([adventure_id])
        if await self._likes.remove(actor.user_id, adventure_id):
            await self._activity.add_counts({adventure_id: ActivityDelta(likes=-1)})
            await self._changes.mark_changed([adventure_id])
            await self._metrics.inc("activity.unlike")
        return await self._view.handle(adventure_id, actor)


class ReviewAdventureHandler:
    """Реалізує порт `ReviewAdventureUseCase`.

    Один відгук на користувача й пригоду: додавання — одна атомарна операція
    з умовою «відгуку цього користувача ще немає»; повторний відгук — 409.
    Змінити й видалити можна лише власний відгук; чужий видаляє лише
    адміністратор (право moderate_reviews).
    """

    def __init__(self, adventures: AdventureRepository, activity: ActivityRepository, changes: ActivityBuffer,
                 view: GetAdventureActivityUseCase, metrics: MetricsSink) -> None:
        self._adventures = adventures
        self._activity = activity
        self._changes = changes
        self._view = view
        self._metrics = metrics

    @staticmethod
    def _checked(request: ReviewRequestDTO) -> tuple[int, str]:
        text = (request.text or "").strip()
        problems = UserReview.problems(request.rating, text)
        if problems:
            raise ValidationError("review", problems)
        return request.rating, text

    async def create(self, adventure_id: str, request: ReviewRequestDTO, actor: PrincipalDTO | None) -> ActivityDTO:
        actor = require(actor, Permission.REVIEW)
        rating, text = self._checked(request)
        await _ensure_adventure(self._adventures, adventure_id)
        review = UserReview(user_id=actor.user_id, login=actor.login, rating=rating, text=text, created_at=_now())
        if not await self._activity.add_review(adventure_id, review):
            raise Conflict("відгук на цю пригоду вже залишено — його можна змінити")
        await self._changes.mark_changed([adventure_id])
        await self._metrics.inc("activity.review")
        return await self._view.handle(adventure_id, actor)

    async def edit(self, adventure_id: str, request: ReviewRequestDTO, actor: PrincipalDTO | None) -> ActivityDTO:
        actor = require(actor, Permission.REVIEW)
        rating, text = self._checked(request)
        if not await self._activity.edit_review(adventure_id, actor.user_id, rating, text, _now()):
            raise EntityNotFound("review", f"{adventure_id}:{actor.login}")
        await self._changes.mark_changed([adventure_id])
        await self._metrics.inc("activity.review_edit")
        return await self._view.handle(adventure_id, actor)

    async def remove(self, adventure_id: str, user_id: str | None, actor: PrincipalDTO | None) -> ActivityDTO:
        own = actor is not None and user_id in (None, actor.user_id)
        actor = require(actor, Permission.REVIEW if own else Permission.MODERATE_REVIEWS)
        target = actor.user_id if own else str(user_id)
        removed = await self._activity.remove_review(adventure_id, target)
        if removed is None:
            raise EntityNotFound("review", f"{adventure_id}:{target}")
        await self._changes.mark_changed([adventure_id])
        await self._metrics.inc("activity.review_delete")
        if not own:
            log.warning("модерація: %s видалив відгук %s на пригоду %s", actor.login, removed.login, adventure_id)
        return await self._view.handle(adventure_id, actor)


class DownloadAdventureHandler:
    """Реалізує порт `DownloadAdventureUseCase`: лічильник завантажень і
    посилання на джерело пригоди.

    Два режими лічильника (вимірюються на гарячому документі, п. 6):
    direct — $inc у документ активності на кожне завантаження; buffered —
    приріст у Redis (HINCRBY) і скидання пакетом раз на кілька секунд: одна
    операція на гарячий документ за інтервал, ціною вікна в кілька секунд,
    яке губиться при збої Redis без збереження на диск.
    """

    def __init__(self, adventures: AdventureRepository, activity: ActivityRepository, changes: ActivityBuffer,
                 metrics: MetricsSink, buffered: bool = False) -> None:
        self._adventures = adventures
        self._activity = activity
        self._changes = changes
        self._metrics = metrics
        self._buffered = buffered

    async def handle(self, adventure_id: str, actor: PrincipalDTO | None) -> DownloadDTO:
        require(actor, Permission.DOWNLOAD)
        adventure = await _ensure_adventure(self._adventures, adventure_id)
        if self._buffered:
            await self._changes.add_downloads(adventure_id)
        else:
            await self._activity.add_counts({adventure_id: ActivityDelta(downloads=1)})
            await self._changes.mark_changed([adventure_id])
        await self._metrics.inc("activity.download")
        current = await self._activity.get(adventure_id, reviews_limit=0)
        pending = (await self._changes.pending_downloads([adventure_id])).get(adventure_id, 0) if self._buffered else 0
        count = (current.downloads_count if current is not None else 0) + pending
        return DownloadDTO(adventure_id=adventure_id, source_url=adventure.source_url, downloads_count=max(0, count))


class SyncActivityHandler:
    """Реалізує порт `SyncActivityUseCase` — фоновий крок процесу API раз на
    INTERVAL_SECONDS:

    1. буфер завантажень (режим buffered) — пакет приростів у сховище;
       невдалий запис повертає прирости в буфер;
    2. змінені пригоди — звіряння лічильника лайків з колекцією likes і
       часткове оновлення полів популярності пошукового індексу пакетом.
       Сортування за популярністю відстає від дій користувачів на інтервал
       синхронізації (таблиця гарантій, п. 4.4); якщо змін більше за пакет
       BATCH, крок повторюється без паузи (report.more), доки їх не розібрано.
    """

    INTERVAL_SECONDS = 2.0
    BATCH = 500

    def __init__(self, activity: ActivityRepository, likes: LikeRepository, changes: ActivityBuffer,
                 popularity: PopularityIndex, metrics: MetricsSink, buffered: bool = False) -> None:
        self._activity = activity
        self._likes = likes
        self._changes = changes
        self._popularity = popularity
        self._metrics = metrics
        self._buffered = buffered

    async def handle(self) -> ActivitySyncReportDTO:
        report = ActivitySyncReportDTO()
        if self._buffered:
            counts = await self._changes.drain_downloads(self.BATCH)
            if counts:
                try:
                    await self._activity.add_counts({k: ActivityDelta(downloads=v) for k, v in counts.items()})
                except Exception:
                    await self._changes.restore_downloads(counts)
                    raise
                await self._changes.mark_changed(sorted(counts))
                report.downloads_flushed = sum(counts.values())
                report.more = len(counts) >= self.BATCH
        ids = await self._changes.take_changed(self.BATCH)
        if ids:
            try:
                likes = await self._likes.count_for(ids)
                await self._activity.set_likes({adventure_id: likes.get(adventure_id, 0) for adventure_id in ids})
                current = {a.adventure_id: a for a in await self._activity.get_many(ids)}
                rows = []
                for adventure_id in ids:
                    activity = current.get(adventure_id)
                    rows.append({
                        "id": adventure_id,
                        "likes_count": likes.get(adventure_id, 0),
                        "downloads_count": max(0, activity.downloads_count) if activity else 0,
                        "user_rating_avg": activity.rating_avg if activity else None,
                        "user_reviews_count": activity.reviews_count if activity else 0,
                    })
                report.popularity_updated = await self._popularity.update_popularity(rows)
            except Exception:
                await self._changes.mark_changed(ids)
                raise
            report.adventures_synced = len(ids)
            report.more = report.more or len(ids) >= self.BATCH
        if report.downloads_flushed or report.adventures_synced:
            await self._metrics.inc_many({
                "activity.sync.downloads": report.downloads_flushed,
                "activity.sync.adventures": report.adventures_synced,
            })
            log.debug("активність: скинуто завантажень %d, синхронізовано пригод %d, індекс %d",
                      report.downloads_flushed, report.adventures_synced, report.popularity_updated)
        return report


class DeleteDataHandler:
    """Реалізує порт `DeleteDataUseCase` — часткове видалення даних
    адміністратором з інтерфейсу.

    Той самий сценарій видалення, що й у консольного засобу tools/purge (план,
    узгоджене видалення в чотирьох сховищах, перерахунок похідних
    лічильників), але лише за умовами: повне видалення (--all) — тільки з
    консолі, бо інтерфейс доступний з мережі.
    """

    def __init__(self, purge: PurgeDocumentsUseCase) -> None:
        self._purge = purge

    @staticmethod
    def _checked(request: PurgeRequestDTO) -> PurgeRequestDTO:
        if request.criteria.everything:
            raise ValidationError("purge", ["повне видалення — лише з консолі (tools/purge --all)"])
        return request

    async def plan(self, request: PurgeRequestDTO, actor: PrincipalDTO | None) -> PurgeReportDTO:
        require(actor, Permission.DELETE_DATA)
        return await self._purge.handle(dataclasses.replace(self._checked(request), execute=False))

    async def execute(self, request: PurgeRequestDTO, actor: PrincipalDTO | None) -> PurgeReportDTO:
        actor = require(actor, Permission.DELETE_DATA)
        request = self._checked(request)
        log.warning("видалення даних адміністратором %s: %s", actor.login, request.criteria.describe())
        return await self._purge.handle(dataclasses.replace(request, execute=True))

    async def delete_adventure(self, adventure_id: str, actor: PrincipalDTO | None) -> PurgeReportDTO:
        actor = require(actor, Permission.DELETE_DATA)
        criteria = PurgeCriteria(kinds=(DocumentKind.ADVENTURE,), ids=(adventure_id,))
        plan = await self._purge.handle(PurgeRequestDTO(criteria, execute=False))
        if not plan.matched.get(DocumentKind.ADVENTURE.value):
            raise EntityNotFound("adventure", adventure_id)
        log.warning("видалення пригоди %s адміністратором %s", adventure_id, actor.login)
        return await self._purge.handle(PurgeRequestDTO(criteria, execute=True))
