"""Активність пригоди для картки (блок K)."""

from __future__ import annotations

from datetime import datetime, timezone

from app.application.dto import ActivityDTO, PrincipalDTO, UserReviewDTO
from app.domain.entities import AdventureActivity
from app.domain.ports import ActivityBuffer, ActivityRepository, LikeRepository


class GetAdventureActivityHandler:
    """Реалізує порт `GetAdventureActivityUseCase`.

    Активність не кешується: вона читається окремим точковим запитом за
    ключем, тож користувач одразу бачить свою дію (читання з первинного
    вузла; гість — з репліки, якщо вона є), а
    картка пригоди (кеш 10 хв) від активності не залежить і не скидається.
    Масив відгуків читається частково — останні REVIEWS_LIMIT, а власний
    відгук того, хто дивиться, — окремою проєкцією: гаряча пригода з тисячами
    відгуків не передає їх усі на кожне відкриття картки.
    """

    REVIEWS_LIMIT = 50

    def __init__(self, activity: ActivityRepository, likes: LikeRepository,
                 buffer: ActivityBuffer | None = None) -> None:
        self._activity = activity
        self._likes = likes
        self._buffer = buffer

    async def handle(self, adventure_id: str, actor: PrincipalDTO | None) -> ActivityDTO:
        # гість власних змін не має — його читання може йти з репліки (етап 21);
        # той, хто увійшов, читає з первинного вузла й одразу бачить свою дію
        activity = await self._activity.get(adventure_id, reviews_limit=self.REVIEWS_LIMIT, fresh=actor is not None)
        activity = activity or AdventureActivity(adventure_id=adventure_id)
        pending = 0
        if self._buffer is not None:
            pending = (await self._buffer.pending_downloads([adventure_id])).get(adventure_id, 0)
        liked = False
        my_review = None
        if actor is not None:
            liked = adventure_id in await self._likes.liked(actor.user_id, [adventure_id])
            review = await self._activity.review_of(adventure_id, actor.user_id)
            my_review = UserReviewDTO.from_entity(review) if review is not None else None
        oldest = datetime.min.replace(tzinfo=timezone.utc)
        reviews = sorted(activity.reviews, key=lambda r: r.created_at or oldest, reverse=True)
        return ActivityDTO(
            adventure_id=adventure_id,
            likes_count=max(0, activity.likes_count),
            liked=liked,
            downloads_count=max(0, activity.downloads_count) + pending,
            reviews_count=activity.reviews_count,
            rating_avg=activity.rating_avg,
            reviews=[UserReviewDTO.from_entity(r) for r in reviews],
            my_review=my_review,
        )
