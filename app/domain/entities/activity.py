"""Дії користувачів над пригодою (блок K): відгуки, лайки, завантаження.

Активність зберігається окремо від документа пригоди: запис із черги
замінює пригоду цілком (п. 4.4), і повторна доставка з краулера чи CSV
затерла б лічильники й відгуки, якби вони лежали в ній.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import ClassVar


@dataclass(slots=True)
class UserReview:
    """Відгук користувача системи — один на користувача й пригоду.

    Відгуки з каталогу itch.io (Review) лишаються в документі пригоди й не
    мають власної оцінки; відгук користувача має оцінку 1–5.
    """

    user_id: str
    login: str
    rating: int
    text: str
    created_at: datetime | None = None
    edited_at: datetime | None = None

    MAX_TEXT: ClassVar[int] = 2000

    @classmethod
    def problems(cls, rating: int, text: str) -> list[str]:
        reasons: list[str] = []
        if not isinstance(rating, int) or isinstance(rating, bool) or not 1 <= rating <= 5:
            reasons.append("rating: ціле від 1 до 5")
        if len((text or "").strip()) > cls.MAX_TEXT:
            reasons.append(f"text: не довше {cls.MAX_TEXT} символів")
        return reasons


@dataclass(slots=True)
class AdventureActivity:
    """Лічильники й відгуки користувачів однієї пригоди.

    Ключ — ідентифікатор пригоди, а shard_key — той самий, що в пригоди:
    активність лежить у зоні своєї пригоди (п. 4.3). Сума оцінок і кількість
    відгуків оновлюються в тій самій операції, що й масив відгуків, тож
    середня оцінка рахується без перегляду масиву.
    """

    adventure_id: str
    shard_key: str | None = None
    likes_count: int = 0
    downloads_count: int = 0
    reviews: list[UserReview] = field(default_factory=list)
    reviews_count: int = 0
    rating_sum: int = 0
    updated_at: datetime | None = None

    @property
    def rating_avg(self) -> float | None:
        """Середня оцінка користувачів; None — відгуків ще немає."""
        return round(self.rating_sum / self.reviews_count, 2) if self.reviews_count else None

    def review_of(self, user_id: str) -> UserReview | None:
        return next((review for review in self.reviews if review.user_id == user_id), None)


@dataclass(slots=True)
class Like:
    """Лайк — пара «користувач, пригода»; повторний лайк нічого не змінює."""

    user_id: str
    adventure_id: str
    created_at: datetime | None = None

    @property
    def key(self) -> str:
        """Ключ документа: пара однозначна, тож дубль неможливий за побудовою."""
        return f"{self.user_id}:{self.adventure_id}"
