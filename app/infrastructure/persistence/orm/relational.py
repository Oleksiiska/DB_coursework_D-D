"""Об'єктно-реляційне відображення (етап 17) — моделі SQLAlchemy 2.1 для
користувачів, лайків і активності пригод у PostgreSQL (етап 16).

Схему таблиць створюють версійні міграції (migrations/postgres): моделі лише
описують, як таблиці відображаються на сутності; інтеграційний тест звіряє
моделі зі схемою, яку створили міграції. Відображення в обидва боки — методи
`from_entity` і `to_entity`: сутності домену про SQLAlchemy не знають
(шаблон Data Mapper).
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Integer, SmallInteger, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from app.domain.entities import AdventureActivity, Like, User, UserReview
from app.domain.values import Role


class RelationalModel(DeclarativeBase):
    """Базова модель реляційного сховища."""


class UserRow(RelationalModel):
    """Таблиця users: логін унікальний (обмеження users_login_unique)."""

    __tablename__ = "users"

    user_id: Mapped[str] = mapped_column(Text, primary_key=True)
    login: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(Text, nullable=False)
    role: Mapped[str] = mapped_column(Text, nullable=False, default=Role.USER.value)
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

    @classmethod
    def values_of(cls, user: User) -> dict:
        return {"user_id": user.user_id, "login": user.login, "password_hash": user.password_hash,
                "role": user.role.value, "created_at": user.created_at, "is_active": user.is_active}

    def to_entity(self) -> User:
        return User(user_id=self.user_id, login=self.login, password_hash=self.password_hash, role=Role(self.role),
                    created_at=self.created_at, is_active=self.is_active)


class LikeRow(RelationalModel):
    """Таблиця likes: первинний ключ — пара «користувач, пригода»."""

    __tablename__ = "likes"

    user_id: Mapped[str] = mapped_column(Text, ForeignKey("users.user_id", ondelete="CASCADE"), primary_key=True)
    adventure_id: Mapped[str] = mapped_column(Text, primary_key=True)
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def values_of(cls, like: Like) -> dict:
        return {"user_id": like.user_id, "adventure_id": like.adventure_id, "created_at": like.created_at}

    def to_entity(self) -> Like:
        return Like(user_id=self.user_id, adventure_id=self.adventure_id, created_at=self.created_at)


class ActivityRow(RelationalModel):
    """Таблиця adventure_activity: лічильники пригоди без масиву відгуків."""

    __tablename__ = "adventure_activity"

    adventure_id: Mapped[str] = mapped_column(Text, primary_key=True)
    shard_key: Mapped[str | None] = mapped_column(Text)
    likes_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    downloads_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    reviews_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    rating_sum: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def values_of(cls, activity: AdventureActivity) -> dict:
        return {"adventure_id": activity.adventure_id, "shard_key": activity.shard_key,
                "likes_count": activity.likes_count, "downloads_count": activity.downloads_count,
                "reviews_count": activity.reviews_count, "rating_sum": activity.rating_sum,
                "updated_at": activity.updated_at}

    def to_entity(self, reviews: list[UserReview] | None = None) -> AdventureActivity:
        return AdventureActivity(
            adventure_id=self.adventure_id, shard_key=self.shard_key, likes_count=self.likes_count,
            downloads_count=self.downloads_count, reviews=list(reviews or []), reviews_count=self.reviews_count,
            rating_sum=self.rating_sum, updated_at=self.updated_at,
        )


class UserReviewRow(RelationalModel):
    """Таблиця user_reviews: один відгук на користувача й пригоду."""

    __tablename__ = "user_reviews"

    adventure_id: Mapped[str] = mapped_column(
        Text, ForeignKey("adventure_activity.adventure_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[str] = mapped_column(Text, ForeignKey("users.user_id", ondelete="CASCADE"), primary_key=True)
    login: Mapped[str] = mapped_column(Text, nullable=False)
    rating: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    edited_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def values_of(cls, adventure_id: str, review: UserReview) -> dict:
        return {"adventure_id": adventure_id, "user_id": review.user_id, "login": review.login,
                "rating": review.rating, "text": review.text or "", "created_at": review.created_at,
                "edited_at": review.edited_at}

    def to_entity(self) -> UserReview:
        return UserReview(user_id=self.user_id, login=self.login, rating=self.rating, text=self.text,
                          created_at=self.created_at, edited_at=self.edited_at)


#: Таблиці в порядку залежностей (зовнішні ключі)
RELATIONAL_MODELS: tuple[type[RelationalModel], ...] = (UserRow, LikeRow, ActivityRow, UserReviewRow)
