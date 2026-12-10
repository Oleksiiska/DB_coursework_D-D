"""Сутності предметної області (вісім сутностей і асоціативний клас, п. 1.4;
користувач і дії користувачів — блок K)."""

from app.domain.entities.activity import AdventureActivity, Like, UserReview
from app.domain.entities.adventure import Adventure, Review
from app.domain.entities.catalog import Author, Setting, Tag
from app.domain.entities.monster import Ability, Monster, StatBlock
from app.domain.entities.play import (
    ClassLevel,
    CombatPayload,
    Encounter,
    HitPoints,
    MonsterParticipation,
    PlayerCharacter,
)
from app.domain.entities.search_log import SearchLogEntry
from app.domain.entities.user import User

__all__ = [
    "Ability",
    "Adventure",
    "AdventureActivity",
    "Author",
    "ClassLevel",
    "CombatPayload",
    "Encounter",
    "HitPoints",
    "Like",
    "Monster",
    "MonsterParticipation",
    "PlayerCharacter",
    "Review",
    "SearchLogEntry",
    "Setting",
    "StatBlock",
    "Tag",
    "User",
    "UserReview",
]
