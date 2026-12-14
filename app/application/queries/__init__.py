"""Обробники запитів — шлях читання CQRS."""

from app.application.queries.activity import GetAdventureActivityHandler
from app.application.queries.auth import AuthenticateHandler
from app.application.queries.get_cards import (
    GetAdventureCardHandler,
    GetAuthorCardHandler,
    GetCharacterCardHandler,
    GetMonsterCardHandler,
)
from app.application.queries.get_live_stats import GetLiveStatsHandler
from app.application.queries.logs import GetLogLevelsHandler, SearchLogsHandler, TailLogsHandler
from app.application.queries.niche_analytics import GetNicheAnalyticsHandler
from app.application.queries.play_statistics import GetPlayStatisticsHandler
from app.application.queries.reconcile import ReconcileDocumentsHandler
from app.application.queries.recommendations import GetRecommendationsHandler
from app.application.queries.system_state import GetSystemStateHandler
from app.application.queries.search import (
    CachedSearchHandler,
    SearchAdventuresHandler,
    SearchEncountersHandler,
    SearchMonstersHandler,
)

__all__ = [
    "AuthenticateHandler",
    "CachedSearchHandler",
    "GetAdventureActivityHandler",
    "GetAdventureCardHandler",
    "GetAuthorCardHandler",
    "GetCharacterCardHandler",
    "GetLiveStatsHandler",
    "GetLogLevelsHandler",
    "GetMonsterCardHandler",
    "GetNicheAnalyticsHandler",
    "GetPlayStatisticsHandler",
    "GetRecommendationsHandler",
    "GetSystemStateHandler",
    "ReconcileDocumentsHandler",
    "SearchAdventuresHandler",
    "SearchEncountersHandler",
    "SearchLogsHandler",
    "SearchMonstersHandler",
    "TailLogsHandler",
]
