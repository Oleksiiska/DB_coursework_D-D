"""Стовпцеве сховище аналітики ClickHouse (п. 4.12, етап 16).

Реалізує два порти: `AnalyticsStore` (рядки-проєкції пригод, групування ніш,
стан потоку змін) і `MigrationTarget` (ціль плану adventures-to-clickhouse).
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Sequence

from app.domain.values import (
    RATING_BINS,
    AnalyticsRow,
    AnalyticsSyncState,
    CatalogDimension,
    CatalogScope,
    MergedAggregate,
    MigrationDataset,
    MigrationWrite,
    NicheStats,
)
from app.infrastructure.persistence.clickhouse_client import (
    ClickHouseHttp,
    clickhouse_datetime,
    parse_clickhouse_datetime,
)

#: Стовпець групи для кожного виміру; тег — масив, що розгортається ARRAY JOIN
DIMENSION_COLUMNS: dict[CatalogDimension, str] = {
    CatalogDimension.TAG: "tag",
    CatalogDimension.SYSTEM: "system_key",
    CatalogDimension.SETTING: "setting_key",
    CatalogDimension.TIER: "tier_key",
    CatalogDimension.YEAR: "year_key",
}


def niche_query(dimension: CatalogDimension, scope: CatalogScope) -> tuple[str, str]:
    """Запит групування ніш і запит кількості пригод — те саме, що етап map
    еталона NicheAggregator, мовою стовпцевого сховища.

    FINAL лишає з рядків однієї пригоди новіший, надгробки (_deleted = 1)
    відкидаються; кожен показник NicheStats — підрахунок або сума за готовим
    стовпцем, гістограма оцінок — по одному countIf на кошик.
    """
    where = ["_deleted = 0"]
    if scope.origins is not None:
        where.append("origin IN (" + ", ".join(f"'{origin}'" for origin in scope.origins) + ")")
    condition = " AND ".join(where)
    bins = ",\n       ".join(f"countIf(rating_bin = {index}) AS b{index}" for index in range(RATING_BINS))
    column = DIMENSION_COLUMNS[dimension]
    joined = "\nARRAY JOIN tag_keys AS tag" if dimension is CatalogDimension.TAG else ""
    groups = f"""SELECT {column} AS key,
       count() AS adventures,
       countIf(collected = 1) AS collected,
       countIf(rating IS NOT NULL) AS rated,
       ifNull(sumIf(rating, rating IS NOT NULL), 0) AS rating_sum,
       {bins},
       sum(ratings_count) AS ratings_total,
       sum(reviews_count) AS reviews_total,
       countIf(is_free = 1) AS free,
       countIf(price IS NOT NULL) AS priced,
       ifNull(sumIf(price, price IS NOT NULL), 0) AS price_sum,
       countIf(duration_hours IS NOT NULL) AS timed,
       ifNull(sumIf(duration_hours, duration_hours IS NOT NULL), 0) AS duration_sum,
       min(published_year) AS year_min,
       max(published_year) AS year_max
FROM adventures FINAL{joined}
WHERE {condition}
GROUP BY key"""
    documents = f"SELECT count() AS documents FROM adventures FINAL WHERE {condition}"
    return groups, documents


def _stats(row: dict[str, Any]) -> NicheStats:
    year_min, year_max = row.get("year_min"), row.get("year_max")
    return NicheStats(
        adventures=int(row["adventures"]),
        collected=int(row["collected"]),
        rated=int(row["rated"]),
        rating_sum=float(row["rating_sum"] or 0.0),
        rating_bins=tuple(int(row[f"b{index}"]) for index in range(RATING_BINS)),
        ratings_total=int(row["ratings_total"]),
        reviews_total=int(row["reviews_total"]),
        free=int(row["free"]),
        priced=int(row["priced"]),
        price_sum=float(row["price_sum"] or 0.0),
        timed=int(row["timed"]),
        duration_sum=float(row["duration_sum"] or 0.0),
        year_min=int(year_min) if year_min is not None else None,
        year_max=int(year_max) if year_max is not None else None,
    )


def row_values(row: AnalyticsRow) -> dict[str, Any]:
    """Рядок для вставки (JSONEachRow)."""
    return {
        "adventure_id": row.adventure_id, "origin": row.origin, "title": row.title,
        "collected": int(row.collected), "tag_keys": list(row.tag_keys), "system_key": row.system_key,
        "setting_key": row.setting_key, "tier_key": row.tier_key, "year_key": row.year_key,
        "published_year": row.published_year, "rating": row.rating, "rating_bin": row.rating_bin,
        "ratings_count": int(row.ratings_count or 0), "reviews_count": int(row.reviews_count or 0),
        "is_free": int(row.is_free), "price": row.price, "duration_hours": row.duration_hours,
        "created_at": clickhouse_datetime(row.created_at), "_version": int(row.version), "_deleted": int(row.deleted),
    }


def row_from_values(values: dict[str, Any]) -> AnalyticsRow:
    def optional_float(name: str) -> float | None:
        return float(values[name]) if values.get(name) is not None else None

    return AnalyticsRow(
        adventure_id=values["adventure_id"], origin=values["origin"], title=values["title"],
        collected=bool(int(values["collected"])), tag_keys=tuple(values["tag_keys"]),
        system_key=values["system_key"], setting_key=values["setting_key"], tier_key=values["tier_key"],
        year_key=values["year_key"],
        published_year=int(values["published_year"]) if values.get("published_year") is not None else None,
        rating=optional_float("rating"),
        rating_bin=int(values["rating_bin"]) if values.get("rating_bin") is not None else None,
        ratings_count=int(values["ratings_count"]), reviews_count=int(values["reviews_count"]),
        is_free=bool(int(values["is_free"])), price=optional_float("price"),
        duration_hours=optional_float("duration_hours"), created_at=parse_clickhouse_datetime(values.get("created_at")),
        version=int(values["_version"]), deleted=bool(int(values["_deleted"])),
    )


class ClickHouseAnalyticsStore:
    """Реалізує порти `AnalyticsStore` і `MigrationTarget`."""

    TABLE = "adventures"
    STATE_TABLE = "sync_state"
    STREAM = "adventures"
    #: Вставка чекає, доки рядки стануть видимими запитам: потік змін зберігає
    #: токен лише після підтвердженої вставки
    INSERT_SETTINGS = {"async_insert": 0, "insert_deduplicate": 0}

    def __init__(self, client: ClickHouseHttp) -> None:
        self._client = client

    @property
    def client(self) -> ClickHouseHttp:
        return self._client

    # --- AnalyticsStore ---

    async def write_rows(self, rows: Sequence[AnalyticsRow]) -> int:
        return await self._client.insert(self.TABLE, (row_values(row) for row in rows), self.INSERT_SETTINGS)

    async def size(self) -> int:
        """Пригоди без надгробків: з кількох рядків пригоди лишається новіший (FINAL)."""
        rows = await self._client.rows(f"SELECT count() AS n FROM {self.TABLE} FINAL WHERE _deleted = 0")
        return int(rows[0]["n"]) if rows else 0

    async def niche(self, dimension: CatalogDimension, scope: CatalogScope) -> MergedAggregate:
        groups_query, documents_query = niche_query(dimension, scope)
        started = time.perf_counter()
        rows, totals = await asyncio.gather(self._client.rows(groups_query), self._client.rows(documents_query))
        elapsed = round((time.perf_counter() - started) * 1000)
        return MergedAggregate(
            groups={str(row["key"]): _stats(row) for row in rows},
            documents=int(totals[0]["documents"]) if totals else 0,
            elapsed_ms=elapsed, shards=("clickhouse",), merge_type="columnar",
        )

    async def load_state(self) -> AnalyticsSyncState | None:
        rows = await self._client.rows(
            f"SELECT phase, token, position, events, applied_at, started_at FROM {self.STATE_TABLE} FINAL "
            f"WHERE stream = {{stream:String}}", {"stream": self.STREAM})
        if not rows:
            return None
        row = rows[0]
        return AnalyticsSyncState(phase=row["phase"], token=row.get("token"), position=int(row["position"]),
                                  applied_at=parse_clickhouse_datetime(row.get("applied_at")), events=int(row["events"]),
                                  started_at=parse_clickhouse_datetime(row.get("started_at")))

    async def save_state(self, state: AnalyticsSyncState) -> None:
        await self._client.insert(self.STATE_TABLE, [{
            "stream": self.STREAM, "phase": state.phase, "token": state.token, "position": int(state.position),
            "events": int(state.events), "applied_at": clickhouse_datetime(state.applied_at) or "1970-01-01 00:00:00.000",
            "started_at": clickhouse_datetime(state.started_at), "updated": time.time_ns(),
        }], self.INSERT_SETTINGS)

    async def truncate(self) -> None:
        await self._client.execute(f"TRUNCATE TABLE IF EXISTS {self.TABLE}")

    # --- MigrationTarget (план adventures-to-clickhouse) ---

    @staticmethod
    def _check(dataset: MigrationDataset) -> None:
        if dataset is not MigrationDataset.ADVENTURES:
            raise ValueError(f"стовпцеве сховище приймає лише пригоди, не {dataset.value}")

    async def write(self, dataset: MigrationDataset, items: Sequence[Any]) -> MigrationWrite:
        self._check(dataset)
        return MigrationWrite(written=await self.write_rows(items))

    async def count(self, dataset: MigrationDataset) -> int:
        self._check(dataset)
        return await self.size()

    async def fetch(self, dataset: MigrationDataset, keys: Sequence[str]) -> dict[str, AnalyticsRow]:
        self._check(dataset)
        if not keys:
            return {}
        rows = await self._client.rows(
            f"SELECT * FROM {self.TABLE} FINAL WHERE _deleted = 0 AND adventure_id IN {{keys:Array(String)}}",
            {"keys": "[" + ",".join("'" + k.replace("\\", "\\\\").replace("'", "\\'") + "'" for k in keys) + "]"})
        return {row["adventure_id"]: row_from_values(row) for row in rows}

    async def clear(self, dataset: MigrationDataset) -> int:
        self._check(dataset)
        before = await self.size()
        await self.truncate()
        return before

    # --- для сторінки «Система» ---

    async def summary(self) -> dict[str, Any]:
        rows = await self._client.rows(
            f"SELECT count() AS rows, countIf(_deleted = 1) AS tombstones FROM {self.TABLE}")
        parts = await self._client.rows(
            "SELECT count() AS parts, sum(bytes_on_disk) AS bytes FROM system.parts "
            "WHERE database = currentDatabase() AND table = {table:String} AND active", {"table": self.TABLE})
        return {"rows_raw": int(rows[0]["rows"]) if rows else 0,
                "tombstones": int(rows[0]["tombstones"]) if rows else 0,
                "parts": int(parts[0]["parts"]) if parts else 0,
                "bytes": int(parts[0]["bytes"] or 0) if parts else 0}
