"""Адаптер пошукового рушія (Elasticsearch, п. 4.6, таблиця 4.12)."""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import date, datetime
from typing import Any, Sequence

from app.domain.values import (
    AdventureFilters,
    EncounterFilters,
    MonsterFilters,
    Page,
    SearchHits,
    SearchSpecification,
    Snippet,
    SortOrder,
)
from app.infrastructure.persistence.orm.search import INDEX_DOCUMENTS, index_properties

log = logging.getLogger("db.es")

#: Склад індексів (таблиця 4.12): текстові поля з вагами, поля фільтрів і
#: сортування точних типів, порядок видачі без тексту за замовчуванням.
#: Типи полів описано класами Elasticsearch DSL (orm/search.py, етап 17)
INDEX_DEFINITIONS: dict[str, dict[str, Any]] = {
    "adventures": {
        "text_fields": {"title": 3, "hook": 2, "synopsis": 2, "location_names": 1, "full_text": 1, "reviews.text": 1},
        "properties": index_properties("adventures"),
        "default_sort": [{"published_year": {"order": "desc", "missing": "_last"}}],
        "sorts": {
            SortOrder.RATING: [{"rating_avg": {"order": "desc", "missing": "_last"}}],
            SortOrder.REVIEWS: [{"reviews_count": {"order": "desc", "missing": "_last"}}],
            SortOrder.YEAR: [{"published_year": {"order": "desc", "missing": "_last"}}],
            SortOrder.DURATION: [{"duration_hours": {"order": "asc", "missing": "_last"}}],
            SortOrder.DURATION_DESC: [{"duration_hours": {"order": "desc", "missing": "_last"}}],
            SortOrder.LIKES: [{"likes_count": {"order": "desc", "missing": "_last"}}],
            SortOrder.DOWNLOADS: [{"downloads_count": {"order": "desc", "missing": "_last"}}],
        },
        "tag_aggregation": True,
    },
    "monsters": {
        "text_fields": {"name": 3, "abilities_text": 1, "lore": 1},
        "properties": index_properties("monsters"),
        "default_sort": [{"play_count": {"order": "desc"}}],
        "sorts": {},
        "tag_aggregation": False,
    },
    "encounters": {
        "text_fields": {"narrative_text": 1},
        "properties": index_properties("encounters"),
        "default_sort": [{"started_at": {"order": "desc"}}],
        "sorts": {SortOrder.DURATION: [{"duration_seconds": {"order": "asc", "missing": "_last"}}],
                  SortOrder.DURATION_DESC: [{"duration_seconds": {"order": "desc", "missing": "_last"}}]},
        "tag_aggregation": False,
    },
}
#: Поля популярності пригоди (блок K): їх пише лише часткове оновлення
POPULARITY_FIELDS = ("likes_count", "downloads_count", "user_rating_avg", "user_reviews_count")

_MARK = re.compile(r"<mark>(.*?)</mark>", re.S)


class SearchIndexAdapter:
    """Реалізує порт `SearchIndex`.

    Один клас — три екземпляри з різними індексами: пригод, монстрів,
    зустрічей. Індекс зберігає лише поля, потрібні для пошуку й видачі;
    повні документи читаються з документного сховища за ключами.
    """

    #: Один первинний шард без реплік: на одному вузлі репліку розмістити ніде (п. 4.6)
    SETTINGS = {"number_of_shards": 1, "number_of_replicas": 0}
    #: Підсвічувач unified: до трьох фрагментів по 150 символів, слова — у тегу mark
    HIGHLIGHT = {"type": "unified", "number_of_fragments": 3, "fragment_size": 150,
                 "pre_tags": ["<mark>"], "post_tags": ["</mark>"]}
    #: Запит з одного-двох слів вимагає всіх слів, довший — трьох чвертей
    MINIMUM_SHOULD_MATCH = "2<75%"
    #: Допуск помилок: слова до 4 літер — точно, 5–7 літер — одна помилка, довші — дві;
    #: перша літера має збігатися. Із типовим AUTO (одна помилка вже з 3 літер, дві — з 6)
    #: «cave» знаходив «have» і «save», «ambush» — «bushes», «breath» — «reach»
    FUZZINESS = "AUTO:5,8"
    FUZZY_PREFIX = 1
    TAG_BUCKETS = 30

    def __init__(self, client: Any, index_name: str, kind: str | None = None,
                 refresh_interval: str | None = None) -> None:
        self._client = client
        self._index_name = index_name
        self._kind = kind or next((k for k in INDEX_DEFINITIONS if k in index_name), "adventures")
        self._definition = INDEX_DEFINITIONS[self._kind]
        #: Як часто нові документи стають видимими пошуку (п. 4.6, етап E):
        #: None — значення рушія, 1 с; більший інтервал зменшує кількість
        #: сегментів і їх злиття під інтенсивним записом
        self._refresh_interval = refresh_interval

    def index_settings(self) -> dict[str, Any]:
        settings: dict[str, Any] = dict(self.SETTINGS)
        if self._refresh_interval:
            settings["refresh_interval"] = self._refresh_interval
        return settings

    async def ensure_index(self) -> None:
        """Індекс з відображенням таблиці 4.12 з опису DSL (orm/search.py).

        Індексу немає — він створюється; є — до відображення додаються нові
        поля (поля популярності блоку K), а інтервал оновлення приводиться до
        налаштування. Наявні поля не змінюються, тож перестворювати індекс і
        переіндексовувати документи не треба."""
        from elasticsearch.dsl import AsyncIndex

        index = AsyncIndex(self._index_name, using=self._client)
        index.settings(**self.index_settings())
        index.document(INDEX_DOCUMENTS[self._kind])
        try:
            await index.save()
        except Exception as error:  # noqa: BLE001 — індекс саме створив інший процес
            if "resource_already_exists_exception" not in str(error):
                raise
            await index.save()
        log.info("індекс %s готовий (%d полів)", self._index_name, len(self._definition["properties"]))

    async def search(
        self,
        text: str,
        spec: SearchSpecification,
        page: Page,
        sort: SortOrder = SortOrder.RELEVANCE,
        brief: bool = False,
    ) -> SearchHits:
        body = self.build_query(text, spec, page, sort, brief=brief)
        started = time.perf_counter()
        response = await self._client.search(index=self._index_name, **body)
        if log.isEnabledFor(logging.DEBUG):
            log.debug("%s: %.0f мс, запит %s", self._index_name, (time.perf_counter() - started) * 1000,
                      json.dumps(body, ensure_ascii=False, default=str))
        return self._parse(response)

    def build_query(self, text: str, spec: SearchSpecification, page: Page, sort: SortOrder,
                    brief: bool = False) -> dict[str, Any]:
        """Тіло запиту (п. 4.6): multi_match best_fields за полями з вагами,
        допуск помилок AUTO:5,8 без зміни першої літери, minimum_should_match «2<75%», фільтри в контексті
        filter, сортування, сторінка з 20 результатів, агрегація terms за
        тегами й підсвічування. Без тексту — match_all із тими самими
        фільтрами й сортуванням за замовчуванням для виду документа.

        Коротка видача (brief, добірки) — лише сторінка: без точного підрахунку
        (track_total_hits false), агрегації й підсвічування. Тоді рушій не
        перебирає всіх збігів, а сортування за числовим полем пропускає
        блоки документів, що не потрапляють у першу сторінку."""
        fields = [f"{name}^{weight}" if weight != 1 else name for name, weight in self._definition["text_fields"].items()]
        if text.strip():
            must: dict[str, Any] = {"multi_match": {
                "query": text, "type": "best_fields", "fields": fields,
                "fuzziness": self.FUZZINESS, "prefix_length": self.FUZZY_PREFIX,
                "minimum_should_match": self.MINIMUM_SHOULD_MATCH,
            }}
        else:
            must = {"match_all": {}}
        body: dict[str, Any] = {
            "query": {"bool": {"must": [must], "filter": self._build_filter_clause(spec)}},
            "from_": page.offset,
            "size": page.size,
            "track_total_hits": not brief,
            "source": False,
        }
        if not brief:
            body["highlight"] = {**self.HIGHLIGHT, "fields": {name: {} for name in self._definition["text_fields"]}}
        sorting = self._definition["sorts"].get(sort)
        if sorting is None and (sort is not SortOrder.RELEVANCE or not text.strip()):
            sorting = self._definition["default_sort"]
        if sorting is not None:
            body["sort"] = sorting + ["_score"]
        if self._definition["tag_aggregation"] and not brief:
            body["aggs"] = {"tags": {"terms": {"field": "tags", "size": self.TAG_BUCKETS}}}
        return body

    async def index_many(self, documents: Sequence[dict]) -> int:
        """Пакетна індексація; повторна індексація того самого ключа перезаписує документ.

        Документ із версією (`_version`, п. 4.4) індексується із зовнішньою
        версією external_gte: рушій приймає ту саму або новішу версію, а
        старішу відхиляє відповіддю 409 — запізнілий пакет не затирає
        новішого документа. Такі відмови — не помилка: їх лише рахує журнал.

        Як і в основному сховищі, помилка окремого документа (відповідь 4xx —
        значення не відповідає відображенню поля) не зупиняє решту пакета, а
        перевантаження чи збій рушія (429, 5xx) піднімається як ConnectionError:
        пакет лишається непідтвердженим і надходить повторно.
        """
        from elasticsearch.helpers import async_bulk

        if not documents:
            return 0
        fields = [name for name in self._definition["properties"] if name not in POPULARITY_FIELDS]
        actions = []
        for document in documents:
            action = {
                "_op_type": "index",
                "_index": self._index_name,
                "_id": document["id"],
                "_source": {k: _plain(document.get(k)) for k in fields if document.get(k) is not None},
            }
            version = int(document.get("_version") or 0)
            if version > 0:
                action["version"] = version
                action["version_type"] = "external_gte"
            actions.append(action)
        started = time.perf_counter()
        success, errors = await async_bulk(self._client, actions, chunk_size=500, raise_on_error=False)
        if errors:
            items = [next(iter(error.values()), {}) for error in errors]
            stale = [item for item in items if item.get("status") == 409]
            if stale:
                log.debug("%s: застарілих версій пропущено: %d", self._index_name, len(stale))
                success += len(stale)
            items = [item for item in items if item.get("status") != 409]
            errors = items
            transient = [item for item in items if item.get("status", 500) >= 500 or item.get("status") == 429]
            if transient:
                first = transient[0]
                raise ConnectionError(
                    f"{self._index_name}: {(first.get('error') or {}).get('type', 'помилка індексації')} "
                    f"(код {first.get('status')}, не проіндексовано {len(errors)} з {len(actions)})"
                )
            if items:
                first = items[0]
                log.warning("%s: документів не проіндексовано: %d (%s: %s)", self._index_name, len(items),
                            first.get("_id"), (first.get("error") or {}).get("reason", "помилка документа"))
        log.debug("%s: проіндексовано %d — %.0f мс", self._index_name, success, (time.perf_counter() - started) * 1000)
        return success

    async def delete(self, document_id: str) -> bool:
        response = await self._client.options(ignore_status=404).delete(index=self._index_name, id=document_id)
        return response.get("result") == "deleted"

    # --- звірка (порт IndexPresence, tools/failover) ---

    async def existing(self, document_ids: Sequence[str]) -> set[str]:
        """Які документи є в індексі: mget без тіл документів, частинами по 1000."""
        found: set[str] = set()
        ids = list(document_ids)
        for start in range(0, len(ids), 1000):
            chunk = ids[start:start + 1000]
            response = await self._client.mget(index=self._index_name, ids=chunk, source=False)
            found.update(doc["_id"] for doc in response["docs"] if doc.get("found"))
        return found

    # --- популярність (порт PopularityIndex, блок K) ---

    async def update_popularity(self, rows: Sequence[dict]) -> int:
        """Часткове оновлення полів популярності пакетом.

        Рядок — {id, likes_count, downloads_count, user_rating_avg,
        user_reviews_count}. Решта полів документа не змінюється. Документа ще
        немає в індексі (404) — пропуск: пригода надійде з черги, а при її
        повторній індексації поля популярності знову допише синхронізація.
        Перевантаження чи збій рушія — ConnectionError: сценарій синхронізації
        поверне пригоди в чергу змінених і повторить.
        """
        from elasticsearch.helpers import async_bulk

        if not rows:
            return 0
        actions = [{
            "_op_type": "update", "_index": self._index_name, "_id": row["id"], "retry_on_conflict": 3,
            "doc": {name: row.get(name) for name in POPULARITY_FIELDS},
        } for row in rows]
        updated, errors = await async_bulk(self._client, actions, chunk_size=500, raise_on_error=False)
        failures = [next(iter(error.values()), {}) for error in errors]
        missing = [f for f in failures if f.get("status") == 404]
        failures = [f for f in failures if f.get("status") != 404]
        if failures:
            first = failures[0]
            raise ConnectionError(f"{self._index_name}: популярність не оновлено для {len(failures)} документів "
                                  f"(код {first.get('status')})")
        if missing:
            log.debug("%s: популярність — документів ще немає в індексі: %d", self._index_name, len(missing))
        return updated

    # --- видалення (порт IndexEraser, tools/purge) ---

    async def delete_many(self, document_ids: Sequence[str]) -> int:
        """Видалення пакетом; відсутні документи (404) — не помилка."""
        from elasticsearch.helpers import async_bulk

        if not document_ids:
            return 0
        actions = [{"_op_type": "delete", "_index": self._index_name, "_id": i} for i in document_ids]
        deleted, errors = await async_bulk(self._client, actions, chunk_size=1000, raise_on_error=False)
        failures = [next(iter(e.values()), {}) for e in errors]
        failures = [f for f in failures if f.get("status") != 404]
        if failures:
            raise ConnectionError(f"{self._index_name}: не видалено {len(failures)} документів "
                                  f"(код {failures[0].get('status')})")
        return deleted

    async def delete_all(self) -> int:
        """Усі документи індексу запитом delete_by_query без зміни відображення:
        індекс не перестворюється, тож запис, що триває, не створить його
        з автоматичним відображенням. Задача виконується у фоні рушія, а
        стан опитується раз на 2 с."""
        import asyncio

        if not await self._client.indices.exists(index=self._index_name):
            return 0
        task = await self._client.delete_by_query(
            index=self._index_name, query={"match_all": {}}, conflicts="proceed", refresh=True,
            wait_for_completion=False, slices="auto")
        task_id = task["task"]
        while True:
            status = await self._client.tasks.get(task_id=task_id)
            if status.get("completed"):
                return int(((status.get("response") or {}).get("deleted")) or 0)
            await asyncio.sleep(2)

    def _build_filter_clause(self, spec: SearchSpecification) -> list[dict[str, Any]]:
        """Фільтри груп 2 і 3: без обчислення релевантності, кешуються рушієм.
        Документ без значення поля під фільтр не потрапляє (таблиця 1.5)."""
        clauses: list[dict[str, Any]] = []

        def term(field: str, value: Any) -> None:
            if value is not None:
                clauses.append({"term": {field: value}})

        def between(field: str, low: Any = None, high: Any = None) -> None:
            bounds = {k: v for k, v in (("gte", low), ("lte", high)) if v is not None}
            if bounds:
                clauses.append({"range": {field: bounds}})

        if isinstance(spec, AdventureFilters):
            if spec.level is not None:
                between("level_min", high=spec.level)
                between("level_max", low=spec.level)
            if spec.players is not None:
                between("players_min", high=spec.players)
                between("players_max", low=spec.players)
            term("system", spec.system)
            term("difficulty", spec.difficulty)
            term("setting_id", spec.setting_id)
            term("publication_language", spec.publication_language)
            term("is_free", spec.is_free)
            for tag in spec.tags:
                term("tags", tag)
            between("duration_hours", spec.min_duration_hours, spec.max_duration_hours)
            between("published_year", spec.year_from, spec.year_to)
        elif isinstance(spec, MonsterFilters):
            low, high = spec.challenge_bounds()
            between("challenge_rating", low, high)
            term("type", spec.creature_type)
            term("environment", spec.environment)
        elif isinstance(spec, EncounterFilters):
            term("commands", spec.command)
            between("rounds_count", spec.min_rounds, spec.max_rounds)
            if spec.exclude_abandoned:
                term("is_abandoned", False)
        return clauses

    def _parse(self, response: Any) -> SearchHits:
        hits = response["hits"]["hits"]
        total = response["hits"].get("total")  # без підрахунку (коротка видача) рушій його не повертає
        buckets = (response.get("aggregations") or {}).get("tags", {}).get("buckets", [])
        return SearchHits(
            ids=tuple(hit["_id"] for hit in hits),
            snippets={hit["_id"]: self._parse_highlights(hit.get("highlight") or {}) for hit in hits},
            total=len(hits) if total is None else total["value"] if isinstance(total, dict) else int(total),
            tag_counts={bucket["key"]: bucket["doc_count"] for bucket in buckets},
        )

    def _parse_highlights(self, raw: dict[str, Any]) -> tuple[Snippet, ...]:
        """Перетворення відповіді рушія на доменні фрагменти: текст без
        розмітки й позиції підсвічених слів."""
        snippets = []
        for field_name, fragments in raw.items():
            for fragment in fragments:
                text: list[str] = []
                highlights: list[tuple[int, int]] = []
                position = last = 0
                for match in _MARK.finditer(fragment):
                    text.append(fragment[last:match.start()])
                    position += match.start() - last
                    highlights.append((position, position + len(match.group(1))))
                    text.append(match.group(1))
                    position += len(match.group(1))
                    last = match.end()
                text.append(fragment[last:])
                snippets.append(Snippet(field_name, "".join(text), tuple(highlights)))
        return tuple(snippets)


def _plain(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value
