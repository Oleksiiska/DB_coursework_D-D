"""Моделі OGM, Redis OM і Elasticsearch DSL (етап 17) узгоджені із запитами
адаптерів: назви міток, ключів, типів ребер і полів індексів однакові."""

from __future__ import annotations

import re

import pytest

from app.domain.values import SortOrder
from app.infrastructure.persistence import graph_adapter
from app.infrastructure.persistence.orm.graph import NODE_MODELS, InvolvesRel
from app.infrastructure.persistence.orm.search import INDEX_DOCUMENTS, index_properties
from app.infrastructure.persistence.orm.sessions import SessionRecord
from app.infrastructure.persistence.search_adapter import (
    INDEX_DEFINITIONS,
    POPULARITY_FIELDS,
    SearchIndexAdapter,
)

LABELS = {model.__label__: model for model in NODE_MODELS}


def _cypher_texts() -> list[str]:
    texts = [graph_adapter.ADVENTURE_NODES_QUERY, graph_adapter.REMOVE_PARTICIPATIONS_QUERY,
             graph_adapter.PRUNE_CO_AUTHORS_QUERY, graph_adapter.SIMILAR_QUERY,
             graph_adapter.CHAIN_THROUGH_QUERY, graph_adapter.CHAIN_IN_SETTING_QUERY]
    texts += [query for _, query in graph_adapter.ADVENTURE_EDGE_QUERIES]
    texts += list(graph_adapter.MERGE_QUERIES.values())
    return texts


def test_every_node_key_of_the_write_path_is_unique_in_the_ogm_model() -> None:
    """MERGE за ключем іде через обмеження унікальності, яке створює OGM."""
    for label, key in graph_adapter.NODE_KEYS.values():
        model = LABELS[label]
        prop = model.defined_properties(aliases=False, rels=False)[key]
        assert prop.unique_index, f"{label}.{key}"


def test_labels_and_relationship_types_in_cypher_are_declared_by_the_model() -> None:
    text = "\n".join(_cypher_texts())
    labels = set(re.findall(r"\(\w*:(\w+)", text))
    types_ = set(re.findall(r"\[\w*:(\w+)", text)) | set(re.findall(r"\|(\w+)\]", text)) | {
        t for group in re.findall(r"\[:(\w+(?:\|\w+)+)\]", text) for t in group.split("|")}
    declared_types = {rel.definition["relation_type"] for model in NODE_MODELS
                      for rel in model.defined_properties(aliases=False, rels=True, properties=False).values()}
    assert labels <= set(LABELS), labels - set(LABELS)
    assert types_ <= declared_types, types_ - declared_types
    assert InvolvesRel.defined_properties()["instances"]


def test_session_record_keys_live_under_their_own_prefix() -> None:
    assert SessionRecord.make_primary_key("abc") == "auth:session:abc"
    assert set(SessionRecord.model_fields) >= {"user_id", "login", "role", "issued_at"}


def test_index_definitions_come_from_the_dsl_documents() -> None:
    for kind, document in INDEX_DOCUMENTS.items():
        assert INDEX_DEFINITIONS[kind]["properties"] == index_properties(kind)
        assert document._doc_type.mapping.to_dict()["dynamic"] is False
    adventures = INDEX_DEFINITIONS["adventures"]["properties"]
    assert all(adventures[name]["type"] in ("integer", "float") for name in POPULARITY_FIELDS)


def test_popularity_sorts_and_the_ingest_source_leaves_popularity_alone() -> None:
    adapter = SearchIndexAdapter(None, "adventures_idx")
    from app.domain.values import AdventureFilters, Page

    body = adapter.build_query("", AdventureFilters(), Page(), SortOrder.LIKES)
    assert body["sort"][0] == {"likes_count": {"order": "desc", "missing": "_last"}}
    body = adapter.build_query("", AdventureFilters(), Page(), SortOrder.DOWNLOADS)
    assert body["sort"][0] == {"downloads_count": {"order": "desc", "missing": "_last"}}
    assert adapter.index_settings() == {"number_of_shards": 1, "number_of_replicas": 0}
    assert SearchIndexAdapter(None, "adventures_idx", refresh_interval="30s").index_settings()["refresh_interval"] == "30s"


async def test_index_many_never_overwrites_popularity(monkeypatch) -> None:
    """Повторна індексація пригоди не пише полів популярності: їх веде лише
    часткове оновлення синхронізації активності."""
    import elasticsearch.helpers

    sent: list = []

    async def fake_bulk(client, actions, chunk_size, raise_on_error):
        sent.extend(actions)
        return len(sent), []

    monkeypatch.setattr(elasticsearch.helpers, "async_bulk", fake_bulk)
    adapter = SearchIndexAdapter(None, "adventures_idx")
    await adapter.index_many([{"id": "a1", "title": "T", "likes_count": 99}])
    assert sent[0]["_source"] == {"title": "T"}


async def test_update_popularity_is_a_partial_update(monkeypatch) -> None:
    import elasticsearch.helpers

    sent: list = []
    outcome: dict = {"errors": []}

    async def fake_bulk(client, actions, chunk_size, raise_on_error):
        actions = list(actions)
        sent.extend(actions)
        return len(actions) - len(outcome["errors"]), outcome["errors"]

    monkeypatch.setattr(elasticsearch.helpers, "async_bulk", fake_bulk)
    adapter = SearchIndexAdapter(None, "adventures_idx")
    rows = [{"id": "a1", "likes_count": 3, "downloads_count": 7, "user_rating_avg": 4.5, "user_reviews_count": 2}]
    assert await adapter.update_popularity(rows) == 1
    assert sent[0]["_op_type"] == "update" and sent[0]["doc"] == {
        "likes_count": 3, "downloads_count": 7, "user_rating_avg": 4.5, "user_reviews_count": 2}
    outcome["errors"] = [{"update": {"_id": "a1", "status": 404}}]
    assert await adapter.update_popularity(rows) == 0  # документа ще немає — не помилка
    outcome["errors"] = [{"update": {"_id": "a1", "status": 503}}]
    with pytest.raises(ConnectionError, match="код 503"):
        await adapter.update_popularity(rows)
