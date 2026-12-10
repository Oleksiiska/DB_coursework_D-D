"""Об'єктне відображення сховищ (етап 17) на справжніх сховищах: схема графа з
моделі OGM і обходи засобами OGM, індекс пошуку з опису DSL, часткове
оновлення популярності, моделі ODM на справжньому MongoDB.

    GRAPH_URI=bolt://localhost:7687 SEARCH_URL=http://localhost:9200 MONGO_URI=mongodb://localhost:27017 \\
    python -m pytest tests/integration/test_orm.py
"""

from __future__ import annotations

import os
import uuid

import pytest

from app.domain.values import AdventureFilters, Page, SortOrder

pytestmark = pytest.mark.integration


def _needs(*names: str):
    missing = [n for n in names if n not in os.environ]
    return pytest.mark.skipif(bool(missing), reason=f"потребує {', '.join(missing)}")


@_needs("GRAPH_URI")
async def test_graph_schema_and_traversals_through_the_ogm() -> None:
    from neo4j import AsyncGraphDatabase

    from app.infrastructure.persistence import GraphAdapter

    driver = AsyncGraphDatabase.driver(os.environ["GRAPH_URI"], auth=None)
    adapter = GraphAdapter(driver)
    p = uuid.uuid4().hex[:8]
    try:
        await adapter.ensure_schema()
        await adapter.ensure_schema()  # повторне створення схеми нічого не змінює
        records, _, _ = await driver.execute_query("SHOW CONSTRAINTS YIELD labelsOrTypes, properties")
        unique = {(r["labelsOrTypes"][0], r["properties"][0]) for r in records}
        assert {("Adventure", "adventure_id"), ("Author", "author_id"), ("Tag", "name")} <= unique
        await adapter.merge_nodes_and_edges([
            {"kind": "adventure", "id": f"{p}-adv{i}", "title": f"Adventure {i}", "setting_id": None,
             "author_ids": [f"{p}-a1", f"{p}-a2"] if i == 1 else [f"{p}-a1"], "tags": [], "monster_ids": [f"{p}-goblin"]}
            for i in range(1, 4)
        ])
        assert await adapter.co_authors(f"{p}-a1") == [f"{p}-a2"]
        assert await adapter.co_authors(f"{p}-nobody") == []
        found = await adapter.adventures_with_monster(f"{p}-goblin", limit=2)
        assert found == [(f"{p}-adv1", "Adventure 1"), (f"{p}-adv2", "Adventure 2")]
    finally:
        await driver.execute_query("MATCH (n) WHERE any(k IN ['adventure_id','author_id','monster_id'] "
                                   "WHERE n[k] STARTS WITH $p) DETACH DELETE n", p=p)
        await driver.close()


@_needs("SEARCH_URL")
async def test_index_from_dsl_and_partial_popularity_update() -> None:
    from elasticsearch import AsyncElasticsearch

    from app.infrastructure.persistence import SearchIndexAdapter

    client = AsyncElasticsearch(os.environ["SEARCH_URL"])
    name = f"test_{uuid.uuid4().hex[:8]}_adventures_idx"
    index = SearchIndexAdapter(client, name, refresh_interval="1s")
    try:
        await index.ensure_index()
        await index.ensure_index()  # наявний індекс: лише доповнення відображення
        mapping = (await client.indices.get_mapping(index=name))[name]["mappings"]
        assert mapping["dynamic"] in (False, "false") and mapping["properties"]["likes_count"]["type"] == "integer"
        await index.index_many([{"id": "a1", "title": "Cursed Village", "_version": 100},
                                {"id": "a2", "title": "Dragon Lair", "_version": 100}])
        assert await index.update_popularity([
            {"id": "a2", "likes_count": 9, "downloads_count": 1, "user_rating_avg": 5.0, "user_reviews_count": 1},
            {"id": "missing", "likes_count": 1, "downloads_count": 0, "user_rating_avg": None, "user_reviews_count": 0},
        ]) == 1
        await client.indices.refresh(index=name)
        stored = (await client.get(index=name, id="a2"))["_source"]
        assert stored["title"] == "Dragon Lair" and stored["likes_count"] == 9  # решта полів не змінилася
        hits = await index.search("", AdventureFilters(), Page(), SortOrder.LIKES)
        assert hits.ids[0] == "a2"
        await index.index_many([{"id": "a2", "title": "Dragon Lair", "_version": 100}])  # повторна доставка
        assert (await client.get(index=name, id="a2"))["_source"]["likes_count"] == 9
    finally:
        await client.options(ignore_status=404).indices.delete(index=name)
        await client.close()


@_needs("MONGO_URI")
async def test_odm_models_bind_and_index_a_real_database() -> None:
    from app.infrastructure.config import Container, Settings
    from app.infrastructure.persistence.orm import UserDocument, bind_document_models

    container = Container(Settings.from_env({**os.environ, "MONGO_DATABASE": "dnd_test_orm"}))
    await container.connect_documents()
    try:
        database = container.documents_database()
        await bind_document_models(database, create_indexes=True)
        indexes = await database["users"].index_information()
        assert indexes["login_unique"]["unique"] is True
        assert "author_ids_1_published_year_-1" in await database["adventures"].index_information()
        assert UserDocument.get_pymongo_collection().name == "users"
    finally:
        await container.documents_database().client.drop_database("dnd_test_orm")
        await container.shutdown()
