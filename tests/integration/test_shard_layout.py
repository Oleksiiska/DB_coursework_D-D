"""Розміщення за шардами на справжньому кластері (етап E).

Тест нічого не міняє в розміщенні зон системи: перепризначення зон відбилося б
на роботі кластера. Перевіряється читання зон і фрагментів шардованої колекції
та те, що повторне призначення чинної кількості шардів не шле жодної команди.

    MONGO_URI=mongodb://localhost:27017 python -m pytest tests/integration/test_shard_layout.py
"""

from __future__ import annotations

import os
import uuid

import pytest

from app.infrastructure.config import Container, Settings
from app.infrastructure.persistence import MongoShardLayout
from tools.shard_bench.cluster import ZoneLayout

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif("MONGO_URI" not in os.environ, reason="потребує MONGO_URI"),
]


async def test_layout_reads_zones_and_chunks_and_repeating_the_current_count_changes_nothing() -> None:
    container = Container(Settings.from_env())
    await container.connect_documents()
    client = container.documents_database().client
    database = f"dnd_test_layout_{uuid.uuid4().hex[:8]}"
    zones = ZoneLayout(client, database)
    shards = await zones.shards()
    if len(shards) < 3:
        await container.shutdown()
        pytest.skip("потрібен шардований кластер із трьох шардів (docker-compose.cluster.yml)")
    control = MongoShardLayout(client, database)
    try:
        await zones.prepare("adventures", shards[:3])  # шардована колекція з фрагментами на шардах
        layout = await control.layout()
        assert layout.available and layout.shards == tuple(shards[:3])
        assert set(layout.zones) == {"zone1", "zone2", "zone3"} and all(layout.zones.values())
        assert sum(layout.chunks["adventures"].values()) >= 3 and layout.chunks["adventure_activity"] == {}
        assert layout.in_use in (None, 1, 2, 3)
        if layout.in_use is not None:  # чинне стандартне розміщення: повторне призначення — без змін
            again = await control.assign(layout.in_use)
            assert again.zones == layout.zones and again.in_use == layout.in_use
    finally:
        await zones.drop("adventures")
        await zones.release(shards[:3])
        await client.drop_database(database)
        await container.shutdown()
