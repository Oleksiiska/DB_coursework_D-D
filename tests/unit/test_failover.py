"""Демонстрація відмови шарда (етап F): перевірочні документи й звірка сховищ — без сховищ."""

from __future__ import annotations

import pytest

from app.application.dto import ReconcileRequestDTO
from app.application.queries import ReconcileDocumentsHandler
from app.domain.errors import PartialRead
from app.domain.services import ShardKeyService
from app.domain.values import DocumentKind
from tests.unit.fakes import FakeGraphRepository, FakeSearchIndex, InMemoryAdventureRepository, repository_registry
from tools.failover.__main__ import parse_args, probe_document


async def test_probe_documents_pass_the_write_path_and_cover_every_zone() -> None:
    """Перевірочні пригоди проходять той самий шлях запису, що й згенеровані,
    і потрапляють у всі зони — відмова будь-якого шарда їх зачіпає."""
    from tests.unit.fakes import FakeDataQualityLog, FakeMetricsSink
    from app.application.commands import IngestDocumentHandler
    from app.domain.services import DocumentValidator, EnvironmentClassifier, VocabularyNormalizer

    repositories = repository_registry()
    indexes = {k: FakeSearchIndex() for k in DocumentKind if k.is_indexed}
    graph = FakeGraphRepository()
    handler = IngestDocumentHandler(
        repositories=repositories, indexes=indexes, graph=graph, metrics=FakeMetricsSink(),
        quality_log=FakeDataQualityLog(), validator=DocumentValidator(), shard_keys=ShardKeyService(),
        classifier=EnvironmentClassifier(), vocabulary=VocabularyNormalizer({}))
    documents = [probe_document("r1", n) for n in range(60)]
    report = await handler.handle(documents, "generated")
    assert report.saved == 60 and report.rejected == 0
    keys = ShardKeyService()
    assert {keys.shard_for(d["adventure_id"]) for d in documents} == {0, 1, 2}
    reconcile = ReconcileDocumentsHandler(repositories, indexes, graph)
    result = await reconcile.handle(ReconcileRequestDTO(DocumentKind.ADVENTURE, [d["adventure_id"] for d in documents]))
    assert (result.checked, result.lost, result.unavailable) == (60, 0, [])


async def test_reconcile_reports_missing_documents_per_store() -> None:
    repositories = repository_registry()
    adventures = repositories[DocumentKind.ADVENTURE]
    from workers.storage_check import StorageCheck

    stored = [StorageCheck.sample(ShardKeyService()) for _ in range(3)]
    await adventures.add_many(stored)
    ids = [a.adventure_id for a in stored]
    index = FakeSearchIndex()
    await index.index_many([{"id": ids[0]}, {"id": ids[1]}])
    graph = FakeGraphRepository()
    await graph.merge_nodes_and_edges([{"kind": "adventure", "id": i} for i in ids])
    result = await ReconcileDocumentsHandler(repositories, {DocumentKind.ADVENTURE: index}, graph).handle(
        ReconcileRequestDTO(DocumentKind.ADVENTURE, ids + ["missing"]))
    assert result.missing_documents == ["missing"] and sorted(result.missing_index) == sorted([ids[2], "missing"])
    assert result.missing_graph == ["missing"] and result.lost == 2


async def test_reconcile_does_not_count_an_unavailable_zone_as_lost() -> None:
    class Partial(InMemoryAdventureRepository):
        async def get_many(self, ids):
            found = await super().get_many(ids[:1])
            raise PartialRead("zone2 недоступна", found, list(ids[1:]), ("zone2",))

    repositories = {**repository_registry(), DocumentKind.ADVENTURE: Partial()}
    result = await ReconcileDocumentsHandler(repositories, {DocumentKind.ADVENTURE: FakeSearchIndex()},
                                             FakeGraphRepository()).handle(
        ReconcileRequestDTO(DocumentKind.ADVENTURE, ["a", "b"]))
    assert result.unavailable == ["b"] and result.unavailable_partitions == ["zone2"]
    assert result.missing_documents == ["a"]  # перший документ справді відсутній


def test_failover_arguments() -> None:
    assert parse_args(["probe", "--run", "r", "--rate", "5", "--seconds", "10"]).rate == 5
    assert parse_args(["status"]).run is None
    with pytest.raises(SystemExit):
        parse_args(["probe", "--run", "r", "--rate", "0"])
    with pytest.raises(SystemExit):
        parse_args(["mark", "--run", "r", "--event", "exploded"])


async def test_verify_refuses_an_incomplete_registry(capsys) -> None:
    """Реєстр без частини ключів дав би хибне «втрат 0»: звірка відмовляється."""
    import fakeredis

    from tools.failover.__main__ import EVENTS_KEY, IDS_KEY, verify

    redis = fakeredis.FakeAsyncRedis()

    class Container:
        def redis(self):
            return redis

        async def build_adapters(self):  # до сховищ справа не доходить
            raise AssertionError("звірка не мала початися")

    await redis.sadd(IDS_KEY.format("r"), "probe-r-000000", "probe-r-000001")
    await redis.hset(EVENTS_KEY.format("r"), "published", 3)
    assert await verify(parse_args(["verify", "--run", "r"]), Container()) == 2
    assert "реєстр неповний" in capsys.readouterr().err
