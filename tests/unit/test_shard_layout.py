"""Розміщення даних за шардами (етап E): сценарій адміністратора й адаптер над `mongos`.

Сценарій перевіряється на фейку порту `ShardLayoutControl`, адаптер — на
підробленій базі `config` із зонами й фрагментами; кластера тут не потрібно.
"""

from __future__ import annotations

import logging

import pytest

from app.application.commands import ConfigureShardLayoutHandler
from app.application.dto import PrincipalDTO
from app.domain.errors import AccessDenied, AuthenticationRequired, Conflict, StorageUnavailable, ValidationError
from app.domain.values import Permission, Role, ShardLayout, permissions_of
from tests.unit.fakes import FakeShardLayout

ADMIN = PrincipalDTO.of("u-admin", "admin", Role.ADMIN)
USER = PrincipalDTO.of("u-bob", "bob", Role.USER)


def handler(available: bool = True, in_use: int = 3) -> tuple[ConfigureShardLayoutHandler, FakeShardLayout]:
    control = FakeShardLayout(available=available, in_use=in_use)
    return ConfigureShardLayoutHandler(control), control


def test_only_the_admin_role_may_configure() -> None:
    assert Permission.CONFIGURE in permissions_of(Role.ADMIN)
    assert Permission.CONFIGURE not in permissions_of(Role.USER)


async def test_guest_gets_401_and_user_gets_403_on_both_methods() -> None:
    use_case, control = handler()
    for call in (lambda actor: use_case.current(actor), lambda actor: use_case.handle(1, actor)):
        with pytest.raises(AuthenticationRequired):
            await call(None)
        with pytest.raises(AccessDenied):
            await call(USER)
    assert control.calls == []  # відмова до будь-якої зміни


async def test_current_layout_is_mapped_to_the_dto() -> None:
    use_case, _ = handler()
    layout = await use_case.current(ADMIN)
    assert layout.available and layout.shards == ["shard1", "shard2", "shard3"]
    assert layout.zones == {"zone1": ["shard1"], "zone2": ["shard2"], "zone3": ["shard3"]}
    assert layout.chunks == {"adventures": {"shard1": 4, "shard2": 4, "shard3": 4}}
    assert (layout.in_use, layout.settled, layout.draining) == (3, True, 0)


async def test_reducing_shards_returns_at_once_and_shows_the_drain() -> None:
    use_case, control = handler()
    layout = await use_case.handle(1, ADMIN)
    assert control.calls == [1]
    assert layout.zones == {"zone1": ["shard1"], "zone2": ["shard1"], "zone3": ["shard1"]}
    assert (layout.in_use, layout.settled, layout.draining) == (1, False, 8)  # на shard2 і shard3 ще 2×4 фрагменти
    control.settle()  # балансувальник переніс усе
    done = await use_case.current(ADMIN)
    assert (done.settled, done.draining, done.chunks["adventures"]) == (True, 0, {"shard1": 12, "shard2": 0, "shard3": 0})


async def test_two_shards_keep_zone_one_apart_and_share_the_rest() -> None:
    use_case, _ = handler()
    layout = await use_case.handle(2, ADMIN)
    assert layout.zones == {"zone1": ["shard1"], "zone2": ["shard2"], "zone3": ["shard2"]}
    assert (layout.in_use, layout.draining) == (2, 4)


async def test_returning_to_three_shards_is_possible_and_repeating_is_a_noop() -> None:
    use_case, control = handler(in_use=1)
    assert (await use_case.current(ADMIN)).in_use == 1
    back = await use_case.handle(3, ADMIN)
    assert back.in_use == 3 and control.calls == [3]
    again = await use_case.handle(3, ADMIN)  # те саме значення: зони не перепризначаються вдруге
    assert again.in_use == 3 and control.calls == [3]


@pytest.mark.parametrize("shards", [0, 4, -1, 10])
async def test_shard_count_outside_one_to_three_is_a_validation_error(shards: int) -> None:
    use_case, control = handler()
    with pytest.raises(ValidationError) as error:
        await use_case.handle(shards, ADMIN)
    assert error.value.entity == "shards" and control.calls == []


async def test_unsharded_deployment_is_a_conflict_not_a_crash() -> None:
    use_case, control = handler(available=False)
    layout = await use_case.current(ADMIN)
    assert (layout.available, layout.shards, layout.in_use) == (False, [], None)
    with pytest.raises(Conflict, match="не шардований"):
        await use_case.handle(2, ADMIN)
    assert control.calls == []


async def test_asking_for_more_shards_than_the_cluster_has_is_a_conflict() -> None:
    class TwoShards:
        calls: list[int] = []

        async def layout(self) -> ShardLayout:
            return ShardLayout(available=True, shards=("shard1", "shard2"), in_use=None)

        async def assign(self, shards: int) -> ShardLayout:
            self.calls.append(shards)
            return await self.layout()

    control = TwoShards()
    with pytest.raises(Conflict, match="2 шарди"):
        await ConfigureShardLayoutHandler(control).handle(3, ADMIN)
    assert control.calls == []


async def test_a_change_is_a_warning_in_the_log_with_the_admin_login(caplog) -> None:
    use_case, _ = handler()
    with caplog.at_level(logging.INFO, logger="api"):
        await use_case.current(ADMIN)
        assert not caplog.records  # читання не потрапляє в журнал змін
        await use_case.handle(2, ADMIN)
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "3 → 2" in warnings[0].getMessage() and "admin" in warnings[0].getMessage()


# --------------------------------------------------------------------------
# Адаптер над mongos: зони й фрагменти беруться з бази config
# --------------------------------------------------------------------------


class Cursor:
    def __init__(self, rows) -> None:
        self._rows = list(rows)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._rows:
            raise StopAsyncIteration
        return self._rows.pop(0)


class Collection:
    def __init__(self, rows) -> None:
        self.rows = rows

    def find(self, *_):
        return Cursor(self.rows)

    async def find_one(self, query):
        return next((r for r in self.rows if r["_id"] == query["_id"]), None)

    async def aggregate(self, pipeline):
        uuid = pipeline[0]["$match"]["uuid"]
        counts: dict[str, int] = {}
        for chunk in self.rows:
            if chunk["uuid"] == uuid:
                counts[chunk["shard"]] = counts.get(chunk["shard"], 0) + 1
        return Cursor({"_id": shard, "n": n} for shard, n in counts.items())


class FakeMongos:
    """`mongos` із трьома шардами, зонами zone1–3 і по 3 фрагменти на шард."""

    def __init__(self, sharded: bool = True) -> None:
        from pymongo.errors import OperationFailure

        self._failure = OperationFailure
        self.sharded = sharded
        self.shards = [{"_id": f"shard{i}", "tags": [f"zone{i}"]} for i in (1, 2, 3)]
        self.chunks = [{"uuid": uuid, "shard": f"shard{i}"} for uuid in ("a", "b") for i in (1, 2, 3) for _ in range(3)]
        self.commands: list[tuple] = []
        self.compliant = True
        self.fail_on: str | None = None
        self.admin = self
        self.config = type("Config", (), {})()
        self.config.shards, self.config.chunks = Collection(self.shards), Collection(self.chunks)
        self.config.collections = Collection([{"_id": "dnd.adventures", "uuid": "a"},
                                              {"_id": "dnd.adventure_activity", "uuid": "b"}])

    def __getitem__(self, name: str):
        assert name == "config"
        return self.config

    async def command(self, name, value=1, **kwargs):
        from pymongo.errors import AutoReconnect

        self.commands.append((name, value, kwargs.get("zone")))
        if self.fail_on == name:
            raise AutoReconnect("mongos недоступний")
        if name == "listShards":
            if not self.sharded:
                raise self._failure("not running with --configsvr / no shards")
            return {"shards": [{"_id": shard["_id"]} for shard in self.shards], "ok": 1}
        if name == "addShardToZone":
            next(s for s in self.shards if s["_id"] == value)["tags"].append(kwargs["zone"])
        if name == "removeShardFromZone":
            next(s for s in self.shards if s["_id"] == value)["tags"].remove(kwargs["zone"])
        if name == "balancerCollectionStatus":
            return {"balancerCompliant": self.compliant,
                    "firstComplianceViolation": None if self.compliant else "zoneViolation"}
        return {"ok": 1}

    def balance_to_zones(self) -> None:
        """Балансувальник переніс фрагменти на шарди своїх зон."""
        owners = {zone: shard["_id"] for shard in self.shards for zone in shard["tags"]}
        per_namespace: dict[str, list[dict]] = {}
        for chunk in self.chunks:
            per_namespace.setdefault(chunk["uuid"], []).append(chunk)
        for chunks in per_namespace.values():
            for position, chunk in enumerate(chunks):
                chunk["shard"] = owners[f"zone{position % 3 + 1}"]
        self.compliant = True


def adapter(cluster: FakeMongos):
    from app.infrastructure.persistence import MongoShardLayout

    return MongoShardLayout(cluster, "dnd")


async def test_adapter_reads_shards_zones_and_chunks_per_collection() -> None:
    layout = await adapter(FakeMongos()).layout()
    assert layout.available and layout.shards == ("shard1", "shard2", "shard3")
    assert layout.zones == {"zone1": ("shard1",), "zone2": ("shard2",), "zone3": ("shard3",)}
    assert layout.chunks == {"adventures": {"shard1": 3, "shard2": 3, "shard3": 3},
                             "adventure_activity": {"shard1": 3, "shard2": 3, "shard3": 3}}
    assert (layout.in_use, layout.moving, layout.settled) == (3, 0, True)


async def test_adapter_reports_a_single_node_deployment_as_not_sharded() -> None:
    layout = await adapter(FakeMongos(sharded=False)).layout()
    assert layout == ShardLayout(available=False)


async def test_adapter_adds_the_new_shard_to_a_zone_before_removing_the_old_one() -> None:
    cluster = FakeMongos()
    layout = await adapter(cluster).assign(1)
    changes = [c for c in cluster.commands if c[0] in ("addShardToZone", "removeShardFromZone")]
    assert changes == [("addShardToZone", "shard1", "zone2"), ("addShardToZone", "shard1", "zone3"),
                       ("removeShardFromZone", "shard2", "zone2"), ("removeShardFromZone", "shard3", "zone3")]
    assert layout.in_use == 1 and layout.zones["zone3"] == ("shard1",)


async def test_adapter_shows_the_drain_until_the_balancer_is_done() -> None:
    cluster = FakeMongos()
    cluster.compliant = False
    layout = await adapter(cluster).assign(1)
    # дві колекції × по 3 фрагменти на shard2 і shard3, що вже не обслуговують зон
    assert (layout.moving, layout.settled) == (12, False)
    cluster.balance_to_zones()
    done = await adapter(cluster).layout()
    assert (done.moving, done.settled, done.in_use) == (0, True, 1)
    assert done.chunks["adventures"] == {"shard1": 9}


async def test_adapter_is_not_settled_while_zones_are_violated_even_on_a_serving_shard() -> None:
    """3 → 1 → 3: фрагменти зон 2 і 3 ще лежать на shard1, який теж у цілі."""
    cluster = FakeMongos()
    await adapter(cluster).assign(1)
    cluster.balance_to_zones()
    cluster.compliant = False
    back = await adapter(cluster).assign(3)
    assert back.in_use == 3 and back.moving == 0 and back.settled is False
    cluster.balance_to_zones()
    assert (await adapter(cluster).layout()).settled is True


async def test_adapter_ignores_zones_that_are_not_the_systems_own() -> None:
    """Зони заміру (bench-*) і чужі теги на шардах не впливають ні на розміщення, ні на «порожніє»."""
    cluster = FakeMongos()
    await adapter(cluster).assign(1)
    cluster.shards[1]["tags"].append("bench-shard2")  # shard2 лишається зайнятим заміром, але зон системи не обслуговує
    layout = await adapter(cluster).layout()
    assert layout.zones == {"zone1": ("shard1",), "zone2": ("shard1",), "zone3": ("shard1",)}
    assert (layout.in_use, layout.moving) == (1, 12)  # фрагменти shard2 і shard3 (по 3 у двох колекціях) однаково переносяться


async def test_adapter_without_standard_assignment_has_no_in_use() -> None:
    cluster = FakeMongos()
    cluster.shards[0]["tags"].append("zone2")  # zone2 лежить на двох шардах: не стандартне розміщення
    assert (await adapter(cluster).layout()).in_use is None


async def test_adapter_turns_driver_failures_into_storage_unavailable() -> None:
    cluster = FakeMongos()
    cluster.fail_on = "balancerCollectionStatus"
    with pytest.raises(StorageUnavailable, match="розміщення даних"):
        await adapter(cluster).layout()
    cluster = FakeMongos()
    cluster.fail_on = "addShardToZone"
    with pytest.raises(StorageUnavailable, match="зони не перепризначено"):
        await adapter(cluster).assign(1)


def test_domain_value_accepts_exactly_one_two_and_three() -> None:
    assert ShardLayout.VALID_COUNTS == (1, 2, 3)
    assert ShardLayout(available=False).shards == ()
