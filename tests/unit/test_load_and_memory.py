"""Поведінка під навантаженням і на межі пам'яті (п. 4.8, ризики R18, R19).

Вимоги викладача на захисті: система не падає, а зменшує навантаження;
повідомляє, скільки може записувати; підлаштовується під навантаження; коли
пам'ять на межі — призупиняє джерела й відповідає помилкою з причиною.
Перевірено без сховищ: пороги пам'яті з гістерезисом, регулятор швидкості
генератора (збіжність до пропускної здатності), фонове читання з не більше
ніж 20 % повторів, пауза джерел, відмови 503 і зрізи для панелі й сторінки
«Система».
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from types import SimpleNamespace

import pytest

from app.application.commands import ConfigureRateHandler, ConfigureReadRateHandler
from app.application.dto import RateSettingDTO, ReadRateSettingDTO
from app.application.queries import GetLiveStatsHandler, GetSystemStateHandler
from app.domain.errors import ResourceExhausted, ValidationError
from app.domain.services import MemoryPolicy, RateGovernor, ShadowReadPlanner, ShardKeyService
from app.domain.services.memory_policy import format_bytes
from app.domain.values import MemoryState
from tests.unit.fakes import (
    FakeCacheStore,
    FakeClusterInspector,
    FakeLogJournal,
    FakeMetricsSink,
    FakeQueue,
    InMemoryAdventureRepository,
    ListSource,
)
from workers import BackpressurePublisher
from workers.generator_worker import GeneratorWorker
from workers.reader_worker import ReaderWorker

MB = 2**20


def redis_at(share: float, limit: int = 256 * MB) -> MemoryState:
    return MemoryState(redis_used=int(limit * share), redis_max=limit)


class StaticMonitor:
    """Порт ResourceMonitor: зрізи по черзі, останній — назавжди."""

    def __init__(self, *states: MemoryState) -> None:
        self.states = list(states) or [MemoryState()]
        self.calls = 0

    async def memory(self) -> MemoryState:
        self.calls += 1
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]


# --------------------------------------------------------------------------
# Пороги пам'яті
# --------------------------------------------------------------------------


def test_memory_policy_pauses_at_the_upper_threshold_and_resumes_below_the_lower_one() -> None:
    policy = MemoryPolicy()
    assert policy.pressure(redis_at(0.79)) is None
    reason = policy.pressure(redis_at(0.83))
    assert reason == "пам'ять Redis 83 % від межі 256 МБ (поріг паузи 80 %)"
    # гістерезис: пауза триває до спаду нижче 70 %, тож біля межі джерело не «тремтить»
    assert policy.pressure(redis_at(0.75), paused=True) is not None
    assert policy.pressure(redis_at(0.69), paused=True) is None
    assert policy.pressure(redis_at(0.75), paused=False) is None


def test_memory_policy_watches_the_machine_and_optionally_the_own_container() -> None:
    policy = MemoryPolicy()
    host = MemoryState(host_total=8 * 2**30, host_available=int(0.08 * 8 * 2**30))
    assert policy.pressure(host).startswith("вільної пам'яті машини 8 % (655 МБ з 8,0 ГБ")
    almost = MemoryState(host_total=100, host_available=12)
    assert policy.pressure(almost) is None and policy.pressure(almost, paused=True) is not None
    process = MemoryState(process_rss=950 * MB, process_limit=1000 * MB)
    assert policy.pressure(process).startswith("процес займає 95 % своєї межі пам'яті")
    # джерелам власна межа не важить: їхня пам'ять не росте з навантаженням
    assert policy.pressure(process, own_process=False) is None
    assert policy.pressure(MemoryState()) is None  # нічого не відомо — тиску немає
    assert (format_bytes(None), format_bytes(256 * MB), format_bytes(3 * 2**29)) == ("—", "256 МБ", "1,5 ГБ")


def test_memory_state_shares_are_unknown_without_a_limit() -> None:
    state = MemoryState(redis_used=10, redis_max=None, host_total=0, host_available=5, process_rss=5)
    assert (state.redis_share, state.host_free_share, state.process_share) == (None, None, None)
    assert redis_at(0.5).to_dict()["redis_share"] == 0.5


# --------------------------------------------------------------------------
# Регулятор швидкості генератора
# --------------------------------------------------------------------------


def simulate(capacity: float, target: float, seconds: float = 120.0, enabled: bool = True,
             dt: float = 0.5) -> tuple[RateGovernor, float, list]:
    """Черга з межею 50 пакетів по 500 документів, сховища записують `capacity`
    док/с, швидкість запису — середнє за 5 с, як у MetricsSink.rates()."""
    governor, queue, limit, now = RateGovernor(), 0.0, 25_000.0, 0.0
    saved: list[float] = []
    steps = []
    for _ in range(int(seconds / dt)):
        window = saved[-int(5 / dt):]
        step = governor.update(target, queue / limit, sum(window) / 5, None, now, enabled=enabled)
        if queue <= limit:  # зворотний тиск: понад межу джерело стоїть
            queue += step.effective * dt
        written = min(capacity * dt, queue)
        queue -= written
        saved.append(written)
        steps.append(step)
        now += dt
    return governor, queue / limit, steps


def test_governor_settles_on_the_write_capacity_when_the_target_is_out_of_reach() -> None:
    """Задано 5000 док/с, сховища встигають 300: генератор працює на ~300, черга
    — біля 20 % межі, панель знає межу запису («можна записувати ≈ 300»)."""
    governor, share, steps = simulate(capacity=300, target=5000)
    assert governor.capacity == pytest.approx(300, rel=0.05)
    assert governor.effective == pytest.approx(300, rel=0.25)
    assert 0.05 <= share <= 0.5
    last = steps[-1]
    assert last.throttled and last.mode in ("probe", "hold", "drain") and last.target == 5000
    assert last.to_dict()["capacity"] == pytest.approx(300, rel=0.05)


def test_governor_reaches_the_target_when_the_stores_keep_up() -> None:
    governor, share, steps = simulate(capacity=3000, target=500)
    assert governor.effective == 500 and steps[-1].mode == "full" and not steps[-1].throttled
    assert share < 0.05


def test_without_the_governor_the_source_runs_at_the_target_and_the_capacity_is_still_measured() -> None:
    governor, share, steps = simulate(capacity=300, target=5000, enabled=False)
    assert {s.mode for s in steps} == {"off"} and steps[-1].effective == 5000
    assert share > 0.9  # чергу стримує лише межа — запізнення в десятки секунд
    assert governor.capacity == pytest.approx(300, rel=0.05)


def test_governor_halves_the_rate_under_memory_pressure_and_reacts_to_new_targets_at_once() -> None:
    governor = RateGovernor()
    assert governor.update(2000, 0.1, 0, None, 0.0).effective == 2000
    step = governor.update(2000, 0.1, 0, "пам'ять Redis 85 %", 2.0)
    assert step.mode == "memory" and step.effective == 1000 and step.throttled
    # між кроками рішення не змінюється
    assert governor.update(2000, 0.9, 0, None, 3.0) is step
    # нижча ціль — одразу; вища — до відомої межі
    assert governor.update(300, 0.3, 250, None, 3.5).effective <= 300
    governor.capacity = 800.0
    assert governor.update(4000, 0.3, 800, None, 3.6).effective == pytest.approx(800)


# --------------------------------------------------------------------------
# Фонове читання: план запитів
# --------------------------------------------------------------------------


def test_shadow_planner_never_exceeds_twenty_percent_repeats() -> None:
    planner = ShadowReadPlanner(rng=random.Random(11))
    fresh_keys: list[str] = []
    for number in range(1, 5001):
        if number % 7 == 0:
            planner.remember([f"adv-{number}-{i}" for i in range(5)])
        request = planner.next()
        if not request.repeat:
            fresh_keys.append(request.key)
        assert planner.repeats / planner.total <= 0.2
    assert 0.15 <= planner.observed_repeat_share <= 0.2
    assert len(fresh_keys) == len(set(fresh_keys))  # нові запити — справді нові
    with pytest.raises(ValueError):
        ShadowReadPlanner(repeat_share=0.25)


def test_shadow_planner_reads_each_remembered_card_once_and_mixes_kinds() -> None:
    planner = ShadowReadPlanner(repeat_share=0.0, rng=random.Random(3))
    planner.remember([f"a{i}" for i in range(5000)])
    requests = [planner.next() for _ in range(2000)]
    cards = [r.adventure_id for r in requests if r.kind == "card"]
    assert len(cards) == len(set(cards))
    assert all(r.key == f"card:{r.adventure_id}" for r in requests if r.kind == "card")
    kinds = {kind: sum(r.kind == kind for r in requests) / len(requests) for kind in ("card", "adventures", "monsters")}
    assert kinds["card"] == pytest.approx(0.5, abs=0.05) and kinds["monsters"] == pytest.approx(0.1, abs=0.03)
    # без ключів карток — пошук пригод, який їх і поставить
    empty = ShadowReadPlanner(rng=random.Random(5))
    assert all(r.kind in ("adventures", "monsters") for r in (empty.next() for _ in range(50)))


# --------------------------------------------------------------------------
# Пауза джерел через пам'ять
# --------------------------------------------------------------------------


async def test_sources_pause_on_memory_pressure_with_hysteresis_and_report_the_cause(caplog) -> None:
    queue, metrics = FakeQueue(), FakeMetricsSink()
    monitor = StaticMonitor(redis_at(0.85), redis_at(0.75), redis_at(0.65))
    outbox = BackpressurePublisher(queue, metrics, limit=50, pause_seconds=0, log=logging.getLogger("generator"),
                                   monitor=monitor)
    with caplog.at_level(logging.INFO, logger="generator"):
        await outbox.publish([{"kind": "adventure"}])
        await outbox.publish([{"kind": "adventure"}])
    assert metrics.counters == {"queue.backpressure": 2, "queue.backpressure.memory": 2}
    assert len(queue.published) == 2 and outbox.memory_reason is None
    messages = [record.getMessage() for record in caplog.records]
    assert messages == ["пам'ять Redis 85 % від межі 256 МБ (поріг паузи 80 %) — публікацію призупинено",
                        "пам'яті знову досить — публікацію відновлено"]


async def test_redis_refusing_the_queue_write_pauses_the_source_instead_of_crashing_it() -> None:
    queue, metrics = FakeQueue(), FakeMetricsSink()
    publish, refused = queue.publish, []

    async def out_of_memory_once(topic, batch):
        if not refused:
            refused.append(True)
            raise ResourceExhausted("Redis відхилив запис черги: пам'ять на межі maxmemory")
        await publish(topic, batch)

    queue.publish = out_of_memory_once
    outbox = BackpressurePublisher(queue, metrics, pause_seconds=0)
    await outbox.publish([{"kind": "adventure"}])
    assert len(queue.published) == 1 and metrics.counters["queue.backpressure.memory"] == 1


# --------------------------------------------------------------------------
# Генератор з регулятором
# --------------------------------------------------------------------------


async def test_generator_runs_at_what_the_stores_can_write_and_publishes_the_decision() -> None:
    cache, metrics, queue = FakeCacheStore(), FakeMetricsSink(), FakeQueue()
    await cache.set("config:generator_rate", b"5000")
    metrics.rate_values = {"ingest.saved.generated": 250.0, "ingest.saved.csv": 50.0, "generator.generated": 4000.0}
    queue.depth = 15  # 30 % межі: черга вже стоїть, швидкість запису — межа сховищ
    source = ListSource([{"kind": "adventure", "origin": "generated"}] * 3)
    await GeneratorWorker(source, queue, cache, metrics, member="me", clock=lambda: 100.0).run()
    assert source.rates[0] == 300
    state = json.loads(cache.store["config:generator_governor"])
    assert (state["mode"], state["capacity"], state["effective"], state["target"]) == ("hold", 300.0, 300.0, 5000.0)
    assert state["throttled"] and cache.ttl["config:generator_governor"] == 10


async def test_generator_without_the_governor_keeps_the_operator_target() -> None:
    cache, metrics, queue = FakeCacheStore(), FakeMetricsSink(), FakeQueue()
    await cache.set("config:generator_rate", b"5000")
    await cache.set("config:generator_adaptive", b"0")
    metrics.rate_values = {"ingest.saved.generated": 300.0}
    queue.depth = 40
    source = ListSource([{"kind": "adventure"}])
    await GeneratorWorker(source, queue, cache, metrics, member="me", clock=lambda: 5.0).run()
    assert source.rates[0] == 5000 and json.loads(cache.store["config:generator_governor"])["mode"] == "off"


async def test_generator_survives_redis_refusing_its_heartbeat() -> None:
    class FullCache(FakeCacheStore):
        async def heartbeat(self, group, member, window_seconds):
            raise ResourceExhausted("Redis не прийняв сигнал живості: пам'ять на межі maxmemory")

    cache, metrics, queue = FullCache(), FakeMetricsSink(), FakeQueue()
    await cache.set("config:generator_rate", b"200")
    source = ListSource([{"kind": "adventure"}])
    await GeneratorWorker(source, queue, cache, metrics, member="me").run()
    assert source.rates[0] == 200 and len(queue.published) == 1


# --------------------------------------------------------------------------
# Процес фонового читання
# --------------------------------------------------------------------------


class FakeSearch:
    def __init__(self, ids: tuple[str, ...] = (), hit: bool = False, gate: asyncio.Event | None = None) -> None:
        self.queries: list = []
        self.ids, self.hit, self.gate = ids, hit, gate

    async def handle(self, query):
        self.queries.append(query)
        if self.gate is not None:
            await self.gate.wait()
        return SimpleNamespace(items=[SimpleNamespace(adventure_id=f"{i}-{len(self.queries)}") for i in self.ids],
                               cache_hit=self.hit)


class FakeCard:
    def __init__(self) -> None:
        self.read: list[str] = []

    async def handle(self, adventure_id: str):
        self.read.append(adventure_id)


class FastReader(ReaderWorker):
    TICK_SECONDS = 0.0


def stepping_clock(worker_box: list, step: float = 0.1, stop_at: float = 3.0, on_stop=None):
    """Годинник, що йде на `step` за кожне звернення й зупиняє процес на `stop_at`."""
    now = [0.0]

    def clock() -> float:
        now[0] += step
        if now[0] >= stop_at and worker_box:
            worker_box[0]._running = False  # noqa: SLF001 — тест керує тривалістю циклу
            if on_stop is not None:
                on_stop()
        return now[0]

    return clock


async def test_reader_reads_at_the_target_rate_in_shadow_mode_with_bounded_repeats() -> None:
    cache, metrics = FakeCacheStore(), FakeMetricsSink()
    await cache.set("config:reader_rate", b"100")
    adventures, monsters, card = FakeSearch(ids=("a", "b", "c")), FakeSearch(hit=True), FakeCard()
    box: list = []
    worker = FastReader(adventures, monsters, card, cache, metrics, planner=ShadowReadPlanner(rng=random.Random(2)),
                        member="me", clock=stepping_clock(box))
    box.append(worker)
    await worker.run()
    counters = metrics.counters
    assert 200 <= counters["reader.requests"] <= 320  # ~100 запитів/с упродовж ~3 с годинника
    assert counters["reader.done"] == counters["reader.requests"] and "reader.errors" not in counters
    assert counters.get("reader.repeats", 0) / counters["reader.requests"] <= 0.2
    assert counters["reader.card"] > 0 and len(card.read) >= counters["reader.card"] - counters.get("reader.repeats", 0)
    assert all(query.shadow for query in adventures.queries + monsters.queries)  # без журналу запитів користувачів
    assert counters["reader.cache_hits"] == counters["reader.monsters"]
    assert {name for name, _ in metrics.latencies} == {"reader.read"}
    assert cache.store["config:reader_instances"] == b"1"


async def test_reader_drops_reads_beyond_the_in_flight_limit_instead_of_queueing_them() -> None:
    cache, metrics, gate = FakeCacheStore(), FakeMetricsSink(), asyncio.Event()
    await cache.set("config:reader_rate", b"200")
    slow = FakeSearch(gate=gate)
    box: list = []
    worker = FastReader(slow, slow, FakeCard(), cache, metrics, max_in_flight=3, member="me",
                        clock=stepping_clock(box, stop_at=1.5, on_stop=gate.set))
    box.append(worker)
    await worker.run()
    assert metrics.counters["reader.requests"] == 3 and metrics.counters["reader.dropped"] > 100
    inflight = metrics.counters["reader.inflight.sum"] / metrics.counters["reader.inflight.ticks"]
    assert inflight == pytest.approx(3, abs=0.3)


async def test_reader_pauses_when_its_container_is_near_the_memory_limit() -> None:
    cache, metrics = FakeCacheStore(), FakeMetricsSink()
    await cache.set("config:reader_rate", b"100")
    monitor = StaticMonitor(MemoryState(process_rss=950 * MB, process_limit=1000 * MB))
    box: list = []
    search = FakeSearch()
    worker = FastReader(search, search, FakeCard(), cache, metrics, monitor=monitor, member="me",
                        clock=stepping_clock(box, stop_at=2.5))
    box.append(worker)
    await worker.run()
    assert "reader.requests" not in metrics.counters and metrics.counters["reader.paused_seconds"] >= 2


# --------------------------------------------------------------------------
# Керування швидкостями: відмова 503 під тиском, попередження про межу
# --------------------------------------------------------------------------


async def test_raising_the_write_rate_under_memory_pressure_is_refused_but_lowering_is_allowed() -> None:
    cache = FakeCacheStore()
    handler = ConfigureRateHandler(cache, default_rate=100, monitor=StaticMonitor(redis_at(0.9)))
    with pytest.raises(ResourceExhausted) as refused:
        await handler.handle(RateSettingDTO(2000))
    assert "швидкість генерації не підвищено: пам'ять Redis 90 %" in str(refused.value)
    assert refused.value.retry_after_seconds == 10 and "config:generator_rate" not in cache.store
    assert (await handler.handle(RateSettingDTO(50))).documents_per_second == 50


async def test_rate_state_tells_how_much_the_system_can_write() -> None:
    cache = FakeCacheStore()
    await cache.set("config:generator_governor", json.dumps({"effective": 300.0, "capacity": 300.0,
                                                             "mode": "hold"}).encode())
    handler = ConfigureRateHandler(cache, monitor=StaticMonitor(redis_at(0.1)))
    state = await handler.handle(RateSettingDTO(5000, adaptive=False))
    assert (state.documents_per_second, state.adaptive) == (5000, False)
    assert (state.capacity, state.effective_rate) == (300.0, 300.0)
    assert cache.store["config:generator_adaptive"] == b"0" and "черга заповниться" in state.warning
    state = await handler.handle(RateSettingDTO(5000, adaptive=True))
    assert state.adaptive and "генератор працюватиме на швидкості, яку встигають сховища" in state.warning
    assert (await handler.handle(RateSettingDTO(320))).warning is None


async def test_read_rate_is_validated_and_refused_under_pressure() -> None:
    cache = FakeCacheStore()
    handler = ConfigureReadRateHandler(cache, monitor=StaticMonitor(MemoryState(host_total=100, host_available=5)))
    with pytest.raises(ValidationError):
        await handler.handle(ReadRateSettingDTO(2500))
    with pytest.raises(ResourceExhausted):
        await handler.handle(ReadRateSettingDTO(500))
    assert (await handler.handle(ReadRateSettingDTO(0))).reads_per_second == 0
    calm = ConfigureReadRateHandler(cache, monitor=StaticMonitor(redis_at(0.2)))
    state = await calm.handle(ReadRateSettingDTO(800))
    assert (state.reads_per_second, state.max_rate, state.repeat_share_limit) == (800, 2000, 0.2)
    assert cache.store["config:reader_rate"] == b"800"


# --------------------------------------------------------------------------
# Панель і сторінка «Система»
# --------------------------------------------------------------------------


async def test_live_stats_report_capacity_memory_and_background_reads() -> None:
    metrics, cache, queue = FakeMetricsSink(), FakeCacheStore(), FakeQueue()
    metrics.rate_values = {"ingest.saved.generated": 280.0, "reader.done": 90.0, "reader.requests": 100.0,
                           "reader.cache_hits": 9.0, "reader.inflight.sum": 40.0, "reader.inflight.ticks": 20.0,
                           "reader.dropped": 10.0}
    metrics.counters = {"reader.requests": 1000, "reader.repeats": 150}
    await cache.set("config:reader_rate", b"100")
    await cache.set("config:reader_instances", b"2")
    queue.depth = 10
    handler = GetLiveStatsHandler(metrics, cache, queue, InMemoryAdventureRepository(),
                                  monitor=StaticMonitor(redis_at(0.85)))
    stats = await handler.handle()
    assert (stats.write_capacity, stats.write_capacity_basis) == (280.0, "насичена черга")
    assert stats.memory["redis_share"] == pytest.approx(0.85, abs=0.01)
    assert stats.memory_pressure.startswith("пам'ять Redis")
    reader = stats.reader
    assert (reader["target"], reader["instances"], reader["rate"], reader["inflight"]) == (100, 2, 90.0, 4.0)
    assert reader["repeat_share"] == 0.15 and reader["cache_share"] == pytest.approx(0.1)
    assert reader["dropped_rate"] == 10.0 and not reader["paused"]
    await cache.set("config:generator_governor", json.dumps({"capacity": 310.5, "mode": "hold"}).encode())
    stats = await handler.handle()
    assert (stats.write_capacity, stats.write_capacity_basis) == (310.5, "регулятор генератора")
    queue.depth = 0
    await cache.delete("config:generator_governor")
    assert (await handler.handle()).write_capacity is None  # без насичення межа невідома


async def test_system_page_explains_memory_pressure_oom_and_throttling() -> None:
    class Journal(FakeLogJournal):
        async def processes(self):
            return [
                {"process": "reader-h1", "alive": True, "stopped": False, "rss": 700 * MB, "memory_limit": 768 * MB,
                 "memory_share": 0.911},
                {"process": "generator-h2", "alive": False, "stopped": False, "rss": 1500 * MB,
                 "memory_limit": 1536 * MB, "memory_share": 0.977},
                {"process": "api", "alive": True, "stopped": False, "rss": 200 * MB, "memory_limit": 1536 * MB,
                 "memory_share": 0.13},
            ]

    cache = FakeCacheStore()
    await cache.set("config:generator_governor", json.dumps({
        "target": 5000, "effective": 300.0, "mode": "hold", "capacity": 300.0, "throttled": True,
        "reason": "черга на бажаному рівні"}).encode())
    handler = GetSystemStateHandler(FakeClusterInspector(), cache, Journal(), None, None, ShardKeyService(3),
                                    settings={"mongo_replicas": 3}, monitor=StaticMonitor(redis_at(0.82)))
    state = await handler.handle()
    assert state.status == "degraded"
    problems = "\n".join(state.problems)
    assert "тиск на пам'ять: пам'ять Redis 82 %" in problems and "підвищення швидкостей відхиляється" in problems
    assert "процес reader-h1 займає 91 % межі пам'яті" in problems
    assert "процес generator-h2 змовк, коли займав 98 % межі пам'яті" in problems and "(OOM)" in problems
    assert "api" not in problems
    assert state.notices == ["ціль запису 5000 док/с недосяжна: система записує ≈ 300 док/с, генератор пригальмовано "
                             "до 300 док/с (hold: черга на бажаному рівні)"]
    assert state.queue["governor"]["capacity"] == 300.0 and state.queue["memory"]["redis_share"] > 0.8


async def test_throttled_target_alone_is_a_notice_not_a_problem() -> None:
    cache = FakeCacheStore()
    await cache.set("config:generator_governor", json.dumps({"target": 5000, "effective": 900.0, "mode": "probe",
                                                             "capacity": None, "throttled": True,
                                                             "reason": "черга коротка"}).encode())
    handler = GetSystemStateHandler(FakeClusterInspector(), cache, None, None, None, ShardKeyService(3),
                                    settings={"mongo_replicas": 3}, monitor=StaticMonitor(redis_at(0.3)))
    state = await handler.handle()
    assert state.status == "ok" and state.problems == []
    assert "ще міряє межу запису" in state.notices[0]


# --------------------------------------------------------------------------
# Адаптери: зріз пам'яті й відмови Redis через межу
# --------------------------------------------------------------------------


def test_memory_probe_reads_meminfo_rss_and_the_cgroup_limit(tmp_path) -> None:
    from app.infrastructure.observability.resources import process_memory, read_meminfo

    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal:       8000000 kB\nMemFree:  100 kB\nMemAvailable:   2000000 kB\n", encoding="ascii")
    assert read_meminfo(meminfo) == (8000000 * 1024, 2000000 * 1024)
    assert read_meminfo(tmp_path / "missing") == (None, None)
    status = tmp_path / "status"
    status.write_text("Name:\tpython\nVmRSS:\t  51200 kB\n", encoding="ascii")
    v2 = tmp_path / "v2"
    v2.mkdir()
    (v2 / "memory.max").write_text("1073741824\n", encoding="ascii")
    assert process_memory(status, v2) == (51200 * 1024, 2**30)
    (v2 / "memory.max").write_text("max\n", encoding="ascii")
    assert process_memory(status, v2) == (51200 * 1024, None)
    v1 = tmp_path / "v1"
    (v1 / "memory").mkdir(parents=True)
    (v1 / "memory" / "memory.limit_in_bytes").write_text(str(2**63 - 4096), encoding="ascii")
    assert process_memory(status, v1) == (51200 * 1024, None)


async def test_memory_probe_caches_for_a_second_and_ignores_an_unreachable_redis(tmp_path) -> None:
    from app.infrastructure.observability.resources import MemoryProbeAdapter

    class Redis:
        def __init__(self) -> None:
            self.calls = 0

        async def info(self, section):
            self.calls += 1
            if self.calls > 1:
                raise ConnectionError("redis is down")
            return {"used_memory": 100 * MB, "maxmemory": 256 * MB}

    now = [0.0]
    redis = Redis()
    probe = MemoryProbeAdapter(redis, meminfo_path=tmp_path / "none", status_path=tmp_path / "none",
                               cgroup_root=tmp_path, clock=lambda: now[0])
    first = await probe.memory()
    assert (first.redis_used, first.redis_max, first.host_total) == (100 * MB, 256 * MB, None)
    now[0] = 0.5
    assert await probe.memory() is first and redis.calls == 1
    now[0] = 1.5
    second = await probe.memory()
    assert second.redis_used is None and second.redis_share is None  # недоступний Redis — не тиск на пам'ять


class OutOfMemoryError(Exception):
    """Як у redis-py: відмова команди через межу maxmemory."""


class _Pipeline:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc) -> bool:
        return False

    def __getattr__(self, name):
        return lambda *args, **kwargs: self

    async def execute(self):
        raise self.error


class _FullRedis:
    def __init__(self, error: Exception) -> None:
        self.error = error

    def pipeline(self, transaction: bool = True) -> _Pipeline:
        return _Pipeline(self.error)

    async def set(self, *args, **kwargs):
        raise self.error

    async def xadd(self, *args, **kwargs):
        raise self.error


async def test_redis_at_maxmemory_skips_counters_and_reports_resource_exhaustion() -> None:
    from app.infrastructure.messaging import QueueAdapter
    from app.infrastructure.observability.resources import is_out_of_memory
    from app.infrastructure.persistence import RedisCacheAdapter, RedisMetricsAdapter

    full = _FullRedis(OutOfMemoryError("command not allowed when used memory > 'maxmemory'."))
    assert is_out_of_memory(full.error) and is_out_of_memory(Exception("OOM command not allowed"))
    assert not is_out_of_memory(ConnectionError("down"))
    metrics = RedisMetricsAdapter(full)
    await metrics.inc("ingest.saved.generated", 5)  # лічильники не першоджерело — пропуск, а не збій
    await metrics.inc_many({"reader.done": 3})
    with pytest.raises(ResourceExhausted):
        await RedisCacheAdapter(full).set("config:generator_governor", b"{}", 10)
    with pytest.raises(ResourceExhausted):
        await RedisCacheAdapter(full).heartbeat("generator", "me", 5)
    with pytest.raises(ResourceExhausted):
        await QueueAdapter(full, consumer_name="me").publish("documents", [{"kind": "adventure"}])
    broken = _FullRedis(ConnectionError("redis is down"))
    with pytest.raises(ConnectionError):
        await RedisMetricsAdapter(broken).inc("x")
    with pytest.raises(ConnectionError):
        await QueueAdapter(broken, consumer_name="me").publish("documents", [])


# --------------------------------------------------------------------------
# API: фонове читання й 503 з Retry-After
# --------------------------------------------------------------------------


@pytest.fixture
def admin_api():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.presentation.rest import RouteRegistry
    from tests.unit.fakes import user_use_cases

    cases, _ = user_use_cases()
    cache = FakeCacheStore()
    monitor = StaticMonitor(redis_at(0.1))
    stub = SimpleNamespace(handle=None)
    registry = RouteRegistry()
    registry.bind(SimpleNamespace(
        search_adventures=stub, search_monsters=stub, search_encounters=stub, adventure_card=stub,
        monster_card=stub, character_card=stub, author_card=stub, recommendations=stub, play_statistics=stub,
        niche_analytics=stub, live_stats=stub, search_logs=stub, tail_logs=stub, log_levels=stub,
        configure_log_level=stub, configure_rate=ConfigureRateHandler(cache, monitor=monitor),
        configure_read_rate=ConfigureReadRateHandler(cache, monitor=monitor), **cases,
    ))
    app = FastAPI()
    registry.register(app)
    client = TestClient(app, raise_server_exceptions=False)
    return client, monitor


def test_read_rate_route_requires_the_configure_right_and_refuses_under_pressure(admin_api) -> None:
    client, monitor = admin_api
    assert client.get("/api/read-rate").json() == {"reads_per_second": 0, "max_rate": 2000, "repeat_share_limit": 0.2,
                                                   "warning": None}
    assert client.post("/api/read-rate", json={"reads_per_second": 300}).status_code == 401
    assert client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).status_code == 200
    assert client.post("/api/read-rate", json={"reads_per_second": 300}).json()["reads_per_second"] == 300
    assert client.post("/api/read-rate", json={"reads_per_second": 2001}).status_code == 422
    rate = client.post("/api/rate", json={"documents_per_second": 1000, "adaptive": True}).json()
    assert rate["documents_per_second"] == 1000 and rate["adaptive"] is True
    monitor.states = [redis_at(0.95)]
    refused = client.post("/api/read-rate", json={"reads_per_second": 600})
    assert refused.status_code == 503 and refused.headers["Retry-After"] == "10"
    assert refused.json()["error"] == "ResourceExhausted" and "пам'ять Redis 95 %" in refused.json()["detail"]
    assert client.post("/api/rate", json={"documents_per_second": 2000}).status_code == 503
    assert client.post("/api/read-rate", json={"reads_per_second": 100}).status_code == 200  # зниження — завжди


def test_memory_thresholds_come_from_the_environment_with_hysteresis() -> None:
    from app.infrastructure.config import Container, Settings

    settings = Settings.from_env({"MEMORY_REDIS_PAUSE_PERCENT": "70", "MEMORY_HOST_MIN_FREE_PERCENT": "20",
                                  "GENERATOR_ADAPTIVE": "0", "API_MAX_CONCURRENCY": "0", "READER_MAX_IN_FLIGHT": "8"})
    policy = Container(settings).memory_policy()
    assert (policy.redis_pause_share, policy.redis_resume_share) == pytest.approx((0.7, 0.6))
    assert (policy.host_min_free_share, policy.host_resume_free_share) == pytest.approx((0.2, 0.25))
    assert (settings.generator_adaptive, settings.api_max_concurrency, settings.reader_max_in_flight) == (0, 0, 8)
    assert Container(Settings()).memory_policy() == MemoryPolicy()
