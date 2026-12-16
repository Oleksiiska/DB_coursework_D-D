"""Стан системи, керування реплікацією, міграції через API, заміри навчальних
відмов і допоміжні частини міграцій схем (етап 21).

Сторінка «Система» й засіб tools.drill — головні інструменти показу відмов і
відновлення, тож їхні правила перевірено без сховищ: що вважається проблемою й
повною відмовою, коли зміна стану вузла стає подією, хто може перемикати ролі
вузлів, як із замірів рахується тривалість перерви.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from app.application.commands import ManageReplicationHandler
from app.application.dto import PrincipalDTO
from app.application.queries import GetSystemStateHandler
from app.domain.errors import AccessDenied, AuthenticationRequired, Conflict
from app.domain.services import ShardKeyService
from app.domain.values import MigrationDataset, Role, StoreKind
from tests.unit.fakes import FakeCacheStore, FakeClusterInspector, FakeReplicationControl, user_use_cases

ADMIN = PrincipalDTO.of("a", "admin", Role.ADMIN)
PLAYER = PrincipalDTO.of("u", "dana", Role.USER)


def system(inspector: FakeClusterInspector | None = None, cache: FakeCacheStore | None = None,
           clickhouse: bool = False) -> GetSystemStateHandler:
    return GetSystemStateHandler(inspector or FakeClusterInspector(), cache or FakeCacheStore(), None, None, None,
                                 ShardKeyService(3), settings={"mongo_replicas": 3, "clickhouse": clickhouse})


async def fresh(handler: GetSystemStateHandler):
    """Новий зріз, а не кешований на SNAPSHOT_SECONDS."""
    handler._last_at = 0.0  # noqa: SLF001 — тест керує кешем зрізу
    return await handler.handle()


async def test_healthy_cluster_is_ok_and_every_shard_shows_its_zone_and_key_range() -> None:
    state = await system().handle()
    assert state.status == "ok" and state.problems == []
    sets = {rs.name: rs for rs in state.replica_sets}
    assert set(sets) == {"cfg", "shard1", "shard2", "shard3"}
    assert sets["cfg"].role == "config" and sets["cfg"].zone is None
    assert [sets[f"shard{n}"].zone for n in (1, 2, 3)] == ["zone1", "zone2", "zone3"]
    assert all(rs.writable and rs.quorum and rs.majority == 2 for rs in sets.values())
    assert sets["shard1"].range and sets["shard3"].range


async def test_lost_member_is_degraded_and_the_election_becomes_events_with_time() -> None:
    inspector = FakeClusterInspector()
    handler = system(inspector)
    await handler.handle()
    inspector.down.add("mongo-shard-2:27018")
    inspector.primary["shard2"] = "mongo-shard-2b:27018"
    state = await fresh(handler)
    assert state.status == "degraded"
    assert any("shard2" in p and "mongo-shard-2:27018" in p for p in state.problems)
    shard2 = next(rs for rs in state.replica_sets if rs.name == "shard2")
    assert shard2.writable and shard2.quorum and shard2.primary == "mongo-shard-2b:27018"
    changes = " | ".join(f"{e.component}: {e.change}" for e in state.events)
    assert "mongo-shard-2:27018" in changes and "mongo-shard-2b:27018" in changes
    assert all(e.at is not None for e in state.events)

    inspector.down.clear()
    recovered = await fresh(handler)
    assert recovered.status == "ok"
    assert len(recovered.events) > len(state.events), "повернення вузла — теж подія"


async def test_redis_or_all_routers_down_means_the_system_is_down() -> None:
    inspector = FakeClusterInspector()
    inspector.down.add("redis")
    assert (await system(inspector).handle()).status == "down"
    inspector = FakeClusterInspector()
    inspector.down |= {"mongos:27017", "mongos-2:27017"}
    state = await system(inspector).handle()
    assert state.status == "down" and any("жоден маршрутизатор" in p for p in state.problems)


async def test_one_router_down_or_config_election_is_only_degraded() -> None:
    inspector = FakeClusterInspector()
    inspector.down.add("mongos:27017")
    state = await system(inspector).handle()
    assert state.status == "degraded" and any("mongos:27017" in p for p in state.problems)


async def test_postgres_without_primary_is_reported_with_the_way_out() -> None:
    inspector = FakeClusterInspector()
    inspector.down.add("postgres")
    state = await system(inspector).handle()
    assert state.status == "degraded"
    assert any("немає primary" in p for p in state.problems)
    assert any("postgres" in p and "недоступний" in p for p in state.problems)


async def test_stopped_change_stream_is_a_problem_only_where_clickhouse_is_configured() -> None:
    state = await system(clickhouse=True).handle()
    assert any("analytics-sync" in p for p in state.problems)
    cache = FakeCacheStore()
    await cache.set("analytics:sync", b'{"phase": "stream", "lag_seconds": 75.0}', 30)
    lagging = await system(cache=cache, clickhouse=True).handle()
    assert any("відстає" in p and "75" in p for p in lagging.problems)


async def test_snapshot_is_cached_briefly_so_many_tabs_do_not_multiply_probes() -> None:
    calls = []
    inspector = FakeClusterInspector()
    original = inspector.replica_sets

    async def counting():
        calls.append(1)
        return await original()

    inspector.replica_sets = counting
    handler = system(inspector)
    await handler.handle()
    await handler.handle()
    assert len(calls) == 1


# --------------------------------------------------------------------------
# Керування реплікацією
# --------------------------------------------------------------------------


async def test_replication_actions_require_the_configure_right() -> None:
    handler = ManageReplicationHandler(FakeReplicationControl(FakeClusterInspector()))
    with pytest.raises(AuthenticationRequired):
        await handler.step_down("shard2", None)
    with pytest.raises(AccessDenied):
        await handler.promote(PLAYER)


async def test_step_down_names_the_previous_primary() -> None:
    inspector = FakeClusterInspector()
    result = await ManageReplicationHandler(FakeReplicationControl(inspector)).step_down("shard2", ADMIN)
    assert result.previous == "mongo-shard-2:27018" and "shard2" in result.message
    assert inspector.primary["shard2"] == "mongo-shard-2b:27018"


async def test_promote_is_refused_while_the_primary_is_up_to_avoid_split_brain() -> None:
    inspector = FakeClusterInspector()
    handler = ManageReplicationHandler(FakeReplicationControl(inspector))
    with pytest.raises(Conflict):
        await handler.promote(ADMIN)
    inspector.down.add("postgres")
    result = await handler.promote(ADMIN)
    assert result.target == "postgres-replica" and "pg_rewind" in result.message


# --------------------------------------------------------------------------
# Маршрути
# --------------------------------------------------------------------------


@pytest.fixture
def api():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.presentation.rest import RouteRegistry
    from tests.unit.test_users_and_activity import adventure_store

    adventures, ids = adventure_store()
    cases, state = user_use_cases(adventures)
    registry = RouteRegistry()
    stub = SimpleNamespace(handle=None)
    registry.bind(SimpleNamespace(
        search_adventures=stub, search_monsters=stub, search_encounters=stub, adventure_card=stub,
        monster_card=stub, character_card=stub, author_card=stub, recommendations=stub, play_statistics=stub,
        niche_analytics=stub, live_stats=stub, configure_rate=stub, search_logs=stub, tail_logs=stub,
        log_levels=stub, configure_log_level=stub, **cases,
    ))
    app = FastAPI()
    registry.register(app)
    return TestClient(app, raise_server_exceptions=False), state


def test_system_state_and_health_are_public(api) -> None:
    client, state = api
    body = client.get("/api/system").json()
    assert body["status"] == "ok" and len(body["replica_sets"]) == 4
    assert client.get("/api/health").json()["status"] == "ok"
    assert client.get("/api/health/live").json() == {"status": "ok"}
    state.cluster.down.add("redis")
    state.cluster.down.add("mongos:27017")
    import time

    time.sleep(GetSystemStateHandler.SNAPSHOT_SECONDS + 0.1)
    health = client.get("/api/health")
    assert health.status_code == 503 and health.json()["status"] == "down" and health.json()["problems"]


def test_replication_and_migration_routes_follow_the_role_matrix(api) -> None:
    client, state = api
    assert client.post("/api/admin/replication/stepdown", json={"replica_set": "shard1"}).status_code == 401
    assert client.get("/api/admin/migrations").status_code == 401
    assert client.post("/api/auth/login", json={"login": "bob", "password": "password123"}).status_code == 200
    assert client.post("/api/admin/replication/promote").status_code == 403
    assert client.post("/api/admin/migrations", json={"plan": "accounts-to-postgres"}).status_code == 403
    client.post("/api/auth/logout")
    assert client.post("/api/auth/login", json={"login": "admin", "password": "password123"}).status_code == 200

    stepped = client.post("/api/admin/replication/stepdown", json={"replica_set": "shard1"}).json()
    assert stepped["previous"] == "mongo-shard-1:27018"
    assert client.post("/api/admin/replication/promote").status_code == 409, "primary доступний"
    assert client.post("/api/admin/migrations", json={"plan": "nope"}).status_code == 422
    started = client.post("/api/admin/migrations", json={"plan": "accounts-to-postgres", "verify_only": True})
    assert started.status_code == 202 and started.json()["started"] is True
    status = client.get("/api/admin/migrations").json()
    assert status["running"] is False and status["last"]["plan"] == "accounts-to-postgres"
    assert state.migrations.requests[0].copy is False, "лише звірка — без перенесення"


# --------------------------------------------------------------------------
# Заміри навчальних відмов (tools.drill)
# --------------------------------------------------------------------------


def _samples(pattern: str, start: float = 1000.0, step: float = 0.5, ms: int = 20) -> list[dict]:
    return [{"ts": start + i * step, "ok": c == "+", "ms": ms, **({} if c == "+" else {"e": "timeout"})}
            for i, c in enumerate(pattern)]


def test_outage_lasts_from_the_first_failed_attempt_to_the_end_of_the_first_successful_one() -> None:
    from tools.drill.__main__ import outages

    windows = outages(_samples("++---++-+"))
    assert [(w["start"], round(w["end"], 2), w["seconds"]) for w in windows] == [
        (1001.0, 1002.52, 1.52), (1003.5, 1004.02, 0.52)]
    assert outages(_samples("+++")) == []


def test_unfinished_outage_stays_open_in_the_report() -> None:
    from tools.drill.__main__ import outages

    windows = outages(_samples("++--"))
    assert windows[-1]["end"] is None and windows[-1]["open"] and windows[-1]["seconds"] == 0.52


def test_drill_waits_while_a_member_is_still_copying_the_primary() -> None:
    """Вузол у STARTUP2 ще не голосує: відмова первинного лишила б набір без
    більшості, тож навчальна відмова не починається (сценарій shard-primary)."""
    from app.domain.values import ReplicaMember, ReplicaSetStatus
    from tools.drill.__main__ import readiness_problems

    def replica_set(name: str, *states: str) -> ReplicaSetStatus:
        return ReplicaSetStatus(name=name, members=tuple(
            ReplicaMember(host=f"{name}-{i}:27018", state=state, healthy=state in ("PRIMARY", "SECONDARY"))
            for i, state in enumerate(states)))

    ready = [replica_set("cfg", "PRIMARY", "SECONDARY", "SECONDARY"),
             replica_set("shard2", "SECONDARY", "PRIMARY", "SECONDARY")]
    assert readiness_problems(ready, 3) == []
    copying = readiness_problems([replica_set("shard2", "PRIMARY", "STARTUP2", "SECONDARY")], 3)
    assert copying == ["shard2: shard2-1 — STARTUP2"]
    assert readiness_problems([replica_set("shard1", "PRIMARY")], 3) == ["shard1: вузлів 1, а потрібно 3"]
    assert readiness_problems([replica_set("shard3", "SECONDARY", "DOWN", "STARTUP2")], 3) == [
        "shard3: немає первинного вузла", "shard3: shard3-1 — DOWN, shard3-2 — STARTUP2"]


def test_report_measures_detection_and_recovery_against_the_scenario_marks(tmp_path) -> None:
    import json

    from tools.drill.__main__ import build_report

    run = "t"
    rows = [{**s, "p": "mongo.write.zone2"} for s in _samples("++++------------++++")]
    rows += [{**s, "p": "mongo.write.zone1"} for s in _samples("+" * 20)]
    (tmp_path / f"{run}.samples.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n{обірвано",
                                                   encoding="utf-8")
    events = [{"ts": 1001.9, "event": "fault", "text": "kill"}, {"ts": 1006.5, "event": "repair", "text": ""}]
    (tmp_path / f"{run}.events.jsonl").write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
    report = build_report(tmp_path, run)
    zone2, zone1 = report["probes"]["mongo.write.zone2"], report["probes"]["mongo.write.zone1"]
    assert zone1["outages"] == [] and zone1["failures"] == 0
    assert zone2["failures"] == 12 and zone2["longest_seconds"] == 6.02
    assert zone2["detected_after_fault_seconds"] == 0.1
    assert zone2["recovered_after_repair_seconds"] == 1.52
    assert [e["event"] for e in report["events"]] == ["fault", "repair"]


def test_recovery_before_repair_is_reported_from_the_fault() -> None:
    """Шард із репліками обирає нового первинного сам, до ремонту: звіт каже
    «відновилося саме через N с після відмови», а не від’ємний час після ремонту."""
    from tools.drill.__main__ import recovery_note

    assert recovery_note({"recovered_after_fault_seconds": 22.0, "recovered_after_repair_seconds": -30.1}) == \
        "; відновилося саме, до ремонту — через 22.0 с після відмови"
    assert recovery_note({"recovered_after_fault_seconds": 40.0, "recovered_after_repair_seconds": 1.5}) == \
        "; відновлено через 1.5 с після ремонту"
    assert recovery_note({"recovered_after_fault_seconds": 9.0}) == "; відновлено через 9.0 с після відмови"
    assert recovery_note({}) == ""


# --------------------------------------------------------------------------
# Міграції схем: файли, контрольні суми, оператори
# --------------------------------------------------------------------------


def test_schema_checksum_ignores_line_endings_and_bom_but_not_content() -> None:
    from app.infrastructure.persistence.schema_migrations import checksum_of

    base = checksum_of("CREATE TABLE t (id int);\n")
    assert checksum_of("﻿CREATE TABLE t (id int);\r\n") == base
    assert checksum_of("CREATE TABLE t (id bigint);\n") != base


def test_migration_files_are_ordered_by_version_and_duplicates_are_rejected(tmp_path) -> None:
    from app.infrastructure.persistence.schema_migrations import SchemaMigrationError, load_scripts

    (tmp_path / "0002_second.sql").write_text("SELECT 2;", encoding="utf-8")
    (tmp_path / "0001_first.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("не міграція", encoding="utf-8")
    assert [(s.version, s.name) for s in load_scripts(tmp_path, "sql")] == [(1, "first"), (2, "second")]
    (tmp_path / "0002_again.sql").write_text("SELECT 3;", encoding="utf-8")
    with pytest.raises(SchemaMigrationError):
        load_scripts(tmp_path, "sql")


def test_statements_are_split_at_line_end_semicolons_and_comments_are_dropped() -> None:
    from app.infrastructure.persistence.schema_migrations import split_statements

    text = "-- коментар\nCREATE TABLE a (x text DEFAULT ';');\n\nCREATE INDEX i ON a (x);\n-- кінець\n"
    assert split_statements(text) == ["CREATE TABLE a (x text DEFAULT ';')", "CREATE INDEX i ON a (x)"]


def test_committed_migrations_cover_every_store_and_postgres_has_the_accounts_schema() -> None:
    from pathlib import Path

    from app.infrastructure.persistence.schema_migrations import load_scripts

    root = Path(__file__).resolve().parents[2] / "migrations"
    postgres = load_scripts(root / "postgres", "sql")
    assert postgres and postgres[0].name == "accounts"
    for table in ("users", "likes", "adventure_activity", "user_reviews"):
        assert f"CREATE TABLE {table} (" in postgres[0].text
    assert "REFERENCES users" in postgres[0].text and "ON DELETE CASCADE" in postgres[0].text
    assert load_scripts(root / "clickhouse", "sql")[0].name == "adventures"
    assert "ReplacingMergeTree(_version, _deleted)" in load_scripts(root / "clickhouse", "sql")[0].text
    assert load_scripts(root / "mongo", "py")


def test_replica_status_lag_is_measured_against_the_primary_optime() -> None:
    from app.infrastructure.persistence.cluster_inspector import parse_replica_status

    now = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
    status = {"members": [
        {"name": "a:27018", "stateStr": "PRIMARY", "health": 1, "optimeDate": now, "uptime": 100},
        {"name": "b:27018", "stateStr": "SECONDARY", "health": 1, "optimeDate": now - timedelta(seconds=3)},
        {"name": "c:27018", "stateStr": "(not reachable/healthy)", "health": 0,
         "lastHeartbeatMessage": "Error connecting to c:27018"},
    ]}
    config = {"members": [{"host": "a:27018", "priority": 2, "votes": 1}, {"host": "b:27018", "priority": 1, "votes": 1},
                          {"host": "c:27018", "priority": 1, "votes": 1}]}
    parsed = parse_replica_status("shard1", status, config)
    assert parsed.primary == "a:27018" and parsed.majority == 2 and parsed.healthy_voting == 2
    members = {m.host: m for m in parsed.members}
    assert members["b:27018"].lag_seconds == 3.0 and members["a:27018"].priority == 2
    assert not members["c:27018"].healthy and "Error connecting" in members["c:27018"].message


def test_store_and_dataset_names_are_stable_for_scripts_and_the_ledger() -> None:
    assert [s.value for s in StoreKind] == ["mongo", "postgres", "clickhouse"]
    assert {d.value for d in MigrationDataset} == {"users", "likes", "activity", "adventures"}
