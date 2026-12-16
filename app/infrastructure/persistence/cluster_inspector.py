"""Стан вузлів усіх сховищ і керування ролями реплік (етап 21).

`ClusterInspectorAdapter` (порт `ClusterInspector`) опитує кожен вузол окремо
з коротким тайм-аутом, тож один недоступний вузол не затримує зрізу:

* маршрутизатори mongos — прямим з'єднанням із кожним з адреси MONGO_URI;
* набори реплік (сервер конфігурації й шарди) — склад з listShards і
  getShardMap маршрутизатора, стан членів — replSetGetStatus будь-якого члена,
  що відповідає (недоступний член набір бачить як «not reachable»);
* PostgreSQL — кожен вузол з POSTGRES_URL: роль (pg_is_in_recovery), для
  primary — підключені standby й їхнє відставання (pg_stat_replication), для
  standby — скільки WAL ще не застосовано;
* решта сховищ — легкі службові запити.

`ReplicationControlAdapter` (порт `ReplicationControl`) — дії адміністратора:
поступка первинного вузла набору реплік (перевибори) і підвищення standby.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

from app.domain.errors import Conflict
from app.domain.values import DatabaseNode, ReplicaMember, ReplicaSetStatus
from app.infrastructure.persistence.postgres_repositories import parse_postgres_url

log = logging.getLogger("db")

PROBE_SECONDS = 2.0


def mongo_hosts(uri: str) -> list[str]:
    """Вузли з адреси mongodb://h1:27017,h2:27017/…"""
    netloc = urlsplit(uri).netloc.rpartition("@")[2]
    return [host.strip() for host in netloc.split(",") if host.strip()]


def split_replica_set(connection: str) -> tuple[str, list[str]]:
    """«shard1/h1:27018,h2:27018» → («shard1», [h1:27018, h2:27018])."""
    name, _, hosts = connection.partition("/")
    return name, [host for host in hosts.split(",") if host]


class _DirectClients:
    """Кешовані прямі з'єднання з окремими вузлами (directConnection)."""

    def __init__(self) -> None:
        self._clients: dict[str, Any] = {}

    def get(self, host: str) -> Any:
        from pymongo import AsyncMongoClient

        if host not in self._clients:
            self._clients[host] = AsyncMongoClient(
                f"mongodb://{host}/?directConnection=true", serverSelectionTimeoutMS=int(PROBE_SECONDS * 1000),
                connectTimeoutMS=int(PROBE_SECONDS * 1000), socketTimeoutMS=int(PROBE_SECONDS * 2000), tz_aware=True)
        return self._clients[host]

    async def close(self) -> None:
        for client in self._clients.values():
            await client.close()
        self._clients.clear()


def parse_replica_status(name: str, status: dict, config: dict | None) -> ReplicaSetStatus:
    """Відповідь replSetGetStatus (і replSetGetConfig) → стан набору."""
    settings = {m["host"]: m for m in (config or {}).get("members", [])}
    members = status.get("members", [])
    primary_optime = next((m.get("optimeDate") for m in members if m.get("stateStr") == "PRIMARY"), None)
    result = []
    for member in members:
        host = member.get("name", "?")
        optime = member.get("optimeDate")
        lag = None
        if primary_optime is not None and optime is not None and member.get("stateStr") in ("SECONDARY", "PRIMARY"):
            lag = max(0.0, (primary_optime - optime).total_seconds())
        member_config = settings.get(host, {})
        healthy = bool(member.get("health", 0)) and member.get("stateStr") in ("PRIMARY", "SECONDARY", "ARBITER")
        message = member.get("infoMessage") or member.get("lastHeartbeatMessage") or None
        result.append(ReplicaMember(
            host=host, state=str(member.get("stateStr", "UNKNOWN")), healthy=healthy,
            priority=member_config.get("priority"), votes=member_config.get("votes"), lag_seconds=lag,
            uptime_seconds=member.get("uptime"), ping_ms=member.get("pingMs"),
            sync_source=member.get("syncSourceHost") or None, message=message))
    return ReplicaSetStatus(name=name, members=tuple(result))


class ClusterInspectorAdapter:
    """Реалізує порт `ClusterInspector`."""

    def __init__(self, documents: Any, mongo_uri: str, search: Any = None, graph: Any = None, redis: Any = None,
                 clickhouse: Any = None, postgres_url: str | None = None) -> None:
        self._documents = documents
        self._routers = mongo_hosts(mongo_uri)
        self._search = search
        self._graph = graph
        self._redis = redis
        self._clickhouse = clickhouse
        self._postgres_url = postgres_url or None
        self._direct = _DirectClients()
        #: Склад наборів з останньої успішної відповіді маршрутизатора: коли всі
        #: маршрутизатори недоступні, вузли однаково опитуються напряму
        self._known_sets: dict[str, tuple[str, list[str]]] = {}

    async def close(self) -> None:
        await self._direct.close()

    # --- маршрутизатори ---

    async def routers(self) -> list[dict[str, Any]]:
        async def probe(host: str) -> dict[str, Any]:
            started = asyncio.get_running_loop().time()
            try:
                reply = await asyncio.wait_for(self._direct.get(host).admin.command("hello"), PROBE_SECONDS)
            except Exception as error:  # noqa: BLE001 — недоступний вузол позначається
                return {"host": host, "up": False, "error": type(error).__name__}
            return {"host": host, "up": True, "ping_ms": round((asyncio.get_running_loop().time() - started) * 1000),
                    "mongos": reply.get("msg") == "isdbgrid"}

        return list(await asyncio.gather(*(probe(host) for host in self._routers)))

    # --- набори реплік ---

    async def _sets(self) -> dict[str, tuple[str, list[str]]]:
        """Набір → (роль, вузли): сервер конфігурації з getShardMap, шарди — listShards."""
        try:
            admin = self._documents.admin
            shards, shard_map = await asyncio.wait_for(
                asyncio.gather(admin.command("listShards"), admin.command("getShardMap")), PROBE_SECONDS)
        except Exception as error:  # noqa: BLE001
            log.debug("склад наборів реплік недоступний через маршрутизатор: %s", error)
            return self._known_sets
        sets: dict[str, tuple[str, list[str]]] = {}
        config = (shard_map.get("map") or {}).get("config")
        if config:
            name, hosts = split_replica_set(config)
            sets[name] = ("config", hosts)
        for shard in shards.get("shards", []):
            name, hosts = split_replica_set(shard.get("host", ""))
            sets[shard["_id"]] = ("shard", hosts)
        self._known_sets = sets
        return sets

    async def _status(self, name: str, role: str, hosts: list[str]) -> ReplicaSetStatus:
        """Стан набору зі слів першого члена, що відповів. Члени опитуються
        одночасно: недоступний вузол (саме його й зупинили в навчальній
        відмові) не затримує зрізу на свій тайм-аут, бо стан набору знає
        кожен живий член — з обміну сигналами серцебиття."""
        async def ask(host: str) -> tuple[dict, dict]:
            admin = self._direct.get(host).admin
            return await asyncio.wait_for(asyncio.gather(
                admin.command("replSetGetStatus"), admin.command("replSetGetConfig")), PROBE_SECONDS)

        asking = {asyncio.ensure_future(ask(host)): host for host in hosts}
        errors: dict[str, str] = {}
        pending = set(asking)
        try:
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    error = task.exception()
                    if error is not None:  # питаємо решту членів
                        errors[asking[task]] = f"{asking[task]}: {type(error).__name__}"
                        continue
                    status, config = task.result()
                    parsed = parse_replica_status(name, status, config.get("config"))
                    known = {m.host for m in parsed.members}
                    # вузли з рядка підключення, яких набір не знає, — показати як недоступні
                    missing = tuple(ReplicaMember(host=h, state="DOWN", healthy=False) for h in hosts if h not in known)
                    return ReplicaSetStatus(name=name, members=parsed.members + missing, role=role)
        finally:
            for task in pending:
                task.cancel()
        return ReplicaSetStatus(name=name, members=tuple(ReplicaMember(host=h, state="DOWN", healthy=False)
                                                         for h in hosts),
                                error="; ".join(errors[h] for h in hosts if h in errors) or "немає вузлів", role=role)

    async def replica_sets(self) -> list[ReplicaSetStatus]:
        sets = await self._sets()
        ordered = sorted(sets.items(), key=lambda item: (item[1][0] != "config", item[0]))
        return list(await asyncio.gather(*(self._status(name, role, hosts) for name, (role, hosts) in ordered)))

    # --- PostgreSQL ---

    async def relational(self) -> list[DatabaseNode]:
        if not self._postgres_url:
            return []
        parsed = parse_postgres_url(self._postgres_url)
        return list(await asyncio.gather(*(self._postgres_node(parsed, host) for host in parsed["hosts"])))

    async def _postgres_node(self, parsed: dict[str, Any], address: str) -> DatabaseNode:
        import asyncpg

        host, _, port = address.partition(":")
        try:
            connection = await asyncpg.connect(host=host, port=int(port or 5432), user=parsed["user"],
                                               password=parsed["password"] or None, database=parsed["database"],
                                               timeout=PROBE_SECONDS)
        except Exception as error:  # noqa: BLE001
            return DatabaseNode(host=host, up=False, role="down", message=type(error).__name__)
        try:
            recovery = await connection.fetchval("SELECT pg_is_in_recovery()")
            timeline = await connection.fetchval("SELECT timeline_id FROM pg_control_checkpoint()")
            if not recovery:
                rows = await connection.fetch(
                    "SELECT application_name, client_addr::text AS addr, state, sync_state, "
                    "COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn), 0)::bigint AS lag_bytes, "
                    "EXTRACT(EPOCH FROM COALESCE(replay_lag, interval '0'))::float AS lag_seconds "
                    "FROM pg_stat_replication")
                standbys = ", ".join(f"{r['application_name'] or r['addr']}: {r['state']} ({r['sync_state']})"
                                     for r in rows) or "standby не підключено"
                return DatabaseNode(host=host, up=True, role="primary", timeline=timeline,
                                    sync_state=",".join(sorted({r["sync_state"] for r in rows})) or None,
                                    message=standbys)
            row = await connection.fetchrow(
                "SELECT GREATEST(COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), 0), 0)"
                "::bigint AS lag_bytes, CASE WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0 ELSE "
                "EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()) END::float AS lag_seconds, "
                "(SELECT status FROM pg_stat_wal_receiver) AS receiver, "
                "(SELECT sender_host FROM pg_stat_wal_receiver) AS sender, "
                "(SELECT received_tli FROM pg_stat_wal_receiver) AS received_tli")
            return DatabaseNode(host=host, up=True, role="standby", lag_bytes=row["lag_bytes"],
                                lag_seconds=round(row["lag_seconds"] or 0.0, 2),
                                timeline=row["received_tli"] or timeline,
                                message=f"WAL від {row['sender'] or '—'}: {row['receiver'] or 'немає з’єднання'}")
        except Exception as error:  # noqa: BLE001
            return DatabaseNode(host=host, up=True, role="unknown", message=f"{type(error).__name__}: {error}")
        finally:
            await connection.close()

    # --- решта сховищ ---

    async def services(self) -> dict[str, dict[str, Any]]:
        names, probes = [], []
        if self._search is not None:
            names.append("elasticsearch")
            probes.append(self._elasticsearch())
        if self._graph is not None:
            names.append("neo4j")
            probes.append(self._neo4j())
        if self._redis is not None:
            names.append("redis")
            probes.append(self._redis_state())
        if self._clickhouse is not None:
            names.append("clickhouse")
            probes.append(self._clickhouse_state())
        results = await asyncio.gather(*(asyncio.wait_for(p, PROBE_SECONDS * 1.5) for p in probes),
                                       return_exceptions=True)
        return {name: ({"up": False, "error": type(r).__name__} if isinstance(r, BaseException) else r)
                for name, r in zip(names, results)}

    async def _elasticsearch(self) -> dict[str, Any]:
        health = await self._search.options(request_timeout=PROBE_SECONDS).cluster.health()
        return {"up": True, "status": health.get("status"), "nodes": health.get("number_of_nodes"),
                "unassigned": health.get("unassigned_shards")}

    async def _neo4j(self) -> dict[str, Any]:
        await self._graph.verify_connectivity()
        return {"up": True}

    async def _redis_state(self) -> dict[str, Any]:
        await self._redis.ping()
        persistence = await self._redis.info("persistence")
        memory = await self._redis.info("memory")
        return {"up": True, "aof": bool(persistence.get("aof_enabled")),
                "aof_status": persistence.get("aof_last_write_status"),
                "used_memory": int(memory.get("used_memory", 0)), "maxmemory": int(memory.get("maxmemory", 0))}

    async def _clickhouse_state(self) -> dict[str, Any]:
        if not await self._clickhouse.ping():
            return {"up": False, "error": "ping"}
        rows = await self._clickhouse.rows("SELECT count() AS rows FROM adventures")
        return {"up": True, "rows_raw": int(rows[0]["rows"]) if rows else 0}


class ReplicationControlAdapter:
    """Реалізує порт `ReplicationControl`."""

    def __init__(self, inspector: ClusterInspectorAdapter) -> None:
        self._inspector = inspector

    async def step_down(self, replica_set: str, seconds: int = 30) -> str:
        sets = {status.name: status for status in await self._inspector.replica_sets()}
        status = sets.get(replica_set)
        if status is None:
            raise Conflict(f"набору реплік {replica_set} немає (є: {', '.join(sorted(sets))})")
        if status.primary is None:
            raise Conflict(f"{replica_set}: первинного вузла немає — вибори вже тривають або бракує більшості")
        candidates = [m for m in status.members if m.state == "SECONDARY" and m.healthy]
        if not candidates:
            raise Conflict(f"{replica_set}: немає здорового вторинного вузла — поступка лишила б набір без первинного")
        primary = status.primary
        from pymongo.errors import AutoReconnect, ConnectionFailure, OperationFailure

        try:
            await self._inspector._direct.get(primary).admin.command(
                {"replSetStepDown": seconds, "secondaryCatchUpPeriodSecs": 10})
        except (AutoReconnect, ConnectionFailure):
            pass  # вузол закриває з'єднання, коли поступається роллю
        except OperationFailure as error:
            raise Conflict(f"{replica_set}: {primary} не поступився: {error.details.get('errmsg', error)}") from error
        log.warning("перевибори: %s поступився роллю первинного в %s на %d с", primary, replica_set, seconds)
        return primary

    async def promote_standby(self) -> str:
        import asyncpg

        nodes = await self._inspector.relational()
        if not nodes:
            raise Conflict("реляційне сховище не налаштовано")
        if any(node.up and node.role == "primary" for node in nodes):
            raise Conflict("primary доступний — підвищення standby дало б два primary (split brain); "
                           "підвищують лише після втрати primary")
        standby = next((node for node in nodes if node.up and node.role == "standby"), None)
        if standby is None:
            raise Conflict("немає доступного standby")
        parsed = parse_postgres_url(self._inspector._postgres_url or "")
        port = next((h.partition(":")[2] for h in parsed["hosts"] if h.partition(":")[0] == standby.host), "5432")
        connection = await asyncpg.connect(host=standby.host, port=int(port or 5432), user=parsed["user"],
                                           password=parsed["password"] or None, database=parsed["database"],
                                           timeout=PROBE_SECONDS * 2)
        try:
            promoted = await connection.fetchval("SELECT pg_promote(true, 30)")
        finally:
            await connection.close()
        if not promoted:
            raise Conflict(f"{standby.host}: підвищення не завершилось за 30 с")
        log.warning("реляційне сховище: standby %s підвищено до primary о %s", standby.host,
                    datetime.now(timezone.utc).isoformat())
        return standby.host
