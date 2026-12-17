"""Адаптер графового сховища (Neo4j, асинхронний драйвер, протокол Bolt)."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import random
import time
from collections import defaultdict
from typing import Any, Awaitable, Callable, Sequence, TypeVar

from app.domain.errors import StorageUnavailable
from app.domain.values import DocumentKind
from app.infrastructure.persistence.orm.graph import NODE_MODELS, AuthorNode, MonsterNode

log = logging.getLogger("db.neo4j")

R = TypeVar("R")

#: Розділ, який називає StorageUnavailable графового сховища: за ним відповідь
#: 503 пояснює читачеві, що недоступне саме графове сховище (рекомендації, зв'язки)
GRAPH_PARTITION = "graph"

#: Ідемпотентне оновлення вузлів і ребер пакетом за видом документа. Ребро
#: до ще не записаного документа створює вузол лише з ідентифікатором, а
#: властивості вузла заповнюються, коли надходить сам документ (п. 2.2).
#:
#: Пригода записується кількома запитами однієї транзакції (п. 4.4): спершу
#: вузли пригод (лише ті, чия версія не старіша за записану), потім ребра —
#: за видом вузла-концентратора (світ, автор, тег, монстр) і всередині виду
#: за зростанням його ключа. Дві транзакції, що записують ребра до тих самих
#: тегів чи авторів, захоплюють блокування в одному порядку й не чекають
#: одна на одну по колу — взаємоблокування між ними неможливе.
ADVENTURE_NODES_QUERY = """
    UNWIND $rows AS row
    MERGE (a:Adventure {adventure_id: row.id})
    WITH a, row WHERE coalesce(a.version, 0) <= row.version
    SET a.title = row.title, a.setting_id = row.setting_id,
        a.level_min = row.level_min, a.level_max = row.level_max, a.version = row.version
    RETURN row.id AS id
"""
#: Ребра пригоди: (назва, запит); пари {a: пригода, k: ключ концентратора}
#: упорядковано за k, потім за a. Порядок запитів — однаковий для всіх транзакцій
ADVENTURE_EDGE_QUERIES: tuple[tuple[str, str], ...] = (
    ("IN_SETTING", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (s:Setting {setting_id: p.k}) MERGE (a)-[:IN_SETTING]->(s)
    """),
    ("WROTE", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (au:Author {author_id: p.k}) MERGE (au)-[:WROTE]->(a)
    """),
    ("CO_AUTHOR", """
        UNWIND $pairs AS p
        MATCH (x:Author {author_id: p.a})
        MATCH (y:Author {author_id: p.k})
        MERGE (x)-[:CO_AUTHOR]-(y)
    """),
    ("HAS_TAG", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (t:Tag {name: p.k}) MERGE (a)-[:HAS_TAG]->(t)
    """),
    ("FEATURES", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (m:Monster {monster_id: p.k}) MERGE (a)-[:FEATURES]->(m)
    """),
    ("NEXT_FROM", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (prev:Adventure {adventure_id: p.k}) MERGE (prev)-[:NEXT]->(a)
    """),
    ("NEXT_TO", """
        UNWIND $pairs AS p
        MATCH (a:Adventure {adventure_id: p.a})
        MERGE (next:Adventure {adventure_id: p.k}) MERGE (a)-[:NEXT]->(next)
    """),
)
#: Решта видів — одним запитом; рядки впорядковано за ключем
MERGE_QUERIES: dict[str, str] = {
    "author": """
        UNWIND $rows AS row
        MERGE (n:Author {author_id: row.id}) SET n.name = row.name
    """,
    "tag": """
        UNWIND $rows AS row
        MERGE (n:Tag {name: row.name}) SET n.tag_id = row.id
    """,
    "setting": """
        UNWIND $rows AS row
        MERGE (s:Setting {setting_id: row.id}) SET s.name = row.name
        FOREACH (rid IN row.related_setting_ids |
            MERGE (r:Setting {setting_id: rid}) MERGE (s)-[:RELATED]-(r))
    """,
    "monster": """
        UNWIND $rows AS row
        MERGE (m:Monster {monster_id: row.id})
        SET m.name = row.name, m.type = row.type, m.challenge_rating = row.challenge_rating
    """,
    "encounter": """
        UNWIND $rows AS row
        MERGE (:Encounter {encounter_id: row.id})
    """,
    "participation": """
        UNWIND $rows AS row
        MERGE (e:Encounter {encounter_id: row.encounter_id})
        MERGE (m:Monster {monster_id: row.monster_id})
        MERGE (e)-[r:INVOLVES]->(m)
        ON CREATE SET r.instances = [row.instance_label]
        ON MATCH SET r.instances = CASE WHEN row.instance_label IN r.instances
                                        THEN r.instances ELSE r.instances + row.instance_label END
    """,
}
#: Ключ упорядкування рядків виду (п. 4.4): участь — за монстром, бо монстр —
#: спільний вузол різних зустрічей
ROW_ORDER: dict[str, tuple[str, ...]] = {"participation": ("monster_id", "encounter_id"), "tag": ("name",)}

#: Видалення вузлів за ключами разом із ребрами (tools/purge)
NODE_KEYS: dict[str, tuple[str, str]] = {
    "adventure": ("Adventure", "adventure_id"), "author": ("Author", "author_id"), "tag": ("Tag", "name"),
    "setting": ("Setting", "setting_id"), "monster": ("Monster", "monster_id"),
    "encounter": ("Encounter", "encounter_id"),
}
REMOVE_PARTICIPATIONS_QUERY = """
    UNWIND $rows AS p
    MATCH (:Encounter {encounter_id: p.encounter_id})-[r:INVOLVES]->(:Monster {monster_id: p.monster_id})
    SET r.instances = [x IN r.instances WHERE x <> p.instance_label]
    WITH r WHERE size(r.instances) = 0
    DELETE r
    RETURN count(r) AS removed
"""
PRUNE_CO_AUTHORS_QUERY = """
    UNWIND $ids AS aid
    MATCH (x:Author {author_id: aid})-[r:CO_AUTHOR]-(y:Author)
    WHERE NOT EXISTS { (x)-[:WROTE]->(:Adventure)<-[:WROTE]-(y) }
    DELETE r
    RETURN count(r) AS removed
"""

#: Рекомендації: кандидати — через найрідкісніші спільні теги й монстрів
#: (обхід на дві ланки від вузла пригоди), ранжування — за кількістю спільних
#: монстрів (вага 2) і тегів. Підзапити — з явним переліком змінних CALL (…),
#: синтаксисом Neo4j 5.26 замість застарілого імпорту через WITH
SIMILAR_QUERY = """
    MATCH (a:Adventure {adventure_id: $id})
    CALL (a) {
        MATCH (a)-[:HAS_TAG|FEATURES]->(f)
        WITH a, f ORDER BY COUNT { (f)<-[:HAS_TAG|FEATURES]-() } ASC LIMIT $features
        CALL (a, f) {
            MATCH (f)<-[:HAS_TAG|FEATURES]-(b:Adventure)
            WHERE b <> a
            RETURN b LIMIT $per_feature
        }
        RETURN DISTINCT b
    }
    WITH a, b,
         COUNT { (a)-[:HAS_TAG]->(:Tag)<-[:HAS_TAG]-(b) } AS shared_tags,
         COUNT { (a)-[:FEATURES]->(:Monster)<-[:FEATURES]-(b) } AS shared_monsters
    RETURN b.adventure_id AS id
    ORDER BY shared_monsters * 2 + shared_tags DESC, id
    LIMIT $limit
"""

#: Умови ланцюжка кампанії на вузли шляху: той самий світ, рівні в межах
#: діапазону, неперервність рівнів між сусідами й жодного спільного монстра
_CHAIN_CONDITIONS = """
    WITH p, nodes(p) AS ns
    WHERE all(x IN ns WHERE x.setting_id = $setting_id AND x.level_min IS NOT NULL
                          AND x.level_max IS NOT NULL
                          AND x.level_max >= $level_from AND x.level_min <= $level_to)
      AND all(i IN range(0, size(ns) - 2) WHERE ns[i + 1].level_min - ns[i].level_max IN [0, 1])
    WITH ns, reduce(acc = [], x IN ns | acc + [(x)-[:FEATURES]->(m:Monster) | m.monster_id]) AS ms
    WHERE all(i IN range(0, size(ms) - 1) WHERE NOT ms[i] IN ms[i + 1..])
    WITH ns,
         CASE WHEN ns[0].level_min <= $level_from THEN $level_from ELSE ns[0].level_min END AS lo,
         CASE WHEN ns[size(ns) - 1].level_max >= $level_to THEN $level_to ELSE ns[size(ns) - 1].level_max END AS hi
    RETURN [x IN ns | x.adventure_id] AS chain
    ORDER BY hi - lo DESC, size(ns) ASC
    LIMIT 1
"""

CHAIN_THROUGH_QUERY = """
    MATCH p = (:Adventure)-[:NEXT*0..20]->(:Adventure {adventure_id: $through})-[:NEXT*0..20]->(:Adventure)
""" + _CHAIN_CONDITIONS

CHAIN_IN_SETTING_QUERY = """
    MATCH (head:Adventure {setting_id: $setting_id})
    WHERE head.level_max >= $level_from AND head.level_min <= $level_to
      AND EXISTS { (head)-[:NEXT]->() }
      AND NOT EXISTS {
          MATCH (prev:Adventure)-[:NEXT]->(head)
          WHERE prev.setting_id = $setting_id AND prev.level_max >= $level_from AND prev.level_min <= $level_to
      }
    MATCH p = (head)-[:NEXT*0..20]->(:Adventure)
""" + _CHAIN_CONDITIONS


class GraphAdapter:
    """Реалізує порт `GraphRepository`.

    Граф тримає лише ідентифікатори, назви та ребра: описи й тексти
    лишаються в документному сховищі, інакше обходи сповільнюються.

    Схему (обмеження унікальності, індекси) і прості обходи веде OGM
    neomodel за моделлю orm/graph.py поверх того самого драйвера; пакетний
    запис і складні обходи — запити Cypher (етап 17).
    """

    SIMILAR_FEATURES = 12
    SIMILAR_PER_FEATURE = 200
    #: Повтор транзакції запису після тимчасової помилки рушія (п. 4.4)
    MAX_ATTEMPTS = 5
    RETRY_BASE_SECONDS = 0.05
    DEADLOCK_CODE = "Neo.TransientError.Transaction.DeadlockDetected"
    #: Видалення великими обсягами — частинами у власних транзакціях
    DELETE_CHUNK = 10_000
    #: Межа часу читання (обходи, OGM): недоступне сховище чи зависле з'єднання —
    #: відповідь 503 з поясненням, а не очікування драйвера без кінця
    READ_TIMEOUT_SECONDS = 20.0

    def __init__(self, driver: Any, database: str = "neo4j", metrics: Any = None) -> None:
        self._driver = driver
        self._database = database
        #: Лічильники повторів (MetricsSink); None — без них
        self._metrics = metrics
        self._ogm_ready = False
        self._ogm_lock = asyncio.Lock()

    async def _ogm(self) -> Any:
        """З'єднання OGM neomodel через драйвер адаптера — одне на процес."""
        from neomodel import adb, config

        if not self._ogm_ready:
            async with self._ogm_lock:
                if not self._ogm_ready:
                    config.DATABASE_NAME = self._database
                    await adb.set_connection(driver=self._driver)
                    self._ogm_ready = True
        return adb

    async def ensure_schema(self) -> None:
        """Обмеження унікальності ключів і індекси з моделі OGM: MERGE за
        ключем іде через індекс і не створює дублікатів вузлів за паралельного
        запису кількома процесами. Наявні обмеження (зокрема створені раніше
        під іншими назвами) не дублюються; повторний виклик нічого не змінює."""
        database = await self._ogm()
        report = io.StringIO()
        for model in NODE_MODELS:
            await database.install_labels(model, quiet=True, stdout=report)
        for line in report.getvalue().splitlines():
            log.debug("схема графа: %s", line)

    async def _guarded(self, what: str, operation: Callable[[], Awaitable[R]]) -> R:
        """Читання з межею часу; збій з'єднання зі сховищем (недоступне, сеанс
        обірвано, тайм-аут) — StorageUnavailable розділу «graph», тобто відповідь
        503 зі словами для читача, а не 500. Помилки запиту піднімаються як є."""
        try:
            return await asyncio.wait_for(operation(), self.READ_TIMEOUT_SECONDS)
        except Exception as error:
            if not self.is_unavailable(error):
                raise
            raise StorageUnavailable(f"граф: {what}: {type(error).__name__}: {str(error)[:200]}",
                                     (GRAPH_PARTITION,)) from error

    @staticmethod
    def is_unavailable(error: BaseException) -> bool:
        """Сховище недоступне, а не запит помилковий: немає з'єднання, сеанс
        обірвано, тайм-аут (зокрема очікування з'єднання з пулу), ім'я вузла не
        розв'язується. Останнє — звична картина зупиненого контейнера: Docker
        прибирає його ім'я з DNS мережі, і драйвер кидає ValueError «Cannot
        resolve address neo4j:7687» з причиною socket.gaierror. Тож перевіряється
        й ланцюжок причин: драйвер загортає мережеву помилку у власну."""
        from neo4j.exceptions import DriverError, ServiceUnavailable, SessionExpired

        current: BaseException | None = error
        for _ in range(6):
            if current is None:
                break
            if isinstance(current, (ServiceUnavailable, SessionExpired, OSError, asyncio.TimeoutError, TimeoutError)):
                return True
            if isinstance(current, DriverError) and "Timeout" in type(current).__name__:
                return True
            if isinstance(current, ValueError) and "resolve address" in str(current):
                return True
            current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
        return False

    async def similar_adventures(self, adventure_id: str, limit: int = 10) -> list[str]:
        """Обхід через спільні теги та монстрів із ранжуванням."""
        records = await self._read(SIMILAR_QUERY, id=adventure_id, limit=limit,
                                   features=self.SIMILAR_FEATURES, per_feature=self.SIMILAR_PER_FEATURE)
        return [record["id"] for record in records]

    async def adventures_with_monster(self, monster_id: str, limit: int = 20) -> list[tuple[str, str]]:
        """Пригоди з монстром — обхід ребра FEATURES засобами OGM, перші за ключем."""

        async def read() -> list[tuple[str, str]]:
            await self._ogm()
            started = time.perf_counter()
            monster = await MonsterNode.nodes.get_or_none(monster_id=monster_id)
            if monster is None:
                return []
            page = await monster.featured_in.order_by("adventure_id").get_item(slice(0, limit))
            nodes = await page.all()
            log.debug("OGM: пригоди з монстром %s — %d, %.0f мс", monster_id, len(nodes),
                      (time.perf_counter() - started) * 1000)
            return [(node.adventure_id, node.title or node.adventure_id) for node in nodes]

        return await self._guarded("пригоди з монстром", read)

    async def co_authors(self, author_id: str) -> list[str]:
        """Співавтори — обхід ребра CO_AUTHOR (без напрямку) засобами OGM."""

        async def read() -> list[str]:
            await self._ogm()
            author = await AuthorNode.nodes.get_or_none(author_id=author_id)
            if author is None:
                return []
            return sorted({other.author_id for other in await author.co_authors.all()})

        return await self._guarded("співавтори", read)

    async def seen_together(self, monster_id: str, limit: int = 10) -> list[tuple[str, int]]:
        """Обхід на дві ланки через вузли зустрічей, ранжування за
        кількістю спільних боїв."""
        records = await self._read(
            "MATCH (m:Monster {monster_id: $id})<-[:INVOLVES]-(e:Encounter)-[:INVOLVES]->(o:Monster) "
            "WHERE o <> m "
            "RETURN o.monster_id AS id, count(DISTINCT e) AS together ORDER BY together DESC, id LIMIT $limit",
            id=monster_id, limit=limit,
        )
        return [(record["id"], record["together"]) for record in records]

    async def campaign_chain(
        self, setting_id: str, level_from: int, level_to: int, through: str | None = None
    ) -> list[str]:
        """Найдорожчий запит системи: шаблон шляху змінної довжини за ребрами
        NEXT з умовами на вузли [12]. Обирається ланцюжок, що найповніше
        покриває діапазон рівнів, а з рівних — найкоротший."""
        query = CHAIN_THROUGH_QUERY if through else CHAIN_IN_SETTING_QUERY
        records = await self._read(query, setting_id=setting_id, level_from=level_from, level_to=level_to,
                                   through=through)
        return list(records[0]["chain"]) if records else []

    async def merge_nodes_and_edges(self, batch: Sequence[dict]) -> int:
        """Ідемпотентне оновлення: повторний запис пакета не дублює ребер.
        Повертає кількість ребер, оновлених пакетом.

        Кожен вид — окрема явна транзакція з власним повтором: взаємоблокування
        (DeadlockDetected) чи інша тимчасова помилка рушія повторюється до
        MAX_ATTEMPTS разів із паузою, що зростає; кожен повтор — попередження
        в журналі й лічильник graph.retries на панелі (п. 4.4).
        """
        groups: dict[str, list[dict]] = defaultdict(list)
        for document in batch:
            groups[document["kind"]].append(document)
        edges = 0
        for kind, rows in groups.items():
            order = ROW_ORDER.get(kind, ("id",))
            rows = sorted(rows, key=lambda row: tuple(str(row.get(name) or "") for name in order))
            started = time.perf_counter()
            if kind == "adventure":
                fresh = await self._run_write(kind, lambda tx: self._merge_adventures(tx, rows))
                written = [row for row in rows if row["id"] in fresh]
            else:
                await self._run_write(kind, lambda tx: self._run(tx, MERGE_QUERIES[kind], rows=rows))
                written = rows
            log.debug("merge %s %d док. — %.0f мс", kind, len(rows), (time.perf_counter() - started) * 1000)
            edges += sum(self._edges_of(kind, row) for row in written)
        return edges

    async def _merge_adventures(self, tx: Any, rows: list[dict]) -> set[str]:
        """Вузли пригод, потім ребра в однаковому для всіх транзакцій порядку.
        Повертає ключі пригод, записаних цим пакетом (не застарілих)."""
        records = await self._run(tx, ADVENTURE_NODES_QUERY, rows=[
            {**row, "version": int(row.get("version") or 0)} for row in rows])
        fresh = {record["id"] for record in records}
        pairs = self._adventure_edges([row for row in rows if row["id"] in fresh])
        for name, query in ADVENTURE_EDGE_QUERIES:
            if pairs[name]:
                await self._run(tx, query, pairs=pairs[name])
        return fresh

    @staticmethod
    def _adventure_edges(rows: list[dict]) -> dict[str, list[dict]]:
        """Пари ребер за видом, упорядковані за ключем концентратора."""
        pairs: dict[str, set[tuple[str, str]]] = {name: set() for name, _ in ADVENTURE_EDGE_QUERIES}
        for row in rows:
            adventure = row["id"]
            if row.get("setting_id"):
                pairs["IN_SETTING"].add((row["setting_id"], adventure))
            authors = sorted(set(row.get("author_ids") or []))
            pairs["WROTE"].update((author, adventure) for author in authors)
            pairs["CO_AUTHOR"].update((second, first) for i, first in enumerate(authors) for second in authors[i + 1:])
            pairs["HAS_TAG"].update((tag, adventure) for tag in set(row.get("tags") or []))
            pairs["FEATURES"].update((monster, adventure) for monster in set(row.get("monster_ids") or []))
            if row.get("prev_adventure_id"):
                pairs["NEXT_FROM"].add((row["prev_adventure_id"], adventure))
            if row.get("next_adventure_id"):
                pairs["NEXT_TO"].add((row["next_adventure_id"], adventure))
        return {name: [{"k": key, "a": other} for key, other in sorted(values)] for name, values in pairs.items()}

    async def _run_write(self, kind: str, work: Any) -> Any:
        """Явна транзакція запису з повтором тимчасових помилок рушія."""
        from neo4j.exceptions import TransientError

        for attempt in range(1, self.MAX_ATTEMPTS + 1):
            try:
                async with self._driver.session(database=self._database) as session:
                    tx = await session.begin_transaction()
                    try:
                        value = await work(tx)
                        await tx.commit()
                    except BaseException:
                        with contextlib.suppress(Exception):
                            await tx.close()  # відкат; помилка відкату не має сховати причину
                        raise
                return value
            except TransientError as error:
                deadlock = error.code == self.DEADLOCK_CODE
                if self._metrics is not None:
                    await self._metrics.inc("graph.retries.deadlock" if deadlock else "graph.retries.transient")
                if attempt == self.MAX_ATTEMPTS:
                    raise ConnectionError(f"граф: {kind}: {error.code} після {attempt} спроб") from error
                delay = self.RETRY_BASE_SECONDS * 2 ** (attempt - 1) * (1 + random.random())
                log.warning("граф: %s — %s, повтор %d з %d через %.2f с", kind,
                            "взаємоблокування" if deadlock else error.code, attempt, self.MAX_ATTEMPTS - 1, delay)
                await asyncio.sleep(delay)
            except Exception as error:
                # немає з'єднання, сеанс обірвано, ім'я вузла не розв'язується (контейнер
                # зупинено) — розділ «graph» недоступний; помилка запиту піднімається як є
                if not self.is_unavailable(error):
                    raise
                raise StorageUnavailable(f"граф: {kind}: {error}", (GRAPH_PARTITION,)) from error
        raise AssertionError("недосяжно")

    @staticmethod
    async def _run(tx: Any, query: str, **parameters: Any) -> list[Any]:
        result = await tx.run(query, parameters)
        return [record async for record in result]

    @staticmethod
    def _edges_of(kind: str, row: dict) -> int:
        if kind == "adventure":
            authors = len(row.get("author_ids") or [])
            return (authors + len(row.get("tags") or []) + len(row.get("monster_ids") or [])
                    + sum(1 for k in ("setting_id", "prev_adventure_id", "next_adventure_id") if row.get(k))
                    + authors * (authors - 1) // 2)
        if kind == "setting":
            return len(row.get("related_setting_ids") or [])
        return 1 if kind == "participation" else 0

    # --- видалення (порт GraphEraser, tools/purge) ---

    async def delete_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> int:
        """Вузли виду за ключами разом із ребрами; відсутні вузли пропускаються."""
        if not ids or kind.value not in NODE_KEYS:
            return 0
        label, key = NODE_KEYS[kind.value]
        query = f"UNWIND $ids AS id MATCH (n:{label} {{{key}: id}}) DETACH DELETE n RETURN count(*) AS removed"
        records = await self._run_write(f"delete {kind.value}",
                                        lambda tx: self._run(tx, query, ids=sorted(set(ids))))
        return int(records[0]["removed"]) if records else 0

    async def remove_participations(self, rows: Sequence[dict]) -> int:
        """Мітки екземплярів записів участі з ребер INVOLVES; ребро без жодної
        мітки видаляється."""
        rows = [{k: r.get(k) for k in ("encounter_id", "monster_id", "instance_label")} for r in rows
                if r.get("monster_id")]
        if not rows:
            return 0
        rows.sort(key=lambda r: (str(r["monster_id"]), str(r["encounter_id"])))
        records = await self._run_write("delete participations",
                                        lambda tx: self._run(tx, REMOVE_PARTICIPATIONS_QUERY, rows=rows))
        return sum(int(r["removed"]) for r in records)

    async def prune_co_authors(self, author_ids: Sequence[str]) -> int:
        if not author_ids:
            return 0
        records = await self._run_write("prune co-authors",
                                        lambda tx: self._run(tx, PRUNE_CO_AUTHORS_QUERY, ids=sorted(set(author_ids))))
        return sum(int(r["removed"]) for r in records)

    async def delete_all(self) -> int:
        """Усі вузли й ребра — частинами по DELETE_CHUNK у власних транзакціях
        (CALL … IN TRANSACTIONS виконується лише в неявній транзакції сесії)."""
        async with self._driver.session(database=self._database) as session:
            result = await session.run(
                "MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF $chunk ROWS RETURN count(*) AS removed",
                chunk=self.DELETE_CHUNK)
            record = await result.single()
        return int(record["removed"]) if record else 0

    # --- звірка (порт GraphPresence, tools/failover) ---

    async def existing_nodes(self, kind: DocumentKind, ids: Sequence[str]) -> set[str]:
        """Які вузли виду є в графі — пошуком за ключем через обмеження унікальності."""
        if not ids or kind.value not in NODE_KEYS:
            return set()
        label, key = NODE_KEYS[kind.value]
        found: set[str] = set()
        ids = list(ids)
        for start in range(0, len(ids), 1000):
            records = await self._read(f"UNWIND $ids AS id MATCH (n:{label} {{{key}: id}}) RETURN n.{key} AS id",
                                       ids=ids[start:start + 1000])
            found.update(record["id"] for record in records)
        return found

    async def _read(self, query: str, **parameters: Any) -> list[Any]:
        from neo4j import RoutingControl

        started = time.perf_counter()
        result = await self._guarded("читання", lambda: self._driver.execute_query(
            query, parameters_=parameters, routing_=RoutingControl.READ, database_=self._database
        ))
        log.debug("%s — %.0f мс", " ".join(query.split())[:60], (time.perf_counter() - started) * 1000)
        return list(result.records)
