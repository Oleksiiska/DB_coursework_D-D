"""HTTP-інтерфейс ClickHouse без сервера — для модульних тестів адаптерів.

Транспорт httpx виконує запити тим самим рушієм ClickHouse, вбудованим у
бібліотеку chdb: тести перевіряють справжній SQL адаптера (ReplacingMergeTree,
FINAL, ARRAY JOIN, countIf), а не його імітацію. Якщо chdb не встановлено,
тести, що його потребують, пропускаються (`pytest.importorskip`).
"""

from __future__ import annotations

import re
import tempfile
from urllib.parse import parse_qsl

import httpx

FORMAT_TAIL = re.compile(r"\s+FORMAT\s+JSONEachRow\s*$", re.IGNORECASE)


class ChdbTransport(httpx.AsyncBaseTransport):
    """Відповідає на запити клієнта `ClickHouseHttp`: /ping і POST / з запитом
    у тілі або в параметрі query (вставка — дані в тілі)."""

    def __init__(self) -> None:
        from chdb import session as chs

        self._directory = tempfile.TemporaryDirectory(prefix="chdb-")
        self._session = chs.Session(self._directory.name)
        self._database: str | None = None
        self.queries: list[str] = []
        self.down = False

    def close(self) -> None:
        self._session.close()
        self._directory.cleanup()

    def _use(self, database: str | None) -> None:
        if database and database != self._database:
            self._session.query(f"CREATE DATABASE IF NOT EXISTS {database}")
            self._session.query(f"USE {database}")
            self._database = database

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("сервер вимкнено в тесті", request=request)
        if request.url.path == "/ping":
            return httpx.Response(200, text="Ok.\n")
        params = dict(parse_qsl(request.url.query.decode("utf-8")))
        body = (await request.aread()).decode("utf-8")
        query = params.get("query")
        sql = f"{query}\n{body}" if query else body
        arguments = {name[len("param_"):]: value for name, value in params.items() if name.startswith("param_")}
        self.queries.append(sql)
        try:
            self._use(params.get("database"))
            if FORMAT_TAIL.search(sql) and not sql.lstrip().upper().startswith("INSERT"):
                result = self._session.query(FORMAT_TAIL.sub("", sql), "JSONEachRow", params=arguments or None)
            else:
                result = self._session.query(sql, params=arguments or None)
        except Exception as error:  # noqa: BLE001 — помилка запиту, як у сервера
            return httpx.Response(500, text=f"Code: 0. DB::Exception: {error}")
        data = result.bytes() if hasattr(result, "bytes") else bytes(result)
        return httpx.Response(200, content=data)
