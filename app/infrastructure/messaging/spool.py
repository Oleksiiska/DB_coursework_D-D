"""Відкладені частини на диску (п. 4.4): вивантаження з Redis у файли JSON Lines.

Коли недоступний шард довго не повертається, відкладених частин стає більше
за межу (DEFERRED_LIMIT_FACTOR × межа черги): джерела стають на паузу, а
адміністратор обирає, що робити з накопиченим. Вивантаження переносить
частини з пам'яті Redis у файл на диску хоста — черга звільняється, запис
у доступні зони відновлюється, а документи недоступної зони чекають у
файлі, доки їх не повернуть кнопкою «Повернути».
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, AsyncIterator, Sequence

from app.domain.values import DeferredPart, SpoolFile

#: Документи — останнє поле рядка, тож опис частини читається без розбору документів
_PAYLOAD = ', "payload": '
_NAME = re.compile(r"^deferred-\d{8}-\d{6}(?:-\d+)?\.jsonl$")


class FileDeferredSpool:
    """Реалізує порт `DeferredSpool`.

    Файл `deferred-<дата>-<час>.jsonl` — рядок на частину: опис частини
    (ключ, розділи, спроба, кількість документів, коли відкладено, причина)
    і документи `payload` саме в тому вигляді, в якому їх відкладено, тож
    повернення кладе в Redis ті самі байти. Поруч — `<файл>.meta.json` з
    підсумком (частин, документів, розділи), щоб перелік файлів не читав
    їх цілком. Файл з'являється під своїм ім'ям лише повністю записаним:
    спершу `.part`, fsync, потім атомарне перейменування. Повернений файл
    лишається на диску з суфіксом `.restored` — як слід дії, без повторної
    пропозиції повернути.

    Файлові операції йдуть в окремому потоці (asyncio.to_thread): запис
    десятків мегабайт не зупиняє циклу подій процесу API.
    """

    SUFFIX = ".jsonl"
    META_SUFFIX = ".meta.json"
    TEMP_SUFFIX = ".part"
    RESTORED_SUFFIX = ".restored"

    def __init__(self, directory: str | Path) -> None:
        self._directory = Path(directory)

    @property
    def location(self) -> str:
        return str(self._directory)

    # --- запис ---

    async def save(self, parts: AsyncIterator[list[DeferredPart]]) -> SpoolFile | None:
        path = await asyncio.to_thread(self._new_path)
        temp = path.with_name(path.name + self.TEMP_SUFFIX)
        stream = await asyncio.to_thread(self._open, temp, "w")
        count = documents = 0
        partitions: set[str] = set()
        try:
            async for chunk in parts:
                text = "".join(self._line(part) for part in chunk)
                await asyncio.to_thread(stream.write, text)
                count += len(chunk)
                documents += sum(part.documents for part in chunk)
                partitions.update(p for part in chunk for p in part.partitions)
            await asyncio.to_thread(self._close, stream, True)
        except BaseException:
            await asyncio.to_thread(self._close, stream, False)
            await asyncio.to_thread(self._discard, temp)
            raise
        if not count:
            await asyncio.to_thread(self._discard, temp)
            return None
        created = datetime.now(timezone.utc)
        info = SpoolFile(name=path.name, parts=count, documents=documents, size_bytes=0, created_at=created,
                         partitions=tuple(sorted(partitions)))
        return await asyncio.to_thread(self._commit, temp, path, info)

    async def drop_parts(self, name: str, entry_ids: Sequence[str]) -> SpoolFile:
        path = self._path(name)
        drop = set(entry_ids)
        return await asyncio.to_thread(self._rewrite, path, drop)

    # --- читання ---

    async def files(self) -> list[SpoolFile]:
        return await asyncio.to_thread(self._scan)

    async def load(self, name: str, chunk: int = 20) -> AsyncIterator[list[DeferredPart]]:
        path = self._path(name)
        if not await asyncio.to_thread(path.is_file):
            raise FileNotFoundError(f"файла {name} немає в {self._directory}")
        stream = await asyncio.to_thread(self._open, path, "r")
        number = 0
        try:
            while True:
                lines = await asyncio.to_thread(self._read_lines, stream, max(1, chunk))
                if not lines:
                    break
                parts = []
                for line in lines:
                    number += 1
                    if line.strip():
                        parts.append(self._part(line, name, number))
                if parts:
                    yield parts
        finally:
            await asyncio.to_thread(stream.close)

    async def archive(self, name: str) -> None:
        path = self._path(name)
        await asyncio.to_thread(self._archive, path)

    # --- допоміжне (виконується в окремому потоці) ---

    def _path(self, name: str) -> Path:
        """Лише ім'я файла вивантаження з цього каталогу: шлях з іншого місця
        (`..\\`, абсолютний) — помилка значення, а не читання чужого файла."""
        if not _NAME.match(name or ""):
            raise ValueError(f"не файл вивантаження: {name!r}")
        return self._directory / name

    def _new_path(self) -> Path:
        self._directory.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        path = self._directory / f"deferred-{stamp}{self.SUFFIX}"
        number = 1
        while path.exists() or path.with_name(path.name + self.RESTORED_SUFFIX).exists():
            number += 1
            path = self._directory / f"deferred-{stamp}-{number}{self.SUFFIX}"
        return path

    @staticmethod
    def _open(path: Path, mode: str) -> IO[str]:
        return path.open(mode, encoding="utf-8", newline="\n")

    @staticmethod
    def _close(stream: IO[str], durable: bool) -> None:
        try:
            if durable:
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            stream.close()

    @staticmethod
    def _discard(path: Path) -> None:
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    @staticmethod
    def _read_lines(stream: IO[str], count: int) -> list[str]:
        lines = []
        for _ in range(count):
            line = stream.readline()
            if not line:
                break
            lines.append(line)
        return lines

    @staticmethod
    def _line(part: DeferredPart) -> str:
        payload = part.payload
        if "\n" in payload:  # документи завжди в одному рядку: інакше рядок файла — не частина
            payload = json.dumps(json.loads(payload), ensure_ascii=False)
        head = json.dumps({
            "id": part.entry_id, "partitions": list(part.partitions), "attempt": part.attempt,
            "documents": part.documents, "due": part.due, "deferred_at": part.deferred_at, "reason": part.reason,
        }, ensure_ascii=False)
        return f"{head[:-1]}{_PAYLOAD}{payload}}}\n"

    @staticmethod
    def _split(line: str) -> tuple[dict, str]:
        line = line.rstrip("\n")
        cut = line.index(_PAYLOAD)
        return json.loads(line[:cut] + "}"), line[cut + len(_PAYLOAD):-1]

    def _part(self, line: str, name: str, number: int) -> DeferredPart:
        try:
            meta, payload = self._split(line)
            documents = json.loads(payload)
        except (ValueError, json.JSONDecodeError) as error:
            raise ValueError(f"{name}, рядок {number}: не частина відкладеного ({error})") from error
        if not isinstance(documents, list):
            raise ValueError(f"{name}, рядок {number}: документи мають бути списком")
        return DeferredPart(
            entry_id=str(meta["id"]), partitions=tuple(meta.get("partitions") or ()),
            attempt=int(meta.get("attempt", 1)), documents=int(meta.get("documents", len(documents))),
            payload=payload, due=float(meta.get("due") or 0.0), deferred_at=meta.get("deferred_at"),
            reason=str(meta.get("reason") or ""),
        )

    def _meta_path(self, path: Path) -> Path:
        return path.with_name(path.name + self.META_SUFFIX)

    def _commit(self, temp: Path, path: Path, info: SpoolFile) -> SpoolFile:
        os.replace(temp, path)
        info = SpoolFile(name=info.name, parts=info.parts, documents=info.documents,
                         size_bytes=path.stat().st_size, created_at=info.created_at, partitions=info.partitions)
        self._write_meta(path, info)
        return info

    def _write_meta(self, path: Path, info: SpoolFile) -> None:
        meta = self._meta_path(path)
        temp = meta.with_name(meta.name + self.TEMP_SUFFIX)
        temp.write_text(json.dumps({
            "parts": info.parts, "documents": info.documents, "partitions": list(info.partitions),
            "created_at": info.created_at.isoformat(),
        }, ensure_ascii=False), encoding="utf-8")
        os.replace(temp, meta)

    def _rewrite(self, path: Path, drop: set[str]) -> SpoolFile:
        """Той самий файл без частин `drop`: новий вміст поруч, fsync і
        атомарна заміна — збій посередині лишає попередній файл цілим."""
        temp = path.with_name(path.name + self.TEMP_SUFFIX)
        count = documents = 0
        partitions: set[str] = set()
        with path.open("r", encoding="utf-8", newline="\n") as source, \
                temp.open("w", encoding="utf-8", newline="\n") as target:
            for line in source:
                if not line.strip():
                    continue
                meta, _ = self._split(line)
                if str(meta.get("id")) in drop:
                    continue
                target.write(line if line.endswith("\n") else line + "\n")
                count += 1
                documents += int(meta.get("documents", 0))
                partitions.update(meta.get("partitions") or ())
            target.flush()
            os.fsync(target.fileno())
        created = self._summary(path).created_at
        os.replace(temp, path)
        info = SpoolFile(name=path.name, parts=count, documents=documents, size_bytes=path.stat().st_size,
                         created_at=created, partitions=tuple(sorted(partitions)))
        self._write_meta(path, info)
        return info

    def _summary(self, path: Path) -> SpoolFile:
        """Підсумок файла: з `.meta.json`, а без нього (файл поклали вручну) —
        підрахунок за описами частин без розбору документів."""
        meta_path = self._meta_path(path)
        stat = path.stat()
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            return SpoolFile(name=path.name, parts=int(meta["parts"]), documents=int(meta["documents"]),
                             size_bytes=stat.st_size, created_at=datetime.fromisoformat(meta["created_at"]),
                             partitions=tuple(meta.get("partitions") or ()))
        except (OSError, ValueError, KeyError):
            pass
        count = documents = 0
        partitions: set[str] = set()
        with path.open("r", encoding="utf-8", newline="\n") as source:
            for line in source:
                if not line.strip():
                    continue
                try:
                    meta, _ = self._split(line)
                except ValueError:
                    continue
                count += 1
                documents += int(meta.get("documents", 0))
                partitions.update(meta.get("partitions") or ())
        return SpoolFile(name=path.name, parts=count, documents=documents, size_bytes=stat.st_size,
                         created_at=datetime.fromtimestamp(stat.st_mtime, timezone.utc),
                         partitions=tuple(sorted(partitions)))

    def _scan(self) -> list[SpoolFile]:
        if not self._directory.is_dir():
            return []
        found = [self._summary(path) for path in self._directory.iterdir()
                 if path.is_file() and _NAME.match(path.name)]
        return sorted(found, key=lambda info: (info.created_at, info.name), reverse=True)

    def _archive(self, path: Path) -> None:
        os.replace(path, path.with_name(path.name + self.RESTORED_SUFFIX))
        meta = self._meta_path(path)
        if meta.exists():
            os.replace(meta, meta.with_name(path.name + self.RESTORED_SUFFIX + self.META_SUFFIX))
