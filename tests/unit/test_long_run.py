"""Звіт довгого заміру запису (етап E): падіння, причина, пауза, прогноз обсягу."""

from __future__ import annotations

import csv

from tools.long_run.__main__ import COLUMNS, analyse, minutes_of, phase_at, sample_row, write_report


def synthetic(path, minutes: int = 30, pause_at: int | None = None) -> None:
    """Запис 600 док/с; з 12-ї хвилини Elasticsearch сповільнюється й запис падає."""
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS)
        writer.writeheader()
        for second in range(0, minutes * 60, 10):
            minute = second / 60
            phase = phase_at(minute, pause_at, 3)
            slow = 1.0 if minute < 12 else 0.6
            saved = 15 if phase == "pause" else 600 * slow
            es = 300 if minute < 12 else 900
            row = {c: "" for c in COLUMNS}
            row.update(seconds=second, phase=phase, target_rate=5000, generated_per_s=saved, saved_per_s=saved,
                       batches_per_s=1.2, batch_ms=es + 50, prepare_ms=40, mongo_ms=250, es_ms=es, neo4j_ms=200,
                       queue_depth=10, mongo_documents=600 * second, mongo_data_bytes=1_800_000 * second,
                       es_bytes=1_200_000 * second, disk_free_bytes=100 * 10 ** 9)
            writer.writerow(row)


def test_slowdown_minute_and_culprit_are_found(tmp_path) -> None:
    path = tmp_path / "baseline.csv"
    synthetic(path)
    found = analyse(minutes_of(list(csv.DictReader(path.open(encoding="utf-8")))))
    assert round(found.baseline) == 600 and found.slowdown_minute == 13 and found.culprit == "es"
    assert round(found.bytes_per_minute / 10 ** 9, 2) == 0.18 and found.minutes_to_target > 0
    markdown = write_report(path)
    assert "з **13-ї хвилини**" in markdown and "Elasticsearch" in markdown
    assert path.with_suffix(".svg").read_text(encoding="utf-8").startswith("<svg")


def test_pause_and_resume_are_compared(tmp_path) -> None:
    path = tmp_path / "pause.csv"
    synthetic(path, minutes=30, pause_at=15)
    found = analyse(minutes_of(list(csv.DictReader(path.open(encoding="utf-8")))))
    assert round(found.before_pause) == 360 and round(found.after_pause) == 360  # не повернулася до 600
    assert "так само, як перед нею (60 % початкової)" in write_report(path)


def test_sample_row_takes_per_batch_averages() -> None:
    snapshot = {"rates": {"generator.generated": 1000.0, "ingest.saved.adventure": 950.0, "ingest.saved.author": 5.0,
                          "ingest.batch.count": 2.0, "ingest.batch.ms.total": 1600.0, "ingest.batch.ms.es": 1200.0}}
    row = sample_row(65.4, "run", 5000, snapshot, 7, 0, {"mongo": {"objects": 10, "data_size": 20}})
    assert (row["saved_per_s"], row["batch_ms"], row["es_ms"], row["mongo_ms"]) == (955.0, 800.0, 600.0, None)
    assert row["mongo_documents"] == 10 and row["seconds"] == 65
    assert phase_at(16, 15, 3) == "pause" and phase_at(19, 15, 3) == "resume" and phase_at(3, None, 3) == "run"


def test_zone_mapping_for_one_two_and_three_shards() -> None:
    import pytest

    from tools.zones.__main__ import mapping_for

    assert mapping_for(1) == {"zone1": "shard1", "zone2": "shard1", "zone3": "shard1"}
    assert mapping_for(2) == {"zone1": "shard1", "zone2": "shard2", "zone3": "shard2"}
    assert mapping_for(3) == {"zone1": "shard1", "zone2": "shard2", "zone3": "shard3"}
    with pytest.raises(ValueError):
        mapping_for(4)


async def test_zones_apply_adds_before_removing_and_waits_for_compliance() -> None:
    from tools.zones.__main__ import apply, mapping_for, settled

    class Cursor:
        def __init__(self, rows):
            self._rows = list(rows)

        def __aiter__(self):
            return self

        async def __anext__(self):
            if not self._rows:
                raise StopAsyncIteration
            return self._rows.pop(0)

    class Collection:
        def __init__(self, rows):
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
            return Cursor({"_id": s, "n": n} for s, n in counts.items())

    shards = [{"_id": f"shard{i}", "tags": [f"zone{i}"]} for i in (1, 2, 3)]
    chunks = [{"uuid": "a", "shard": "shard1"}, {"uuid": "a", "shard": "shard2"}, {"uuid": "a", "shard": "shard3"}]
    config = type("Config", (), {})()
    config.shards, config.chunks = Collection(shards), Collection(chunks)
    config.collections = Collection([{"_id": "dnd.adventures", "uuid": "a"}])
    commands: list[tuple] = []
    compliance = {"balancerCompliant": False, "firstComplianceViolation": "zoneViolation"}

    class Admin:
        async def command(self, name, value, **kwargs):
            commands.append((name, value, kwargs.get("zone")))
            if name == "addShardToZone":
                next(s for s in shards if s["_id"] == value)["tags"].append(kwargs["zone"])
            if name == "removeShardFromZone":
                next(s for s in shards if s["_id"] == value)["tags"].remove(kwargs["zone"])
            return compliance if name == "balancerCollectionStatus" else {"ok": 1}

    await apply(Admin(), config, mapping_for(1))
    changes = [c for c in commands if c[0] != "balancerCollectionStatus"]
    assert changes == [("addShardToZone", "shard1", "zone2"), ("addShardToZone", "shard1", "zone3"),
                       ("removeShardFromZone", "shard2", "zone2"), ("removeShardFromZone", "shard3", "zone3")]
    assert not await settled(Admin(), config, mapping_for(1))  # фрагменти ще на shard2 і shard3
    for chunk in chunks:
        chunk["shard"] = "shard1"
    assert not await settled(Admin(), config, mapping_for(3))  # назад на 3: зони порушено, хоч shard1 у цілі
    compliance.update(balancerCompliant=True, firstComplianceViolation=None)
    assert await settled(Admin(), config, mapping_for(1))
