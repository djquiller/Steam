"""测试清洗结果的检查、复用与发布行为。"""

import json
import shutil
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from backend.common.snapshot import signature
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.details import Details
from backend.pipeline.sample_replay import CLOCK
from backend.processing import manifest
from backend.processing.__main__ import execute
from backend.processing.manifest import TABLES, inputs, prepared, publish, save
from backend.processing.raw import snapshot
from backend.processing.storage import partition
from backend.tests.helpers import archive
from backend.tests.processing.test_cleaning_snapshot import frozen_events


def test_check_and_reuse_without_spark(tmp_path):
    data, stage = tmp_path / "data", tmp_path / "stage"
    data.mkdir()
    stage.mkdir()
    frozen_events(data)
    runtime = SimpleNamespace(data=data, temp=stage)
    with pytest.raises(RuntimeError, match="清洗清单"):
        execute(runtime, verify=True)
    assert not (data / "clean").exists()
    source = inputs(data)
    folder = stage / "materials"
    folder.mkdir()
    tables = {}
    for name in TABLES:
        path = stage / "clean" / name
        key = partition(name)
        part = path / ("year=2021" if key == "year" else "date=2021-01-01")
        part.mkdir(parents=True)
        (path / "_SUCCESS").touch()
        pq.write_table(pa.table({"appid": [1]}), part / "part-0.parquet")
        tables[name] = SimpleNamespace(schema=SimpleNamespace(jsonValue=dict))
        for suffix in ("_samples.csv", "_anomalies.csv"):
            (folder / (name + suffix)).touch()
    for name in TABLES | {"sources"}:
        for suffix in (".md", ".csv"):
            (folder / (name + suffix)).touch()
    result = SimpleNamespace(tables=tables, pool_ids=[1], event_ids=[1], imported=None, anomalies={})
    state = save(stage, source, result)
    publish(data, stage, state)
    assert execute(runtime, verify=True) == execute(runtime) == state
    page = data / "clean/events/year=2021/part-0.parquet"
    pq.write_table(pa.table({"appid": [2]}), page)
    with pytest.raises(RuntimeError, match="变化"):
        execute(runtime, verify=True)
    assert pq.ParquetFile(page).read()["appid"].to_pylist() == [2]


def test_failed_publish_keeps_previous_files(tmp_path):
    data, stage = tmp_path / "data", tmp_path / "stage"
    for root in (data, stage):
        (root / "clean").mkdir(parents=True)
        (root / "materials").mkdir()
    (data / "clean/manifest.json").write_text("{}", encoding="utf8")
    (data / "materials/games.csv").write_text("旧", encoding="utf8")
    (stage / "materials/games.csv").write_text("新", encoding="utf8")
    (data / "materials/other.csv").write_text("保留", encoding="utf8")
    with pytest.raises(FileNotFoundError):
        publish(data, stage, {"materials": ["games.csv", "missing.csv", "other.csv"]})
    assert json.loads((data / "clean/manifest.json").read_bytes()) == {}
    assert (data / "materials/games.csv").read_text("utf8") == "旧"
    assert (data / "materials/other.csv").read_text("utf8") == "保留"


def test_analysis_reuses_unchanged_clean_tables(pipeline, spark, tmp_path, monkeypatch):
    for name in ("raw", "crawler"):
        shutil.copytree(pipeline.data / name, tmp_path / name)
    with Crawler(tmp_path, get=Replay(), now=lambda: CLOCK) as crawler:
        archive(crawler.ledger, Details([]).source(), [
            dict(appid=pipeline.clean.pool_ids[0], success=True, developers=["甲"], publishers=["乙"],
                 platforms=dict(windows=True, mac=False, linux=False))])
    with snapshot(None, tmp_path) as raw:
        sources = {name: dict(status="success", new_records=count, started_at="2026-12-16T00:00:00Z",
                              finished_at="2026-12-16T00:00:00Z", requests=1, failures=0, failed_pages=0)
                   for name, count in raw.counts.items()}
    (tmp_path / "crawler/manifest.json").write_text(json.dumps(dict(
        status="frozen", finished_at="2026-12-16T00:00:00Z", signature=signature(tmp_path), sources=sources)),
        encoding="utf-8")
    first = prepared(spark, tmp_path)
    assert (tmp_path / "materials/sources.csv").is_file()

    cleaned = []
    original = manifest.clean
    monkeypatch.setattr(manifest, "clean", lambda *a, **k: cleaned.append(1) or original(*a, **k))
    again = prepared(spark, tmp_path)
    assert not cleaned
    assert (again.records, again.anomalies, again.pool_ids, again.event_ids) == (
        first.records, first.anomalies, first.pool_ids, first.event_ids)
    assert set(again.tables) == TABLES
    for name, frame in again.tables.items():
        assert frame.schema == first.tables[name].schema
    games = pipeline.clean.tables["games"]
    assert again.tables["games"].select("appid", "release_date").exceptAll(
        games.select("appid", "release_date")).isEmpty()
    # 清洗代码变化后，原始数据没变也要重新清洗。
    monkeypatch.setattr(manifest, "code", lambda: "新规则")
    prepared(spark, tmp_path)
    assert cleaned
