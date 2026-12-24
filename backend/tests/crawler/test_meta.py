"""采集计划、HTTP 回放、采集引擎写出采集状态的端到端检查。"""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from backend.common.results import SOURCES
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.providers.tags import TAGS


SAMPLES = Path(__file__).parents[1] / "samples"
START = datetime(2026, 12, 15, 15, 40, tzinfo=UTC)


def read(data):
    body = json.loads((data / "results/meta.json").read_bytes())
    assert body["status"] == "ok" and body["sources"] == SOURCES
    kpis = {k["key"]: k["value"] for k in body["data"]["kpis"]}
    blocks = {b["id"]: b["series"][0]["data"] for b in body["data"]["blocks"]}
    sources = {r["source"]: r for r in blocks["meta.sources"]}
    assert list(sources) == [s["id"] for s in SOURCES]
    return kpis, blocks, sources


def test_catalog_progress_and_day_boundary(tmp_path):
    now = START
    pages = Replay(SAMPLES / "pool/catalog_00.json", SAMPLES / "pool/catalog_01.json")
    with Crawler(tmp_path, sources=[CATALOG], now=lambda: now, get=pages) as crawler:
        asyncio.run(crawler.run(once=True))
        kpis, _, sources = read(tmp_path)
        catalog = sources[CATALOG.name]
        assert catalog["current_round"] == "2026-12-15"
        assert catalog["round_progress"] == 1000 / 1780
        assert catalog["records_today"] == kpis["records_today"] == 1000
        assert kpis["daemon_heartbeat_at"] == "2026-12-15T15:40:00Z"
        assert sources[TAGS.name]["status"] == "not_started"

        now += timedelta(minutes=21)
        asyncio.run(crawler.run(once=True))
    kpis, _, sources = read(tmp_path)
    catalog = sources[CATALOG.name]
    assert catalog["records_total"] == 1780 and catalog["round_progress"] is None
    assert catalog["current_round"] is catalog["next_run_at"] is None
    assert kpis["records_today"] == 780 and kpis["api_calls_today"] == 2


def test_degradation_and_utc_reset(tmp_path):
    now = START
    replay = Replay(SAMPLES / "steam_tags/tags.json", SAMPLES / "steam_tags/categories.json",
                    SAMPLES / "pool/catalog_00.json")
    with Crawler(tmp_path, sources=[TAGS, CATALOG], now=lambda: now,
                   thresholds=(1, 2), get=replay) as crawler:
        asyncio.run(crawler.run(once=True))
        kpis, _, sources = read(tmp_path)
        assert kpis["api_degradation"] == "一级降级"
        assert sources[TAGS.name]["round_progress"] == 0.5
        now += timedelta(minutes=1)
        asyncio.run(crawler.run(once=True))
        kpis, blocks, sources = read(tmp_path)
        assert kpis["api_degradation"] == "二级降级"
        assert [r["level"] for r in blocks["meta.degradation"]] == ["level2", "level1"]
        assert sources[CATALOG.name]["status"] == "degraded"
        assert sources[CATALOG.name]["next_run_at"] == "2026-12-16T00:00:00Z"
        now += timedelta(minutes=1)
        asyncio.run(crawler.run(once=True))
        assert crawler.ledger.calls("2026-12-15") == 2
        now = datetime(2026, 12, 16, tzinfo=UTC)
        asyncio.run(crawler.run(once=True))
    kpis, _, sources = read(tmp_path)
    assert kpis["api_calls_today"] == 1
    assert sources[CATALOG.name]["records_today"] == 1000


def test_api_thresholds_leave_first_level_at_normal_rate(tmp_path):
    now = START
    replay = Replay(SAMPLES / "steam_tags/tags.json", SAMPLES / "steam_tags/categories.json",
                    SAMPLES / "pool/catalog_00.json")
    with Crawler(tmp_path, get=replay, sources=[TAGS, CATALOG], now=lambda: now) as c:
        with c.ledger.db as db:
            db.execute("INSERT INTO api_calls VALUES ('2026-12-15', 69999)")
        for _ in range(2):
            asyncio.run(c.step(TAGS.host))
            now += timedelta(seconds=1)
        assert c.ledger.calls("2026-12-15") == 70001
        assert [e["level"] for e in c.ledger.degradation_events()] == ["level1"]
        with c.ledger.db as db:
            db.execute("UPDATE api_calls SET count=79999")
        asyncio.run(c.step(CATALOG.host))
        now += timedelta(seconds=1)
        asyncio.run(c.step(CATALOG.host))
        assert c.ledger.calls("2026-12-15") == 80000
        assert [e["level"] for e in c.ledger.degradation_events()] == ["level1", "level2"]


def test_collection_stops_without_analysis(tmp_path):
    now = START
    pages = Replay(SAMPLES / "steam_tags/tags.json", SAMPLES / "steam_tags/categories.json")
    with Crawler(tmp_path, now=lambda: now, get=pages) as crawler:
        asyncio.run(crawler.run(once=True))
        assert not crawler.complete()
        now += timedelta(minutes=1)
        asyncio.run(crawler.run(once=True))
        assert crawler.complete()
    assert not any((tmp_path / name).exists() for name in ("clean", "analysis"))
