"""测试共用的离线回放、清洗和固定时钟。"""

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import httpx

from backend.common.bootstrap import ROOT
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.pool import PoolConfig
from backend.crawler.providers.recommendations import Curators, MoreLike
from backend.crawler.core.schedule import INTERVALS, planned
from backend.crawler.core.sources import API, Page
from backend.crawler.providers.steamcharts import History
from backend.crawler.providers.updates import update_sources
from backend.crawler.providers.steamspy import STEAMSPY
from backend.crawler.providers.tags import TAGS
from backend.common.results import CONTRACTS
from backend.processing.cleaning import Clean
from backend.processing.manifest import prepared

SAMPLES = ROOT / "backend/tests/samples"
FIXTURES = CONTRACTS / "fixtures/p1"
CATALOGS = [SAMPLES / f"pool/catalog_{i:02}.json" for i in range(2)]
CLOCK = datetime(2026, 12, 16, 4, tzinfo=UTC)


def fixture(name):
    with (FIXTURES / f"{name}.jsonl").open(encoding="utf-8") as lines:
        return {row["key"]: row for row in map(json.loads, lines)}


def replay_api(data):
    files = [*CATALOGS, SAMPLES / "steam_tags/tags.json", SAMPLES / "steam_tags/categories.json"]
    # 仅对离线回放关闭两页之间的等待，让目录各页都在固定时钟的同一时刻。
    with patch.dict(INTERVALS, {API: 0}):
        with Crawler(data, sources=[CATALOG, TAGS], get=Replay(*files),
                       now=lambda: CLOCK, pool=PoolConfig()) as crawler:
            for _ in files:
                asyncio.run(crawler.step(API))


def replay_estimates(data):
    pages = fixture("steamspy")
    spy = Replay(FIXTURES / "steamspy.jsonl")

    def get(url):
        if url.endswith("/robots.txt"):
            return httpx.Response(404)
        return spy(url)

    now = CLOCK - timedelta(minutes=len(pages))
    with Crawler(data, sources=[STEAMSPY], get=get, now=lambda: now) as c:
        for _ in range(len(pages) + 1):
            asyncio.run(c.step(STEAMSPY.host))
            now += timedelta(minutes=1)


def archive(ledger, source, rows):
    # 一轮构造夹具合并为一个原始层文件，仍使用正式归档的业务键和发布事务。
    slot, key = planned(CLOCK)
    batch = ledger.start(source.name, slot, key, CLOCK)
    batch = ledger.reserve(source, batch, CLOCK, 0)
    ledger.save(source, batch, Page(rows, progress=1.0), CLOCK, CLOCK)
    ledger.publish()


def replay_history(data):
    with Crawler(data, get=Replay(), now=lambda: CLOCK) as crawler:
        ledger = crawler.ledger
        ids = [r[0] for r in ledger.db.execute("SELECT appid FROM pool_members ORDER BY rowid")]
        charts = History(ids, lambda: CLOCK).source()
        histogram, events = update_sources(ids, ledger.db)
        for folder, source in (("steamcharts", charts), ("events", events), ("histogram", histogram)):
            files = {int(key): row for key, row in fixture(folder).items()}
            rows = []
            for i, appid in enumerate(ids):
                if appid not in files and source != charts:
                    continue  # 公告和直方图的 404 没有原始行
                source.path(f"month:{i}:{len(ids)}" if source == charts else f"{i}:{len(ids)}::")
                sample = files.get(appid, {"status": 404})
                if sample["status"] == 404 and source != charts:
                    continue
                rows.extend(source.parse(source.sanitize(sample.get("body"))).rows)
            archive(ledger, source, rows)


def replay_recommendations(data):
    with Crawler(data, get=Replay(), now=lambda: CLOCK) as crawler:
        ledger = crawler.ledger
        groups = Curators(ledger.db, lambda: CLOCK)
        source = groups.source()
        cursor, rows, samples = None, [], fixture("curators")
        while True:
            source.path(cursor)
            sample = samples[f"{groups.group or 'groups'}_{groups.state['start']}"]
            page = source.parse(source.sanitize(dict(sample["body"], success=sample["status"] == 200)))
            rows.extend(page.rows)
            cursor = page.cursor
            if not cursor:
                break
        archive(ledger, source, rows)
        # 404 的游戏无相似列表，仍由追踪池计入分组分母。
        ids = [r[0] for r in ledger.db.execute("SELECT appid FROM pool_members ORDER BY rowid")]
        source = MoreLike(ids).source()
        files = {int(key): row for key, row in fixture("morelike").items()}
        rows = []
        for i, appid in enumerate(ids):
            if appid in files:
                source.path(f"{i}:{len(ids)}")
                rows.extend(source.parse(source.sanitize(files[appid]["body"])).rows)
        archive(ledger, source, rows)


@dataclass
class Sample:
    data: Path
    clean: Clean


def run_sample(spark, data):
    """回放全部来源并清洗一次。"""
    replay_api(data)
    replay_estimates(data)
    replay_history(data)
    replay_recommendations(data)
    with Crawler(data, sources=[CATALOG, TAGS, STEAMSPY],
                   get=Replay(), now=lambda: CLOCK, pool=PoolConfig()) as crawler:
        asyncio.run(crawler.heartbeat())
    return Sample(data, prepared(spark, data))
