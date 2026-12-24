"""用完整目录一次性建池，迁移旧成员。"""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.pool import PoolConfig
from backend.crawler.core.sources import API

SAMPLES = Path(__file__).parents[1] / "samples/pool"
NOW = datetime(2026, 12, 14, 8, tzinfo=UTC)


def game(appid, count, **fields):
    return {"id": appid, "appid": appid, "type": 0, "success": 1, "name": f"游戏{appid}",
            "release": {"steam_release_date": 1600000000},
            "reviews": {"summary_filtered": {"review_count": count}}, **fields}


def catalog(rows):
    return httpx.Response(200, json={"response": {
        "metadata": {"start": 0, "count": len(rows), "total_matching_records": len(rows)},
        "store_items": rows,
    }})


def step(crawler):
    asyncio.run(crawler.step(API))


def test_pool_obeys_catalog_release_flags_even_without_an_exact_date(tmp_path):
    rows = [
        game(1, 100, release={"is_preorder": True, "steam_release_date": 1600000000}),
        game(2, 50, release={}),
        game(3, 200, release={"steam_release_date": int(NOW.timestamp()) + 1}),
    ]
    with Crawler(tmp_path, sources=[CATALOG], get=lambda url: catalog(rows),
                   now=lambda: NOW, pool=PoolConfig()) as crawler:
        step(crawler)
        assert [m["appid"] for m in crawler.pool.members()] == [2]


def test_build_from_completed_catalog_and_keep_members(tmp_path):
    rows = [game(1, 50), game(4, 80), game(3, 80), game(5, 100)]
    with Crawler(tmp_path, sources=[CATALOG], get=lambda _: catalog(rows), now=lambda: NOW) as c:
        step(c)
    with Crawler(tmp_path, sources=[CATALOG], get=Replay(), now=lambda: NOW,
                   pool=PoolConfig(initial=2)) as c:
        assert c.pool.ids == [5, 3]
        with c.ledger.db as db:
            db.execute("INSERT INTO pool_members VALUES (4, '2026-12-14', 'top100')")
            db.execute("CREATE TABLE pool_candidates(appid INTEGER UNIQUE)")
    with Crawler(tmp_path, sources=[CATALOG], get=Replay(), now=lambda: NOW + timedelta(days=30),
                   pool=PoolConfig()) as c:
        step(c)
        assert c.pool.ids == [5, 3]
        assert all(r["reason"] == "reviews" for r in c.pool.members())
        assert {"steamcharts", "steam_review_histogram", "steam_events",
                "steam_appdetails", "steam_morelike"} <= c.sources.keys()


@pytest.mark.parametrize("size", [0, 2001, True])
def test_invalid_pool_limit(size):
    with pytest.raises(ValueError):
        PoolConfig(initial=size)
