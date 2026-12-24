"""商店推荐来源的排序、断点、增量和脱敏。"""

import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import httpx

from backend.processing.cleaning import clean
from backend.crawler.engine import Crawler
from backend.crawler.providers.recommendations import Curators, MoreLike
from backend.crawler.core.sources import STORE
from backend.tests.helpers import SAMPLES


FOLDER = SAMPLES / "recommendations"
NOW = datetime(2026, 12, 17, 8, tzinfo=UTC)


def body(key):
    return json.loads((FOLDER / f"{key}.json").read_bytes())["body"]


def test_curator_once_and_morelike(spark, tmp_path):
    now = NOW
    groups = body("groups")
    ratings = body("ratings")
    newer = dict(ratings["items"][0], attitude="not_recommended", review_date="2026-12-20")
    tied = [dict(newer, appid=1, attitude=a) for a in ("not_recommended", "informational", "recommended")]
    first = dict(groups, items=groups["items"][1:], total_count=51)
    last = dict(groups, items=groups["items"][:1], start=50, total_count=51)
    items = [newer, *tied, *ratings["items"][:3]]
    pages = iter([first, last, dict(ratings, items=items, total_count=len(items))])
    urls = []

    def get(url):
        if url.endswith("/robots.txt"):
            return httpx.Response(404)
        urls.append(url)
        if "morelike" in url:
            return httpx.Response(200, json=body("similar")[1:])
        return httpx.Response(200, json=next(pages, {}))

    def step(n):
        nonlocal now
        for _ in range(n):
            asyncio.run(crawler.step(STORE))
            now += timedelta(seconds=2)

    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        def open_crawler():
            jobs = [Curators(db, lambda: now, limit=1).source(), MoreLike([570]).source()]
            return Crawler(tmp_path, sources=jobs, now=lambda: now, get=get)

        with open_crawler() as crawler:
            step(2)
        with open_crawler() as crawler:
            step(5)
            assert "start=50" in urls[1]
            assert "/curator/1850/" in urls[2]
            assert len(urls) == 4
            now += timedelta(days=7)
            step(6)
            assert len(urls) == 4 and sum("morelike" in url for url in urls) == 1
            records = list(crawler.records("steam_curators"))
            assert len(records[-1]["ratings"]) == len(items)

    tables = clean(spark, tmp_path).tables
    result, = tables["curator_reviews"].where("appid=1203620").collect()
    assert result.curator_id == 1850 and result.name == "PC Gamer"
    assert result.attitude == "not_recommended"
    assert tables["curator_reviews"].where("appid=1").first().attitude == "recommended"
    # 已发售、新品等网格可能重复展示同一款，保留首次出现顺序。
    assert len(set(body("similar"))) == 59 < len(body("similar"))
    expected = list(dict.fromkeys(body("similar")[1:]))
    assert [r.similar_appid for r in tables["similar"].orderBy("rank").collect()] == expected


def test_curator_limit(tmp_path):
    now = NOW
    groups = [dict(curator_id=i, name=str(i), followers=i) for i in range(1, 1002)]

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        return httpx.Response(200, json=dict(success=True, items=groups, start=0, pagesize=1001, total_count=1001))

    with Crawler(tmp_path, sources=[Curators(None, lambda: now).source()], get=get, now=lambda: now) as crawler:
        asyncio.run(crawler.step(STORE))
        now += timedelta(seconds=2)
        asyncio.run(crawler.step(STORE))
        row, = crawler.records("steam_curators")
        assert row["selected"] == list(range(1001, 1, -1))


def test_html_projection_and_sample_fields(tmp_path):
    groups = body("groups")["items"]
    ratings = body("ratings")["items"]
    assert len(groups) == len(ratings) == 50
    assert all(set(row) == {"curator_id", "name", "followers"} for row in groups)
    assert all(set(row) == {"appid", "attitude", "review_date"} for row in ratings)
    assert all(type(i) is int for i in body("similar"))
    for path in FOLDER.glob("*.json"):
        sample = json.loads(path.read_bytes())
        assert set(sample) == {"status", "body"} and sample["status"] == 200
        if path.stem != "similar":
            assert set(sample["body"]) == {"success", "start", "pagesize", "total_count", "items"}

    now = NOW
    responses = iter([
        'var g_rgTopCurators = [{"clanID":"5","name":"群组","total_followers":9,"avatar":"private"}];',
        """<div class="recommendation"><a data-ds-appid="8"></a>
        <span class="color_informational">Info</span>
        <span class="curator_review_date">January 1, 2025</span>private</div>""",
        '<script>private</script><a class="similar_grid_capsule" data-ds-appid="9"></a>',
    ])

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        html = next(responses)
        if "morelike" in url:
            return httpx.Response(200, text=html)
        return httpx.Response(200, json=dict(success=True, start=0, pagesize=50, total_count=1, results_html=html))

    record = tmp_path / "sample.json"
    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        jobs = [Curators(db, lambda: now).source(), MoreLike([8]).source()]
        with Crawler(tmp_path, sources=jobs, now=lambda: now, get=get, record=record) as crawler:
            for i in range(4):
                asyncio.run(crawler.step(STORE))
                now += timedelta(seconds=2)
                if i:
                    assert "private" not in record.read_text("utf-8")
            latest = list(crawler.records("steam_curators"))[-1]
            assert latest["ratings"] == [dict(appid=8, attitude="informational", review_date="2025-01-01")]
            assert next(crawler.records("steam_morelike"))["matches"] == [9]
