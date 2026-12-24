"""通过 HTTP 回放验证标签和分类字典在同一个北京时间周内的续采。"""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from backend.crawler.engine import Crawler, Replay
from backend.crawler.core.sources import API
from backend.crawler.providers.tags import TAGS


SAMPLES = Path(__file__).parents[1] / "samples/steam_tags"
SUNDAY = datetime(2026, 12, 20, 15, 59, 55, tzinfo=UTC)


def test_one_time_dictionary_keeps_both_names_for_same_id(tmp_path):
    now = SUNDAY
    urls = []

    def get(url):
        urls.append(urlsplit(url))
        if "GetTagList" in url:
            return httpx.Response(200, json={"response": {"tags": [{"tagid": 9, "name": "策略"}]}})
        return httpx.Response(200, json={"response": {
            "categories": [{"categoryid": 9, "display_name": "合作"}],
        }})

    with Crawler(tmp_path, sources=[TAGS], get=get, now=lambda: now) as crawler:
        for seconds in (0, 1, 4, 5, 6):
            now = SUNDAY + timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        assert [url.path for url in urls] == [
            "/IStoreService/GetTagList/v1/", "/IStoreBrowseService/GetStoreCategories/v1/",
        ]
        assert all(parse_qs(url.query)["language"] == ["schinese"] for url in urls)
        assert [(b["round_id"], b["status"]) for b in crawler.ledger.batches("steam_tags")] == [
            ("2026-12-20", "success"),
        ]
        assert [(r["kind"], r["id"], r["name"]) for r in crawler.records("steam_tags")] == [
            ("tag", 9, "策略"), ("category", 9, "合作"),
        ]


@pytest.mark.parametrize("error,delay", [
    ("parse", 900), ("http_429", 900), ("http_503", 900),
])
def test_retry_first_request_after_fifteen_minutes_across_week_boundary(tmp_path, error, delay):
    end = SUNDAY
    errors = SAMPLES.parent / "http"
    sample = {"parse": SAMPLES / "invalid.json", "http_429": errors / "limited.json",
              "http_503": errors / "unavailable.json"}[error]
    attempts = [0] if error == "parse" else [14, 12, 8, 0]
    replay = Replay(*([sample] * len(attempts)), SAMPLES / "tags.json", SAMPLES / "categories.json")
    calls = []

    def get(url):
        calls.append(urlsplit(url).path)
        return replay(url)

    now = end
    with Crawler(tmp_path, sources=[TAGS], get=get, now=lambda: now) as crawler:
        for seconds in attempts:
            now = end - timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        failed, = crawler.ledger.batches("steam_tags")
        assert failed["status"] == "failed" and failed["error"] == error
        assert failed["round_id"] == "2026-12-20" and failed["cursor"] is None
        now = end + timedelta(seconds=delay - 1)
        asyncio.run(crawler.step(API))
        assert calls == ["/IStoreService/GetTagList/v1/"] * len(attempts)
        for _ in range(2):
            now += timedelta(seconds=1)
            asyncio.run(crawler.step(API))
        assert calls[len(attempts):] == [
            "/IStoreService/GetTagList/v1/", "/IStoreBrowseService/GetStoreCategories/v1/",
        ]
        original, completed = crawler.ledger.batches("steam_tags")
        assert original == failed
        assert completed["round_id"] == "2026-12-20"
        assert completed["status"] == "success" and completed["new_records"] == 518
        names = {(r["kind"], r["id"]): r["name"] for r in crawler.records("steam_tags")}
        assert names["tag", 9] == "策略" and names["category", 9] == "合作"


def test_resume_categories_after_restart_across_week_boundary(tmp_path):
    now = SUNDAY
    # 分类请求意外收到标签响应。保留已完成的标签，跨周也先补齐旧轮次。
    replay = Replay(SAMPLES / "tags.json", SAMPLES / "tags.json")
    with Crawler(tmp_path, sources=[TAGS], get=replay, now=lambda: now) as crawler:
        for _ in range(2):
            asyncio.run(crawler.step(API))
            now += timedelta(seconds=1)
        failed = crawler.ledger.last(TAGS.name)
        assert failed["status"] == "failed" and failed["error"] == "parse"
        assert failed["new_records"] == 446

    calls = []
    replay = Replay(SAMPLES / "categories.json", SAMPLES / "tags.json", SAMPLES / "categories.json")

    def get(url):
        calls.append(urlsplit(url).path)
        return replay(url)

    with Crawler(tmp_path, sources=[TAGS], get=get, now=lambda: now) as restarted:
        for seconds in (5, 900, 901, 902, 903):
            now = SUNDAY + timedelta(seconds=seconds)
            asyncio.run(restarted.step(API))
            if seconds <= 900:
                assert not calls
        assert calls == ["/IStoreBrowseService/GetStoreCategories/v1/"]
        original, resumed = restarted.ledger.batches(TAGS.name)
        assert original == failed
        assert (resumed["round_id"], resumed["new_records"]) == ("2026-12-20", 72)
        assert len(list(restarted.records(TAGS.name))) == 518
