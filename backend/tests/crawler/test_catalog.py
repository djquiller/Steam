"""从 HTTP 边界回放，检查目录归档和轮次状态。"""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.core.sources import API

SAMPLES = Path(__file__).parents[1] / "samples/steam_catalog"
START = datetime(2026, 12, 14, 15, 59, 55, tzinfo=UTC)


def test_catalog_request_and_first_page(tmp_path):
    calls = []

    def get(url):
        calls.append(url)
        return Replay(SAMPLES / "first.json")(url)

    with Crawler(tmp_path, sources=[CATALOG], get=get, now=lambda: START) as crawler:
        asyncio.run(crawler.step(API))
        url, = calls
        request = urlsplit(url)
        assert request.hostname == API and request.path == "/IStoreQueryService/Query/v1/"
        payload = json.loads(parse_qs(request.query)["input_json"][0])
        assert payload["context"]["language"] == "schinese"
        assert payload["context"]["country_code"] == "CN"
        assert payload["query"] == {"start": 0, "count": 1000, "sort": 2,
                                    "filters": {"type_filters": {"include_games": True}}}
        assert set(payload["data_request"]) == {
            "include_basic_info", "include_release", "include_tag_count", "include_categories",
            "include_platforms", "include_supported_languages", "include_reviews",
            "include_best_purchase_option",
        }
        batch, = crawler.ledger.batches("steam_catalog")
        assert batch["status"] == "running" and batch["cursor"] == "1000"
        rows = list(crawler.records("steam_catalog"))
        assert len(rows) == 1000
        assert rows[0]["appid"] == 10 and rows[0]["name"] == "Counter-Strike"
        assert rows[0]["basic_info"]["developers"] == [{"name": "Valve"}]
        assert rows[0]["reviews"]["summary_language_specific"]["review_count"] > 0
        assert rows[0]["release"]["steam_release_date"] == 973065600
        assert rows[0]["tags"][0]["weight"] > 0
        assert rows[0]["platforms"]["windows"] is True
        assert rows[0]["supported_languages"]
        assert rows[0]["categories"] and rows[0]["best_purchase_option"]


def test_wrong_offset_cannot_advance_the_round(tmp_path):
    now = START
    with Crawler(tmp_path, sources=[CATALOG], now=lambda: now,
                   get=Replay(SAMPLES / "first.json", SAMPLES / "first.json")) as crawler:
        asyncio.run(crawler.step(API))
        now += timedelta(seconds=2)
        asyncio.run(crawler.step(API))
        batch, = crawler.ledger.batches(CATALOG.name)
        assert batch["status"] == "failed" and batch["error"] == "parse"
        assert batch["cursor"] == "1000" and batch["successes"] == 1
        assert len(list((tmp_path / "raw/steam_catalog").rglob("*.jsonl.gz"))) == 1


@pytest.mark.parametrize("error,delay,expected_round", [
    ("parse", 900, "2026-12-14"),
    ("http_429", 900, "2026-12-14"),
    ("http_503", 900, "2026-12-14"),
])
def test_failed_catalog_first_page(tmp_path, error, delay, expected_round):
    end = START
    errors = SAMPLES.parent / "http"
    sample = {"parse": SAMPLES / "invalid.json", "http_429": errors / "limited.json",
              "http_503": errors / "unavailable.json"}[error]
    # 429 和 503 按 2、4、8 秒退避，第四次失败时才开始算 15 分钟。
    before_end = [0] if error == "parse" else [14, 12, 8, 0]
    replay = Replay(*([sample] * len(before_end)), SAMPLES / "first.json")
    starts = []

    def get(url):
        start = json.loads(parse_qs(urlsplit(url).query)["input_json"][0])["query"]["start"]
        starts.append(start)
        if start == 0:
            return replay(url)
        return httpx.Response(200, json={"response": {
            "metadata": {"start": 1000, "count": 1, "total_matching_records": 1001},
            "store_items": [{"id": 91900, "appid": 91900, "success": 1, "type": 0, "name": "尾页"}],
        }})

    with Crawler(tmp_path, sources=[CATALOG], get=get, now=lambda: now) as crawler:
        for seconds in before_end:
            now = end - timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        failed, = crawler.ledger.batches(CATALOG.name)
        assert failed["status"] == "failed" and failed["error"] == error
        assert failed["round_id"] == "2026-12-14" and failed["cursor"] is None

        now = end + timedelta(seconds=delay - 1)
        asyncio.run(crawler.step(API))
        assert starts == [0] * len(before_end)
        starts.clear()
        for seconds in (delay, delay + 1):
            now = end + timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        assert starts == [0, 1000]
        original, completed = crawler.ledger.batches(CATALOG.name)
        assert original == failed
        assert completed["round_id"] == expected_round
        assert completed["status"] == "success" and completed["cursor"] is None
        assert completed["new_records"] == 1001


@pytest.mark.parametrize("fail_between_pages", [False, True])
def test_resume_then_complete_only_once(tmp_path, fail_between_pages):
    now = START
    with Crawler(tmp_path, sources=[CATALOG], now=lambda: now,
                   get=Replay(SAMPLES / "first.json", SAMPLES / "invalid.json")) as crawler:
        asyncio.run(crawler.step(API))
        if fail_between_pages:
            now += timedelta(seconds=1)
            asyncio.run(crawler.step(API))
            failed = crawler.ledger.last(CATALOG.name)
            assert failed["status"] == "failed" and failed["ended_at"] is not None
            assert failed["failures"] == 1 and failed["cursor"] == "1000"
            assert failed["error"] == "parse"

    # 用短尾页模拟目录结束，检查不可见条目、免费和抢先体验标记。
    calls = []

    def get(url):
        start = json.loads(parse_qs(urlsplit(url).query)["input_json"][0])["query"]["start"]
        calls.append(start)
        return httpx.Response(200, json={"response": {
            "metadata": {"start": start, "count": 2, "total_matching_records": start + 2},
            "store_items": [
                {"id": 91900, "appid": 91900, "success": 1, "visible": True,
                 "type": 0, "is_free": True, "is_early_access": True, "name": "样例"},
                {"id": 92000, "appid": 92000, "success": 15, "visible": False},
            ],
        }})

    now += timedelta(minutes=30)
    with Crawler(tmp_path, sources=[CATALOG], get=get, now=lambda: now) as restarted:
        asyncio.run(restarted.step(API))
        assert calls == [1000]
        batch = restarted.ledger.last(CATALOG.name)
        assert batch["round_id"] == "2026-12-14" and batch["status"] == "success"
        assert batch["ended_at"] is not None and batch["cursor"] is None
        rows = list(restarted.records(CATALOG.name))
        assert {row["round_id"] for row in rows} == {"2026-12-14"}
        assert len(rows) == 1002
        assert rows[-2]["is_free"] and rows[-2]["is_early_access"]
        assert rows[-1]["visible"] is False and "name" not in rows[-1]
        for _ in range(2):
            now += timedelta(seconds=2)
            asyncio.run(restarted.step(API))
        assert calls == [1000]
        assert restarted.ledger.last(CATALOG.name) == batch


@pytest.mark.parametrize("descriptors", [None, [1, 2, 5], [3], [4, 5]])
def test_raw_and_recording_share_the_field_allowlist(tmp_path, descriptors):
    record = tmp_path / "record.json"
    row = {
        "appid": 10, "id": 10, "success": 1, "visible": True, "type": 0,
        "name": "样例", "assets": {"image": "private"},
        "basic_info": {
            "developers": [{"name": "工作室", "creator_clan_account_id": 999,
                            "avatar": "private", "nickname": "private"}],
            "publishers": [{"name": "发行商 private@example.org"}],
            "short_description": "private",
        },
        "supported_languages": [{"elanguage": 6, "supported": True, "steamid": "private"}],
        "reviews": {"summary_filtered": {"review_count": 20, "email": "private"}},
    }

    if descriptors is not None:
        row["content_descriptorids"] = descriptors

    def get(url):
        return httpx.Response(200, headers={"Set-Cookie": "private"}, json={"response": {
            "metadata": {"start": 0, "count": 1, "total_matching_records": 1},
            "store_items": [row], "sessionid": "private",
        }})

    with Crawler(tmp_path, sources=[CATALOG], get=get, record=record) as crawler:
        asyncio.run(crawler.step(API))
        raw, = crawler.records(CATALOG.name)
        recorded, = json.loads(record.read_bytes())["body"]["response"]["store_items"]
        assert recorded.items() <= raw.items()
        for item in (raw, recorded):
            assert item.get("content_descriptorids") == descriptors
            assert "private" not in json.dumps(item)
            assert item["basic_info"]["developers"] == [{"name": "工作室"}]
            assert item["supported_languages"] == [{"elanguage": 6, "supported": True}]
            assert item["reviews"] == {"summary_filtered": {"review_count": 20}}


@pytest.mark.parametrize("path", sorted(SAMPLES.glob("*.json")), ids=lambda p: p.name)
def test_catalog_samples_are_sanitized(path):
    import re

    text = path.read_text("utf-8")
    sample = json.loads(text)
    assert set(sample) == {"status", "body"} and type(sample["status"]) is int
    response = sample["body"]["response"]
    assert set(response) == {"metadata", "store_items"}
    assert set(response["metadata"]) == {"start", "count", "total_matching_records"}
    for row in response["store_items"]:
        assert set(row) <= {
            "id", "appid", "type", "success", "visible", "name", "is_free", "is_coming_soon",
            "is_early_access", "basic_info", "release", "best_purchase_option", "tags",
            "categories", "platforms", "supported_languages", "reviews", "content_descriptorids",
        }
        for role, companies in row.get("basic_info", {}).items():
            assert role in ("publishers", "developers")
            assert all(set(c) <= {"name"} for c in companies)
    assert not re.search(
        r'(?i)"(?:headers?|cookie|set-cookie|authorization|assets|short_description|'
        r'full_description|[a-z0-9_]*(?:steam_?id|account_?id|posterid|persona|nickname|'
        r'realname|avatar|email)[a-z0-9_]*)"\s*:|steamLoginSecure|steamCountry|7656119\d{10}|'
        r'steamcommunity\.com|avatars\.[a-z.]*steamstatic\.com|[\w.%+-]+@[\w.-]+\.\w+|'
        r'sessionid|webapi_token|access_token|browserid|data-userinfo|data-store_user_config|'
        r'[a-z]:[\\/]+users[\\/]+|/home/|\b(?:\d{1,3}\.){3}\d{1,3}\b',
        path.name + text,
    )


def test_retry_same_page_after_rate_limit_and_server_error(tmp_path):
    now = START
    # 复用只有状态码和空响应体的通用错误样本。
    errors = SAMPLES.parent / "http"
    replay = Replay(errors / "limited.json", errors / "unavailable.json", SAMPLES / "first.json")
    with Crawler(tmp_path, sources=[CATALOG], now=lambda: now, get=replay) as crawler:
        for seconds in (0, 2, 6):
            now = START + timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        batch, = crawler.ledger.batches(CATALOG.name)
        assert (batch["requests"], batch["failures"], batch["successes"]) == (3, 2, 1)
        assert batch["cursor"] == "1000" and batch["round_id"] == "2026-12-14"
        assert len(list(crawler.records(CATALOG.name))) == 1000


@pytest.mark.parametrize("bad_meta", [
    {"start": 0, "count": 2, "total_matching_records": 2},
    {"start": 0, "count": 1, "total_matching_records": 0},
    {"start": 0, "count": 1},
])
def test_inconsistent_metadata_is_not_an_end_marker(tmp_path, bad_meta):
    def get(url):
        return httpx.Response(200, json={"response": {
            "metadata": bad_meta,
            "store_items": [{"id": 10, "appid": 10, "type": 0, "name": "样例", "success": 1}],
        }})

    with Crawler(tmp_path, sources=[CATALOG], get=get) as crawler:
        asyncio.run(crawler.step(API))
        batch, = crawler.ledger.batches(CATALOG.name)
        assert batch["status"] == "failed" and batch["error"] == "parse"
        assert batch["new_records"] == 0 and not list(crawler.records(CATALOG.name))
