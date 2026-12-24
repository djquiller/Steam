"""从 HTTP 回放到清洗表，验证周桶折算、跨页续采和次日增量。"""

import asyncio
import json
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from backend.processing.cleaning import clean
from backend.crawler.engine import Crawler, Replay
from backend.crawler.core.sources import STORE
from backend.crawler.providers.updates import update_sources
from backend.tests.helpers import SAMPLES


FOLDER = SAMPLES / "updates"
NOW = datetime(2026, 12, 17, 12, tzinfo=UTC)


def sample(name):
    return json.loads((FOLDER / f"{name}.json").read_bytes())["body"]


def test_monthly_and_missing(spark, tmp_path):
    now = NOW
    replay = Replay(FOLDER / "month.json", FOLDER / "week.json")
    calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        calls.append(url)
        if "/1?" in url:
            return httpx.Response(200, json={"success": 1, "results": {"rollups": [], "recent": []}})
        if "/2?" in url:
            # 单独保留跨月这一周，逐日数据不能出现在月合计中。
            body = sample("week")
            body["results"]["rollups"] = body["results"]["rollups"][1:2]
            return httpx.Response(200, json=body)
        return replay(url)

    source, _ = update_sources([570, 3164500, 1, 2], None)
    with Crawler(tmp_path, sources=[source], now=lambda: now, get=get) as crawler:
        for _ in range(6):
            asyncio.run(crawler.step(STORE))
            now += timedelta(seconds=2)
        assert len(calls) == 4
        raw = list(crawler.records(source.name))
        assert raw[1]["rollups"] == sample("week")["results"]["rollups"]
        assert raw[1]["rollup_type"] == "week"
    tables = clean(spark, tmp_path).tables
    months = {(r.appid, r.month): r for r in tables["monthly_reviews"].collect()}
    august = months[570, "2011-08"]
    assert not august.from_weekly and (august.positive, august.negative) == (6, 0)
    assert not any(appid == 1 for appid, _ in months)
    assert months[3164500, "2025-03"].positive == pytest.approx(27424 + 40243 / 7)
    for month, days in [("2025-03", 1), ("2025-04", 6)]:
        item = months[2, month]
        assert item.from_weekly
        assert item.positive == pytest.approx(40243 * days / 7)
        assert item.negative == pytest.approx(659 * days / 7)
    assert len([k for k in months if k[0] == 2]) == 2
    assert "daily_reviews" not in tables and all("recent" not in r for r in raw)


def test_events_resume_deduplicate_once(spark, tmp_path):
    now = NOW
    first, second = sample("first")["events"], sample("next")["events"]
    assert first[-1]["gid"] == second[0]["gid"]
    extra = dict(first[0], gid="123", event_type=None, creator_steamid="private", jsondata="private",
                 announcement_body=dict(first[0]["announcement_body"], posterid="private", body="private"))
    pages = iter([first, second, [second[-1], extra, first[0]]])
    urls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        urls.append(url)
        return httpx.Response(200, json={"success": 1, "events": next(pages)})

    def advance(crawler, steps):
        nonlocal now
        for _ in range(steps):
            asyncio.run(crawler.step(STORE))
            now += timedelta(seconds=2)

    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        def open_crawler():
            _, events = update_sources([570], db)
            return Crawler(tmp_path, sources=[events], now=lambda: now, get=get)

        with open_crawler() as crawler:
            advance(crawler, 2)
        with open_crawler() as crawler:
            advance(crawler, 3)
            assert "gidevent=" + first[-1]["gid"] in urls[1]
            assert "gidevent=" + second[-1]["gid"] in urls[2]
            assert crawler.ledger.last("steam_events")["status"] == "success"
            now += timedelta(days=1)
            advance(crawler, 3)
            assert len(urls) == 3
            rows = list(crawler.records("steam_events"))
            assert "private" not in json.dumps(rows)
            assert [len(row["events"]) for row in rows] == [50, 50, 2]
    events = clean(spark, tmp_path).tables["events"].collect()
    assert len({r.gid for r in events}) == len(events) == 101
    assert next(r for r in events if r.gid == "123").update_type == "other"
    assert {r.update_type for r in events} == {"minor", "regular", "major", "other"}



def test_events_only_latest_complete_round(spark, tmp_path):
    # 每轮均为全量快照，旧轮独有的公告不能混入新轮。
    now = NOW
    first = sample("first")["events"][:3]

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        return httpx.Response(200, json={"success": 1, "events": first})

    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        _, events = update_sources([570], db)
        with Crawler(tmp_path, sources=[events], now=lambda: now, get=get) as crawler:
            for _ in range(2):
                asyncio.run(crawler.step(STORE))
                now += timedelta(seconds=2)
            old = list(crawler.records("steam_events"))
    assert len(old[0]["events"]) == 3
    newer = dict(old[0]["events"][0], gid="999", title="新公告")
    changed = dict(old[0]["events"][1], votes_up=old[0]["events"][1]["votes_up"] + 100)
    record = dict(old[0], events=[newer, changed], round_id="2026-12-19",
                  requested_at="2026-12-19T00:00:00Z")
    folder = tmp_path / "raw/steam_events/date=2026-12-19"
    folder.mkdir(parents=True)
    import gzip
    with gzip.open(folder / "increment.jsonl.gz", "wt", encoding="utf-8") as out:
        print(json.dumps(record), file=out)
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db, db:
        db.execute("INSERT INTO batches(source,round_id,started_at,ended_at,requests,successes,status,progress)"
                   " VALUES('steam_events','2026-12-19','2026-12-19T00:00:00Z','2026-12-19T00:00:01Z',1,1,'success',1)")
        db.execute("INSERT INTO latest VALUES('steam_events','2026-12-19','[570, \"\"]',"
                   "'raw/steam_events/date=2026-12-19/increment.jsonl.gz',0)")
    rows = {r.gid: r for r in clean(spark, tmp_path).tables["events"].collect()}
    assert set(rows) == {changed["gid"], "999"}
    assert rows[changed["gid"]].votes_up == changed["votes_up"]
    assert rows["999"].round_id == "2026-12-19"

@pytest.mark.parametrize("name", ["month", "week", "first", "next", "legacy", "legacy_next"])
def test_update_sample_whitelist(name):
    raw = (FOLDER / f"{name}.json").read_text("utf-8")
    assert not re.search(r"(?i)steamid|accountid|posterid|sessionid|7656119\d{10}|cookie|authorization|"
                         r"avatar|nickname|email|@|https?://|access_token|browserid|webapi_token|data-userinfo", raw)
    data = json.loads(raw)
    assert set(data) == {"status", "body"} and data["status"] == 200
    body = data["body"]
    if name in ("month", "week"):
        assert set(body) == {"success", "results"}
        assert set(body["results"]) == {"rollup_type", "rollups", "recent"}
        for b in body["results"]["rollups"] + body["results"]["recent"]:
            assert set(b) == {"date", "recommendations_up", "recommendations_down"}
    else:
        assert set(body) == {"success", "events"}
        for row in body["events"]:
            assert set(row) <= {"gid", "event_name", "event_type", "rtime32_start_time",
                                "votes_up", "votes_down", "announcement_body"}
            fields = {"posttime", "gid"} if row["gid"] == 0 else {"posttime"}
            assert set(row.get("announcement_body", {})) <= fields
