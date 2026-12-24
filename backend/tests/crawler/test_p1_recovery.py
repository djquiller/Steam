"""真实页面变体与故障恢复。全程本地回放、虚拟时钟，不启动 Spark。"""

import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.details import Details
from backend.crawler.providers.recommendations import Curators, MoreLike
from backend.crawler.core.sources import Page, Source, STORE
from backend.crawler.providers.steamspy import STEAMSPY
from backend.crawler.core.transport import decode
from backend.crawler.providers.updates import History
from backend.tests.helpers import SAMPLES
from backend.tests.crawler.test_meta import read


NOW = datetime(2026, 12, 17, 4, tzinfo=UTC)


class Clock:
    def __init__(self):
        self.now = NOW

    def __call__(self):
        return self.now

    def step(self, crawler, seconds, host=STORE):
        self.now = NOW + timedelta(seconds=seconds)
        asyncio.run(crawler.step(host))


def test_legacy_announcement_cursor():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE event_heads(appid INTEGER PRIMARY KEY, gid TEXT)")
        source = History([227300], db).source(True)
        get = Replay(SAMPLES / "updates/legacy.json", SAMPLES / "updates/legacy_next.json")
        cursor = "0:1:2197135853646291178:"
        ids = []
        for anchor in ("gidevent=2197135853646291178", "gidannouncement=1612771605996686975"):
            path = source.path(cursor)
            assert path.endswith(anchor)
            page = decode(source, get(path), None, cursor)
            ids.extend(e["gid"] for e in page.rows[0]["events"])
            cursor = page.cursor
        assert len(set(ids)) == len(ids) == 100
        assert ids[49] == "a1612771605996686975"
        db.execute("INSERT INTO event_heads VALUES (?, ?)", (227300, ids[49]))
        source.path(None)
        first = Replay(SAMPLES / "updates/legacy.json")("").json()["events"][1:]
        first[-1]["announcement_body"]["posterid"] = "private"
        record = source.sanitize(dict(success=1, events=first))
        assert "private" not in json.dumps(record)
        assert len(source.parse(record).rows[0]["events"]) == 50


@pytest.mark.parametrize("bad, status", [({2}, "success"), ({2, 3}, "failed")])
def test_individual_failure_retries_only_failed_round(tmp_path, bad, status):
    clock = Clock()
    requests = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        key = url.split("appids=")[1].split("&")[0]
        requests.append(int(key))
        item = {"success": "private" if int(key) in bad else False}
        return httpx.Response(200, json={key: item})

    with Crawler(tmp_path, sources=[Details([1, 2, 3]).source()], get=get, now=clock) as c:
        for t in (0, 2, 4, 6, 900):
            clock.step(c, t)
        batch, = c.ledger.batches("steam_appdetails")
        assert (batch["status"], batch["progress"], batch["cursor"]) == (status, 1, None)
        failures = c.ledger.db.execute("SELECT appid,reason FROM page_failures WHERE batch_id=?", (batch["id"],))
        assert dict(failures) == {i: "字段类型变化" for i in bad}
        assert requests == [1, 2, 3]
        asyncio.run(c.heartbeat())
        row = read(tmp_path)[2]["steam_appdetails"]
        assert bool(row["last_success_at"]) == (status == "success")
        for t in (0, 2, 4, 6):
            clock.step(c, 7 * 86400 + t)
        assert requests == [1, 2, 3] * (1 if status == "success" else 2)


def test_event_pages_do_not_hide_missing_games(tmp_path):
    clock = Clock()
    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        source = History([1, 2, 3], db).source(True)
        samples = Replay(SAMPLES / "updates/first.json", SAMPLES / "updates/next.json")
        first, second = samples(""), samples("")
        anchor = second.json()["events"][-1]
        pages = iter([httpx.Response(404), first, second, httpx.Response(200, json=dict(
            success=1, events=[anchor])), httpx.Response(200, json=dict(success=1, events=[{"gid": 0}])),
            httpx.Response(200, json=dict(success=1, events=[None]))])
        with Crawler(tmp_path, sources=[source], now=clock, get=lambda _: next(pages, httpx.Response(500))) as c:
            for t in (0, 2, 4, 6, 8, 10, 900):
                clock.step(c, t)
            batch, = c.ledger.batches(source.name)
            assert (batch["status"], batch["successes"], batch["failed_pages"]) == ("failed", 3, 2)
            assert dict(db.execute("SELECT appid,reason FROM page_failures")) == {2: "缺少必需字段", 3: "对象结构不符"}
            assert {row["appid"] for row in c.records(source.name)} == {1}


def test_store_queue_yields_despite_backlog(tmp_path):
    clock = Clock()
    calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        calls.append(url)
        if "morelike" in url:
            return httpx.Response(200, json=[1])
        if "appdetails" in url:
            return httpx.Response(200, json={"2": {"success": False}})
        if "curators" in url:
            return Replay(SAMPLES / "recommendations/groups.json")(url)
        return httpx.Response(200, json={})

    def job(freq, cursor=None):
        return Source(freq, STORE, lambda _: "/" + freq, lambda b: b, lambda _: Page([{"appid": 1}], cursor))

    sources = [job("backlog", "next"), Details([2]).source(),
               Curators(None, clock).source(), MoreLike([2]).source()]
    with Crawler(tmp_path, sources=sources, now=clock, get=get) as c:
        for t in (0, 2, 4, 6, 600, 602, 604, 606, 608):
            clock.step(c, t)
        assert calls[0].endswith("/backlog")
        assert c.ledger.last("backlog")["status"] == "running"
        for name in ("steam_appdetails", "steam_morelike", "steam_curators"):
            assert c.ledger.last(name)["successes"] == 1


def test_store_backoff_meta_and_skip_unavailable_curator(tmp_path):
    clock = Clock()
    calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(200, text="User-agent: *\nDisallow: /recommended/")
        assert "morelike" not in url
        calls.append(clock())
        if len(calls) < 3:
            raise httpx.ReadTimeout("超时")
        if "/1850/" in url:
            return httpx.Response(404)
        key = "groups" if "curators" in url else "ratings"
        body = Replay(SAMPLES / f"recommendations/{key}.json")(url).json()
        return httpx.Response(200, json=dict(body, total_count=50))

    with Crawler(tmp_path):
        pass
    with closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as db:
        sources = [Curators(db, clock, limit=2).source(), MoreLike([570]).source()]
        with Crawler(tmp_path, sources=sources, get=get, now=clock) as c:
            for t in (0, 2, 4, 6):
                clock.step(c, t)
            assert c.ledger.last("steam_morelike") is None
            asyncio.run(c.heartbeat())
            row = read(tmp_path)[2]["steam_curators"]
            assert row["status"] == "failing" and row["last_success_at"] is None
            for t in (8, 10, 12, 14):
                clock.step(c, t)
            assert calls == [NOW + timedelta(seconds=i) for i in (2, 4, 8, 10, 12)]
            assert c.ledger.last("steam_morelike")["error"] == "robots"
            assert c.ledger.last("steam_curators")["status"] == "success"
            assert dict(db.execute("SELECT curator_id,error FROM page_failures")) == {1850: "http_404"}


def test_spy_retries_missing_page_and_only_finishes_on_empty_list(tmp_path):
    clock = Clock()
    sample = json.loads((SAMPLES / "steamspy/first.json").read_bytes())["body"]
    short = {k: sample[k] for k in list(sample)[:957]}
    responses = iter([sample, short, 500, 500, 500, 500, {"570": sample["570"]}, {}, []])
    calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        calls.append((clock(), int(url.split("=")[-1])))
        body = next(responses)
        return httpx.Response(body) if isinstance(body, int) else httpx.Response(200, json=body)

    with Crawler(tmp_path, sources=[STEAMSPY], now=clock, get=get) as c:
        for t in (0, 59, 60, 119, 120, 180, 240, 300, 360, 1259):
            clock.step(c, t, STEAMSPY.host)
        first, = c.ledger.batches("steamspy")
        assert (first["status"], first["cursor"]) == ("failed", "2")
        for t in (1260, 1320, 1380):
            clock.step(c, t, STEAMSPY.host)
        first, last = c.ledger.batches("steamspy")
        assert first["round_id"] == last["round_id"]
        assert last["status"] == "success" and last["cursor"] is None
        assert [n for _, n in calls] == [0, 1, 2, 2, 2, 2, 2, 3, 3]
        assert all(b[0] - a[0] >= timedelta(seconds=60) for a, b in zip(calls, calls[1:]))


def test_upgrade_rejects_short_page_completion_but_keeps_complete_round(tmp_path):
    clock = Clock()
    sample = json.loads((SAMPLES / "steamspy/first.json").read_bytes())["body"]
    with Crawler(tmp_path, sources=[STEAMSPY], now=clock, get=Replay()) as c:
        # 模拟旧库，两轮分别结束在非空页和空页。
        db = c.ledger.db
        db.execute("DROP TABLE page_failures")
        for n in (1, 2):
            b = c.ledger.start("steamspy", NOW, str(n), NOW)
            b = c.ledger.reserve(STEAMSPY, b, NOW, 60)
            page = STEAMSPY.parse({"570": sample["570"]})
            c.ledger.save(STEAMSPY, b, page, NOW, NOW)
            if n == 2:
                b = c.ledger.reserve(STEAMSPY, c.ledger.last("steamspy"), NOW, 60)
                c.ledger.skip(b, None, NOW)
    with Crawler(tmp_path, sources=[STEAMSPY], now=clock, get=Replay()) as c:
        old, complete = c.ledger.batches("steamspy")
        assert (old["status"], old["error"]) == ("failed", "missing_terminal")
        assert complete["status"] == "success"
        assert len(list(c.records("steamspy"))) == 2
