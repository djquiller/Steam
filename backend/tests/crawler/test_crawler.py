import asyncio
import gzip
import json
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread

import httpx
import pytest

from backend.crawler.engine import Crawler, Replay, TAGS
from backend.crawler.core.sources import API, Page, Source


SAMPLES = Path(__file__).parents[1] / "samples" / "steam_tags"
START = datetime(2026, 12, 14, 15, 57, tzinfo=UTC)


def test_pending_batch_restarts_at_catalog_without_touching_official_data(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from backend.crawler.collect import execute

    root = tmp_path / "data"
    official = root / "crawler"
    official.mkdir(parents=True)
    first = START.isoformat()
    manifest = official / "manifest.json"
    original = json.dumps({"first_ever_collected_at": first})
    manifest.write_text(original, encoding="utf-8")
    urls = []

    def stop(client, url):
        urls.append(url)
        raise RuntimeError("离线中断")

    monkeypatch.setattr(httpx.Client, "get", stop)
    for _ in range(2):
        with pytest.raises(RuntimeError, match="离线中断"):
            execute(SimpleNamespace(data=root), "final", "collect")
    assert len(urls) == 2 and urls[0] == urls[1] and "IStoreQueryService" in urls[0]
    pending = root / "pending/final/crawler"
    state = json.loads((pending / "manifest.json").read_bytes())
    assert state["first_ever_collected_at"] == first and state["current_source"] == "steam_catalog"
    assert state["status"] == "paused" and (pending / "crawler.log").is_file()
    assert (pending / "ledger.sqlite3").is_file()
    assert manifest.read_text(encoding="utf-8") == original
    assert not (root / "raw").exists() and not (root / "results").exists()


def test_keep_alive_without_returning_cookies(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            seen.append((self.client_address, self.headers.get("Cookie")))
            self.send_response(429 if self.path == "/limited" else 200)
            self.send_header("Content-Length", "2")
            self.send_header("Set-Cookie", "sample=private; Path=/")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            with Crawler(tmp_path) as crawler:
                base = f"http://127.0.0.1:{server.server_port}"
                replies = [crawler.get(base + path) for path in ("/first", "/limited", "/last")]
                assert [r.status_code for r in replies] == [200, 429, 200]
        finally:
            server.shutdown()
            thread.join()
    assert len({address for address, _ in seen}) == 1
    assert [cookie for _, cookie in seen] == [None, None, None]


def test_publish_interrupted_then_restart_in_same_slot(tmp_path, monkeypatch):
    def stop_publish(origin, target):
        raise InterruptedError

    with Crawler(tmp_path, get=Replay(SAMPLES / "tags.json"), now=lambda: START) as crawler:
        with monkeypatch.context() as patch:
            patch.setattr("os.rename", stop_publish)
            with pytest.raises(InterruptedError):
                asyncio.run(crawler.step(TAGS.host))
        assert not list((tmp_path / "raw").rglob("*.gz"))

    with Crawler(tmp_path, get=Replay(), now=lambda: START) as restarted:
        asyncio.run(restarted.step(TAGS.host))
        rows = list(restarted.records(TAGS.name))
        assert len(rows) == len({r["id"] for r in rows}) == 446
        assert {r["round_id"] for r in rows} == {"2026-12-14"}
        archive, = (tmp_path / "raw/steam_tags").rglob("*.jsonl.gz")
        with gzip.open(archive, "rt", encoding="utf-8") as f:
            assert [json.loads(line) for line in f] == rows


def test_retries_count_each_call_across_utc_midnight(tmp_path):
    now = datetime(2026, 12, 14, 23, 59, 58, tzinfo=UTC)
    errors = SAMPLES.parent / "http"
    replay = Replay(errors / "limited.json", errors / "unavailable.json", SAMPLES / "tags.json")
    with Crawler(tmp_path, get=replay, now=lambda: now) as crawler:
        for count in [1, 1, 2, 2, 2, 2, 3]:
            asyncio.run(crawler.step(TAGS.host))
            batch, = crawler.ledger.batches(TAGS.name)
            assert batch["requests"] == count
            now += timedelta(seconds=1)
        assert (batch["successes"], batch["failures"], batch["new_records"]) == (1, 2, 446)
        assert batch["status"] == "running"
        assert len(list(crawler.records(TAGS.name))) == 446

    with Crawler(tmp_path, get=Replay(), now=lambda: now) as restarted:
        assert restarted.ledger.calls("2026-12-14") == 1
        assert restarted.ledger.calls("2026-12-15") == 2


def paged(name, host=API):
    return Source(name, host, lambda cursor: f"/{name}/{cursor or '1'}",
                  lambda body: body, lambda body: Page([{"appid": body["page"]}], body["next"]))


@pytest.mark.parametrize("host,interval", [(API, 1), ("store.steampowered.com", 1.5)])
def test_one_in_flight_per_host_and_minimum_start_interval(tmp_path, host, interval):
    now = START
    started, release = Event(), Event()
    calls = []

    def get(url):
        calls.append((now - START).total_seconds())
        if len(calls) == 1:
            started.set()
            assert release.wait(timeout=5)
        if url.endswith("/robots.txt"):
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        page = int(url.split("/")[-1])
        return httpx.Response(200, json={"page": page, "next": str(page + 1)})

    async def exercise(crawler):
        nonlocal now
        first = asyncio.create_task(crawler.step(host))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            # 即使已补足令牌，上一请求未结束时也不能发下一条。
            now = START + timedelta(seconds=interval)
            await crawler.step(host)
            assert calls == [0]
        finally:
            release.set()
            await first
        for seconds in (interval, 2 * interval - 0.001, 2 * interval):
            now = START + timedelta(seconds=seconds)
            await crawler.step(host)
        assert calls == [0, interval, 2 * interval]

    with Crawler(tmp_path, sources=[paged("feed", host)], get=get,
                   now=lambda: now) as crawler:
        asyncio.run(exercise(crawler))


def test_long_task_yields_after_fifteen_minutes(tmp_path):
    now = START
    jobs = [paged("long"), paged("backfill")]

    def get(url):
        n = int(url.split("/")[-1])
        return httpx.Response(200, json={"page": n, "next": str(n + 1)})

    with Crawler(tmp_path, sources=jobs, get=get, now=lambda: now) as crawler:
        for seconds in (0, 899, 900, 901):
            now = START + timedelta(seconds=seconds)
            asyncio.run(crawler.step(API))
        assert [r["appid"] for r in crawler.records("backfill")] == [1]
        assert [r["appid"] for r in crawler.records("long")] == [1, 2, 3]


def test_robots_limits_and_api_budget_are_host_specific(tmp_path):
    now = START
    host = "store.steampowered.com"
    calls = []

    def get(url):
        calls.append(url)
        if url.endswith("/robots.txt"):
            return httpx.Response(200, text="User-agent: *\nDisallow: /blocked/")
        return httpx.Response(200, json={"page": 1, "next": None})

    jobs = [paged("blocked", host), paged("allowed", host),
            paged("api")]
    with Crawler(tmp_path, sources=jobs, get=get, now=lambda: now) as crawler:
        for seconds in (0, 1, 1.5, 2, 3):
            now = START + timedelta(seconds=seconds)
            asyncio.run(crawler.step(host))
            asyncio.run(crawler.step(API))
            if seconds == 1:
                assert len(calls) == 2
        assert calls == [f"https://{host}/robots.txt", f"https://{API}/api/1",
                         f"https://{host}/allowed/1"]
        assert crawler.ledger.calls("2026-12-14") == 1
        assert crawler.ledger.last("blocked")["status"] == "failed"


def test_daemon_first_heartbeat_and_next_minute(tmp_path):
    now = START

    async def exercise(crawler):
        nonlocal now
        await crawler.run(once=True)
        assert crawler.ledger.heartbeat == "2026-12-14T15:57:00Z"
        now += timedelta(seconds=59)
        await crawler.run(once=True)
        assert crawler.ledger.heartbeat == "2026-12-14T15:57:00Z"
        now += timedelta(seconds=1)
        await crawler.run(once=True)
        assert crawler.ledger.heartbeat == "2026-12-14T15:58:00Z"

    with Crawler(tmp_path, get=Replay(SAMPLES / "tags.json", SAMPLES / "categories.json"), now=lambda: now) as crawler:
        asyncio.run(exercise(crawler))
        assert len(list(crawler.records(TAGS.name))) == 518


def test_restart_after_request_before_response(tmp_path):
    now = START

    def interrupted(url):
        raise InterruptedError

    with Crawler(tmp_path, get=interrupted, now=lambda: now) as crawler:
        with pytest.raises(InterruptedError):
            asyncio.run(crawler.step(API))
    with Crawler(tmp_path, get=Replay(SAMPLES / "tags.json"), now=lambda: now) as restarted:
        asyncio.run(restarted.step(API))
        assert restarted.ledger.calls("2026-12-14") == 1
        now += timedelta(seconds=1)
        asyncio.run(restarted.step(API))
        batch, = restarted.ledger.batches(TAGS.name)
        assert (batch["requests"], batch["successes"], batch["failures"]) == (2, 1, 1)
        assert len(list(restarted.records(TAGS.name))) == 446


def test_hosts_can_request_concurrently(tmp_path):
    from threading import Barrier

    both = Barrier(2)
    store = "store.steampowered.com"

    def get(url):
        both.wait(timeout=5)
        if url.endswith("/robots.txt"):
            return httpx.Response(404)
        return httpx.Response(200, json={"page": 1, "next": None})

    jobs = [paged("store", store), paged("api")]
    with Crawler(tmp_path, sources=jobs, get=get, now=lambda: START) as crawler:
        asyncio.run(crawler.run(once=True))
        assert crawler.ledger.last("api")["round_id"] == "2026-12-14"
